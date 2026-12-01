"""Archive migration contract: one side per reference, resume-safe, rollback-safe."""

import os
import sqlite3
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from fastapi import HTTPException

from app.dispatch_feature import (
    Delivery,
    Lease,
    MigrationInterrupted,
    MigrationRequest,
    Receipt,
    RetentionProcessing,
    RollbackRequest,
    acknowledge,
    claim,
    create_migration,
    enqueue,
    jobs,
    lookup,
    process_retention,
    retention_records,
    rollback_migration,
    run_migration,
)


class ArchiveMigrationTests(unittest.TestCase):
    def setUp(self):
        temp = self.enterContext(tempfile.TemporaryDirectory())
        self.dir = Path(temp)
        self.enterContext(
            patch.dict(
                os.environ,
                {
                    "DISPATCH_DB": str(self.dir / "deliveries.db"),
                    "DISPATCH_RETENTION_DB": str(self.dir / "retention.db"),
                    "DISPATCH_FAULT": "",
                },
            )
        )

    def complete(self, reference, message, worker="node-01"):
        """登记、领取并确认一条投递，返回投递 id。"""
        original = enqueue(Delivery(reference=reference, message=message))
        lease = claim(Lease(worker=worker))
        self.assertEqual(lease["id"], original["id"])
        acknowledge(original["id"], Receipt(token=lease["token"]))
        return original["id"]

    def build_batch(self):
        """第 35 条已完成、第 36 条待回执，另有第 37 条切换后待领取。"""
        completed_id = self.complete("BATCH-0035", "已完成批次回执")
        late = enqueue(Delivery(reference="BATCH-0036", message="迟到确认"))
        late_lease = claim(Lease(worker="node-02"))
        self.assertEqual(late_lease["id"], late["id"])
        pending = enqueue(Delivery(reference="BATCH-0037", message="切换后仍可领取"))
        return completed_id, late["id"], late_lease, pending["id"]

    def test_manifest_archives_completed_and_keeps_numbering(self):
        completed_id, late_id, late_lease, pending_id = self.build_batch()

        # 默认迁移单只收已完成记录；待回执的第 36 条留在原队列。
        auto = create_migration(MigrationRequest())
        self.assertEqual(auto["references"], ["BATCH-0035"])
        self.assertEqual(run_migration(auto["migration_id"])["archived"], ["BATCH-0035"])

        manifest = create_migration(
            MigrationRequest(references=["BATCH-0036", "BATCH-0037"])
        )
        skipped = run_migration(manifest["migration_id"])
        self.assertEqual(skipped["archived"], [])
        self.assertTrue(all(item["skipped"] for item in skipped["migrated"]))
        self.assertEqual(set(skipped["pending"]), {"BATCH-0036", "BATCH-0037"})

        # 发送方用相同编号重送：正文相同返回原记录，正文不同照旧拒绝。
        replay = enqueue(Delivery(reference="BATCH-0036", message="迟到确认"))
        self.assertEqual(replay["id"], late_id)
        with self.assertRaises(HTTPException) as conflict:
            enqueue(Delivery(reference="BATCH-0036", message="另一条正文"))
        self.assertEqual(conflict.exception.status_code, 409)

        # 第 36 条迟到确认仍在原队列办结，然后续迁。
        acknowledge(late_id, Receipt(token=late_lease["token"]))
        resumed = run_migration(manifest["migration_id"])
        self.assertEqual(resumed["archived"], ["BATCH-0036"])
        self.assertEqual(resumed["pending"], ["BATCH-0037"])

        # 原投递号仍可核对完成回执，且标明由留存侧继续。
        record = retention_records("BATCH-0036")
        self.assertEqual(record["side"], "retention")
        self.assertEqual(record["receipt_id"], resumed["migrated"][0]["receipt_id"])
        self.assertEqual(lookup("BATCH-0035")["side"], "retention")
        self.assertEqual(lookup("BATCH-0037")["side"], "queue")

        # 切换后旧库未完成投递照常领取并办结。
        lease = claim(Lease(worker="node-03"))
        self.assertEqual(lease["id"], pending_id)
        acknowledge(pending_id, Receipt(token=lease["token"]))

        # 已归档编号的同号重送返回原归档结果，正文不同仍拒绝。
        archived_replay = enqueue(Delivery(reference="BATCH-0036", message="迟到确认"))
        self.assertEqual(archived_replay["side"], "retention")
        self.assertEqual(archived_replay["receipt_id"], record["receipt_id"])
        with self.assertRaises(HTTPException) as archived_conflict:
            enqueue(Delivery(reference="BATCH-0036", message="另一条正文"))
        self.assertEqual(archived_conflict.exception.status_code, 409)

    def test_archive_ack_is_rejected_after_migration(self):
        completed_id = self.complete("BATCH-0035", "已完成批次回执")
        late = enqueue(Delivery(reference="BATCH-0036", message="迟到确认"))
        late_lease = claim(Lease(worker="node-02"))  # 第 36 条
        self.assertEqual(late_lease["id"], late["id"])
        manifest = create_migration(
            MigrationRequest(references=["BATCH-0035", "BATCH-0036"])
        )
        run_migration(manifest["migration_id"])
        self.assertEqual(
            [row["reference"] for row in retention_records()], ["BATCH-0035"]
        )
        # 第 35 条已归档：迟到的重复确认只会得到留存侧指引，不会产生第二份办结。
        with self.assertRaises(HTTPException) as archived_ack:
            acknowledge(completed_id, Receipt(token="late-token"))
        self.assertEqual(archived_ack.exception.status_code, 409)
        self.assertEqual(archived_ack.exception.detail["side"], "retention")
        self.assertEqual(len(retention_records()), 1)
        # 第 36 条尚未回执，仍可正常办结并随后续迁。
        acknowledge(late["id"], Receipt(token=late_lease["token"]))
        final = run_migration(manifest["migration_id"])
        self.assertEqual(final["archived"], ["BATCH-0035", "BATCH-0036"])
        self.assertEqual(final["pending"], [])

    def test_interrupted_migration_resume_and_rollback_end_to_end(self):
        completed_id, late_id, late_lease, pending_id = self.build_batch()
        manifest = create_migration(
            MigrationRequest(references=["BATCH-0035", "BATCH-0036", "BATCH-0037"])
        )
        # 迁移进行到一半时进程中断：留存库已落盘、主库水印未写。
        with patch.dict(
            os.environ, {"DISPATCH_FAULT": "after_retention_commit:BATCH-0035"}
        ):
            with self.assertRaises(MigrationInterrupted):
                run_migration(manifest["migration_id"])
        # 中断点之后编号 35 只属于留存侧，35 之外仍可继续办理。
        self.assertEqual(lookup("BATCH-0035")["side"], "retention")
        self.assertEqual(lookup("BATCH-0036")["side"], "queue")
        acknowledge(late_id, Receipt(token=late_lease["token"]))

        resumed = run_migration(manifest["migration_id"])
        self.assertEqual(resumed["archived"], ["BATCH-0035", "BATCH-0036"])
        self.assertEqual(resumed["pending"], ["BATCH-0037"])
        self.assertEqual(
            [item["reference"] for item in resumed["migrated"]],
            ["BATCH-0035", "BATCH-0036", "BATCH-0037"],
        )
        self.assertTrue(resumed["migrated"][0]["duplicate"])
        self.assertTrue(resumed["migrated"][2]["skipped"])

        # 回滚后两个编号都可按原号查询，且各自只有一份办结。
        rollback_migration(manifest["migration_id"], RollbackRequest())
        for reference in ("BATCH-0035", "BATCH-0036"):
            record = lookup(reference)
            self.assertEqual(record["side"], "queue")
            self.assertEqual(record["state"], "已完成")
            self.assertEqual(len([row for row in jobs() if row["reference"] == reference]), 1)
        # 已回滚的归档不再作为有效结果。
        self.assertEqual(retention_records(), [])
        # 回滚不能抹掉原队列里唯一的办结；重复确认带对令牌只算重复，不再改结论。
        rows = {row["reference"]: row for row in jobs()}
        self.assertEqual(rows["BATCH-0035"]["state"], "已完成")
        with self.assertRaises(HTTPException):
            acknowledge(completed_id, Receipt(token="wrong-token"))

    def test_retention_rule_requires_manifest_coverage(self):
        self.complete("BATCH-0035", "已完成批次回执")
        self.complete("BATCH-0099", "另一迁移单的批次")
        first = create_migration(MigrationRequest(references=["BATCH-0035"]))
        second = create_migration(MigrationRequest(references=["BATCH-0099"]))
        run_migration(first["migration_id"])
        run_migration(second["migration_id"])

        with self.assertRaises(HTTPException) as outside:
            process_retention(
                first["migration_id"],
                RetentionProcessing(references=["BATCH-0099"], rule="月末留存"),
            )
        self.assertEqual(outside.exception.status_code, 422)

        processed = process_retention(
            first["migration_id"],
            RetentionProcessing(references=["BATCH-0035"], rule="月末留存"),
        )
        self.assertEqual(processed[0]["retention_state"], "留存处理")
        self.assertEqual(processed[0]["retention_rule"], "月末留存")
        # 进入留存处理后值班人仍按原投递号核对完成回执。
        record = retention_records("BATCH-0035")
        self.assertEqual(record["retention_state"], "留存处理")
        self.assertEqual(record["receipt"], processed[0]["receipt_id"])
        self.assertEqual(lookup("BATCH-0035")["side"], "retention")

    def test_interruption_after_retention_commit_resumes_with_single_receipt(self):
        completed_id, late_id, late_lease, _ = self.build_batch()
        manifest = create_migration(
            MigrationRequest(references=["BATCH-0035", "BATCH-0036"])
        )
        with patch.dict(
            os.environ, {"DISPATCH_FAULT": "after_retention_commit:BATCH-0035"}
        ):
            with self.assertRaises(MigrationInterrupted):
                run_migration(manifest["migration_id"])

        # 中断在留存库提交之后、主库水印之前：该编号只算留存侧一份有效结果。
        self.assertEqual([r["reference"] for r in retention_records()], ["BATCH-0035"])
        self.assertEqual(lookup("BATCH-0035")["side"], "retention")
        receipt_before = retention_records("BATCH-0035")["receipt_id"]

        resumed = run_migration(manifest["migration_id"])
        archived_35 = [
            item for item in resumed["migrated"] if item["reference"] == "BATCH-0035"
        ][0]
        self.assertTrue(archived_35["duplicate"])
        self.assertEqual(archived_35["receipt_id"], receipt_before)
        self.assertEqual(retention_records("BATCH-0035")["receipt_id"], receipt_before)
        self.assertEqual(
            [r["reference"] for r in retention_records()], ["BATCH-0035"]
        )
        # 续迁补写水印并继续处理第 36 条：后者仍未回执，留在原队列。
        self.assertEqual(
            [item["reference"] for item in resumed["migrated"]],
            ["BATCH-0035", "BATCH-0036"],
        )
        self.assertTrue(resumed["migrated"][1]["skipped"])
        self.assertIn("BATCH-0036", resumed["pending"])
        acknowledge(late_id, Receipt(token=late_lease["token"]))
        final = run_migration(manifest["migration_id"])
        self.assertEqual(final["archived"], ["BATCH-0035", "BATCH-0036"])
        self.assertEqual(lookup("BATCH-0035")["side"], "retention")

    def test_interruption_before_commit_leaves_no_result(self):
        self.complete("BATCH-0035", "已完成批次回执")
        manifest = create_migration(MigrationRequest(references=["BATCH-0035"]))
        with patch.dict(
            os.environ, {"DISPATCH_FAULT": "before_retention_commit:BATCH-0035"}
        ):
            with self.assertRaises(MigrationInterrupted):
                run_migration(manifest["migration_id"])
        self.assertEqual(retention_records(), [])
        self.assertEqual(lookup("BATCH-0035")["side"], "queue")
        result = run_migration(manifest["migration_id"])
        self.assertEqual(result["archived"], ["BATCH-0035"])
        self.assertFalse(result["migrated"][0]["duplicate"])

    def test_rollback_restores_queue_side_and_single_completion(self):
        self.complete("BATCH-0035", "已完成批次回执")
        self.complete("BATCH-0038", "同批次另一条")
        manifest = create_migration(
            MigrationRequest(references=["BATCH-0035", "BATCH-0038"])
        )
        run_migration(manifest["migration_id"])
        rolled = rollback_migration(manifest["migration_id"], RollbackRequest())
        self.assertEqual(rolled["archived"], [])
        self.assertEqual(retention_records(), [])
        self.assertEqual(lookup("BATCH-0035")["side"], "queue")
        self.assertEqual(lookup("BATCH-0038")["side"], "queue")
        self.assertEqual(
            sorted(row["reference"] for row in jobs()), ["BATCH-0035", "BATCH-0038"]
        )

        # 回滚后重跑：每号仍只有一份有效回执，不重复确认。
        rerun = run_migration(manifest["migration_id"])
        self.assertEqual(sorted(rerun["archived"]), ["BATCH-0035", "BATCH-0038"])
        receipts = [r["receipt_id"] for r in retention_records()]
        self.assertEqual(len(receipts), 2)
        self.assertEqual(len(receipts), len(set(receipts)))
        with self.assertRaises(MigrationInterrupted):
            rollback_migration(
                manifest["migration_id"], RollbackRequest(interrupt=True)
            )
        # 中断发生在留存侧已标记回滚、主库水印尚未清除时：查询以留存侧为准。
        self.assertEqual(retention_records(), [])
        self.assertEqual(lookup("BATCH-0035")["side"], "queue")
        # 重跑回滚补齐主库水印，重跑迁移后仍只有一份办结。
        rollback_migration(manifest["migration_id"], RollbackRequest())
        final = run_migration(manifest["migration_id"])
        self.assertEqual(sorted(final["archived"]), ["BATCH-0035", "BATCH-0038"])
        self.assertEqual(len({r["receipt_id"] for r in retention_records()}), 2)

    def test_queue_and_retention_are_separate_databases(self):
        completed_id = self.complete("BATCH-0035", "已完成批次回执")
        manifest = create_migration(MigrationRequest(references=["BATCH-0035"]))
        run_migration(manifest["migration_id"])
        queue = sqlite3.connect(self.dir / "deliveries.db")
        retention = sqlite3.connect(self.dir / "retention.db")
        try:
            self.assertEqual(
                queue.execute(
                    "SELECT done FROM deliveries WHERE id=?", (completed_id,)
                ).fetchone(),
                (1,),
            )
            self.assertEqual(
                queue.execute("SELECT reference FROM archived_deliveries").fetchone(),
                ("BATCH-0035",),
            )
            self.assertEqual(
                retention.execute("SELECT receipt_id FROM archive_receipts").fetchone(),
                (retention_records("BATCH-0035")["receipt_id"],),
            )
            self.assertIsNone(
                queue.execute("SELECT 1 FROM sqlite_master WHERE name='archive_receipts'").fetchone()
            )
        finally:
            queue.close()
            retention.close()


class DispatchBaselineTests(unittest.TestCase):
    def setUp(self):
        temp = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(
            patch.dict(
                os.environ,
                {"DISPATCH_DB": str(Path(temp) / "deliveries.db"), "DISPATCH_FAULT": ""},
            )
        )

    def test_acknowledgement_and_replay(self):
        delivery = Delivery(reference="example", message="检查回执")
        original = enqueue(delivery)
        lease = claim(Lease(worker="one"))
        self.assertEqual(lease["id"], original["id"])
        with self.assertRaises(HTTPException) as error:
            acknowledge(original["id"], Receipt(token="stale"))
        self.assertEqual(error.exception.status_code, 409)
        acknowledge(original["id"], Receipt(token=lease["token"]))
        self.assertEqual(enqueue(delivery)["state"], "已完成")
        self.assertEqual(len(jobs()), 1)
