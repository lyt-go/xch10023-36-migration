"""Durable handoff queue with an archived (retention) side.

每个领取与确认都是单个事务。已完成的投递按「投递归档迁移单」（manifest）迁入
独立的留存库：

* 留存库同时写入归档记录与归档回执，二者在同一个事务里提交；
* 提交成功后，才在主库写归档水印（``archived_deliveries``）；
* 两边不在同一个数据库，因此主库记录不会被删除——回滚只需撤销水印和回执；
* 查询以留存库为准：只要留存库有一条未回滚的归档记录，该编号就归留存侧，
  即使进程在写水印前中断，队列侧也不会把它再当成一条独立的有效结果。

进程中断后的续迁会按编号发现已有回执，复用同一份回执并补齐水印，不会重复确认。
"""

from contextlib import contextmanager
import json
import os
from pathlib import Path
import sqlite3
import time
from uuid import uuid4

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

router = APIRouter(prefix="/api/dispatch", tags=["投递"])


class Delivery(BaseModel):
    reference: str = Field(min_length=1, max_length=100, pattern=r"\S")
    message: str = Field(min_length=1, max_length=2000, pattern=r"\S")


class Lease(BaseModel):
    worker: str = Field(min_length=1, max_length=100, pattern=r"\S")


class Receipt(BaseModel):
    token: str = Field(min_length=1, max_length=100)


class MigrationRequest(BaseModel):
    references: list[str] | None = None
    dry_run: bool = False


class RollbackRequest(BaseModel):
    references: list[str] | None = None
    interrupt: bool = False


class RetentionProcessing(BaseModel):
    references: list[str]
    rule: str = Field(default="默认留存规则", min_length=1, max_length=100)


class MigrationInterrupted(RuntimeError):
    """故障注入：模拟迁移过程中的进程中断。"""


QUEUE_SCHEMA = (
    "CREATE TABLE IF NOT EXISTS deliveries ("
    "id INTEGER PRIMARY KEY, reference TEXT UNIQUE NOT NULL, message TEXT NOT NULL, "
    "worker TEXT, token TEXT, expires REAL, done INTEGER NOT NULL DEFAULT 0)",
    # 主库只保存归档水印：留存库提交后才写这里，用于列表与快速核对。
    "CREATE TABLE IF NOT EXISTS archived_deliveries ("
    "reference TEXT PRIMARY KEY, receipt_id TEXT NOT NULL, archived_at REAL NOT NULL)",
)

RETENTION_SCHEMA = (
    # 留存区的归档记录本体；rolled_back=1 的记录只用于审计，不再作为有效结果。
    "CREATE TABLE IF NOT EXISTS archived_deliveries ("
    "reference TEXT PRIMARY KEY, message TEXT NOT NULL, worker TEXT, "
    "completed_at REAL NOT NULL, migration TEXT NOT NULL, receipt_id TEXT NOT NULL, "
    "rolled_back INTEGER NOT NULL DEFAULT 0, retention_state TEXT NOT NULL DEFAULT '已归档', "
    "retention_rule TEXT)",
    # 归档回执：一个原投递编号最多一份，重送与续迁都复用它。
    "CREATE TABLE IF NOT EXISTS archive_receipts ("
    "receipt_id TEXT PRIMARY KEY, reference TEXT UNIQUE NOT NULL, migration TEXT NOT NULL, "
    "message TEXT NOT NULL, confirmed_at REAL NOT NULL, rolled_back INTEGER NOT NULL DEFAULT 0)",
    # 投递归档迁移单。
    "CREATE TABLE IF NOT EXISTS migrations ("
    "migration_id TEXT PRIMARY KEY, created_at REAL NOT NULL, status TEXT NOT NULL, "
    "manifest_refs TEXT NOT NULL, last_reference TEXT, last_stage TEXT, updated_at REAL NOT NULL)",
)


def _split_paths() -> tuple[Path, Path]:
    queue = Path(os.environ.get("DISPATCH_DB", "runtime/dispatch.sqlite3"))
    retention = Path(
        os.environ.get("DISPATCH_RETENTION_DB", str(queue.with_name("retention.sqlite3")))
    )
    queue.parent.mkdir(parents=True, exist_ok=True)
    retention.parent.mkdir(parents=True, exist_ok=True)
    return queue, retention


@contextmanager
def _transaction(conn):
    conn.execute("BEGIN IMMEDIATE")
    try:
        yield conn
    except BaseException:
        conn.execute("ROLLBACK")
        raise
    else:
        conn.execute("COMMIT")


@contextmanager
def _connection(path: Path, schema: tuple[str, ...]):
    conn = sqlite3.connect(path, timeout=10, isolation_level=None)
    conn.row_factory = sqlite3.Row
    try:
        for statement in schema:
            conn.execute(statement)
        yield conn
    finally:
        conn.close()


@contextmanager
def database():
    """主库事务；``with`` 正常结束提交，异常回滚。"""
    queue_path, _ = _split_paths()
    with _connection(queue_path, QUEUE_SCHEMA) as conn, _transaction(conn):
        yield conn


@contextmanager
def retention_database():
    """留存库事务；归档记录与归档回执在这里同时提交或同时回滚。"""
    _, retention_path = _split_paths()
    with _connection(retention_path, RETENTION_SCHEMA) as conn, _transaction(conn):
        yield conn


def public(row):
    state = (
        "已完成"
        if row["done"]
        else "执行中"
        if (row["expires"] or 0) > time.time()
        else "待领取"
    )
    return dict(
        id=row["id"],
        reference=row["reference"],
        message=row["message"],
        state=state,
        worker=row["worker"],
        side="queue",
    )


def _fault_stage(reference: str) -> str | None:
    """故障注入：DISPATCH_FAULT=阶段:投递编号，用于演练进程中断与续迁。"""
    stage, _, target = os.environ.get("DISPATCH_FAULT", "").partition(":")
    return stage if target and target == reference else None


def _manifest_references(row) -> list[str]:
    return json.loads(row["manifest_refs"]) if row["manifest_refs"] else []


def _require_manifest(conn, migration_id: str):
    row = conn.execute(
        "SELECT * FROM migrations WHERE migration_id=?", (migration_id,)
    ).fetchone()
    if row is None:
        raise HTTPException(404, "投递归档迁移单不存在")
    return row


def _active_archive(retention, reference: str):
    return retention.execute(
        "SELECT * FROM archived_deliveries WHERE reference=? AND rolled_back=0",
        (reference,),
    ).fetchone()


def _active_receipt(retention, reference: str):
    return retention.execute(
        "SELECT * FROM archive_receipts WHERE reference=? AND rolled_back=0",
        (reference,),
    ).fetchone()


def _active_references(retention) -> set[str]:
    return {
        row["reference"]
        for row in retention.execute(
            "SELECT reference FROM archived_deliveries WHERE rolled_back=0"
        )
    }


def _archive_view(row) -> dict:
    return dict(
        reference=row["reference"],
        message=row["message"],
        worker=row["worker"],
        completed_at=row["completed_at"],
        migration=row["migration"],
        receipt_id=row["receipt_id"],
        retention_state=row["retention_state"],
        retention_rule=row["retention_rule"],
        side="retention",
    )


def _manifest_view(row, retention) -> dict:
    archived = [
        r["reference"]
        for r in retention.execute(
            "SELECT reference FROM archived_deliveries WHERE migration=? AND rolled_back=0 "
            "ORDER BY completed_at",
            (row["migration_id"],),
        )
    ]
    references = _manifest_references(row)
    return dict(
        migration_id=row["migration_id"],
        status=row["status"],
        references=references,
        archived=archived,
        pending=[r for r in references if r not in archived],
        last_reference=row["last_reference"],
        last_stage=row["last_stage"],
    )


@router.post("/jobs")
def enqueue(item: Delivery):
    # 编号在全空间唯一：留存侧已办结的同号重送返回原归档结果，正文不同照旧拒绝。
    with _connection(_split_paths()[1], RETENTION_SCHEMA) as retention:
        archived = _active_archive(retention, item.reference)
        if archived is not None:
            if archived["message"] != item.message:
                raise HTTPException(409, "该业务编号已归档，且原正文不同")
            return dict(
                reference=archived["reference"],
                message=archived["message"],
                state="已完成",
                worker=archived["worker"],
                id=None,
                side="retention",
                receipt_id=archived["receipt_id"],
            )
    with database() as conn:
        conn.execute(
            "INSERT INTO deliveries(reference,message) VALUES (?,?) "
            "ON CONFLICT(reference) DO NOTHING",
            (item.reference, item.message),
        )
        row = conn.execute(
            "SELECT * FROM deliveries WHERE reference=?", (item.reference,)
        ).fetchone()
        if row["message"] != item.message:
            raise HTTPException(409, "该业务编号已用于另一条消息")
        return public(row)


@router.get("/jobs")
def jobs(include_archived: bool = False):
    """默认只列队列侧；归档中的编号可由留存区或 include_archived 查看。"""
    with _connection(_split_paths()[1], RETENTION_SCHEMA) as retention:
        archived = _active_references(retention)
    with database() as conn:
        rows = [
            dict(public(row), side="retention" if row["reference"] in archived else "queue")
            for row in conn.execute("SELECT * FROM deliveries ORDER BY id DESC LIMIT 100")
        ]
    return rows if include_archived else [row for row in rows if row["side"] == "queue"]


@router.get("/lookup/{reference}")
def lookup(reference: str):
    """按原投递编号定位：这条记录当前由哪一侧继续办理。"""
    with _connection(_split_paths()[1], RETENTION_SCHEMA) as retention:
        archived = _active_archive(retention, reference)
        if archived is not None:
            return dict(
                **_archive_view(archived),
                state="已完成",
                receipt=_active_receipt(retention, reference)["receipt_id"],
            )
    with database() as conn:
        row = conn.execute(
            "SELECT * FROM deliveries WHERE reference=?", (reference,)
        ).fetchone()
        if row is None:
            raise HTTPException(404, "投递编号不存在")
        return dict(public(row), receipt=None)


@router.post("/claim")
def claim(item: Lease):
    """旧库中的未完成投递在切换后照常领取；已归档的不再进入队列。"""
    with database() as conn:
        now = time.time()
        row = conn.execute(
            "SELECT id FROM deliveries WHERE done=0 AND COALESCE(expires,0)<=? "
            "ORDER BY id LIMIT 1",
            (now,),
        ).fetchone()
        if row is None:
            raise HTTPException(409, "暂时没有可领取的投递")
        token = uuid4().hex
        conn.execute(
            "UPDATE deliveries SET worker=?,token=?,expires=? WHERE id=?",
            (item.worker, token, now + 60, row["id"]),
        )
        return dict(id=row["id"], token=token, expires=now + 60)


@router.post("/jobs/{job_id}/ack")
def acknowledge(job_id: int, receipt: Receipt):
    with database() as conn:
        row = conn.execute("SELECT * FROM deliveries WHERE id=?", (job_id,)).fetchone()
        if row is None:
            raise HTTPException(404, "投递不存在")
        with _connection(_split_paths()[1], RETENTION_SCHEMA) as retention:
            archived = _active_archive(retention, row["reference"])
            if archived is not None:
                # 归档侧已经办结；这里不再产生第二份完成结论。
                raise HTTPException(
                    409,
                    {
                        "message": "该投递已归档，完成回执以留存区为准",
                        "side": "retention",
                        "reference": row["reference"],
                        "receipt_id": archived["receipt_id"],
                    },
                )
        if row["done"]:
            if row["token"] != receipt.token:
                raise HTTPException(409, "该投递已完成，回执与首次办结不一致")
            return dict(id=job_id, state="已完成", duplicate=True)
        if row["token"] != receipt.token or row["expires"] <= time.time():
            raise HTTPException(409, "租约已失效，重新领取后确认")
        conn.execute("UPDATE deliveries SET done=1 WHERE id=?", (job_id,))
        return dict(id=job_id, state="已完成")


@router.get("/retention")
def retention_records(reference: str | None = None):
    """留存区查询；值班人仍可用原投递号核对完成回执。"""
    with _connection(_split_paths()[1], RETENTION_SCHEMA) as retention:
        if reference:
            row = _active_archive(retention, reference)
            if row is None:
                raise HTTPException(404, "留存区没有该投递编号")
            return dict(**_archive_view(row), receipt=_active_receipt(retention, reference)["receipt_id"])
        return [
            dict(**_archive_view(row), receipt=row["receipt_id"])
            for row in retention.execute(
                "SELECT * FROM archived_deliveries WHERE rolled_back=0 ORDER BY completed_at"
            )
        ]


@router.get("/migrations")
def list_migrations():
    with _connection(_split_paths()[1], RETENTION_SCHEMA) as retention:
        return [
            _manifest_view(row, retention)
            for row in retention.execute(
                "SELECT * FROM migrations ORDER BY created_at DESC"
            )
        ]


@router.post("/migrations")
def create_migration(request: MigrationRequest):
    """开投递归档迁移单；默认收取主库所有已完成、尚未被迁移单覆盖的投递。"""
    with _connection(_split_paths()[1], RETENTION_SCHEMA) as retention:
        already = _active_references(retention)
    with database() as conn:
        completed = [
            row["reference"]
            for row in conn.execute("SELECT reference FROM deliveries WHERE done=1 ORDER BY id")
        ]
        if request.references is None:
            references = [r for r in completed if r not in already]
        else:
            references = list(dict.fromkeys(request.references))
            for reference in references:
                row = conn.execute(
                    "SELECT done FROM deliveries WHERE reference=?", (reference,)
                ).fetchone()
                if row is None:
                    raise HTTPException(422, f"{reference} 不在原队列，无法迁移")
                # 未完成回执的条目可以列进迁移单，执行时仍留在原队列继续办。
    with _connection(_split_paths()[1], RETENTION_SCHEMA) as retention, _transaction(retention):
        for reference in references:
            if reference in already:
                raise HTTPException(422, f"{reference} 已由其他迁移单归档")
        migration_id = "ARK-" + uuid4().hex[:12].upper()
        now = time.time()
        retention.execute(
            "INSERT INTO migrations(migration_id,created_at,status,manifest_refs,updated_at) "
            "VALUES (?,?,?,?,?)",
            (migration_id, now, "待迁移", json.dumps(references, ensure_ascii=False), now),
        )
        return dict(
            migration_id=migration_id,
            status="待迁移",
            references=references,
            archived=[],
            pending=references,
        )


def _migrate_one(queue, retention, manifest_id: str, reference: str) -> dict:
    """迁移一条记录：先留存库「记录 + 回执」提交，再写主库水印。

    中断点由 ``DISPATCH_FAULT`` 控制：
    * ``before_retention_commit``：留存库事务回滚，两边都没有结果；
    * ``after_retention_commit``：留存库已提交、主库水印未写，续迁复用同一回执。
    """
    fault = _fault_stage(reference)
    existing = _active_archive(retention, reference)
    if existing is not None:
        # 续迁：同一编号已经有有效归档回执，只补主库水印。
        receipt_id = existing["receipt_id"]
        duplicate = True
    else:
        row = queue.execute(
            "SELECT * FROM deliveries WHERE reference=?", (reference,)
        ).fetchone()
        if row is None or not row["done"]:
            # 迁移单可先收录待回执条目；回执到齐前它继续留在原队列办理。
            return dict(
                reference=reference,
                skipped=True,
                reason="尚未完成回执，仍在原队列",
                side="queue",
            )
        prior = retention.execute(
            "SELECT receipt_id FROM archive_receipts WHERE reference=?", (reference,)
        ).fetchone()
        # 回滚后再次迁移沿用原回执号，保证一个编号只有一份办结凭据。
        receipt_id = prior["receipt_id"] if prior else "RC-" + uuid4().hex[:16].upper()
        duplicate = False
        now = time.time()
        retention.execute("BEGIN IMMEDIATE")
        try:
            retention.execute(
                "INSERT INTO archived_deliveries"
                "(reference,message,worker,completed_at,migration,receipt_id,rolled_back,"
                "retention_state,retention_rule) VALUES (?,?,?,?,?,?,0,'已归档',NULL) "
                "ON CONFLICT(reference) DO UPDATE SET message=excluded.message, "
                "worker=excluded.worker, completed_at=excluded.completed_at, "
                "migration=excluded.migration, receipt_id=excluded.receipt_id, "
                "rolled_back=0, retention_state='已归档', retention_rule=NULL",
                (reference, row["message"], row["worker"], now, manifest_id, receipt_id),
            )
            retention.execute(
                "INSERT INTO archive_receipts"
                "(receipt_id,reference,migration,message,confirmed_at,rolled_back) "
                "VALUES (?,?,?,?,?,0) "
                "ON CONFLICT(reference) DO UPDATE SET receipt_id=excluded.receipt_id, "
                "migration=excluded.migration, message=excluded.message, "
                "confirmed_at=excluded.confirmed_at, rolled_back=0",
                (receipt_id, reference, manifest_id, row["message"], now),
            )
            if fault == "before_retention_commit":
                raise MigrationInterrupted(
                    f"simulated interruption before retention commit at {reference}"
                )
        except BaseException:
            retention.execute("ROLLBACK")
            raise
        retention.execute("COMMIT")

    if fault == "after_retention_commit" and not duplicate:
        # 留存库已提交、主库水印未写：此时该编号只属于留存侧。
        raise MigrationInterrupted(
            f"simulated interruption before archive watermark at {reference}"
        )

    queue.execute(
        "INSERT INTO archived_deliveries(reference,receipt_id,archived_at) VALUES (?,?,?) "
        "ON CONFLICT(reference) DO UPDATE SET receipt_id=excluded.receipt_id, "
        "archived_at=excluded.archived_at",
        (reference, receipt_id, time.time()),
    )
    retention.execute(
        "UPDATE migrations SET last_reference=?, last_stage=?, updated_at=? "
        "WHERE migration_id=?",
        (reference, "已归档", time.time(), manifest_id),
    )
    return dict(reference=reference, receipt_id=receipt_id, duplicate=duplicate, skipped=False)


@router.post("/migrations/{migration_id}/run")
def run_migration(migration_id: str, request: MigrationRequest | None = None):
    """执行或续迁迁移单；每条记录独立提交，可反复调用。"""
    selected = set(request.references) if request and request.references else None
    with _connection(_split_paths()[1], RETENTION_SCHEMA) as retention:
        manifest = _require_manifest(retention, migration_id)
        references = _manifest_references(manifest)
        archived = {
            row["reference"]
            for row in retention.execute(
                "SELECT reference FROM archived_deliveries WHERE migration=? AND rolled_back=0",
                (migration_id,),
            )
        }
        if request and request.dry_run:
            return dict(
                migration_id=migration_id,
                dry_run=True,
                pending=[r for r in references if r not in archived],
            )
        retention.execute(
            "UPDATE migrations SET status='迁移中', updated_at=? WHERE migration_id=?",
            (time.time(), migration_id),
        )

    results = []
    queue_path, _ = _split_paths()
    with _connection(queue_path, QUEUE_SCHEMA) as queue:
        watermarked = {
            row["reference"]
            for row in queue.execute("SELECT reference FROM archived_deliveries")
        }
        # 留存库已有回执但主库缺水印的编号也要再走一遍（只补水印）。
        targets = [
            reference
            for reference in references
            if (selected is None or reference in selected)
            and (reference not in archived or reference not in watermarked)
        ]
        for reference in targets:
            # _migrate_one 自行提交留存库事务，确保「记录 + 回执」同时落盘。
            with _connection(_split_paths()[1], RETENTION_SCHEMA) as retention:
                results.append(_migrate_one(queue, retention, migration_id, reference))
            with _connection(_split_paths()[1], RETENTION_SCHEMA) as retention, _transaction(
                retention
            ):
                retention.execute(
                    "UPDATE migrations SET last_stage=?, updated_at=? WHERE migration_id=?",
                    ("已归档", time.time(), migration_id),
                )

    with _connection(_split_paths()[1], RETENTION_SCHEMA) as retention, _transaction(retention):
        manifest = _require_manifest(retention, migration_id)
        references = _manifest_references(manifest)
        archived = {
            row["reference"]
            for row in retention.execute(
                "SELECT reference FROM archived_deliveries WHERE migration=? AND rolled_back=0",
                (migration_id,),
            )
        }
        remaining = [reference for reference in references if reference not in archived]
        status = "已归档" if not remaining else "迁移中"
        retention.execute(
            "UPDATE migrations SET status=?, last_stage=?, updated_at=? WHERE migration_id=?",
            (status, "完成" if not remaining else "部分完成", time.time(), migration_id),
        )
        view = _manifest_view(
            _require_manifest(retention, migration_id), retention
        )
    return dict(**view, migrated=results)


@router.post("/migrations/{migration_id}/retention")
def process_retention(migration_id: str, request: RetentionProcessing):
    """留存规则按迁移单放行：只有本迁移单归档的记录才能进入留存处理。"""
    with _connection(_split_paths()[1], RETENTION_SCHEMA) as retention, _transaction(retention):
        manifest = _require_manifest(retention, migration_id)
        covered = set(_manifest_references(manifest))
        for reference in request.references:
            if reference not in covered:
                raise HTTPException(
                    422, f"{reference} 不在迁移单 {migration_id} 内，不能进入留存处理"
                )
            row = retention.execute(
                "SELECT * FROM archived_deliveries WHERE reference=? AND migration=? "
                "AND rolled_back=0",
                (reference, migration_id),
            ).fetchone()
            if row is None:
                raise HTTPException(409, f"{reference} 尚未在该迁移单下归档")
            retention.execute(
                "UPDATE archived_deliveries SET retention_state='留存处理', retention_rule=? "
                "WHERE reference=?",
                (request.rule, reference),
            )
        return [
            dict(
                **_archive_view(
                    retention.execute(
                        "SELECT * FROM archived_deliveries WHERE reference=?", (reference,)
                    ).fetchone()
                ),
                receipt=_active_receipt(retention, reference)["receipt_id"],
            )
            for reference in request.references
        ]


@router.post("/migrations/{migration_id}/rollback")
def rollback_migration(migration_id: str, request: RollbackRequest | None = None):
    """回滚到原队列：留存记录与回执标记回滚，主库水印撤销，记录仍由原队列持有。"""
    selected = set(request.references) if request and request.references else None
    with _connection(_split_paths()[1], RETENTION_SCHEMA) as retention, _transaction(retention):
        manifest = _require_manifest(retention, migration_id)
        references = _manifest_references(manifest)
        targets = [r for r in references if selected is None or r in selected]
        for reference in targets:
            retention.execute(
                "UPDATE archived_deliveries SET rolled_back=1 WHERE reference=? AND migration=?",
                (reference, migration_id),
            )
            retention.execute(
                "UPDATE archive_receipts SET rolled_back=1 WHERE reference=? AND migration=?",
                (reference, migration_id),
            )
    with database() as queue:
        for reference in targets:
            queue.execute(
                "DELETE FROM archived_deliveries WHERE reference=?", (reference,)
            )
            if request is not None and getattr(request, "interrupt", False):
                # 仅供故障演练：模拟主库水印清除前进程中断。
                raise MigrationInterrupted("simulated interruption during rollback")
    with _connection(_split_paths()[1], RETENTION_SCHEMA) as retention, _transaction(retention):
        manifest = _require_manifest(retention, migration_id)
        references = _manifest_references(manifest)
        remaining = [
            reference
            for reference in references
            if retention.execute(
                "SELECT 1 FROM archived_deliveries WHERE reference=? AND migration=? "
                "AND rolled_back=0",
                (reference, migration_id),
            ).fetchone()
        ]
        retention.execute(
            "UPDATE migrations SET status=?, last_stage=?, updated_at=? WHERE migration_id=?",
            ("待迁移" if remaining else "已回滚", "回滚", time.time(), migration_id),
        )
        return _manifest_view(
            _require_manifest(retention, migration_id), retention
        )
