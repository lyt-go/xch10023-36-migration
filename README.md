# 流转 · 投递中心

接收投递请求，分配可过期的执行租约并核对完成回执。

运行 `make setup` 安装依赖，`make run` 启动服务。OpenAPI 规范位于 `/openapi.json`，交互式接口文档位于 `/docs`。运行 `make test` 检查服务契约。

```sh
curl http://127.0.0.1:8000/api/health
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' -d '{"reference":"RADIO-017","message":"发送排期"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' -d '{"worker":"node-01"}'
curl http://127.0.0.1:8000/api/dispatch/jobs
```

用领取响应中的 `id` 与 `token` 向 `POST /api/dispatch/jobs/{id}/ack` 发送完成回执。租约有效期为 60 秒。重复投递相同编号及内容会返回原记录，编号冲突或租约失效返回 HTTP 409。数据保存在 `backend/runtime/`。`POST /api/intake/{模块}` 按各模块的字段契约登记资料。

## 归档迁移

已完成的投递按「投递归档迁移单」迁入独立的留存库 `runtime/retention.sqlite3`；
原队列 `runtime/dispatch.sqlite3` 只保留归档水印，不删除记录。

```sh
# 开迁移单（默认收取全部已完成记录），再执行；run 可反复调用以续迁
curl -X POST http://127.0.0.1:8000/api/dispatch/migrations -H 'Content-Type: application/json' -d '{}'
curl -X POST http://127.0.0.1:8000/api/dispatch/migrations/{migration_id}/run -H 'Content-Type: application/json' -d '{}'

# 按原投递号确认这条记录当前在哪一侧继续办理
curl http://127.0.0.1:8000/api/dispatch/lookup/RADIO-017

# 留存规则按迁移单放行已归档记录，值班人仍用原投递号核对完成回执
curl -X POST http://127.0.0.1:8000/api/dispatch/migrations/{migration_id}/retention \
  -H 'Content-Type: application/json' -d '{"references":["RADIO-017"],"rule":"月末留存"}'
curl http://127.0.0.1:8000/api/dispatch/retention?reference=RADIO-017

# 回滚到原队列；重跑迁移不会重复确认
curl -X POST http://127.0.0.1:8000/api/dispatch/migrations/{migration_id}/rollback -H 'Content-Type: application/json' -d '{}'
```

规则要点：

- 一个业务编号在全空间只有一份有效结果。归档后同号同文重送返回原归档回执，
  同号异文仍返回 409；已归档编号在原队列上的迟到确认返回 409 并指向留存侧。
- 迁移单可先收录待回执条目；回执到齐前它继续留在原队列，续迁时自动带上。
- 留存库的「归档记录 + 归档回执」在同一事务提交，之后才写主库水印。进程在两者之间
  中断时，编号只属于留存侧；续迁复用同一回执号，只补主库水印。
- 未完成的投递在切换后仍由原队列领取。
- 故障演练：`DISPATCH_FAULT=before_retention_commit:<编号>` 或
  `after_retention_commit:<编号>` 注入迁移中断，回滚时的 `"interrupt": true` 注入回滚中断。
