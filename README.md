# 矿产资源开采审批调度服务

接收矿区登记、开采方案与安全核查请求，分配可过期的审批租约并核对回执。

运行 `make setup` 安装依赖，`make run` 启动服务。OpenAPI 规范位于 `/openapi.json`，交互式接口文档位于 `/docs`。运行 `make test` 检查服务契约。

```sh
curl http://127.0.0.1:8000/api/health
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' -d '{"reference":"RADIO-017","message":"发送排期"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' -d '{"worker":"node-01"}'
curl http://127.0.0.1:8000/api/dispatch/jobs
```

用领取响应中的 `id` 与 `token` 向 `POST /api/dispatch/jobs/{id}/ack` 发送完成回执。租约有效期为 60 秒。重复投递相同编号及内容会返回原记录，编号冲突或租约失效返回 HTTP 409。数据保存在 `backend/runtime/`。`POST /api/intake/{模块}` 按各模块的字段契约登记资料。

## 租约时点协议迁移（新旧协议兼容）

租约时点从「无时区的领取/到期文本」（如 `2026-11-01 09:05`、`2026-11-15`）迁移到「带明确偏移、可精确定位时刻的协议」（如 `2026-11-15T18:00:00+08:00`、`...Z`）。旧文本与既有回执不被改写，旧接收端仍通过 `/api/lease`、`/api/dispatch/jobs` 读取原始值。核心规则与入口：

- 时间核验纯函数在 `backend/app/lease_time.py`：`evaluate_expiry(value, now=None)` 返回 `expired/active/unknown`；`same_instant(a,b)` 保证不同偏移的同一时刻得到相同结论。**缺少可靠时区依据的 naive 文本、仅日期、空白/占位值一律 `unknown`，不会被误判到期，也不能释放记录。**
- 持久化交接状态机在 `backend/app/lease_protocol.py`（独立 SQLite，路径由 `LEASE_PROTOCOL_DB` 控制；派发安排仍写入 `DISPATCH_DB` 的 `deliveries` 表）。主要接口（同时提供 `/api/lease-protocol/...` 与 `/api/dispatch/lease-times/...` 别名）：
  - `POST /api/lease-times/adopt`：按编号（或 `lease_id`）快照存量租约/派发/回执的原始文本与旧协议确认结果；`GET /api/lease-times/legacy/{task_no}` 按编号查回原始领取/到期文本。
  - `POST /api/lease-times/handoffs`：调度员领取时区未知的交接待办，签发「租约时点兼容凭据」；`GET /api/lease-times/handoffs/{task_no}` 重开待办，返回补报效力（`valid/needs_verification`）与到期决定。
  - `POST /api/lease-times/handoffs/{task_no}/supplements`：异步补报明确偏移到期时间（支持 `supplement_id`/`idempotency_key` 幂等重放；`verified=true` 表示送来时已核对）；`POST /api/lease-times/supplements/{id}/verify` 办理时核验。
  - `POST /api/lease-times/handoffs/{task_no}/confirm` 与 `.../release`：分进程的交接确认与按成立决定释放；补报未有效或时区依据不足返回 409；`POST /api/lease-times/releases/due` 批量安全释放。
  - `POST /api/lease-times/handoffs/{task_no}/dispatch-registrations`：凭兼容凭据续办派发登记；`POST /api/lease-times/handoffs/{task_no}/next-dispatch`（或 `POST /api/lease-times/next-dispatch`）仅在到期决定确实成立且已到期时，向另一接收端发放下一次派发，返回与旧接口同构的 `arrangement` 与 `lease.{id,token,expires}`，可直接用既有 `/api/dispatch/jobs/{id}/ack` 回执。
  - `GET /api/lease-times/receipts/{reference}`、`GET /api/lease-times/legacy-receipts/{task_no}` 查回旧回执；`GET/POST /api/lease-times/protocol/mode` 查看/切换新旧协议模式（切回旧版后旧接口与回执链路照常可读）。
- 契约测试见 `backend/tests/test_lease_protocol.py`（`make test` 一并运行）。
