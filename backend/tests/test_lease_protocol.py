"""租约时点协议迁移契约测试。

与 tests/test_api.py 同一风格：隔离的临时 SQLite + 直接调用服务函数
（HTTP 层另由端到端脚本验证）。覆盖需求故事中的每条不变量：

* 旧时间文本按编号查回且永不被改写、旧接口继续可读；
* 明确偏移的同一时刻得到相同到期核验；
* 无时区依据的存量租约（naive/仅日期/空白）不会被误判到期或被空白释放；
* 异步补报幂等、崩溃后可重放恢复，重开待办能查清效力；
* 更新与交接确认分进程时的状态机与凭据校验；
* 下一次派发只依据确实成立的到期决定，并能接旧回执链路；
* 旧回执照旧可查、切回旧版后派发安排可读。
"""
from __future__ import annotations

import os
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

from fastapi import HTTPException

from app import lease_protocol as lp
from app import lease_time as lt
from app.lease_protocol import (
    claim_handoff,
    confirm_handoff,
    get_dispatch_receipt,
    get_handoff,
    get_legacy_times,
    release_due_handoffs,
    release_handoff,
    register_dispatch,
    request_next_dispatch,
    set_protocol_mode,
    submit_continuation,
    submit_supplement,
    verify_supplement,
)
from app.lease_time import evaluate_expiry, same_instant
from app.services.lease import LeaseService

# 固定核验时钟：2026-11-15 12:00:00 UTC（北京时间 20:00）。
NOW = datetime(2026, 11, 15, 12, 0, 0, tzinfo=timezone.utc).timestamp()
# 18:00 +08:00 == 10:00 UTC，在 NOW 之前（已到期）。
PAST_CN = "2026-11-15T18:00:00+08:00"
PAST_UTC = "2026-11-15T10:00:00+00:00"
# 21:00 +08:00 == 13:00 UTC，在 NOW 之后（未到期）。
FUTURE_CN = "2026-11-15T21:00:00+08:00"


class TimeProtocolCoreTests(unittest.TestCase):
    def test_two_offsets_same_instant_get_same_verdict(self):
        va = evaluate_expiry(PAST_CN, now=NOW)
        vb = evaluate_expiry(PAST_UTC, now=NOW)
        self.assertEqual(va["instant"], vb["instant"])
        self.assertEqual(va["expired"], vb["expired"])
        self.assertEqual(va["verdict"], vb["verdict"], "expired")
        self.assertTrue(same_instant(PAST_CN, PAST_UTC))
        # 反过来比较也一样。
        self.assertTrue(same_instant(PAST_UTC, PAST_CN))

    def test_boundary_instant_is_expired(self):
        # 恰好等于核验时刻（12:00Z == 20:00+08）按既有租约语义 <= 即到期。
        boundary_cn = "2026-11-15T20:00:00+08:00"
        boundary_utc = "2026-11-15T12:00:00Z"
        self.assertTrue(evaluate_expiry(boundary_cn, now=NOW)["expired"])
        self.assertTrue(evaluate_expiry(boundary_utc, now=NOW)["expired"])
        self.assertTrue(same_instant(boundary_cn, boundary_utc))

    def test_explicit_offset_future_is_active(self):
        verdict = evaluate_expiry(FUTURE_CN, now=NOW)
        self.assertEqual(verdict["verdict"], "active")
        self.assertFalse(verdict["expired"])
        self.assertTrue(verdict["established"])

    def test_naive_local_datetime_is_unknown_even_in_far_future(self):
        for raw in ["2026-11-01 09:05", "2026-11-15 18:00", "2026-11-15 08:30:00"]:
            with self.subTest(raw=raw):
                verdict = evaluate_expiry(raw, now=4_000_000_000)  # 远在未来
                self.assertEqual(verdict["verdict"], "unknown")
                self.assertIsNone(verdict["expired"])
                self.assertFalse(verdict["established"])
                self.assertFalse(lt.is_expired(raw, now=4_000_000_000))

    def test_date_only_is_unknown(self):
        verdict = evaluate_expiry("2026-11-15", now=4_000_000_000)
        self.assertEqual(verdict["kind"], "date")
        self.assertEqual(verdict["verdict"], "unknown")
        self.assertFalse(lt.is_expired("2026-11-15", now=4_000_000_000))

    def test_blank_and_placeholders_are_unknown(self):
        for raw in ["", "   ", None, "—", "待计算", "待领取", "待分配", "未知", "未回执"]:
            with self.subTest(raw=raw):
                verdict = evaluate_expiry(raw, now=NOW)
                self.assertEqual(verdict["verdict"], "unknown")
                self.assertFalse(verdict["is_expired"])

    def test_z_and_epoch_are_reliable(self):
        self.assertTrue(evaluate_expiry("2026-11-15T10:00:00Z", now=NOW)["expired"])
        epoch = datetime(2026, 11, 15, 10, 0, tzinfo=timezone.utc).timestamp()
        self.assertEqual(evaluate_expiry(epoch, now=NOW)["instant"], epoch)
        self.assertEqual(lt.canonical_instant(PAST_CN), "2026-11-15T10:00:00Z")

    def test_same_instant_rejects_naive_basis(self):
        self.assertFalse(same_instant("2026-11-15 18:00", PAST_CN))
        self.assertFalse(same_instant("", PAST_CN))


class HandoffFlowTests(unittest.TestCase):
    def setUp(self):
        self.temp = self.enterContext(tempfile.TemporaryDirectory())
        root = Path(self.temp)
        self.proto_db = root / "lease_protocol.sqlite3"
        self.dispatch_db = root / "dispatch.sqlite3"
        self.env = patch.dict(
            os.environ,
            {
                "LEASE_PROTOCOL_DB": str(self.proto_db),
                "LEASE_TIME_DB": str(self.proto_db),
                "DISPATCH_DB": str(self.dispatch_db),
            },
        )
        self.enterContext(self.env)

    # ---- 旧文本保留与按编号查回 ------------------------------------------- #

    def test_legacy_raw_texts_snapshot_and_lookup_by_number(self):
        view = lp.adopt_lease(
            task_no="DISP-LEG-000001",
            claimed_text="2026-11-15 08:30",
            expires_text="2026-11-15 18:00",
        )
        self.assertEqual(view["legacy"]["claimed_text"], "2026-11-15 08:30")
        self.assertEqual(view["legacy"]["expires_text"], "2026-11-15 18:00")

        found = get_legacy_times("DISP-LEG-000001")
        self.assertEqual(found["claimed_text"], "2026-11-15 08:30")
        self.assertEqual(found["expires_text"], "2026-11-15 18:00")
        self.assertTrue(found["raw_preserved"])

        # 补报之后原始文本仍然一字不改。
        submit_supplement(task_no="DISP-LEG-000001", expires_at=PAST_CN)
        again = get_legacy_times("DISP-LEG-000001")
        self.assertEqual(again["claimed_text"], "2026-11-15 08:30")
        self.assertEqual(again["expires_text"], "2026-11-15 18:00")

    def test_lookup_missing_number_404(self):
        with self.assertRaises(HTTPException) as cm:
            get_legacy_times("DISP-NOPE-999999")
        self.assertEqual(cm.exception.status_code, 404)

    # ---- 场景 A：naive 旧记录 + 续办同时补报偏移，两进程崩溃恢复 ---------- #

    def test_scenario_a_update_and_confirmation_separate_processes(self):
        task = "DISP-SITE-A-0001"
        # 进程 1（调度员）：领取时区未知的交接待办。
        handoff = claim_handoff(
            task_no=task, worker="调度员小陈",
            claimed_text="2026-11-15 08:30", expires_text="2026-11-15 18:00",
            process_id="proc-claim", now=NOW,
        )
        token = handoff["credential"]
        self.assertTrue(token)
        self.assertEqual(handoff["resolution"]["decision"]["verdict"], "unknown")

        # 提交续办时新端同时补报明确偏移（未附带“已核对”标记 → 待办理核验）。
        supp = submit_continuation(
            task_no=task, worker="调度员小陈", expires_at=PAST_CN,
            claimed_text="2026-11-15 08:30", expires_text="2026-11-15 18:00",
            idempotency_key=f"key-{task}-1", process_id="proc-update", now=NOW,
        )
        self.assertEqual(supp["supplement"]["verify_status"], "pending_verification")
        self.assertFalse(supp["resolution"]["valid"])
        self.assertTrue(supp["resolution"]["needs_verification"])

        # 进程 1 在响应丢失/停机后重试同一补报：幂等返回同一条。
        replay = submit_supplement(
            task_no=task, expires_at=PAST_CN, idempotency_key=f"key-{task}-1",
            credential=token, process_id="proc-update-retry", now=NOW,
        )
        self.assertTrue(replay["replayed"])
        self.assertEqual(replay["supplement_id"], supp["supplement"]["supplement_id"])

        # 调度员重开原待办：能查清补报仍待核验，交接确认必须被拦住。
        reopened = get_handoff(task, now=NOW)
        self.assertTrue(reopened["resolution"]["needs_verification"])
        self.assertFalse(reopened["resolution"]["valid"])
        with self.assertRaises(HTTPException) as cm:
            confirm_handoff(task, credential=token, process_id="proc-confirm", now=NOW)
        self.assertEqual(cm.exception.status_code, 409)
        self.assertEqual(cm.exception.detail["code"], "supplement_pending_verification")

        # 办理时核验认作有效。
        verified = verify_supplement(
            supp["supplement"]["supplement_id"], accept=True, verifier="调度员小陈", now=NOW
        )
        self.assertEqual(verified["verify_status"], "accepted")

        # 错误凭据不得确认/释放。
        with self.assertRaises(HTTPException) as cm:
            confirm_handoff(task, credential="bogus-token", now=NOW)
        self.assertEqual(cm.exception.status_code, 409)
        self.assertEqual(cm.exception.detail["code"], "credential_mismatch")

        # 进程 2（交接确认）执行：有效 + 已到期 → 释放。
        done = confirm_handoff(task, credential=token, confirmer="调度员小陈",
                               process_id="proc-confirm", now=NOW)
        self.assertEqual(done["stage"], "released")
        self.assertTrue(done["released_now"])
        self.assertTrue(done["resolution"]["decision"]["established"])
        self.assertTrue(done["resolution"]["decision"]["expired"])

        # 重复确认/重开幂等，不产生回退。
        again = confirm_handoff(task, credential=token, process_id="proc-confirm-retry", now=NOW)
        self.assertTrue(again["replayed"])
        self.assertEqual(again["stage"], "released")

        events = [(e["event"], e["process_id"]) for e in get_handoff(task)["events"]]
        self.assertIn(("claimed", "proc-claim"), events)
        self.assertIn(("supplement_reported", "proc-update"), events)
        self.assertIn(("handoff_confirmed", "proc-confirm"), events)
        self.assertIn(("handoff_released", "proc-confirm"), events)

        # 历史文本未被改成猜测值。
        raw = get_legacy_times(task)
        self.assertEqual(raw["expires_text"], "2026-11-15 18:00")

    def test_claim_retry_with_credential_is_idempotent(self):
        first = claim_handoff(task_no="DISP-RETRY-1", worker="w1",
                              expires_text="2026-11-15 18:00", now=NOW)
        token = first["credential"]
        second = claim_handoff(task_no="DISP-RETRY-1", worker="w1",
                               credential=token, now=NOW)
        self.assertEqual(second["credential"], token)
        self.assertTrue(second["replayed"])
        # 错误凭据被拒。
        with self.assertRaises(HTTPException):
            claim_handoff(task_no="DISP-RETRY-1", credential="other", now=NOW)

    # ---- 场景 B：仅站点日期的旧派发 + 新端送来已核对偏移 ------------------- #

    def test_scenario_b_date_only_with_verified_offset(self):
        task = "DISP-SITE-B-0002"
        claim_handoff(task_no=task, worker="调度员小李",
                      claimed_text="2026-11-15", expires_text="2026-11-15", now=NOW)
        supp = submit_supplement(
            task_no=task, expires_at="2026-11-15T17:00:00+08:00",
            reporter="新接收端-环保大厅", verified=True, now=NOW,
        )
        self.assertEqual(supp["verify_status"], "accepted")
        view = get_handoff(task, now=NOW)
        self.assertTrue(view["resolution"]["valid"])
        self.assertEqual(view["resolution"]["decision"]["verdict"], "expired")

        token = view["credential"]
        done = confirm_handoff(task, credential=token, now=NOW)
        self.assertEqual(done["stage"], "released")
        # 新旧协议确认结果都保留。
        self.assertEqual(done["confirmations"]["legacy"]["protocol"], "legacy-text/v1")
        self.assertTrue(done["confirmations"]["instant"]["confirmed"])

    # ---- 空白/未知不得释放 ---------------------------------------------- #

    def test_blank_and_unknown_records_cannot_be_released(self):
        for task, raw_expires in [
            ("DISP-BLANK-1", ""),
            ("DISP-PLACEHOLDER-2", "待计算"),
            ("DISP-NAIVE-3", "2026-11-15 18:00"),
            ("DISP-DATE-4", "2026-11-15"),
        ]:
            claim_handoff(task_no=task, worker="调度员", expires_text=raw_expires, now=NOW)
            token = get_handoff(task)["credential"]
            with self.subTest(task=task):
                with self.assertRaises(HTTPException) as cm:
                    release_handoff(task, credential=token, now=NOW)
                self.assertEqual(cm.exception.status_code, 409)
                self.assertEqual(cm.exception.detail["code"], "no_reliable_time_basis")

        # 补报本身也拒绝非偏移值。
        with self.assertRaises(HTTPException) as cm:
            submit_supplement(task_no="DISP-BLANK-1", expires_at="2026-11-15 18:00", now=NOW)
        self.assertEqual(cm.exception.status_code, 422)

        batch = release_due_handoffs(now=NOW)
        skipped_tasks = {s["task_no"] for s in batch["skipped"]}
        self.assertIn("DISP-BLANK-1", skipped_tasks)
        self.assertIn("DISP-NAIVE-3", skipped_tasks)
        self.assertEqual(batch["released_count"], 0)

    def test_batch_release_only_accepts_valid_established_expiry(self):
        # 一条已核验且到期；一条补报仍待核验；一条未来时刻。
        t_due = "DISP-BATCH-DUE"
        t_pending = "DISP-BATCH-PENDING"
        t_future = "DISP-BATCH-FUTURE"
        claim_handoff(task_no=t_due, expires_text="2026-11-15", now=NOW)
        submit_supplement(task_no=t_due, expires_at=PAST_CN, verified=True, now=NOW)

        claim_handoff(task_no=t_pending, expires_text="2026-11-15", now=NOW)
        submit_supplement(task_no=t_pending, expires_at=PAST_CN, verified=False, now=NOW)

        claim_handoff(task_no=t_future, expires_text="2026-11-15", now=NOW)
        submit_supplement(task_no=t_future, expires_at=FUTURE_CN, verified=True, now=NOW)

        batch = release_due_handoffs(now=NOW)
        self.assertEqual({r["task_no"] for r in batch["released"]}, {t_due})
        skipped = {s["task_no"]: s["verdict"] for s in batch["skipped"]}
        self.assertIn(t_pending, skipped)
        self.assertIn(t_future, skipped)
        self.assertEqual(skipped[t_future], "active")

        # 再次批量执行幂等。
        again = release_due_handoffs(now=NOW)
        self.assertEqual(again["released_count"], 0)

    # ---- 下一次派发闸门 + 旧回执链路 ------------------------------------- #

    def test_next_dispatch_only_after_established_decision_and_ack_works(self):
        from app import dispatch_feature as df

        task = "DISP-NEXT-READY"
        claim_handoff(task_no=task, worker="调度员小陈",
                      claimed_text="2026-11-15 08:30", expires_text="2026-11-15 18:00", now=NOW)
        submit_supplement(task_no=task, expires_at=PAST_CN, verified=True, now=NOW)
        token = get_handoff(task, now=NOW)["credential"]
        confirm_handoff(task, credential=token, now=NOW)

        # 另一接收端申请下一次派发。
        nxt = request_next_dispatch(
            predecessor_task_no=task, receiver="node-02", now=NOW,
        )
        self.assertTrue(nxt["ok"])
        self.assertTrue(nxt["lease"]["token"])
        job_id = nxt["arrangement"]["id"]
        next_token = nxt["lease"]["token"]
        self.assertEqual(nxt["arrangement"]["worker"], "node-02")

        # 重复申请返回同一单（崩溃/重试恢复）。
        replay = request_next_dispatch(
            predecessor_task_no=task, receiver="node-02", now=NOW,
        )
        self.assertTrue(replay["replayed"])
        self.assertEqual(replay["arrangement"]["id"], job_id)

        # 用既有回执接口完成新派发（租约 60 秒是相对真实时钟；这里直接调 ack，
        # 并把投递租约到期刷新到未来，模拟办理完成）。
        import sqlite3
        from app.dispatch_feature import database as df_db
        with df_db() as conn:
            conn.execute("UPDATE deliveries SET expires=? WHERE id=?",
                         (datetime(2099, 1, 1).timestamp(), job_id))
        acked = df.acknowledge(job_id, df.Receipt(token=next_token))
        self.assertEqual(acked["state"], "已完成")

        receipt = get_dispatch_receipt(reference=nxt["arrangement"]["reference"])
        self.assertTrue(receipt["done"])
        self.assertEqual(receipt["state"], "已完成")

    def test_next_dispatch_blocked_without_established_decision(self):
        task = "DISP-NEXT-UNKNOWN"
        claim_handoff(task_no=task, expires_text="2026-11-15 18:00", now=NOW)
        with self.assertRaises(HTTPException) as cm:
            request_next_dispatch(predecessor_task_no=task, receiver="node-03", now=NOW)
        self.assertEqual(cm.exception.status_code, 409)
        self.assertEqual(cm.exception.detail["code"], "expiry_decision_not_established")

        # 补报待核验同样不放行。
        submit_supplement(task_no=task, expires_at=PAST_CN, now=NOW)
        with self.assertRaises(HTTPException) as cm:
            request_next_dispatch(predecessor_task_no=task, receiver="node-03", now=NOW)
        self.assertEqual(cm.exception.detail["code"], "expiry_decision_not_established")

    # ---- 凭据兼容的派发登记 + 旧版模式 ----------------------------------- #

    def test_dispatch_registration_credential_and_legacy_mode_readable(self):
        from app import dispatch_feature as df

        task = "DISP-REG-CRED"
        handoff = claim_handoff(task_no=task, worker="调度员小李",
                                expires_text="2026-11-15", now=NOW)
        token = handoff["credential"]

        with self.assertRaises(HTTPException) as cm:
            register_dispatch(task_no=task, credential="wrong", now=NOW)
        self.assertEqual(cm.exception.status_code, 409)

        result = register_dispatch(
            task_no=task, credential=token, receiver="安全审批中心", now=NOW,
        )
        self.assertTrue(result["credential_valid"])
        self.assertEqual(result["arrangement"]["reference"], task)

        # 旧派发接口能读到已生效的派发安排。
        refs = {job["reference"] for job in df.jobs()}
        self.assertIn(task, refs)

        # 切回旧版模式后，旧接口与回执链路仍然可用。
        mode = set_protocol_mode("legacy")
        self.assertEqual(mode["mode"], "legacy-text/v1")
        info = lp.protocol_info()
        self.assertEqual(info["mode"], "legacy-text/v1")
        self.assertTrue(info["rollback_supported"])

        # 旧版派发链路：登记一单，按编号领取该单（全局 claim 取最旧可领单，
        # 这里直接按 reference 定位），再用既有 ack 完成回执。
        import time as _time
        import uuid as _uuid

        df.enqueue(df.Delivery(reference="DISP-OLD-RECEIPT", message="旧版回执链路"))
        with df.database() as conn:
            row = conn.execute(
                "SELECT id FROM deliveries WHERE reference=?", ("DISP-OLD-RECEIPT",)
            ).fetchone()
            old_token = _uuid.uuid4().hex
            conn.execute(
                "UPDATE deliveries SET worker=?, token=?, expires=? WHERE id=?",
                ("old-node", old_token, _time.time() + 60, row["id"]),
            )
            old_job_id = row["id"]
        df.acknowledge(old_job_id, df.Receipt(token=old_token))
        receipt = get_dispatch_receipt(reference="DISP-OLD-RECEIPT")
        self.assertEqual(receipt["state"], "已完成")

    def test_old_completed_receipt_remains_queryable(self):
        from app import dispatch_feature as df

        delivery = df.enqueue(df.Delivery(reference="RADIO-OLD-001", message="存量回执"))
        lease = df.claim(df.Lease(worker="node-old"))
        df.acknowledge(delivery["id"], df.Receipt(token=lease["token"]))
        receipt = get_dispatch_receipt(reference="RADIO-OLD-001")
        self.assertTrue(receipt["done"])
        self.assertEqual(receipt["receipt"]["state"], "已完成")
        all_refs = {r["reference"] for r in lp.list_dispatch_receipts()}
        self.assertIn("RADIO-OLD-001", all_refs)

    # ---- 两个不同偏移的同一时刻端到端决定一致 ----------------------------- #

    def test_two_offset_reports_same_instant_same_decision(self):
        for task, raw in [("DISP-EQ-A", PAST_CN), ("DISP-EQ-B", PAST_UTC)]:
            claim_handoff(task_no=task, expires_text="2026-11-15", now=NOW)
            submit_supplement(task_no=task, expires_at=raw, verified=True, now=NOW)
            confirm_handoff(task, credential=get_handoff(task)["credential"], now=NOW)
        da = get_handoff("DISP-EQ-A", now=NOW)["resolution"]["decision"]
        db_ = get_handoff("DISP-EQ-B", now=NOW)["resolution"]["decision"]
        self.assertEqual(da["instant"], db_["instant"])
        self.assertTrue(da["expired"] and db_["expired"])

    # ---- 别名模块与 LeaseService 安全谓词 -------------------------------- #

    def test_alias_modules_reexport_same_api(self):
        import app.lease_migration as mig
        import app.lease_handoff as ho
        import app.lease_times as ltimes
        import app.time_protocol as tp

        self.assertIs(mig.submit_supplement, lp.submit_supplement)
        self.assertIs(mig.evaluate_expiry, lt.evaluate_expiry)
        self.assertIs(ho.claim_handoff, lp.claim_handoff)
        self.assertIs(ltimes.same_instant, lt.same_instant)
        self.assertIs(tp.request_next_dispatch, lp.request_next_dispatch)

    def test_lease_service_safe_expiry_predicate(self):
        service = LeaseService()
        # naive 旧文本即使日期早于模拟日也不得判到期。
        self.assertFalse(service._is_expired({"到期时间": "2026-11-01 09:05"}))
        self.assertFalse(service._is_expired({"到期时间": "2026-11-15"}))
        self.assertFalse(service._is_expired({"到期时间": "待计算"}))
        self.assertFalse(service._is_expired({"到期时间": ""}))
        # 带明确偏移且早于模拟时钟的时刻才成立。
        self.assertTrue(service._is_expired({"到期时间": "2026-11-10T18:00:00+08:00"}))
        verdict = service._expiry_verdict({"到期时间": "2026-11-01 09:05"})
        self.assertEqual(verdict["verdict"], "unknown")


class HttpWiringTests(unittest.TestCase):
    """若环境装有 httpx，则用 TestClient 验证路由装配；否则跳过。"""

    def setUp(self):
        self.temp = self.enterContext(tempfile.TemporaryDirectory())
        root = Path(self.temp)
        self.enterContext(patch.dict(os.environ, {
            "LEASE_PROTOCOL_DB": str(root / "p.db"),
            "DISPATCH_DB": str(root / "d.db"),
        }))
        try:
            from fastapi.testclient import TestClient
            import httpx  # noqa: F401
            from app.main import app
            self.client = TestClient(app)
        except Exception:  # pragma: no cover - 无 httpx 时跳过
            self.skipTest("httpx/TestClient 不可用")

    def test_openapi_includes_lease_protocol_paths(self):
        schema = self.client.get("/openapi.json").json()
        self.assertIn("/api/lease-times/handoffs/{task_no}", schema["paths"])
        self.assertIn("/api/lease-times/next-dispatch", schema["paths"])

    def test_http_full_minimal_flow(self):
        r = self.client.post("/api/lease-times/handoffs", json={
            "task_no": "DISP-HTTP-1", "worker": "调度员",
            "expires_text": "2026-11-15 18:00"})
        self.assertEqual(r.status_code, 200, r.text)
        token = r.json()["credential"]
        r = self.client.post("/api/lease-times/handoffs/DISP-HTTP-1/supplements", json={
            "expires_at": PAST_CN, "verified": True})
        self.assertEqual(r.status_code, 200, r.text)
        r = self.client.post("/api/lease-times/handoffs/DISP-HTTP-1/confirm",
                             json={"credential": token})
        self.assertEqual(r.status_code, 200, r.text)
        self.assertEqual(r.json()["stage"], "released")
        r = self.client.post("/api/lease-times/handoffs/DISP-HTTP-1/next-dispatch",
                             json={"receiver": "http-node"})
        self.assertEqual(r.status_code, 200, r.text)
        self.assertTrue(r.json()["lease"]["token"])


if __name__ == "__main__":
    unittest.main()
