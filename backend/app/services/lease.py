"""租约管理领域服务：到期处理、续约逻辑、关联派发与租约时点协议迁移。

历史上本服务用「到期文本前 10 位」与模拟日期做字符串比较；在租约时点协议
迁移后，到期判定统一走 :mod:`app.lease_time` 的安全核验：只有带明确时区偏移、
可精确定位的时刻才可能被判为到期；无时区依据的存量文本（naive 本地时间、
仅站点日期、空白/占位值）一律 ``unknown``，不会被误判到期或被空白值释放。
"""
from __future__ import annotations

import re
from datetime import datetime, timedelta, timezone
from typing import Any

from app.services.base import BaseModuleService
from app.store import store
from app.lease_time import evaluate_expiry


#: 业务库当前模拟日期（与既有实现一致：2026-11-15，按站点当地时区 UTC+8 取当日末）。
SIMULATED_NOW = datetime(2026, 11, 15, 23, 59, 59, tzinfo=timezone(timedelta(hours=8)))
SIMULATED_NOW_EPOCH = SIMULATED_NOW.timestamp()


class LeaseService(BaseModuleService):
    MODULE = "lease"
    ENTITY = "租约记录"
    OPERATION_TERM = "提交确认"
    ACTION_HOLD = None
    LIST_FIELDS = ["任务编号", "租约时长", "领取时间", "到期时间", "领取端", "是否续约", "状态"]
    REQUIRED_FIELDS = ["任务编号", "租约时长", "领取时间"]
    STATUS_ORDER = ["草稿", "待确认", "已确认", "已撤回"]
    ACTION_RULES = {"提交确认": "待确认", "提交租约记录": "已确认", "撤回记录": "已撤回"}
    NEGATIVE_ACTIONS = ["撤回记录"]

    def check_expired_leases(self) -> list[dict[str, Any]]:
        """检查所有到期的租约（仅依据有可靠时区依据的到期决定）。"""
        rows = store.rows(self.MODULE)
        return [
            row for row in rows
            if str(row.get("状态", "")) == "已确认" and self._is_expired(row)
        ]

    def auto_release_expired(self) -> dict[str, Any]:
        """自动释放到期租约；时区依据不足或空白的记录保持不动。"""
        with store.edit(self.MODULE):
            rows = store.rows(self.MODULE)
            released = 0
            skipped_unknown = 0
            for row in rows:
                if str(row.get("状态", "")) != "已确认":
                    continue
                verdict = self._expiry_verdict(row)
                if verdict["expired"] is True:
                    row["状态"] = "已到期"
                    row["abnormal"] = True
                    row["pending"] = True
                    released += 1
                elif not verdict["established"]:
                    # 没有可靠时区依据：绝不能自动释放，仅计数供排查。
                    skipped_unknown += 1
            return {"released_count": released, "skipped_unknown": skipped_unknown}

    @staticmethod
    def _expiry_verdict(row: dict[str, Any], now: float | None = None) -> dict[str, Any]:
        """对一条 lease 记录的「到期时间」做协议级核验。"""
        expire_str = str(row.get("到期时间", "") or "")
        return evaluate_expiry(
            expire_str, now=SIMULATED_NOW_EPOCH if now is None else now
        )

    @classmethod
    def _is_expired(cls, row: dict[str, Any]) -> bool:
        # 安全谓词：unknown（含 naive/仅日期/空白）永远不是到期。
        return cls._expiry_verdict(row)["expired"] is True

    def _resolve_task_no(self, entry_id: int | None, task_no: str | None) -> str:
        if task_no:
            return str(task_no)
        if entry_id is not None:
            entry = self.get_entry(entry_id)
            if entry is None:
                raise ValueError(f"租约记录 {entry_id} 不存在")
            task_no = entry.get("任务编号")
            if not task_no:
                raise ValueError(f"租约记录 {entry_id} 缺少任务编号")
            return str(task_no)
        raise ValueError("需要提供 entry_id 或 task_no")

    # ----- 租约时点协议迁移的委托入口（实现见 app.lease_protocol） ----- #

    def time_resolution(
        self,
        entry_id: int | None = None,
        task_no: str | None = None,
        now: float | None = None,
    ) -> dict[str, Any]:
        """重开租约交接：返回旧文本、补报效力与到期决定。"""
        from app.lease_protocol import find_handoff, get_legacy_times

        task = self._resolve_task_no(entry_id, task_no)
        view = find_handoff(task, now=now)
        if view is not None:
            return view
        legacy = get_legacy_times(task)
        row = next(
            (r for r in store.rows(self.MODULE) if str(r.get("任务编号", "")) == task),
            None,
        )
        verdict = self._expiry_verdict(row or {"到期时间": legacy.get("expires_text")}, now=now)
        return {
            "task_no": task,
            "handoff": None,
            "legacy": legacy,
            "resolution": {
                "supplement_state": "none",
                "valid": False,
                "needs_verification": False,
                "expiry": verdict,
                "decision": {
                    "established": verdict["established"],
                    "expired": verdict["expired"] is True,
                    "verdict": verdict["verdict"],
                    "basis": verdict["protocol"],
                    "reason": verdict["reason"],
                },
            },
        }

    def claim_handoff(
        self,
        *,
        entry_id: int | None = None,
        task_no: str | None = None,
        worker: str = "调度员",
        claimed_text: str | None = None,
        expires_text: str | None = None,
        credential: str | None = None,
        now: float | None = None,
    ) -> dict[str, Any]:
        """领取/恢复时区未知的交接待办并取得兼容凭据。"""
        from app.lease_protocol import claim_handoff as _claim

        task = self._resolve_task_no(entry_id, task_no)
        return _claim(
            task_no=task, worker=worker, claimed_text=claimed_text,
            expires_text=expires_text, credential=credential, now=now,
        )

    def submit_time_supplement(
        self,
        *,
        entry_id: int | None = None,
        task_no: str | None = None,
        expires_at: str,
        claimed_at: str | None = None,
        reporter: str | None = None,
        credential: str | None = None,
        idempotency_key: str | None = None,
        verified: bool = False,
        now: float | None = None,
    ) -> dict[str, Any]:
        """异步补报明确偏移的到期时间（幂等，不改写历史文本）。"""
        from app.lease_protocol import submit_supplement as _submit

        task = self._resolve_task_no(entry_id, task_no)
        return _submit(
            task_no=task, expires_at=expires_at, claimed_at=claimed_at,
            reporter=reporter, credential=credential,
            idempotency_key=idempotency_key, verified=verified, now=now,
        )

    def verify_time_supplement(
        self,
        supplement_id: str | None = None,
        *,
        entry_id: int | None = None,
        task_no: str | None = None,
        accept: bool = True,
        verifier: str | None = None,
        now: float | None = None,
    ) -> dict[str, Any]:
        """办理时核验补报是否认作有效。"""
        from app.lease_protocol import verify_supplement as _verify

        task = None
        if task_no or entry_id is not None:
            task = self._resolve_task_no(entry_id, task_no)
        return _verify(
            supplement_id, task_no=task, accept=accept, verifier=verifier, now=now
        )

    def confirm_handoff(
        self,
        *,
        entry_id: int | None = None,
        task_no: str | None = None,
        credential: str | None = None,
        now: float | None = None,
    ) -> dict[str, Any]:
        """交接确认（补报有效且到期时一并释放）。"""
        from app.lease_protocol import confirm_handoff as _confirm

        task = self._resolve_task_no(entry_id, task_no)
        return _confirm(task, credential=credential, now=now)

    def release_handoff(
        self,
        *,
        entry_id: int | None = None,
        task_no: str | None = None,
        credential: str | None = None,
        now: float | None = None,
    ) -> dict[str, Any]:
        """按确实成立的到期决定释放；未知/空白记录拒绝释放。"""
        from app.lease_protocol import release_handoff as _release

        task = self._resolve_task_no(entry_id, task_no)
        return _release(task, credential=credential, now=now)

    def submit_renewal(
        self,
        *,
        entry_id: int | None = None,
        task_no: str | None = None,
        expires_at: str,
        worker: str = "调度员",
        verified: bool = False,
        idempotency_key: str | None = None,
        now: float | None = None,
        **kwargs: Any,
    ) -> dict[str, Any]:
        """调度员提交续办：领取/恢复交接并同时补报明确偏移到期时间。"""
        from app.lease_protocol import submit_continuation as _continue

        task = self._resolve_task_no(entry_id, task_no)
        return _continue(
            task_no=task, worker=worker, expires_at=expires_at, verified=verified,
            idempotency_key=idempotency_key, now=now, **kwargs,
        )

    def reopen_todo(
        self,
        entry_id: int | None = None,
        task_no: str | None = None,
        now: float | None = None,
    ) -> dict[str, Any]:
        """重开原待办，查清补报效力与到期决定（``time_resolution`` 的语义别名）。"""
        return self.time_resolution(entry_id=entry_id, task_no=task_no, now=now)

    def request_next_dispatch(
        self,
        *,
        entry_id: int | None = None,
        task_no: str | None = None,
        receiver: str,
        now: float | None = None,
        **kwargs: Any,
    ) -> dict[str, Any]:
        """前序租约到期决定成立后，代下一接收端申请下一次派发。"""
        from app.lease_protocol import request_next_dispatch as _next

        task = self._resolve_task_no(entry_id, task_no)
        return _next(predecessor_task_no=task, receiver=receiver, now=now, **kwargs)

    # 领域词汇别名。
    report_time_supplement = submit_time_supplement
    resolve_lease_time = time_resolution

    def _create_entry(self, values: dict[str, Any]) -> tuple[dict[str, Any] | None, list[str]]:
        errors = []
        task_no = str(values.get("任务编号", ""))
        if not re.match(r"^DISP-[A-Z]+-\d{6}$", task_no):
            errors.append("任务编号格式应为DISP-类型-6位数字")
        lease_dur = str(values.get("租约时长", ""))
        if lease_dur and not re.search(r"\d+", lease_dur):
            errors.append("租约时长需包含数值")
        if errors:
            return None, errors
        missing = [
            field for field in self.REQUIRED_FIELDS
            if not str(values.get(field) or "").strip()
        ]
        if missing:
            return None, missing
        rows = store.rows(self.MODULE)
        entry = {"id": max((int(row.get("id", 0)) for row in rows), default=0) + 1}
        entry.update({field: values.get(field) for field in self.LIST_FIELDS})
        entry["status"] = self.STATUS_ORDER[0]
        entry["pending"] = True
        entry["abnormal"] = False
        rows.append(entry)
        return entry, []
