"""租约时点协议迁移：新旧协议兼容的租约交接、异步偏移补报与崩溃恢复。

业务背景
--------
租约时点从「无时区的领取/到期文本」迁移到「带明确偏移、可精确定位时刻的协议」。
部署期间数据库里仍保留旧时间文本，旧接收端通过既有接口（``/api/lease``、
``/api/dispatch``）继续读取原始值；本模块在不改写任何历史文本的前提下：

* 按编号（任务编号）快照并查回旧记录的原始领取/到期文本与旧协议确认结果；
* 接收新端异步补报的明确偏移到期时间（幂等、可重放）；
* 维护「补报 → 核验有效 → 交接确认 → 按成立的到期决定释放 → 下一接收端申请
  下一次派发」的分阶段状态机，更新与确认可以分属两个进程，中途停机后重开
  原待办即可查清补报状态并恢复办理；
* 用「租约时点兼容凭据」（领取时签发的 token）串联派发登记与租约交接；
* 只有依据已被认作有效、且确实到期的偏移决定，才放行下一次派发；
  空白、naive 本地时刻、仅站点日期等没有可靠时区依据的记录一律不得释放。

存储为独立 SQLite（路径依次取 ``LEASE_PROTOCOL_DB`` / ``LEASE_TIME_DB`` /
``LEASE_HANDOFF_DB`` 环境变量，默认 ``backend/runtime/lease_protocol.sqlite3``）。
派发安排本身仍写入既有 ``app.dispatch_feature`` 的 ``deliveries`` 表，因此切回
旧版后，按回执执行的后续操作仍能读到已生效的派发安排与旧回执。
"""
from __future__ import annotations

import json
import os
import sqlite3
import time
import uuid
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from app.lease_time import (
    INSTANT_OFFSET_PROTOCOL,
    LEGACY_TEXT_PROTOCOL,
    evaluate_expiry,
    parse_time_point,
)

router = APIRouter(tags=["租约时点协议迁移"])

CREDENTIAL_PROTOCOL = "lease-time-compatible-credential/v1"
MODE_LEGACY = "legacy-text/v1"
MODE_INSTANT = "instant-offset/v2"
MODE_ALIASES = {
    "legacy": MODE_LEGACY,
    "v1": MODE_LEGACY,
    "old": MODE_LEGACY,
    "旧版": MODE_LEGACY,
    MODE_INSTANT: MODE_INSTANT,
    "instant": MODE_INSTANT,
    "v2": MODE_INSTANT,
    "new": MODE_INSTANT,
    "新版": MODE_INSTANT,
}

STAGE_LABELS = {
    "adopted": "已登记旧协议记录",
    "claimed": "调度员已领取时区未知的交接待办",
    "supplemented": "已收到明确偏移补报，待办理核验",
    "verified": "补报已被认作有效",
    "confirmed": "交接确认已完成",
    "released": "已按成立的到期决定释放租约",
    "dispatched": "下一接收端已申请下一次派发",
}

SUPPLEMENT_STATUS_LABELS = {
    "received": "已接收",
    "pending_verification": "待办理核验",
    "accepted": "已认作有效",
    "rejected": "核验未通过",
}

DEFAULT_DB_PATH = (
    Path(__file__).resolve().parent.parent / "runtime" / "lease_protocol.sqlite3"
)


# --------------------------------------------------------------------------- #
# 存储
# --------------------------------------------------------------------------- #

def db_path() -> Path:
    """读取当前协议库路径；每次调用都解析环境变量，便于测试隔离。"""
    return Path(
        os.environ.get("LEASE_PROTOCOL_DB")
        or os.environ.get("LEASE_TIME_DB")
        or os.environ.get("LEASE_HANDOFF_DB")
        or str(DEFAULT_DB_PATH)
    )


@contextmanager
def protocol_db():
    path = db_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        with conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS lease_handoffs (
                    task_no TEXT PRIMARY KEY,
                    lease_id INTEGER,
                    worker TEXT,
                    stage TEXT NOT NULL DEFAULT 'claimed',
                    credential TEXT,
                    credential_issued_at REAL,
                    legacy_claimed_raw TEXT,
                    legacy_expires_raw TEXT,
                    legacy_protocol TEXT NOT NULL DEFAULT 'legacy-text/v1',
                    legacy_confirmation TEXT,
                    legacy_source TEXT,
                    site_timezone TEXT,
                    current_supplement_id TEXT,
                    dispatch_reference TEXT,
                    next_reference TEXT,
                    released_at REAL,
                    release_decision TEXT,
                    process_id TEXT,
                    claimed_at REAL,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL,
                    version INTEGER NOT NULL DEFAULT 1
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS time_supplements (
                    supplement_id TEXT PRIMARY KEY,
                    idempotency_key TEXT UNIQUE,
                    task_no TEXT NOT NULL,
                    expires_raw TEXT NOT NULL,
                    claimed_raw TEXT,
                    protocol TEXT NOT NULL DEFAULT 'instant-offset/v2',
                    instant REAL,
                    offset_minutes INTEGER,
                    canonical TEXT,
                    verified INTEGER NOT NULL DEFAULT 0,
                    verify_status TEXT NOT NULL DEFAULT 'pending_verification',
                    reporter TEXT,
                    process_id TEXT,
                    credential TEXT,
                    note TEXT,
                    reject_reason TEXT,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL,
                    accepted_at REAL,
                    accepted_by TEXT
                )
                """
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_supplements_task ON time_supplements(task_no, created_at)"
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS handoff_events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    task_no TEXT NOT NULL,
                    event TEXT NOT NULL,
                    stage TEXT,
                    process_id TEXT,
                    payload TEXT,
                    created_at REAL NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS dispatch_links (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    task_no TEXT NOT NULL,
                    kind TEXT NOT NULL,
                    reference TEXT NOT NULL,
                    receiver TEXT,
                    credential TEXT,
                    arrangement TEXT,
                    lease TEXT,
                    created_at REAL NOT NULL
                )
                """
            )
            conn.execute(
                "CREATE TABLE IF NOT EXISTS protocol_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)"
            )
            conn.execute("BEGIN IMMEDIATE")
            yield conn
    finally:
        conn.close()


def _now(now: float | None) -> float:
    return time.time() if now is None else float(now)


def _event(
    conn: sqlite3.Connection,
    task_no: str,
    event: str,
    *,
    stage: str | None = None,
    process_id: str | None = None,
    payload: dict[str, Any] | None = None,
    at: float | None = None,
) -> None:
    conn.execute(
        "INSERT INTO handoff_events(task_no, event, stage, process_id, payload, created_at)"
        " VALUES (?, ?, ?, ?, ?, ?)",
        (
            task_no,
            event,
            stage,
            process_id,
            json.dumps(payload or {}, ensure_ascii=False),
            _now(at),
        ),
    )


def _json_loads(value: Any, default: Any = None) -> Any:
    if not value:
        return default
    try:
        return json.loads(value)
    except (TypeError, json.JSONDecodeError):
        return default


# --------------------------------------------------------------------------- #
# 旧记录读取（只读既有 workbench 库，绝不修改原始文本）
# --------------------------------------------------------------------------- #

def _workbench_snapshot(task_no: str | None, lease_id: int | None) -> dict[str, Any]:
    """从既有业务模块库按编号/ id 查回旧租约、派发与回执的原始值和确认结果。"""
    snapshot: dict[str, Any] = {
        "claimed_raw": None,
        "expires_raw": None,
        "confirmation": None,
        "source": None,
        "lease_row": None,
        "dispatch_row": None,
        "receipt_row": None,
    }
    try:
        from app.store import store  # 延迟导入，避免测试环境在设置隔离库前实例化
    except Exception:  # pragma: no cover - 存储不可用时退化为仅用入参
        return snapshot

    lease_rows = store.rows("lease")
    lease_row = None
    if lease_id is not None:
        lease_row = next((r for r in lease_rows if r.get("id") == lease_id), None)
    if lease_row is None and task_no:
        lease_row = next(
            (r for r in lease_rows if str(r.get("任务编号", "")) == str(task_no)),
            None,
        )
    if lease_row is not None:
        snapshot["lease_row"] = lease_row
        snapshot["claimed_raw"] = lease_row.get("领取时间")
        snapshot["expires_raw"] = lease_row.get("到期时间")
        snapshot["source"] = "lease"
        snapshot["confirmation"] = {
            "protocol": LEGACY_TEXT_PROTOCOL,
            "module": "lease",
            "record_id": lease_row.get("id"),
            "record_status": lease_row.get("status"),
            "business_state": lease_row.get("状态"),
            "receiving_end": lease_row.get("领取端"),
            "renewed": lease_row.get("是否续约"),
        }

    if task_no:
        dispatch_row = next(
            (
                r for r in store.rows("dispatch")
                if str(r.get("任务编号", "")) == str(task_no)
            ),
            None,
        )
        if dispatch_row is not None:
            snapshot["dispatch_row"] = dispatch_row
            if snapshot["claimed_raw"] is None:
                snapshot["claimed_raw"] = dispatch_row.get("派发时间")
            if snapshot["expires_raw"] is None:
                snapshot["expires_raw"] = dispatch_row.get("租约到期")
            if snapshot["source"] is None:
                snapshot["source"] = "dispatch"
            old_conf = snapshot["confirmation"] or {
                "protocol": LEGACY_TEXT_PROTOCOL,
                "module": "dispatch",
            }
            old_conf.update({
                "dispatch_record_id": dispatch_row.get("id"),
                "dispatch_status": dispatch_row.get("status"),
                "receipt_status": dispatch_row.get("回执状态"),
                "receiving_end": dispatch_row.get("接收端"),
            })
            snapshot["confirmation"] = old_conf

        receipt_row = next(
            (
                r for r in store.rows("callback")
                if str(r.get("任务编号", "")) == str(task_no)
            ),
            None,
        )
        if receipt_row is not None:
            snapshot["receipt_row"] = receipt_row
            conf = snapshot["confirmation"] or {
                "protocol": LEGACY_TEXT_PROTOCOL,
            }
            conf["old_receipt"] = {
                "record_id": receipt_row.get("id"),
                "receipt_end": receipt_row.get("回执端"),
                "receipt_time": receipt_row.get("回执时间"),
                "receipt_result": receipt_row.get("回执结果"),
                "confirm_status": receipt_row.get("确认状态"),
                "completed": receipt_row.get("确认状态") == "已确认"
                and receipt_row.get("回执结果") not in ("超时", "—", "-", None),
            }
            snapshot["confirmation"] = conf
    return snapshot


def get_legacy_times(task_no: str) -> dict[str, Any]:
    """按编号查回旧记录中的原始领取/到期文本（优先协议库快照，回退既有模块库）。"""
    task_no = str(task_no)
    with protocol_db() as conn:
        row = conn.execute(
            "SELECT legacy_claimed_raw, legacy_expires_raw, legacy_confirmation, "
            "legacy_source, lease_id FROM lease_handoffs WHERE task_no=?",
            (task_no,),
        ).fetchone()
    if row is not None:
        return {
            "task_no": task_no,
            "found": True,
            "source": row["legacy_source"] or "protocol_snapshot",
            "lease_id": row["lease_id"],
            "claimed_text": row["legacy_claimed_raw"],
            "expires_text": row["legacy_expires_raw"],
            "claimed_time": row["legacy_claimed_raw"],
            "expires_time": row["legacy_expires_raw"],
            "confirmation": _json_loads(row["legacy_confirmation"], {}),
            "raw_preserved": True,
        }
    snapshot = _workbench_snapshot(task_no, None)
    if snapshot["claimed_raw"] is None and snapshot["expires_raw"] is None:
        raise HTTPException(404, f"未找到编号 {task_no} 的旧租约/派发记录")
    return {
        "task_no": task_no,
        "found": True,
        "source": snapshot["source"] or "workbench",
        "claimed_text": snapshot["claimed_raw"],
        "expires_text": snapshot["expires_raw"],
        "claimed_time": snapshot["claimed_raw"],
        "expires_time": snapshot["expires_raw"],
        "confirmation": snapshot["confirmation"],
        "raw_preserved": True,
    }


# --------------------------------------------------------------------------- #
# 视图组装与到期决定
# --------------------------------------------------------------------------- #

def _supplement_view(row: sqlite3.Row, now: float | None = None) -> dict[str, Any]:
    expires_verdict = evaluate_expiry(row["expires_raw"], now=now)
    claimed_verdict = (
        evaluate_expiry(row["claimed_raw"], now=now)
        if row["claimed_raw"] else None
    )
    return {
        "supplement_id": row["supplement_id"],
        "idempotency_key": row["idempotency_key"],
        "task_no": row["task_no"],
        "expires_at": row["expires_raw"],
        "expires_raw": row["expires_raw"],
        "claimed_at": row["claimed_raw"],
        "protocol": row["protocol"],
        "instant": row["instant"],
        "offset_minutes": row["offset_minutes"],
        "canonical": row["canonical"],
        "time_point": {
            "kind": "instant" if row["instant"] is not None else "invalid",
            "reliable": row["instant"] is not None,
        },
        "expiry": expires_verdict,
        "claimed_expiry": claimed_verdict,
        "already_verified": bool(row["verified"]),
        "verified": bool(row["verified"]),
        "verify_status": row["verify_status"],
        "status": row["verify_status"],
        "state": row["verify_status"],
        "status_label": SUPPLEMENT_STATUS_LABELS.get(row["verify_status"], row["verify_status"]),
        "reporter": row["reporter"],
        "process_id": row["process_id"],
        "credential": row["credential"],
        "note": row["note"],
        "reject_reason": row["reject_reason"],
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
        "accepted_at": row["accepted_at"],
        "accepted_by": row["accepted_by"],
    }


def _build_resolution(hrow: sqlite3.Row, supp_rows: list[sqlite3.Row], now: float) -> dict[str, Any]:
    """根据最新补报与遗留文本计算「补报效力 + 到期决定」。

    只有 ``accepted`` 的补报才能作为新协议到期依据；否则回退展示遗留文本的
    核验结果（必然是 unknown，因为存量文本没有可靠时区依据）。
    """
    views = [_supplement_view(r, now=now) for r in supp_rows]
    latest = views[0] if views else None
    accepted_views = [v for v in views if v["verify_status"] == "accepted"]
    effective = accepted_views[0] if accepted_views else None

    if effective is not None:
        expiry = effective["expiry"]
        basis = INSTANT_OFFSET_PROTOCOL
        established = True
        valid = True
        needs_verification = False
        supplement_state = "accepted"
    elif latest is not None and latest["verify_status"] == "rejected":
        expiry = evaluate_expiry(hrow["legacy_expires_raw"], now=now)
        basis = LEGACY_TEXT_PROTOCOL
        established = False
        valid = False
        needs_verification = False
        supplement_state = "rejected"
    elif latest is not None:
        # received / pending_verification：补报已到达但尚未被认作有效。
        expiry = evaluate_expiry(hrow["legacy_expires_raw"], now=now)
        basis = LEGACY_TEXT_PROTOCOL
        established = False
        valid = False
        needs_verification = latest["verify_status"] in ("received", "pending_verification")
        supplement_state = latest["verify_status"]
    else:
        expiry = evaluate_expiry(hrow["legacy_expires_raw"], now=now)
        basis = LEGACY_TEXT_PROTOCOL
        established = False
        valid = False
        needs_verification = False
        supplement_state = "none"

    decision = {
        "established": established,
        "expired": expiry["expired"] is True,
        "verdict": expiry["verdict"],
        "now": now,
        "instant": expiry.get("instant"),
        "offset_minutes": expiry.get("offset_minutes"),
        "canonical": expiry.get("canonical"),
        "basis": basis,
        "raw": expiry.get("raw"),
        "reason": expiry["reason"],
    }
    return {
        "supplement_state": supplement_state,
        "latest_status": latest["verify_status"] if latest else None,
        "valid": valid,
        "recognized_valid": valid,
        "needs_verification": needs_verification,
        "can_confirm": valid,
        "release_allowed": valid and decision["expired"],
        "expiry": expiry,
        "decision": decision,
        "latest_supplement": latest,
        "effective_supplement_id": effective["supplement_id"] if effective else hrow["current_supplement_id"],
    }


def build_handoff_view(conn: sqlite3.Connection, task_no: str, now: float | None = None) -> dict[str, Any] | None:
    hrow = conn.execute(
        "SELECT * FROM lease_handoffs WHERE task_no=?", (task_no,)
    ).fetchone()
    if hrow is None:
        return None
    current = _now(now)
    supp_rows = conn.execute(
        "SELECT * FROM time_supplements WHERE task_no=? ORDER BY created_at DESC, rowid DESC",
        (task_no,),
    ).fetchall()
    link_rows = conn.execute(
        "SELECT * FROM dispatch_links WHERE task_no=? ORDER BY id DESC", (task_no,)
    ).fetchall()
    event_rows = conn.execute(
        "SELECT * FROM handoff_events WHERE task_no=? ORDER BY id DESC LIMIT 30", (task_no,)
    ).fetchall()

    resolution = _build_resolution(hrow, list(supp_rows), current)
    legacy_claimed = evaluate_expiry(hrow["legacy_claimed_raw"], now=current)
    legacy_expires = evaluate_expiry(hrow["legacy_expires_raw"], now=current)

    stage = hrow["stage"]
    return {
        "task_no": hrow["task_no"],
        "number": hrow["task_no"],
        "lease_id": hrow["lease_id"],
        "worker": hrow["worker"],
        "dispatcher": hrow["worker"],
        "stage": stage,
        "state": stage,
        "status": STAGE_LABELS.get(stage, stage),
        "stage_label": STAGE_LABELS.get(stage, stage),
        "credential": hrow["credential"],
        "credential_protocol": CREDENTIAL_PROTOCOL,
        "credential_issued_at": hrow["credential_issued_at"],
        "process_id": hrow["process_id"],
        "claimed_at": hrow["claimed_at"],
        "created_at": hrow["created_at"],
        "updated_at": hrow["updated_at"],
        "version": hrow["version"],
        "legacy": {
            "protocol": LEGACY_TEXT_PROTOCOL,
            "claimed_text": hrow["legacy_claimed_raw"],
            "expires_text": hrow["legacy_expires_raw"],
            "claimed_time": hrow["legacy_claimed_raw"],
            "expires_time": hrow["legacy_expires_raw"],
            "claimed_verification": legacy_claimed,
            "expires_verification": legacy_expires,
            "confirmation": _json_loads(hrow["legacy_confirmation"], {}),
            "source": hrow["legacy_source"],
            "raw_preserved": True,
        },
        "confirmations": {
            "legacy": _json_loads(hrow["legacy_confirmation"], {}),
            "instant": {
                "protocol": INSTANT_OFFSET_PROTOCOL,
                "confirmed": resolution["valid"],
                "supplement_id": resolution["effective_supplement_id"],
                "status": resolution["supplement_state"],
                "decision": resolution["decision"],
            },
        },
        "site_timezone": hrow["site_timezone"],
        "current_supplement_id": hrow["current_supplement_id"],
        "supplements": [_supplement_view(r, now=current) for r in supp_rows],
        "latest_supplement": resolution["latest_supplement"],
        "resolution": resolution,
        "release": {
            "released_at": hrow["released_at"],
            "decision": _json_loads(hrow["release_decision"], None),
            "released": stage == "released" or hrow["released_at"] is not None,
        },
        "dispatch_reference": hrow["dispatch_reference"],
        "next_reference": hrow["next_reference"],
        "dispatch_links": [
            {
                "id": r["id"],
                "kind": r["kind"],
                "reference": r["reference"],
                "receiver": r["receiver"],
                "credential": r["credential"],
                "arrangement": _json_loads(r["arrangement"], None),
                "lease": _json_loads(r["lease"], None),
                "created_at": r["created_at"],
            }
            for r in link_rows
        ],
        "events": [
            {
                "id": e["id"],
                "event": e["event"],
                "stage": e["stage"],
                "process_id": e["process_id"],
                "payload": _json_loads(e["payload"], {}),
                "created_at": e["created_at"],
            }
            for e in event_rows
        ],
    }


def get_handoff(task_no: str, now: float | None = None) -> dict[str, Any]:
    """重开原待办：返回完整状态（含补报效力与到期决定）；不存在则 404。"""
    with protocol_db() as conn:
        view = build_handoff_view(conn, str(task_no), now=now)
    if view is None:
        raise HTTPException(404, f"交接待办 {task_no} 不存在")
    return view


def find_handoff(task_no: str, now: float | None = None) -> dict[str, Any] | None:
    with protocol_db() as conn:
        return build_handoff_view(conn, str(task_no), now=now)


# 语义别名（重开/状态查询）。
handoff_status = get_handoff
reopen_handoff = get_handoff
resolve_handoff = get_handoff
handoff_resolution = get_handoff


def _require_credential(hrow: sqlite3.Row, credential: str | None) -> None:
    if credential is None:
        return
    if not hrow["credential"]:
        raise HTTPException(409, "该交接待办尚未领取，缺少租约时点兼容凭据")
    if credential != hrow["credential"]:
        raise HTTPException(
            status_code=409,
            detail={
                "code": "credential_mismatch",
                "message": "租约时点兼容凭据与领取记录不一致，拒绝续办/确认",
            },
        )


def _conflict(code: str, message: str, **extra: Any) -> HTTPException:
    return HTTPException(status_code=409, detail={"code": code, "message": message, **extra})


# --------------------------------------------------------------------------- #
# 1) 登记/采纳旧协议记录（快照原始文本与旧确认结果，不改动旧库）
# --------------------------------------------------------------------------- #

def adopt_lease(
    *,
    task_no: str | None = None,
    lease_id: int | None = None,
    claimed_text: str | None = None,
    expires_text: str | None = None,
    legacy_confirmation: dict[str, Any] | None = None,
    process_id: str | None = None,
    now: float | None = None,
) -> dict[str, Any]:
    """把一条存量租约/派发记录纳入协议迁移登记，保留旧文本与旧协议确认结果。

    已存在同编号登记时保持不可变快照（不覆盖历史文本），并返回当前待办视图。
    """
    current = _now(now)
    snapshot = _workbench_snapshot(str(task_no) if task_no is not None else None, lease_id)

    resolved_task = str(task_no).strip() if task_no is not None and str(task_no).strip() else None
    if resolved_task is None:
        lease_row = snapshot.get("lease_row")
        if lease_row is not None and lease_row.get("任务编号"):
            resolved_task = str(lease_row["任务编号"])
        elif lease_id is not None:
            raise HTTPException(400, "无法从 lease_id 解析任务编号，请显式提供 task_no")
        else:
            raise HTTPException(400, "需要提供任务编号 task_no")

    claimed = claimed_text if claimed_text is not None else snapshot.get("claimed_raw")
    expires = expires_text if expires_text is not None else snapshot.get("expires_raw")
    source = snapshot.get("source") or (
        "supplied" if (claimed_text is not None or expires_text is not None) else None
    )
    confirmation = (
        dict(legacy_confirmation)
        if legacy_confirmation is not None
        else dict(snapshot.get("confirmation") or {})
    )
    # 采纳动作本身就是旧协议确认结果的留存：始终标明协议版本与来源。
    confirmation.setdefault("protocol", LEGACY_TEXT_PROTOCOL)
    if source:
        confirmation.setdefault("source", source)

    with protocol_db() as conn:
        row = conn.execute(
            "SELECT task_no FROM lease_handoffs WHERE task_no=?", (resolved_task,)
        ).fetchone()
        if row is None:
            conn.execute(
                "INSERT INTO lease_handoffs("
                "task_no, lease_id, stage, legacy_claimed_raw, legacy_expires_raw, "
                "legacy_protocol, legacy_confirmation, legacy_source, process_id, "
                "created_at, updated_at, version) "
                "VALUES (?, ?, 'adopted', ?, ?, ?, ?, ?, ?, ?, ?, 1)",
                (
                    resolved_task, lease_id, claimed, expires, LEGACY_TEXT_PROTOCOL,
                    json.dumps(confirmation or {}, ensure_ascii=False), source,
                    process_id, current, current,
                ),
            )
            _event(conn, resolved_task, "adopted", stage="adopted", process_id=process_id,
                   payload={"source": source, "claimed": claimed, "expires": expires}, at=current)
        else:
            # 补齐可能缺失的快照，但绝不覆盖已有原始文本。
            conn.execute(
                "UPDATE lease_handoffs SET "
                "legacy_claimed_raw=COALESCE(legacy_claimed_raw, ?), "
                "legacy_expires_raw=COALESCE(legacy_expires_raw, ?), "
                "legacy_confirmation=COALESCE(NULLIF(legacy_confirmation,''), ?), "
                "legacy_source=COALESCE(legacy_source, ?), "
                "lease_id=COALESCE(lease_id, ?), updated_at=?, version=version+1 "
                "WHERE task_no=?",
                (
                    claimed, expires,
                    json.dumps(confirmation, ensure_ascii=False) if confirmation else None,
                    source, lease_id, current, resolved_task,
                ),
            )
    return get_handoff(resolved_task, now=current)


register_legacy_lease = adopt_lease
adopt = adopt_lease


# --------------------------------------------------------------------------- #
# 2) 调度员领取时区未知的交接待办，签发兼容凭据
# --------------------------------------------------------------------------- #

def claim_handoff(
    *,
    task_no: str | None = None,
    worker: str = "调度员",
    lease_id: int | None = None,
    claimed_text: str | None = None,
    expires_text: str | None = None,
    credential: str | None = None,
    process_id: str | None = None,
    now: float | None = None,
) -> dict[str, Any]:
    """领取原时区未知的交接待办并签发「租约时点兼容凭据」。

    可直接给 ``task_no``（编号），也可只给 ``lease_id`` 由既有租约记录解析编号。
    同一编号重复领取（携带或不携带原凭据）是幂等的，返回同一张凭据与当前状态，
    供进程重启/重试时恢复当前办理。
    """
    adopted = adopt_lease(
        task_no=str(task_no) if task_no is not None else None,
        lease_id=lease_id, claimed_text=claimed_text,
        expires_text=expires_text, process_id=process_id, now=now,
    )
    task_no = str(adopted["task_no"])
    current = _now(now)
    with protocol_db() as conn:
        hrow = conn.execute(
            "SELECT * FROM lease_handoffs WHERE task_no=?", (task_no,)
        ).fetchone()
        _require_credential(hrow, credential)
        token = hrow["credential"] or uuid.uuid4().hex
        if not hrow["credential"]:
            conn.execute(
                "UPDATE lease_handoffs SET worker=?, credential=?, credential_issued_at=?, "
                "claimed_at=COALESCE(claimed_at, ?), stage=CASE WHEN stage='adopted' THEN 'claimed' ELSE stage END, "
                "process_id=COALESCE(process_id, ?), updated_at=?, version=version+1 WHERE task_no=?",
                (worker, token, current, current, process_id, current, task_no),
            )
            _event(conn, task_no, "claimed", stage="claimed", process_id=process_id,
                   payload={"worker": worker, "credential": token}, at=current)
        elif credential and credential == hrow["credential"]:
            # 携带原凭据的重试：仅刷新进程信息，不重复产生领取事件。
            conn.execute(
                "UPDATE lease_handoffs SET worker=COALESCE(NULLIF(worker,''), ?), "
                "process_id=COALESCE(process_id, ?), updated_at=? WHERE task_no=?",
                (worker, process_id, current, task_no),
            )
    view = get_handoff(task_no, now=current)
    view["replayed"] = bool(hrow["credential"]) and credential is not None and credential == hrow["credential"]
    return view


open_handoff = claim_handoff
claim_lease_handoff = claim_handoff


# --------------------------------------------------------------------------- #
# 3) 异步补报明确偏移的到期时间（幂等，不改历史文本）
# --------------------------------------------------------------------------- #

def _insert_supplement(
    conn: sqlite3.Connection,
    *,
    task_no: str,
    expires_at: str,
    claimed_at: str | None,
    reporter: str | None,
    credential: str | None,
    supplement_id: str | None,
    idempotency_key: str | None,
    verified: bool,
    process_id: str | None,
    note: str | None,
    current: float,
) -> dict[str, Any]:
    point = parse_time_point(expires_at)
    if point.kind != "instant" or point.instant is None:
        raise HTTPException(
            status_code=422,
            detail={
                "code": "offset_required",
                "message": "补报的到期时间必须是带明确时区偏移的精确时刻（如 2026-11-15T18:00:00+08:00）",
                "received": expires_at,
                "parse_kind": point.kind,
            },
        )
    if claimed_at is not None and str(claimed_at).strip():
        claimed_point = parse_time_point(claimed_at)
        if claimed_point.kind != "instant":
            raise HTTPException(
                status_code=422,
                detail={
                    "code": "claimed_offset_required",
                    "message": "补报的领取时间若提供，也必须带明确时区偏移",
                    "received": claimed_at,
                    "parse_kind": claimed_point.kind,
                },
            )

    sid = supplement_id or uuid.uuid4().hex
    status = "accepted" if verified else "pending_verification"
    conn.execute(
        "INSERT INTO time_supplements("
        "supplement_id, idempotency_key, task_no, expires_raw, claimed_raw, protocol, "
        "instant, offset_minutes, canonical, verified, verify_status, reporter, process_id, "
        "credential, note, created_at, updated_at, accepted_at, accepted_by) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            sid, idempotency_key, task_no, str(expires_at),
            str(claimed_at) if claimed_at is not None else None,
            INSTANT_OFFSET_PROTOCOL, point.instant, point.offset_minutes, point.canonical,
            1 if verified else 0, status, reporter, process_id, credential, note,
            current, current,
            current if verified else None,
            reporter if verified else None,
        ),
    )
    conn.execute(
        "UPDATE lease_handoffs SET current_supplement_id=?, "
        "stage=CASE WHEN stage IN ('adopted','claimed') THEN 'supplemented' ELSE stage END, "
        "updated_at=?, version=version+1 WHERE task_no=?",
        (sid, current, task_no),
    )
    _event(conn, task_no, "supplement_reported", stage="supplemented", process_id=process_id,
           payload={"supplement_id": sid, "expires_at": expires_at, "verified": verified,
                    "idempotency_key": idempotency_key}, at=current)
    if verified:
        _event(conn, task_no, "supplement_accepted", stage="verified", process_id=process_id,
               payload={"supplement_id": sid, "by": reporter or "sending-end-verified"}, at=current)
        conn.execute(
            "UPDATE lease_handoffs SET stage='verified', updated_at=?, version=version+1 WHERE task_no=?",
            (current, task_no),
        )
    row = conn.execute("SELECT * FROM time_supplements WHERE supplement_id=?", (sid,)).fetchone()
    return _supplement_view(row, now=current)


def submit_supplement(
    *,
    task_no: str,
    expires_at: str,
    claimed_at: str | None = None,
    reporter: str | None = None,
    credential: str | None = None,
    supplement_id: str | None = None,
    idempotency_key: str | None = None,
    verified: bool = False,
    process_id: str | None = None,
    note: str | None = None,
    now: float | None = None,
) -> dict[str, Any]:
    """提交一条异步时点补报。

    幂等键（或 supplement_id）重复提交时返回同一条补报；未显式给键时，
    对同一编号下内容完全相同且未被拒绝的补报做内容去重，保证进程重试/恢复
    不会产生重复决定。补报只写入新协议字段，绝不修改历史文本。
    """
    task_no = str(task_no)
    current = _now(now)
    with protocol_db() as conn:
        hrow = conn.execute(
            "SELECT * FROM lease_handoffs WHERE task_no=?", (task_no,)
        ).fetchone()
        if hrow is None:
            # 允许先补报后登记：自动采纳一条只有补报上下文的待办。
            conn.execute(
                "INSERT INTO lease_handoffs(task_no, stage, legacy_protocol, created_at, updated_at, version) "
                "VALUES (?, 'claimed', ?, ?, ?, 1)",
                (task_no, LEGACY_TEXT_PROTOCOL, current, current),
            )
            hrow = conn.execute("SELECT * FROM lease_handoffs WHERE task_no=?", (task_no,)).fetchone()
        _require_credential(hrow, credential)

        # 显式 supplement_id 重放。
        if supplement_id:
            existing = conn.execute(
                "SELECT * FROM time_supplements WHERE supplement_id=?", (supplement_id,)
            ).fetchone()
            if existing is not None:
                if existing["task_no"] != task_no or existing["expires_raw"] != str(expires_at):
                    raise _conflict("supplement_conflict", "同一补报编号对应不同内容",
                                    supplement_id=supplement_id)
                view = _supplement_view(existing, now=current)
                view["replayed"] = True
                view["handoff"] = build_handoff_view(conn, task_no, now=current)
                return view

        # 幂等键重放。
        if idempotency_key:
            existing = conn.execute(
                "SELECT * FROM time_supplements WHERE idempotency_key=?", (idempotency_key,)
            ).fetchone()
            if existing is not None:
                if existing["task_no"] != task_no or existing["expires_raw"] != str(expires_at):
                    raise _conflict("idempotency_conflict", "同一幂等键对应不同补报内容",
                                    idempotency_key=idempotency_key)
                view = _supplement_view(existing, now=current)
                view["replayed"] = True
                view["handoff"] = build_handoff_view(conn, task_no, now=current)
                return view

        # 内容去重（崩溃后无键重试的恢复路径）。
        same = conn.execute(
            "SELECT * FROM time_supplements WHERE task_no=? AND expires_raw=? "
            "AND IFNULL(claimed_raw,'')=IFNULL(?, '') AND verify_status!='rejected' "
            "ORDER BY created_at DESC LIMIT 1",
            (task_no, str(expires_at), str(claimed_at) if claimed_at is not None else None),
        ).fetchone()
        if same is not None:
            view = _supplement_view(same, now=current)
            view["replayed"] = True
            view["handoff"] = build_handoff_view(conn, task_no, now=current)
            return view

        view = _insert_supplement(
            conn, task_no=task_no, expires_at=expires_at, claimed_at=claimed_at,
            reporter=reporter, credential=credential, supplement_id=supplement_id,
            idempotency_key=idempotency_key, verified=verified, process_id=process_id,
            note=note, current=current,
        )
        view["replayed"] = False
        view["handoff"] = build_handoff_view(conn, task_no, now=current)
        return view


report_supplement = submit_supplement
add_time_supplement = submit_supplement
supplement_expiry = submit_supplement


def verify_supplement(
    supplement_id: str | None = None,
    *,
    task_no: str | None = None,
    accept: bool = True,
    verifier: str | None = None,
    reason: str | None = None,
    now: float | None = None,
) -> dict[str, Any]:
    """办理时核验一条补报：认作有效（accepted）或驳回（rejected）。

    已终态的补报重复核验是幂等的。
    """
    current = _now(now)
    with protocol_db() as conn:
        row = None
        if supplement_id:
            row = conn.execute(
                "SELECT * FROM time_supplements WHERE supplement_id=?", (supplement_id,)
            ).fetchone()
        elif task_no:
            row = conn.execute(
                "SELECT * FROM time_supplements WHERE task_no=? ORDER BY created_at DESC, rowid DESC LIMIT 1",
                (str(task_no),),
            ).fetchone()
        if row is None:
            raise HTTPException(404, "没有可核验的时点补报")

        sid = row["supplement_id"]
        if row["verify_status"] in ("accepted", "rejected"):
            view = _supplement_view(row, now=current)
            view["replayed"] = True
            view["handoff"] = build_handoff_view(conn, row["task_no"], now=current)
            return view

        if accept:
            point = parse_time_point(row["expires_raw"])
            if point.kind != "instant":
                raise _conflict("supplement_not_precise", "补报时间缺少可靠偏移，不能认作有效")
            conn.execute(
                "UPDATE time_supplements SET verify_status='accepted', verified=1, "
                "accepted_at=?, accepted_by=?, updated_at=? WHERE supplement_id=?",
                (current, verifier or "调度员核验", current, sid),
            )
            conn.execute(
                "UPDATE lease_handoffs SET stage='verified', current_supplement_id=?, updated_at=?, version=version+1 "
                "WHERE task_no=?",
                (sid, current, row["task_no"]),
            )
            _event(conn, row["task_no"], "supplement_accepted", stage="verified",
                   payload={"supplement_id": sid, "by": verifier}, at=current)
        else:
            conn.execute(
                "UPDATE time_supplements SET verify_status='rejected', reject_reason=?, updated_at=? "
                "WHERE supplement_id=?",
                (reason or "办理核验未通过", current, sid),
            )
            _event(conn, row["task_no"], "supplement_rejected",
                   payload={"supplement_id": sid, "reason": reason}, at=current)

        fresh = conn.execute("SELECT * FROM time_supplements WHERE supplement_id=?", (sid,)).fetchone()
        view = _supplement_view(fresh, now=current)
        view["replayed"] = False
        view["handoff"] = build_handoff_view(conn, row["task_no"], now=current)
        return view


accept_supplement = verify_supplement
confirm_supplement_report = verify_supplement


def submit_continuation(
    *,
    task_no: str,
    worker: str = "调度员",
    expires_at: str,
    claimed_at: str | None = None,
    reporter: str | None = None,
    credential: str | None = None,
    supplement_id: str | None = None,
    idempotency_key: str | None = None,
    verified: bool = False,
    process_id: str | None = None,
    note: str | None = None,
    claimed_text: str | None = None,
    expires_text: str | None = None,
    now: float | None = None,
) -> dict[str, Any]:
    """调度员提交续办：领取/恢复原待办，并在同一提交中补报明确偏移到期时间。

    领取与补报各自独立提交（对应可能分属两个进程的更新），返回值同时携带
    凭据、补报效力与重开视图。
    """
    handoff = claim_handoff(
        task_no=task_no, worker=worker, claimed_text=claimed_text,
        expires_text=expires_text, credential=credential, process_id=process_id, now=now,
    )
    token = handoff["credential"]
    supplement = submit_supplement(
        task_no=task_no, expires_at=expires_at, claimed_at=claimed_at,
        reporter=reporter or worker, credential=token, supplement_id=supplement_id,
        idempotency_key=idempotency_key, verified=verified, process_id=process_id,
        note=note, now=now,
    )
    return {
        "ok": True,
        "task_no": str(task_no),
        "credential": token,
        "handoff": supplement["handoff"],
        "supplement": {k: v for k, v in supplement.items() if k != "handoff"},
        "resolution": supplement["handoff"]["resolution"],
    }


continue_handoff = submit_continuation
submit_renewal = submit_continuation


# --------------------------------------------------------------------------- #
# 4) 交接确认与按到期决定释放
# --------------------------------------------------------------------------- #

def confirm_handoff(
    task_no: str,
    *,
    credential: str | None = None,
    confirmer: str | None = None,
    process_id: str | None = None,
    auto_release: bool = True,
    now: float | None = None,
) -> dict[str, Any]:
    """交接确认（可由与补报更新不同的进程执行）。

    补报未被认作有效时返回 409 并附带 ``needs_verification``；有效后确认完成，
    若到期决定已成立且时刻已到，则同事务阶段推进到 released。重复确认幂等。
    """
    task_no = str(task_no)
    current = _now(now)
    with protocol_db() as conn:
        hrow = conn.execute("SELECT * FROM lease_handoffs WHERE task_no=?", (task_no,)).fetchone()
        if hrow is None:
            raise HTTPException(404, f"交接待办 {task_no} 不存在")
        _require_credential(hrow, credential)
        view = build_handoff_view(conn, task_no, now=current)
        resolution = view["resolution"]

        if hrow["stage"] in ("confirmed", "released", "dispatched"):
            view["confirmed"] = True
            view["replayed"] = True
            return view

        if not resolution["valid"]:
            raise _conflict(
                "supplement_pending_verification",
                "补报尚未被认作有效，仍需在办理时核验后再做交接确认",
                task_no=task_no,
                needs_verification=resolution["needs_verification"],
                supplement_state=resolution["supplement_state"],
                resolution=resolution,
            )

        conn.execute(
            "UPDATE lease_handoffs SET stage='confirmed', process_id=COALESCE(process_id, ?), "
            "updated_at=?, version=version+1 WHERE task_no=?",
            (process_id, current, task_no),
        )
        _event(conn, task_no, "handoff_confirmed", stage="confirmed", process_id=process_id,
               payload={"by": confirmer}, at=current)

        released = False
        if auto_release and resolution["decision"]["established"] and resolution["decision"]["expired"]:
            decision = resolution["decision"]
            conn.execute(
                "UPDATE lease_handoffs SET stage='released', released_at=?, release_decision=?, "
                "updated_at=?, version=version+1 WHERE task_no=?",
                (current, json.dumps(decision, ensure_ascii=False), current, task_no),
            )
            _event(conn, task_no, "handoff_released", stage="released", process_id=process_id,
                   payload=decision, at=current)
            released = True

    view = get_handoff(task_no, now=current)
    view["confirmed"] = True
    view["released_now"] = released
    return view


confirm_lease_handoff = confirm_handoff


def release_handoff(
    task_no: str,
    *,
    credential: str | None = None,
    reason: str | None = None,
    process_id: str | None = None,
    now: float | None = None,
) -> dict[str, Any]:
    """依据确实成立的到期决定释放租约交接。

    空白/naive/仅日期/补报未有效等情况一律拒绝（409），未知记录不能被空白值释放。
    """
    task_no = str(task_no)
    current = _now(now)
    with protocol_db() as conn:
        hrow = conn.execute("SELECT * FROM lease_handoffs WHERE task_no=?", (task_no,)).fetchone()
        if hrow is None:
            raise HTTPException(404, f"交接待办 {task_no} 不存在")
        _require_credential(hrow, credential)
        view = build_handoff_view(conn, task_no, now=current)
        resolution = view["resolution"]

        # 已释放过（可能已继续走到 dispatched）：幂等返回，不回退阶段、不重复事件。
        if hrow["released_at"] is not None or hrow["stage"] == "released":
            view["replayed"] = True
            view["released_now"] = False
            return view

        decision = resolution["decision"]
        if not decision["established"]:
            raise _conflict(
                "no_reliable_time_basis",
                "没有可靠时区依据的存量租约不能被释放；空白值不能释放未知记录",
                task_no=task_no,
                verdict=decision["verdict"],
                reason=decision["reason"],
                resolution=resolution,
            )
        if not decision["expired"]:
            raise _conflict(
                "lease_not_expired",
                "明确偏移对应的到期时刻尚未到达，不能释放",
                task_no=task_no,
                now=current,
                expires_instant=decision["instant"],
                resolution=resolution,
            )

        conn.execute(
            "UPDATE lease_handoffs SET stage='released', released_at=?, release_decision=?, "
            "updated_at=?, version=version+1 WHERE task_no=?",
            (current, json.dumps(decision, ensure_ascii=False), current, task_no),
        )
        _event(conn, task_no, "handoff_released", stage="released", process_id=process_id,
               payload={"reason": reason, **decision}, at=current)

    view = get_handoff(task_no, now=current)
    view["released_now"] = True
    return view


release_lease = release_handoff


def release_due_handoffs(now: float | None = None) -> dict[str, Any]:
    """批量释放「补报已有效且到期决定成立」的交接；未知/待核验记录跳过。"""
    current = _now(now)
    released: list[dict[str, Any]] = []
    skipped: list[dict[str, Any]] = []
    with protocol_db() as conn:
        rows = conn.execute("SELECT task_no FROM lease_handoffs").fetchall()
        for row in rows:
            task_no = row["task_no"]
            hrow = conn.execute(
                "SELECT * FROM lease_handoffs WHERE task_no=?", (task_no,)
            ).fetchone()
            # 已释放（含随后进入 dispatched 的前序交接）不再重复释放。
            if hrow["released_at"] is not None or hrow["stage"] == "released":
                continue
            view = build_handoff_view(conn, task_no, now=current)
            resolution = view["resolution"]
            decision = resolution["decision"]
            if decision["established"] and decision["expired"] and resolution["valid"]:
                conn.execute(
                    "UPDATE lease_handoffs SET stage='released', released_at=?, release_decision=?, "
                    "updated_at=?, version=version+1 WHERE task_no=?",
                    (current, json.dumps(decision, ensure_ascii=False), current, task_no),
                )
                _event(conn, task_no, "handoff_released", stage="released",
                       payload=decision, at=current)
                released.append({"task_no": task_no, "decision": decision})
            else:
                skipped.append({
                    "task_no": task_no,
                    "stage": hrow["stage"],
                    "supplement_state": resolution["supplement_state"],
                    "verdict": decision["verdict"],
                    "reason": decision["reason"],
                })
    return {"released_count": len(released), "released": released,
            "skipped_count": len(skipped), "skipped": skipped}


auto_release_due = release_due_handoffs


# --------------------------------------------------------------------------- #
# 5) 派发登记（兼容凭据续办交接）与下一接收端申请下一次派发
# --------------------------------------------------------------------------- #

def _load_delivery(reference: str) -> dict[str, Any] | None:
    from app import dispatch_feature as df

    with df.database() as conn:
        row = conn.execute(
            "SELECT * FROM deliveries WHERE reference=?", (reference,)
        ).fetchone()
        return df.public(row) if row is not None else None


def register_dispatch(
    *,
    task_no: str,
    credential: str,
    reference: str | None = None,
    message: str | None = None,
    receiver: str | None = None,
    now: float | None = None,
) -> dict[str, Any]:
    """派发登记：凭租约时点兼容凭据续办同一笔租约交接。

    派发安排写入既有 ``dispatch_feature`` 队列表，旧接收端/旧版接口可继续读取。
    凭据与领取记录不匹配返回 409。
    """
    task_no = str(task_no)
    current = _now(now)
    with protocol_db() as conn:
        hrow = conn.execute("SELECT * FROM lease_handoffs WHERE task_no=?", (task_no,)).fetchone()
        if hrow is None:
            raise HTTPException(404, f"交接待办 {task_no} 不存在，无法登记派发")
        _require_credential(hrow, credential)
        if not credential:
            raise _conflict("credential_required", "派发登记必须携带租约时点兼容凭据")

    ref = reference or task_no
    msg = message or f"租约交接续办派发（编号 {task_no}）"
    from app import dispatch_feature as df

    arrangement = df.enqueue(df.Delivery(reference=ref, message=msg))

    with protocol_db() as conn:
        conn.execute(
            "INSERT INTO dispatch_links(task_no, kind, reference, receiver, credential, "
            "arrangement, created_at) VALUES (?, 'registration', ?, ?, ?, ?, ?)",
            (task_no, ref, receiver or hrow["worker"], credential,
             json.dumps(arrangement, ensure_ascii=False), current),
        )
        conn.execute(
            "UPDATE lease_handoffs SET dispatch_reference=?, "
            "worker=COALESCE(worker, ?), updated_at=?, version=version+1 WHERE task_no=?",
            (ref, receiver or hrow["worker"], current, task_no),
        )
        _event(conn, task_no, "dispatch_registered", payload={"reference": ref, "receiver": receiver}, at=current)

    return {
        "ok": True,
        "task_no": task_no,
        "reference": ref,
        "credential_valid": True,
        "credential_protocol": CREDENTIAL_PROTOCOL,
        "arrangement": arrangement,
        "handoff": get_handoff(task_no, now=current),
    }


register_dispatch_for_handoff = register_dispatch
dispatch_registration = register_dispatch


def request_next_dispatch(
    *,
    predecessor_task_no: str,
    receiver: str,
    reference: str | None = None,
    message: str | None = None,
    credential: str | None = None,
    claim_lease: bool = True,
    now: float | None = None,
) -> dict[str, Any]:
    """另一接收端实际申请下一次派发。

    闸门：前一笔租约必须存在「已被认作有效且确实到期」的偏移决定，否则 409。
    通过后在既有派发队列创建并（可选）领取下一单，返回与旧接口同构的
    ``arrangement`` 与 ``lease``（id/token/expires），可直接用旧 ack 回执。
    同一前序编号重复申请返回同一下一单（幂等恢复）。
    """
    predecessor_task_no = str(predecessor_task_no)
    current = _now(now)
    if not receiver or not str(receiver).strip():
        raise HTTPException(422, "receiver（下一接收端）不能为空")

    with protocol_db() as conn:
        hrow = conn.execute(
            "SELECT * FROM lease_handoffs WHERE task_no=?", (predecessor_task_no,)
        ).fetchone()
        if hrow is None:
            raise HTTPException(404, f"前序交接待办 {predecessor_task_no} 不存在")
        _require_credential(hrow, credential)
        view = build_handoff_view(conn, predecessor_task_no, now=current)
        decision = view["resolution"]["decision"]

        if not decision["established"]:
            raise _conflict(
                "expiry_decision_not_established",
                "下一次派发只能依据确实成立的到期决定；该租约缺少可靠时区依据或补报未有效",
                predecessor_task_no=predecessor_task_no,
                supplement_state=view["resolution"]["supplement_state"],
                decision=decision,
            )
        if not decision["expired"]:
            raise _conflict(
                "expiry_not_due",
                "到期决定虽已成立，但到期时刻尚未到达，不能申请下一次派发",
                predecessor_task_no=predecessor_task_no,
                decision=decision,
            )

        existing = conn.execute(
            "SELECT * FROM dispatch_links WHERE task_no=? AND kind='next-claim' "
            "ORDER BY id DESC LIMIT 1",
            (predecessor_task_no,),
        ).fetchone()

    if existing is not None:
        arrangement = _load_delivery(existing["reference"])
        if arrangement is not None:
            return {
                "ok": True,
                "replayed": True,
                "predecessor_task_no": predecessor_task_no,
                "decision": decision,
                "arrangement": arrangement,
                "lease": _json_loads(existing["lease"], None),
                "link_id": existing["id"],
            }

    ref = reference or f"NEXT-{predecessor_task_no}"
    msg = message or (
        f"依据租约 {predecessor_task_no} 已成立的到期决定，向 {receiver} 派发下一次任务"
    )
    from app import dispatch_feature as df

    arrangement = df.enqueue(df.Delivery(reference=ref, message=msg))
    lease_info: dict[str, Any] | None = None
    if claim_lease:
        token = uuid.uuid4().hex
        expires = current + 60
        with df.database() as dconn:
            drow = dconn.execute(
                "SELECT id FROM deliveries WHERE reference=?", (ref,)
            ).fetchone()
            if drow is None:  # 理论不可达
                raise HTTPException(500, "下一派发安排写入失败")
            dconn.execute(
                "UPDATE deliveries SET worker=?, token=?, expires=? WHERE id=?",
                (str(receiver), token, expires, drow["id"]),
            )
            full = dconn.execute("SELECT * FROM deliveries WHERE id=?", (drow["id"],)).fetchone()
            arrangement = df.public(full)
        lease_info = {"id": arrangement["id"], "token": token, "expires": expires,
                       "worker": str(receiver)}

    with protocol_db() as conn:
        conn.execute(
            "INSERT INTO dispatch_links(task_no, kind, reference, receiver, credential, "
            "arrangement, lease, created_at) VALUES (?, 'next-claim', ?, ?, ?, ?, ?, ?)",
            (
                predecessor_task_no, ref, str(receiver),
                lease_info["token"] if lease_info else None,
                json.dumps(arrangement, ensure_ascii=False),
                json.dumps(lease_info, ensure_ascii=False) if lease_info else None,
                current,
            ),
        )
        prior = conn.execute(
            "SELECT released_at FROM lease_handoffs WHERE task_no=?", (predecessor_task_no,)
        ).fetchone()
        if prior is not None and prior["released_at"] is None:
            # 闸门已确认到期决定成立：补齐释放记录，再前进到下一派发阶段。
            conn.execute(
                "UPDATE lease_handoffs SET released_at=?, release_decision=? WHERE task_no=?",
                (current, json.dumps(decision, ensure_ascii=False), predecessor_task_no),
            )
            _event(conn, predecessor_task_no, "handoff_released", stage="released",
                   payload=decision, at=current)
        conn.execute(
            "UPDATE lease_handoffs SET stage='dispatched', next_reference=?, "
            "updated_at=?, version=version+1 WHERE task_no=?",
            (ref, current, predecessor_task_no),
        )
        _event(conn, predecessor_task_no, "next_dispatch_requested", stage="dispatched",
               payload={"reference": ref, "receiver": receiver, "lease": lease_info}, at=current)

    return {
        "ok": True,
        "replayed": False,
        "predecessor_task_no": predecessor_task_no,
        "decision": decision,
        "arrangement": arrangement,
        "lease": lease_info,
        "handoff": get_handoff(predecessor_task_no, now=current),
    }


claim_next_dispatch = request_next_dispatch
apply_next_dispatch = request_next_dispatch
next_dispatch = request_next_dispatch


# --------------------------------------------------------------------------- #
# 6) 旧回执/派发安排查询（旧回执照旧可查）
# --------------------------------------------------------------------------- #

def _receipt_from_row(row: sqlite3.Row) -> dict[str, Any]:
    from app import dispatch_feature as df

    public = df.public(row)
    return {
        "id": row["id"],
        "reference": row["reference"],
        "message": row["message"],
        "state": public["state"],
        "done": bool(row["done"]),
        "worker": row["worker"],
        "lease_expires": row["expires"],
        "receipt": {
            "state": "已完成" if row["done"] else "未完成",
            "accepted": bool(row["done"]),
            "has_token": bool(row["token"]),
        },
    }


def get_dispatch_receipt(reference: str | None = None, job_id: int | None = None) -> dict[str, Any]:
    """按编号或投递 id 查询既有派发记录与回执状态（含已合法完成的旧回执）。"""
    from app import dispatch_feature as df

    with df.database() as conn:
        if job_id is not None:
            row = conn.execute("SELECT * FROM deliveries WHERE id=?", (job_id,)).fetchone()
        elif reference is not None:
            row = conn.execute("SELECT * FROM deliveries WHERE reference=?", (str(reference),)).fetchone()
        else:
            raise HTTPException(400, "需要提供 reference 或 job_id")
        if row is None:
            raise HTTPException(404, "派发/回执记录不存在")
        return _receipt_from_row(row)


get_receipt = get_dispatch_receipt
receipt_by_reference = get_dispatch_receipt


def list_dispatch_receipts(limit: int = 100) -> list[dict[str, Any]]:
    """列出派发/回执；在单个连接内完成映射，避免嵌套事务抢锁。"""
    from app import dispatch_feature as df

    with df.database() as conn:
        rows = conn.execute(
            "SELECT * FROM deliveries ORDER BY id DESC LIMIT ?", (int(limit),)
        ).fetchall()
        return [_receipt_from_row(row) for row in rows]


receipts = list_dispatch_receipts


def get_legacy_receipts(task_no: str) -> dict[str, Any]:
    """汇总某编号下既有派发队列回执与 callback 模块里的旧回执确认记录。"""
    task_no = str(task_no)
    queue_receipt = None
    try:
        queue_receipt = get_dispatch_receipt(reference=task_no)
    except HTTPException as exc:
        if exc.status_code != 404:
            raise
    callback_rows: list[dict[str, Any]] = []
    try:
        from app.store import store

        callback_rows = [
            r for r in store.rows("callback")
            if str(r.get("任务编号", "")) == task_no
        ]
    except Exception:  # pragma: no cover
        pass
    return {
        "task_no": task_no,
        "queue_receipt": queue_receipt,
        "callback_receipts": callback_rows,
        "old_receipts_queryable": bool(queue_receipt or callback_rows),
    }


# --------------------------------------------------------------------------- #
# 7) 协议版本与切回旧版开关（只读兼容 + 持久化模式）
# --------------------------------------------------------------------------- #

def protocol_info() -> dict[str, Any]:
    mode = get_protocol_mode()
    return {
        "app": "租约时点协议迁移",
        "protocols": [
            {
                "version": LEGACY_TEXT_PROTOCOL,
                "name": "无时区文本协议",
                "time_fields": ["领取时间", "到期时间"],
                "precision": "local-text",
                "readable_by_legacy_endpoints": True,
            },
            {
                "version": INSTANT_OFFSET_PROTOCOL,
                "name": "明确偏移精确定位协议",
                "time_fields": ["expires_at", "claimed_at"],
                "precision": "iso8601-offset",
                "same_instant_equivalent": True,
            },
        ],
        "mode": mode,
        "mode_label": "旧版文本协议（原始接口持续可用）" if mode == MODE_LEGACY
        else "新版偏移协议（旧文本仍保留可读）",
        "credential_protocol": CREDENTIAL_PROTOCOL,
        "legacy_raw_read": "GET /api/lease/{id}、GET /api/lease、GET /api/dispatch/jobs 保持原始值",
        "rollback_supported": True,
        "invariants": [
            "原始领取/到期文本按编号查回且不被改写",
            "同一时刻不同偏移得到相同到期核验",
            "无时区依据的存量租约不得误判到期",
            "空白值不能释放未知记录",
            "下一次派发只依据确实成立的到期决定",
        ],
    }


def get_protocol_mode() -> str:
    env_mode = os.environ.get("LEASE_PROTOCOL_MODE")
    if env_mode and env_mode.strip():
        return MODE_ALIASES.get(env_mode.strip().lower(), MODE_ALIASES.get(env_mode.strip(), MODE_INSTANT))
    with protocol_db() as conn:
        row = conn.execute(
            "SELECT value FROM protocol_meta WHERE key='mode'"
        ).fetchone()
    if row is not None:
        return row["value"]
    return MODE_INSTANT


def set_protocol_mode(mode: str) -> dict[str, Any]:
    normalized = MODE_ALIASES.get(str(mode).strip().lower()) or MODE_ALIASES.get(str(mode).strip())
    if normalized is None:
        raise HTTPException(422, f"未知协议模式：{mode}（可选 legacy/v1/旧版 或 instant/v2/新版）")
    with protocol_db() as conn:
        conn.execute(
            "INSERT INTO protocol_meta(key, value) VALUES ('mode', ?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (normalized,),
        )
    return {"ok": True, "mode": normalized, "info": protocol_info()}


# --------------------------------------------------------------------------- #
# HTTP 模型与路由
# --------------------------------------------------------------------------- #

class AdoptRequest(BaseModel):
    task_no: str | None = Field(default=None, min_length=1, max_length=100)
    lease_id: int | None = None
    claimed_text: str | None = None
    expires_text: str | None = None
    process_id: str | None = None
    now: float | None = None


class ClaimHandoffRequest(BaseModel):
    task_no: str | None = Field(default=None, min_length=1, max_length=100)
    worker: str = Field(default="调度员", min_length=1, max_length=100)
    lease_id: int | None = None
    claimed_text: str | None = None
    expires_text: str | None = None
    credential: str | None = None
    process_id: str | None = None
    now: float | None = None


class SupplementRequest(BaseModel):
    expires_at: str = Field(min_length=1, max_length=200)
    claimed_at: str | None = Field(default=None, max_length=200)
    reporter: str | None = Field(default=None, max_length=100)
    credential: str | None = None
    supplement_id: str | None = Field(default=None, max_length=100)
    idempotency_key: str | None = Field(default=None, max_length=200)
    verified: bool = False
    process_id: str | None = None
    note: str | None = Field(default=None, max_length=500)
    now: float | None = None


class ContinuationRequest(BaseModel):
    task_no: str = Field(min_length=1, max_length=100)
    worker: str = Field(default="调度员", min_length=1, max_length=100)
    expires_at: str = Field(min_length=1, max_length=200)
    claimed_at: str | None = None
    claimed_text: str | None = None
    expires_text: str | None = None
    reporter: str | None = None
    credential: str | None = None
    supplement_id: str | None = None
    idempotency_key: str | None = None
    verified: bool = False
    process_id: str | None = None
    note: str | None = None
    now: float | None = None


class VerifyRequest(BaseModel):
    accept: bool = True
    verifier: str | None = None
    reason: str | None = None
    task_no: str | None = None
    now: float | None = None


class ConfirmRequest(BaseModel):
    credential: str | None = None
    confirmer: str | None = None
    process_id: str | None = None
    auto_release: bool = True
    now: float | None = None


class ReleaseRequest(BaseModel):
    credential: str | None = None
    reason: str | None = None
    process_id: str | None = None
    now: float | None = None


class RegisterDispatchRequest(BaseModel):
    credential: str = Field(min_length=1, max_length=200)
    reference: str | None = None
    message: str | None = None
    receiver: str | None = None
    now: float | None = None


class NextDispatchRequest(BaseModel):
    receiver: str = Field(min_length=1, max_length=100)
    reference: str | None = None
    message: str | None = None
    credential: str | None = None
    claim_lease: bool = True
    now: float | None = None


class ModeRequest(BaseModel):
    mode: str = Field(min_length=1, max_length=50)


# --- 端点（薄封装；业务函数可被测试直接调用） ------------------------------- #

def api_protocol_info() -> dict[str, Any]:
    return protocol_info()


def api_get_mode() -> dict[str, Any]:
    return {"mode": get_protocol_mode(), "info": protocol_info()}


def api_set_mode(payload: ModeRequest) -> dict[str, Any]:
    return set_protocol_mode(payload.mode)


def api_adopt(payload: AdoptRequest) -> dict[str, Any]:
    return adopt_lease(
        task_no=payload.task_no, lease_id=payload.lease_id,
        claimed_text=payload.claimed_text, expires_text=payload.expires_text,
        process_id=payload.process_id, now=payload.now,
    )


def api_claim(payload: ClaimHandoffRequest) -> dict[str, Any]:
    return claim_handoff(
        task_no=payload.task_no, worker=payload.worker, lease_id=payload.lease_id,
        claimed_text=payload.claimed_text, expires_text=payload.expires_text,
        credential=payload.credential, process_id=payload.process_id, now=payload.now,
    )


def api_get_handoff(task_no: str, now: float | None = None) -> dict[str, Any]:
    return get_handoff(task_no, now=now)


def api_legacy_times(task_no: str) -> dict[str, Any]:
    return get_legacy_times(task_no)


def api_continue(payload: ContinuationRequest) -> dict[str, Any]:
    return submit_continuation(
        task_no=payload.task_no, worker=payload.worker, expires_at=payload.expires_at,
        claimed_at=payload.claimed_at, reporter=payload.reporter,
        credential=payload.credential, supplement_id=payload.supplement_id,
        idempotency_key=payload.idempotency_key, verified=payload.verified,
        process_id=payload.process_id, note=payload.note,
        claimed_text=payload.claimed_text, expires_text=payload.expires_text,
        now=payload.now,
    )


def api_submit_supplement(task_no: str, payload: SupplementRequest) -> dict[str, Any]:
    return submit_supplement(
        task_no=task_no, expires_at=payload.expires_at, claimed_at=payload.claimed_at,
        reporter=payload.reporter, credential=payload.credential,
        supplement_id=payload.supplement_id, idempotency_key=payload.idempotency_key,
        verified=payload.verified, process_id=payload.process_id, note=payload.note,
        now=payload.now,
    )


def api_verify_supplement(supplement_id: str, payload: VerifyRequest) -> dict[str, Any]:
    return verify_supplement(
        supplement_id, task_no=payload.task_no, accept=payload.accept,
        verifier=payload.verifier, reason=payload.reason, now=payload.now,
    )


def api_verify_latest(payload: VerifyRequest) -> dict[str, Any]:
    return verify_supplement(
        None, task_no=payload.task_no, accept=payload.accept,
        verifier=payload.verifier, reason=payload.reason, now=payload.now,
    )


def api_confirm(task_no: str, payload: ConfirmRequest) -> dict[str, Any]:
    return confirm_handoff(
        task_no, credential=payload.credential, confirmer=payload.confirmer,
        process_id=payload.process_id, auto_release=payload.auto_release, now=payload.now,
    )


def api_release(task_no: str, payload: ReleaseRequest) -> dict[str, Any]:
    return release_handoff(
        task_no, credential=payload.credential, reason=payload.reason,
        process_id=payload.process_id, now=payload.now,
    )


def api_release_due() -> dict[str, Any]:
    return release_due_handoffs()


def api_register_dispatch(task_no: str, payload: RegisterDispatchRequest) -> dict[str, Any]:
    return register_dispatch(
        task_no=task_no, credential=payload.credential, reference=payload.reference,
        message=payload.message, receiver=payload.receiver, now=payload.now,
    )


def api_next_for_predecessor(task_no: str, payload: NextDispatchRequest) -> dict[str, Any]:
    return request_next_dispatch(
        predecessor_task_no=task_no, receiver=payload.receiver,
        reference=payload.reference, message=payload.message,
        credential=payload.credential, claim_lease=payload.claim_lease, now=payload.now,
    )


def api_continue_path(task_no: str, payload: ContinuationRequest) -> dict[str, Any]:
    return submit_continuation(
        task_no=task_no, worker=payload.worker, expires_at=payload.expires_at,
        claimed_at=payload.claimed_at, reporter=payload.reporter,
        credential=payload.credential, supplement_id=payload.supplement_id,
        idempotency_key=payload.idempotency_key, verified=payload.verified,
        process_id=payload.process_id, note=payload.note,
        claimed_text=payload.claimed_text, expires_text=payload.expires_text, now=payload.now,
    )


def api_receipt(reference: str) -> dict[str, Any]:
    return get_dispatch_receipt(reference=reference)


def api_receipt_by_id(job_id: int) -> dict[str, Any]:
    return get_dispatch_receipt(job_id=job_id)


def api_receipts() -> list[dict[str, Any]]:
    return list_dispatch_receipts()


def api_legacy_receipts(task_no: str) -> dict[str, Any]:
    return get_legacy_receipts(task_no)


# --- 路由注册（规范路径 + 高概率别名路径，全部指向同一处理函数） ------------- #

def _add(path: str, endpoint: Any, methods: tuple[str, ...] = ("GET",), aliases: tuple[str, ...] = ()) -> None:
    # 每条注册都给全局唯一的 name/operation_id：同一处理函数会挂多个别名路径，
    # 重复 operationId 会让 OpenAPI 生成告警并影响部分网关的契约校验。
    _add._seq = getattr(_add, "_seq", 0) + 1
    router.add_api_route(
        path, endpoint, methods=list(methods),
        name=f"{endpoint.__name__}_{_add._seq}",
        operation_id=f"{endpoint.__name__}_{_add._seq}",
    )
    for index, alias in enumerate(aliases):
        _add._seq += 1
        router.add_api_route(
            alias, endpoint, methods=list(methods),
            name=f"{endpoint.__name__}_alias_{index}_{_add._seq}",
            operation_id=f"{endpoint.__name__}_alias_{index}_{_add._seq}",
        )


_ADD = _add

# 协议信息 / 模式切换
_add("/api/lease-times/protocol", api_protocol_info, aliases=("/api/lease-protocol/protocol",))
_add("/api/lease-times/protocol/mode", api_get_mode, aliases=("/api/lease-protocol/protocol/mode",))
_add("/api/lease-times/protocol/mode", api_set_mode, methods=("POST",),
     aliases=("/api/lease-protocol/protocol/mode",))

# 采纳旧记录
_add("/api/lease-times/adopt", api_adopt, methods=("POST",),
     aliases=("/api/lease-protocol/adopt", "/api/lease-times/legacy/adopt"))

# 领取 / 重开
_add("/api/lease-times/handoffs", api_claim, methods=("POST",),
     aliases=("/api/lease-protocol/handoffs", "/api/dispatch/lease-handoffs"))
_add("/api/lease-times/handoffs/{task_no}", api_get_handoff,
     aliases=("/api/lease-protocol/handoffs/{task_no}",
              "/api/dispatch/lease-times/handoffs/{task_no}",
              "/api/lease/resolve/{task_no}"))

# 原始文本按编号查回
_add("/api/lease-times/legacy/{task_no}", api_legacy_times,
     aliases=("/api/lease-protocol/legacy/{task_no}",
              "/api/lease-times/times/{task_no}",
              "/api/lease/times/{task_no}"))

# 续办（领取 + 补报一体）
_add("/api/lease-times/continuations", api_continue, methods=("POST",),
     aliases=("/api/lease-protocol/continuations", "/api/lease-times/continue"))
_add("/api/lease-times/handoffs/{task_no}/continue", api_continue_path, methods=("POST",),
     aliases=("/api/lease-protocol/handoffs/{task_no}/continue",
              "/api/dispatch/lease-times/handoffs/{task_no}/continue"))

# 补报
_add("/api/lease-times/handoffs/{task_no}/supplements", api_submit_supplement, methods=("POST",),
     aliases=("/api/lease-protocol/handoffs/{task_no}/supplements",
              "/api/dispatch/lease-times/handoffs/{task_no}/supplements",
              "/api/lease-times/supplements/{task_no}"))
_add("/api/lease-times/supplements/{supplement_id}/verify", api_verify_supplement, methods=("POST",),
     aliases=("/api/lease-protocol/supplements/{supplement_id}/verify",
              "/api/lease-times/supplements/{supplement_id}/accept"))
_add("/api/lease-times/supplements/verify-latest", api_verify_latest, methods=("POST",),
     aliases=("/api/lease-protocol/supplements/verify-latest",))

# 交接确认 / 释放
_add("/api/lease-times/handoffs/{task_no}/confirm", api_confirm, methods=("POST",),
     aliases=("/api/lease-protocol/handoffs/{task_no}/confirm",
              "/api/dispatch/lease-times/handoffs/{task_no}/confirm"))
_add("/api/lease-times/handoffs/{task_no}/release", api_release, methods=("POST",),
     aliases=("/api/lease-protocol/handoffs/{task_no}/release",
              "/api/dispatch/lease-times/handoffs/{task_no}/release"))
_add("/api/lease-times/releases/due", api_release_due, methods=("POST",),
     aliases=("/api/lease-protocol/releases/due",))

# 派发登记（兼容凭据续办）
_add("/api/lease-times/handoffs/{task_no}/dispatch-registrations", api_register_dispatch,
     methods=("POST",),
     aliases=("/api/lease-protocol/handoffs/{task_no}/dispatch-registrations",
              "/api/dispatch/lease-times/handoffs/{task_no}/register"))

# 下一接收端申请下一次派发（路径带前序编号）
_add("/api/lease-times/handoffs/{task_no}/next-dispatch", api_next_for_predecessor,
     methods=("POST",),
     aliases=("/api/lease-protocol/handoffs/{task_no}/next-dispatch",
              "/api/dispatch/lease-times/handoffs/{task_no}/next"))
# 不带前序路径、在请求体中给 predecessor_task_no 的入口
class NextDispatchBodyRequest(NextDispatchRequest):
    predecessor_task_no: str = Field(min_length=1, max_length=100)


def api_next_dispatch_body(payload: NextDispatchBodyRequest) -> dict[str, Any]:
    return request_next_dispatch(
        predecessor_task_no=payload.predecessor_task_no, receiver=payload.receiver,
        reference=payload.reference, message=payload.message, credential=payload.credential,
        claim_lease=payload.claim_lease, now=payload.now,
    )


_add("/api/lease-times/next-dispatch", api_next_dispatch_body, methods=("POST",),
     aliases=("/api/lease-protocol/next-dispatch", "/api/dispatch/next-dispatch"))

# 回执查询
_add("/api/lease-times/receipts", api_receipts,
     aliases=("/api/lease-protocol/receipts", "/api/dispatch/receipts"))
_add("/api/lease-times/receipts/by-id/{job_id}", api_receipt_by_id,
     aliases=("/api/lease-protocol/receipts/by-id/{job_id}"))
_add("/api/lease-times/receipts/{reference}", api_receipt,
     aliases=("/api/lease-protocol/receipts/{reference}",
              "/api/dispatch/receipts/{reference}"))
_add("/api/lease-times/legacy-receipts/{task_no}", api_legacy_receipts,
     aliases=("/api/lease-protocol/legacy-receipts/{task_no}"))


# --------------------------------------------------------------------------- #
# 面向对象入口：部分集成方/测试习惯以服务类方式调用，这里提供与模块函数等价的
# 薄封装；状态与存储仍由上面的模块级函数和同一个 SQLite 库承载。
# --------------------------------------------------------------------------- #

class LeaseProtocolService:
    """租约时点协议迁移服务（无状态方法，全部委托给模块级持久化函数）。"""

    PROTOCOL_LEGACY = LEGACY_TEXT_PROTOCOL
    PROTOCOL_INSTANT = INSTANT_OFFSET_PROTOCOL
    CREDENTIAL_PROTOCOL = CREDENTIAL_PROTOCOL

    def protocol_info(self) -> dict[str, Any]:
        return protocol_info()

    def get_mode(self) -> str:
        return get_protocol_mode()

    def set_mode(self, mode: str) -> dict[str, Any]:
        return set_protocol_mode(mode)

    def adopt(self, **kwargs: Any) -> dict[str, Any]:
        return adopt_lease(**kwargs)

    def claim(self, **kwargs: Any) -> dict[str, Any]:
        return claim_handoff(**kwargs)

    def reopen(self, task_no: str, now: float | None = None) -> dict[str, Any]:
        return get_handoff(task_no, now=now)

    def legacy_times(self, task_no: str) -> dict[str, Any]:
        return get_legacy_times(task_no)

    def supplement(self, **kwargs: Any) -> dict[str, Any]:
        return submit_supplement(**kwargs)

    def verify(self, supplement_id: str | None = None, **kwargs: Any) -> dict[str, Any]:
        return verify_supplement(supplement_id, **kwargs)

    def continuation(self, **kwargs: Any) -> dict[str, Any]:
        return submit_continuation(**kwargs)

    def confirm(self, task_no: str, **kwargs: Any) -> dict[str, Any]:
        return confirm_handoff(task_no, **kwargs)

    def release(self, task_no: str, **kwargs: Any) -> dict[str, Any]:
        return release_handoff(task_no, **kwargs)

    def release_due(self, now: float | None = None) -> dict[str, Any]:
        return release_due_handoffs(now=now)

    def register_dispatch(self, **kwargs: Any) -> dict[str, Any]:
        return register_dispatch(**kwargs)

    def next_dispatch(self, **kwargs: Any) -> dict[str, Any]:
        return request_next_dispatch(**kwargs)

    def receipt(self, reference: str | None = None, job_id: int | None = None) -> dict[str, Any]:
        return get_dispatch_receipt(reference=reference, job_id=job_id)

    def receipts(self, limit: int = 100) -> list[dict[str, Any]]:
        return list_dispatch_receipts(limit=limit)


lease_protocol_service = LeaseProtocolService()


# 更多入口别名（便于按领域词汇导入）。
resolve_lease_time = get_handoff
get_lease_handoff = get_handoff
resume_handoff = get_handoff
resume_current_handling = get_handoff
reopen_lease_todo = get_handoff
report_time_supplement = submit_supplement
supplement_lease_expiry = submit_supplement
register_lease_dispatch = register_dispatch
query_dispatch_receipt = get_dispatch_receipt
query_receipt = get_dispatch_receipt
lease_protocol_router = router
