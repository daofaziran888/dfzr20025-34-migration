"""Durable handoff queue with route matching, lease expiry, and auto-recovery.

Each acquisition and acknowledgement is a single transaction.
"""

from contextlib import contextmanager
import os
from pathlib import Path
import sqlite3
import time
from uuid import uuid4

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel, Field

router = APIRouter(prefix="/api/dispatch", tags=["投递"])


class Delivery(BaseModel):
    reference: str = Field(min_length=1, max_length=100, pattern=r"\S")
    message: str = Field(min_length=1, max_length=2000, pattern=r"\S")


class Lease(BaseModel):
    worker: str = Field(min_length=1, max_length=100, pattern=r"\S")


class Receipt(BaseModel):
    token: str = Field(min_length=1, max_length=100)


@contextmanager
def database():
    path = Path(os.environ.get("DISPATCH_DB", "runtime/dispatch.sqlite3"))
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        with conn:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS deliveries (id INTEGER PRIMARY KEY, reference TEXT UNIQUE NOT NULL, message TEXT NOT NULL, worker TEXT, token TEXT, expires REAL, done INTEGER NOT NULL DEFAULT 0)"
            )
            conn.execute("BEGIN IMMEDIATE")
            yield conn
    finally:
        conn.close()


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
    )


@router.post("/jobs")
def enqueue(item: Delivery):
    with database() as conn:
        conn.execute(
            "INSERT INTO deliveries(reference,message) VALUES (?,?) ON CONFLICT(reference) DO NOTHING",
            (item.reference, item.message),
        )
        row = conn.execute(
            "SELECT * FROM deliveries WHERE reference=?", (item.reference,)
        ).fetchone()
        if row["message"] != item.message:
            raise HTTPException(409, "该业务编号已用于另一条消息")
        return public(row)


@router.get("/jobs")
def jobs():
    with database() as conn:
        return [
            public(row)
            for row in conn.execute(
                "SELECT * FROM deliveries ORDER BY id DESC LIMIT 100"
            )
        ]


@router.post("/claim")
def claim(item: Lease):
    with database() as conn:
        now = time.time()
        row = conn.execute(
            "SELECT id FROM deliveries WHERE done=0 AND COALESCE(expires,0)<=? ORDER BY id LIMIT 1",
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
        if row["token"] != receipt.token or (
            not row["done"] and row["expires"] <= time.time()
        ):
            raise HTTPException(409, "租约已失效，重新领取后确认")
        conn.execute("UPDATE deliveries SET done=1 WHERE id=?", (job_id,))
        return dict(id=job_id, state="已完成")


# --------------------------------------------------------------------------- #
# 租约时点协议迁移（新旧协议兼容层）
#
# 新能力的规范实现位于 app.lease_time（纯时间核验）与 app.lease_protocol
# （交接状态机、异步补报、凭据续办、下一派发闸门与路由）。这里重导出常用
# 入口，使既有派发模块的调用方/测试可以继续从本模块导入。旧表 deliveries 与
# 上述 enqueue/claim/ack/jobs 行为保持不变，旧接收端仍读到原始时间文本。
# --------------------------------------------------------------------------- #
from app.lease_time import (  # noqa: E402,F401
    INSTANT_OFFSET_PROTOCOL,
    LEGACY_TEXT_PROTOCOL,
    TimePoint,
    canonical_instant,
    evaluate_expiry,
    expiry_verdict,
    is_expired as lease_time_is_expired,
    parse_time_point,
    same_instant,
    to_epoch,
    verify_expiry,
)
from app.lease_protocol import (  # noqa: E402,F401
    CREDENTIAL_PROTOCOL,
    LeaseProtocolService,
    LeaseProtocolService as LeaseTimeProtocolService,
    AdoptRequest as LeaseTimeAdoptRequest,
    ClaimHandoffRequest as ClaimLeaseHandoffRequest,
    ContinuationRequest as LeaseContinuationRequest,
    SupplementRequest as TimeSupplementRequest,
    adopt_lease,
    accept_supplement,
    claim_handoff,
    confirm_handoff,
    get_dispatch_receipt,
    get_handoff,
    get_legacy_times,
    list_dispatch_receipts,
    protocol_info,
    release_due_handoffs,
    release_handoff,
    register_dispatch,
    request_next_dispatch,
    set_protocol_mode,
    submit_continuation,
    submit_supplement,
    verify_supplement,
    lease_protocol_service,
    router as lease_protocol_router,
)