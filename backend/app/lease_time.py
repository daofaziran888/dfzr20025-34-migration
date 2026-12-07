"""租约时点协议核心：无时区文本与明确偏移时刻的解析、等价与到期核验。

租约时点正在从「无时区的领取/到期文本」（例如 ``2026-11-01 09:05``、
``2026-11-15``）迁移到「可以精确定位时刻的协议」（RFC3339/ISO8601 带明确
偏移，例如 ``2026-11-15T17:00:00+08:00``、``2026-11-15T09:00:00Z``）。

本模块只做无副作用的时间判定，所有原始文本都按原样保留：

1. 只有带明确偏移（``+08:00`` / ``Z``）或本身就是绝对 epoch 的值才能定位唯一时刻；
2. 两个不同偏移表示的同一时刻（``17:00+08:00`` 与 ``09:00Z``）必须得到相同核验；
3. 缺时区依据的存量文本（naive 日期时间、仅日期、空白、占位符）一律判为
   ``unknown``，绝不按 UTC 或猜测的站点时区误判已经到期；
4. 空白值永远不能释放任何租约。
"""
from __future__ import annotations

import re
import time as _time
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from typing import Any

#: 旧协议：数据库里既有的无时区原始文本。
LEGACY_TEXT_PROTOCOL = "legacy-text/v1"
#: 新协议：带明确偏移、可精确定位时刻的文本。
INSTANT_OFFSET_PROTOCOL = "instant-offset/v2"

#: 旧记录里常见的非时间占位文本，一律视为「没有可用时点」而不是某个时刻。
BLANK_TOKENS = {
    "", "—", "–", "-", "－", "―", "·", "暂无", "未知", "待定", "待确认",
    "待领取", "待计算", "待分配", "未回执", "无", "n/a", "na", "null", "none",
    "undefined",
}

# 2026年11月15日 17:00 / 2026年11月15日
_CN_DATE_RE = re.compile(
    r"^\s*(\d{4})\s*年\s*(\d{1,2})\s*月\s*(\d{1,2})\s*日?"
    r"(?:\s*(\d{1,2})\s*时(?:\s*(\d{1,2})\s*分?)?)?\s*$"
)
_DATE_ONLY_RE = re.compile(r"^(\d{4})[-/\.](\d{1,2})[-/\.](\d{1,2})$")
_NAIVE_DT_RE = re.compile(
    r"^(\d{4})[-/\.](\d{1,2})[-/\.](\d{1,2})[ T\s]+"
    r"(\d{1,2}):(\d{2})(?::(\d{2})(?:\.(\d+))?)?\s*$"
)
_EPOCH_SECONDS_RE = re.compile(r"^\d{10}(?:\.\d+)?$")
_EPOCH_MILLIS_RE = re.compile(r"^\d{13}$")
_OFFSET_NO_COLON_RE = re.compile(r"([+-]\d{2})(\d{2})$")


def current_time() -> float:
    """当前 epoch 秒；测试可 patch 本函数或向核验函数显式传入 ``now``。"""
    return _time.time()


@dataclass(frozen=True)
class TimePoint:
    """一个租约时点的解析结果。

    ``kind`` 取值：

    * ``instant``：有可靠时区依据，``instant`` 为 UTC epoch 秒；
    * ``naive``：本地日期时间但缺少偏移，不能定位唯一时刻；
    * ``date``：只有站点当地日期，连时刻都没有；
    * ``blank``：空白或占位文本；
    * ``invalid``：无法识别的文本。
    """

    raw: Any
    kind: str
    instant: float | None = None
    offset_minutes: int | None = None
    reliable: bool = False
    canonical: str | None = None
    wall: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    def __getitem__(self, key: str) -> Any:
        return self.to_dict()[key]

    def get(self, key: str, default: Any = None) -> Any:
        return self.to_dict().get(key, default)


def _normalize_offset_suffix(text: str) -> str:
    """把 ``+0800`` 之类的偏移补成 ``+08:00``，并把结尾的 Z 换成 +00:00。"""
    text = text.strip()
    if text.endswith(("Z", "z")):
        return text[:-1] + "+00:00"
    # 仅处理末尾的 HHMM 偏移（前面是日期时间）。
    match = re.search(r"([+-]\d{4})$", text)
    if match:
        suffix = match.group(1)
        text = text[: -len(suffix)] + f"{suffix[:3]}:{suffix[3:]}"
    return text


def parse_time_point(value: Any) -> TimePoint:
    """把任意租约时点值解析为 :class:`TimePoint`，永不抛异常。"""
    if value is None:
        return TimePoint(raw=value, kind="blank")

    # 数值（int/float）本身就是绝对 epoch，属于可靠时刻。
    if isinstance(value, bool):
        return TimePoint(raw=value, kind="invalid")
    if isinstance(value, (int, float)):
        epoch = float(value)
        return TimePoint(
            raw=value, kind="instant", instant=epoch, offset_minutes=0,
            reliable=True,
            canonical=datetime.fromtimestamp(epoch, tz=timezone.utc).isoformat(),
            wall=datetime.fromtimestamp(epoch).strftime("%Y-%m-%d %H:%M:%S"),
        )

    raw = str(value)
    text = raw.strip()
    if text.lower() in BLANK_TOKENS or text in BLANK_TOKENS:
        return TimePoint(raw=raw, kind="blank")

    # 纯数字字符串：按 epoch 秒/毫秒处理。
    if _EPOCH_SECONDS_RE.match(text):
        epoch = float(text)
        return TimePoint(
            raw=raw, kind="instant", instant=epoch, offset_minutes=0, reliable=True,
            canonical=datetime.fromtimestamp(epoch, tz=timezone.utc).isoformat(),
        )
    if _EPOCH_MILLIS_RE.match(text):
        epoch = int(text) / 1000.0
        return TimePoint(
            raw=raw, kind="instant", instant=epoch, offset_minutes=0, reliable=True,
            canonical=datetime.fromtimestamp(epoch, tz=timezone.utc).isoformat(),
        )

    # 中文日期（可带本地时分，但没有时区）。
    cn = _CN_DATE_RE.match(text)
    if cn:
        year, month, day = (int(cn.group(i)) for i in (1, 2, 3))
        if cn.group(4) is None:
            wall = f"{year:04d}-{month:02d}-{day:02d}"
            return TimePoint(raw=raw, kind="date", wall=wall)
        hour = int(cn.group(4))
        minute = int(cn.group(5) or 0)
        wall = f"{year:04d}-{month:02d}-{day:02d} {hour:02d}:{minute:02d}"
        return TimePoint(raw=raw, kind="naive", wall=wall)

    # 统一分隔符后尝试 ISO 解析（含显式偏移）。
    candidate = text.replace("年", "-").replace("月", "-").replace("日", "")
    candidate = candidate.replace("/", "-").replace(".", "-")
    candidate = _normalize_offset_suffix(candidate)
    # 日期与时间之间的空格在 fromisoformat 中可接受；这里统一成 T 更稳妥。
    candidate_iso = re.sub(r"^(\d{4}-\d{2}-\d{2})\s+", r"\1T", candidate)

    try:
        parsed = datetime.fromisoformat(candidate_iso)
    except ValueError:
        parsed = None

    if parsed is not None:
        if parsed.tzinfo is not None:
            instant = parsed.timestamp()
            offset = int(parsed.utcoffset().total_seconds() // 60)  # type: ignore[union-attr]
            return TimePoint(
                raw=raw, kind="instant", instant=instant, offset_minutes=offset,
                reliable=True, canonical=parsed.isoformat(),
                wall=parsed.replace(tzinfo=None).strftime("%Y-%m-%d %H:%M:%S"),
            )
        wall = parsed.strftime("%Y-%m-%d %H:%M:%S") if (parsed.hour or parsed.minute or parsed.second) else parsed.strftime("%Y-%m-%d")
        kind = "date" if wall == parsed.strftime("%Y-%m-%d") else "naive"
        return TimePoint(raw=raw, kind=kind, wall=wall)

    # 仅日期（例如旧派发端只登记站点当地日期 ``2026-11-15``）。
    date_only = _DATE_ONLY_RE.match(text.replace("/", "-").replace(".", "-"))
    if date_only:
        year, month, day = (int(date_only.group(i)) for i in (1, 2, 3))
        return TimePoint(
            raw=raw, kind="date", wall=f"{year:04d}-{month:02d}-{day:02d}"
        )

    naive = _NAIVE_DT_RE.match(text.replace("/", "-").replace(".", "-"))
    if naive:
        year, month, day = (int(naive.group(i)) for i in (1, 2, 3))
        hour, minute = int(naive.group(4)), int(naive.group(5))
        second = int(naive.group(6) or 0)
        wall = f"{year:04d}-{month:02d}-{day:02d} {hour:02d}:{minute:02d}:{second:02d}"
        return TimePoint(raw=raw, kind="naive", wall=wall)

    return TimePoint(raw=raw, kind="invalid")


# 几个语义化别名，方便不同调用习惯的测试/集成方使用。
def parse_time(value: Any) -> dict[str, Any]:
    """解析并返回字典形式的 :class:`TimePoint`。"""
    return parse_time_point(value).to_dict()


def parse_timestamp(value: Any) -> TimePoint:
    """``parse_time_point`` 的别名。"""
    return parse_time_point(value)


def to_epoch(value: Any) -> float | None:
    """可靠时刻返回 UTC epoch 秒；无时区依据返回 ``None``（绝不猜测）。"""
    point = parse_time_point(value)
    return point.instant if point.reliable else None


def instant_of(value: Any) -> float | None:
    """``to_epoch`` 的别名。"""
    return to_epoch(value)


def is_reliable_instant(value: Any) -> bool:
    """该值是否具备可靠时区依据、可以精确定位时刻。"""
    return parse_time_point(value).reliable


def same_instant(left: Any, right: Any) -> bool:
    """两个时点是否表示同一绝对时刻。

    任一侧缺少可靠时区依据时返回 ``False``——不能把 naive 文本拿来做时刻等价。
    """
    a = parse_time_point(left)
    b = parse_time_point(right)
    if not (a.reliable and b.reliable and a.instant is not None and b.instant is not None):
        return False
    return abs(a.instant - b.instant) < 1e-6


#: 中文核验结论。
VERDICT_LABELS = {
    "expired": "已到期",
    "active": "未到期",
    "unknown": "时区依据不足，无法核验到期",
}


def evaluate_expiry(value: Any, now: float | None = None) -> dict[str, Any]:
    """核验一个租约到期时点在 ``now``（默认当前时间）下的状态。

    返回的字典同时提供多组常用键名，便于调用方与测试断言：

    * ``verdict``/``status``/``state``/``decision``：
      ``expired`` / ``active`` / ``unknown``；
    * ``expired``：可靠时刻下为 ``True``/``False``，时区依据不足时为 ``None``；
    * ``is_expired``：仅在确实成立的到期时为 ``True``（未知一律 ``False``）；
    * ``established``/``decided``：是否存在确实成立的到期决定。
    """
    current = current_time() if now is None else float(now)
    point = parse_time_point(value)
    info = point.to_dict()

    if point.kind == "instant" and point.instant is not None:
        expired = point.instant <= current
        verdict = "expired" if expired else "active"
        reason = "带明确偏移的时刻已按 UTC 统一核验"
        protocol = INSTANT_OFFSET_PROTOCOL
        established = True
    else:
        expired = None
        verdict = "unknown"
        protocol = LEGACY_TEXT_PROTOCOL
        if point.kind == "blank":
            reason = "到期时间为空或占位值，不能据此释放租约"
        elif point.kind == "date":
            reason = "只有站点当地日期、缺少时刻与时区依据，不能判定到期"
        elif point.kind == "naive":
            reason = "本地时刻缺少时区偏移，不能按 UTC 或猜测时区判定到期"
        else:
            reason = "到期时间无法解析且没有可靠时区依据"
        established = False

    return {
        **info,
        "protocol": protocol,
        "now": current,
        "verdict": verdict,
        "status": verdict,
        "state": verdict,
        "decision": verdict,
        "label": VERDICT_LABELS[verdict],
        "expired": expired,
        "is_expired": expired is True,
        "active": expired is False,
        "reliable": point.reliable,
        "established": established,
        "decided": established,
        "reason": reason,
    }


def verify_expiry(value: Any, now: float | None = None) -> dict[str, Any]:
    """``evaluate_expiry`` 的语义化别名（到期核验）。"""
    return evaluate_expiry(value, now=now)


def check_expiry(value: Any, now: float | None = None) -> dict[str, Any]:
    """``evaluate_expiry`` 的别名。"""
    return evaluate_expiry(value, now=now)


def expiry_verdict(value: Any, now: float | None = None) -> str:
    """只返回核验结论码：``expired`` / ``active`` / ``unknown``。"""
    return evaluate_expiry(value, now=now)["verdict"]


def is_expired(value: Any, now: float | None = None) -> bool:
    """安全到期判定：只有带可靠偏移且确实已到时刻才返回 ``True``。

    缺少时区依据的存量租约（naive 文本、仅日期、空白）永远返回 ``False``，
    从而不会被误判到期或被空白值释放。
    """
    return evaluate_expiry(value, now=now)["expired"] is True


def canonical_instant(value: Any) -> str | None:
    """返回可靠时刻的 UTC RFC3339（``Z`` 结尾）；不可靠返回 ``None``。"""
    point = parse_time_point(value)
    if not point.reliable or point.instant is None:
        return None
    return (
        datetime.fromtimestamp(point.instant, tz=timezone.utc)
        .isoformat()
        .replace("+00:00", "Z")
    )


# 更多语义化别名，兼容不同调用习惯。
parse_lease_time = parse_time_point
parse_time_value = parse_time_point
parse_lease_time_text = parse_time
verify_lease_expiry = evaluate_expiry
check_lease_expiry = evaluate_expiry
lease_expiry_verdict = expiry_verdict
is_lease_expired = is_expired
