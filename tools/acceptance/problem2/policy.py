"""纯问题 2 策略、有限观测与网络预算。

本模块刻意不执行文件系统、凭据、子进程或网络操作。运行时代码导入这些函数，
并在函数外应用自身注入的边界。
"""
from __future__ import annotations

import math
from collections import Counter
from typing import Any

from websockets.frames import CloseCode

PHASES = frozenset(
    {
        "initialize",
        "initial_start",
        "initial_start_unload",
        "quick_restart_wait",
        "quick_restart",
        "quick_restart_unload",
        "paced_restart_wait",
        "paced_restart",
        "continuous_soak",
        "natural_refresh_authentication_proof",
        "final_cleanup",
    }
)
OP_LABELS = {
    0: "DISPATCH_OTHER",
    1: "HEARTBEAT",
    2: "IDENTIFY",
    6: "RESUME",
    7: "RECONNECT",
    9: "OP9",
    10: "HELLO",
    11: "HEARTBEAT_ACK",
}
_VALID_CLOSE_CODES = {
    1000,
    1001,
    1002,
    1003,
    1005,
    1006,
    1007,
    1008,
    1009,
    1010,
    1011,
    1012,
    1013,
    1014,
    1015,
}


class BudgetExceeded(RuntimeError):
    """已批准的网络额度不足以安全地处理另一个请求。"""


class NetworkBudget:
    """拒绝超出预算的操作，同时不延迟生产重试。"""

    def __init__(self, limits: dict[str, int]) -> None:
        """复制按类型批准的总额度，并开始空的观测记录。"""
        self.limits = dict(limits)
        self.counts: Counter[str] = Counter()
        self.discovery_times: list[float] = []
        self.reason: str | None = None

    def reserve(self, kind: str, now: float) -> None:
        """在网络边界计数，并强制执行发现请求的滚动限制。"""
        if self.reason:
            raise BudgetExceeded(self.reason)
        if kind not in self.limits or self.counts[kind] >= self.limits[kind]:
            self.reason = "total_budget_exhausted_" + (kind if kind in self.limits else "unapproved")
        elif kind == "discovery" and sum(now - stamp < 60 for stamp in self.discovery_times) >= 2:
            self.reason = "rolling_discovery_limit_would_be_exceeded"
        if self.reason:
            raise BudgetExceeded(self.reason)
        self.counts[kind] += 1
        if kind == "discovery":
            self.discovery_times.append(now)


def number(value: Any) -> int | None:
    """仅保留有界的数值响应字段，绝不保留原始错误文本。"""
    if type(value) is int:
        return value if abs(value) <= 2**53 - 1 else None
    if isinstance(value, str) and value.isascii() and value.isdecimal() and len(value) <= 16:
        parsed = int(value)
        return parsed if parsed <= 2**53 - 1 else None
    return None


def _valid_limits(
    minimum: int,
    maximum: int,
    wss: int,
    discovery: int,
    token: int,
    *,
    max_wss: int,
    max_discovery: int,
    max_token: int,
) -> bool:
    """应用共享的时间边界和调用方选择的端点预算允许列表。"""
    return (
        all(type(value) is int for value in (minimum, maximum, wss, discovery, token))
        and 14400 <= minimum <= maximum - 180
        and maximum <= 21600
        and 0 < wss <= max_wss
        and 0 < discovery <= max_discovery
        and 0 < token <= max_token
    )


def valid_limits(minimum: int, maximum: int, wss: int, discovery: int, token: int) -> bool:
    """应用原始实时探针的 8/10/12 端点预算允许列表。"""
    return _valid_limits(
        minimum,
        maximum,
        wss,
        discovery,
        token,
        max_wss=8,
        max_discovery=10,
        max_token=12,
    )


def followup_valid_limits(
    minimum: int, maximum: int, wss: int, discovery: int, token: int
) -> bool:
    """应用经审查的后续流程 32/40/24 端点预算允许列表。"""
    return _valid_limits(
        minimum,
        maximum,
        wss,
        discovery,
        token,
        max_wss=32,
        max_discovery=40,
        max_token=24,
    )


def expected_refresh_delay(remaining: Any) -> float | None:
    """估算生产代码获取数据后的等待时间，不调度任务也不修改时钟。"""
    if (
        type(remaining) not in (int, float)
        or not -(2**53) < remaining < 2**53
        or not math.isfinite(remaining)
    ):
        return None
    if remaining <= 60:
        return max(min(remaining / 2, 30), 1)
    return max(remaining - 60, 1)


def bounded_integer(value: Any, minimum: int, maximum: int) -> int | None:
    """仅接受精确整数，排除布尔值和字符串形式的伪整数。"""
    return value if type(value) is int and minimum <= value <= maximum else None


def close_code(value: Any) -> int | None:
    """仅保留合法的观测关闭状态，包括本地 1005/1006/1015。"""
    if isinstance(value, CloseCode):
        value = int(value)
    value = bounded_integer(value, 1000, 4999)
    if value in _VALID_CLOSE_CODES:
        return value
    return value if value is not None and 3000 <= value <= 4999 else None


def safe_time(value: Any) -> float | None:
    """保留有界的一日观测窗口内的有限相对时间。"""
    if type(value) in (int, float) and math.isfinite(value) and 0 <= value <= 86400:
        return round(value, 6)
    return None


def protocol_context(
    *,
    phase: Any,
    t: Any,
    phase_t: Any,
    wss_generation: Any,
    token_generation: Any,
    has_session: Any,
) -> dict[str, Any]:
    """仅允许保留元数据，不保留会话、序列号、令牌或上游文本。"""
    return {
        "phase": phase if type(phase) is str and phase in PHASES else "unknown",
        "t": safe_time(t),
        "phase_t": safe_time(phase_t),
        "wss_generation": bounded_integer(wss_generation, 1, 32),
        "token_generation": bounded_integer(token_generation, 1, 24),
        "has_session": has_session if type(has_session) is bool else None,
    }


def protocol_record(
    payload: Any,
    *,
    direction: Any,
    current_token: Any = None,
    **context: Any,
) -> dict[str, Any]:
    """将真实帧压缩为固定控制标签，并记录与当前令牌的相等性。"""
    row = protocol_context(**context)
    row["direction"] = (
        direction
        if type(direction) is str and direction in ("receive", "send")
        else "unknown"
    )
    op = bounded_integer(payload.get("op"), 0, 255) if type(payload) is dict else None
    label = OP_LABELS.get(op, "OTHER_OP" if op is not None else "INVALID_OP")
    if op == 0:
        event = payload.get("t")
        if type(event) is str and event in ("READY", "RESUMED"):
            label = event
    row.update(op=op, label=label)
    if type(direction) is str and direction == "send" and op in (2, 6):
        body = payload.get("d")
        row["token_current"] = (
            type(body) is dict
            and type(current_token) is str
            and bool(current_token)
            and type(body.get("token")) is str
            and body["token"] == "QQBot " + current_token
        )
    return row


def close_record(value: Any, *, boundary: str, **context: Any) -> dict[str, Any]:
    """仅观测数字关闭状态，绝不保留原因或异常文本。"""
    row = protocol_context(**context)
    row.update(
        label="CLOSE",
        close_code=close_code(value),
        boundary=(
            boundary
            if type(boundary) is str and boundary in ("listener_exit", "close_return")
            else "unknown"
        ),
    )
    return row


def resource_trend(samples: list[dict[str, Any]]) -> dict[str, Any]:
    """描述预热后的稳定阶段，不将单次内存峰值视为泄漏。"""
    stable = [sample for sample in samples if sample.get("soak_seconds", 0) >= 900]
    result: dict[str, Any] = {"steady_samples": len(stable)}
    for key in ("rss_bytes", "private_bytes", "handles", "active_tasks", "open_wss", "pool_connections"):
        points = [
            (sample["soak_seconds"], sample[key])
            for sample in stable
            if type(sample.get(key)) in (int, float) and math.isfinite(sample[key])
        ]
        if not points:
            result[key] = {"available": False}
            continue
        values = [value for _, value in points]
        chunk = max(1, len(values) // 4)

        def median(items: list[float]) -> float:
            """计算确定性中位数，不依赖可选依赖项。"""
            ordered = sorted(items)
            half = len(ordered) // 2
            return (ordered[half] + ordered[~half]) / 2

        first = median(values[:chunk])
        last = median(values[-chunk:])
        epochs = [median(values[index : index + chunk]) for index in range(0, len(values), chunk)]
        growth = last - first
        sustained = len(epochs) >= 4 and all(
            later > earlier for earlier, later in zip(epochs, epochs[1:])
        )
        threshold = (
            max(16 * 1024 * 1024, first * 0.25)
            if key.endswith("bytes")
            else (32 if key == "handles" else 2)
        )
        result[key] = {
            "available": True,
            "min": min(values),
            "max": max(values),
            "first_quartile_median": first,
            "last_quartile_median": last,
            "median_growth": growth,
            "epoch_medians": epochs,
            "nondecreasing_epochs": all(
                later >= earlier for earlier, later in zip(epochs, epochs[1:])
            ),
            "sustained_strict_growth": sustained,
            "sustained_growth_review_required": growth > threshold,
        }
    result["review_required"] = any(
        value.get("sustained_growth_review_required", False)
        for value in result.values()
        if isinstance(value, dict)
    )
    return result


def discovery_authentication_proved(
    calls: list[dict[str, Any]], generation: int, refresh_generation: int
) -> bool:
    """要求真实的请求头身份，而不仅是管理器代数元数据。"""
    if len(calls) != 1:
        return False
    row = calls[0]
    return (
        row.get("request_shape_valid") is True
        and row.get("status") == 200
        and not row.get("business_error")
        and row.get("gateway_url_present") is True
        and row.get("token_generation") == generation == refresh_generation
    )
