"""透明的协议观察器与不含机密的审计状态。"""
from __future__ import annotations

import asyncio
import contextvars
import io
import json
import time
from collections import Counter
from pathlib import Path
from typing import Any

from .policy import (
    BudgetExceeded,
    NetworkBudget,
    close_record,
    expected_refresh_delay,
    protocol_record,
)


async def _observe_forward_call(
    original: Any, observation: Any, args: tuple[Any, ...], kwargs: dict[str, Any]
) -> Any:
    """在不改动原调用的情况下先进行观察，并保留其结果或异常。"""
    row = observation(*args, **kwargs)
    try:
        value = await original(*args, **kwargs)
    except BaseException:
        row["completed"] = False
        raise
    row["completed"] = True
    return value


def observing_forward(original: Any, observation: Any) -> Any:
    """返回一个仅转发一次参数的异步包装器。"""
    async def forward(*args: Any, **kwargs: Any) -> Any:
        """观察并等待原操作，不改写参数。"""
        return await _observe_forward_call(original, observation, args, kwargs)

    return forward


def observing_close(original: Any, observation: Any) -> Any:
    """返回一个在正常或异常结束后执行观察的 close 包装器。"""
    async def forward(*args: Any, **kwargs: Any) -> Any:
        """保留真实 close 操作的返回值和抛出的异常。"""
        completed = False
        try:
            value = await original(*args, **kwargs)
            completed = True
            return value
        finally:
            observation(*args, **kwargs)["completed"] = completed

    return forward


async def wait_discovery_window(audit: Any) -> None:
    """为测试工具的证明请求留出间隔，并在每次等待后重新检查生产环境发现请求。"""
    while audit.budget.discovery_times:
        remaining = 65 - (audit.now() - audit.budget.discovery_times[-1])
        if remaining <= 0:
            return
        await asyncio.sleep(remaining)


class Discard(io.TextIOBase):
    """丢弃原始诊断信息，防止异常和令牌被持久化。"""

    def write(self, text: str) -> int:
        """接收并丢弃诊断字节。"""
        return len(text)

    def flush(self) -> None:
        """实现文本流的 flush 接口约定，且不缓冲数据。"""
        return None


class Audit:
    """仅存储允许记录的观察结果，并公开明确的生命周期状态。"""

    def __init__(self, report: dict[str, Any], directory: Path, limits: dict[str, int]) -> None:
        """初始化独立的 epoch、预算、队列和安全报告字段。"""
        self.report = report
        self.directory = Path(directory)
        self.epoch = time.monotonic()
        self.budget = NetworkBudget(limits)
        self.abort = asyncio.Event()
        self.refreshed: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
        self.fetch_context: contextvars.ContextVar[Any] = contextvars.ContextVar(
            "safe_fetch_observation", default=None
        )
        self.manager_numbers: dict[Any, int] = {}
        self.generations: dict[Any, int] = {}
        self.next_generation = 0
        self.maximum_seconds = report["authorized_limits"]["max_seconds"]
        self.previous_due: dict[Any, float] = {}
        self.adapter: Any = None
        self.clients: list[Any] = []
        self.transports: list[Any] = []
        self.sockets: list[Any] = []
        self.gateway_inflight = 0
        self.token_inflight = 0
        self.max_gateway_inflight = 0
        self.max_token_inflight = 0
        self.signal_counts: Counter[str] = Counter()
        self.warning_counts: Counter[str] = Counter()
        self.error_counts: Counter[str] = Counter()
        self.last_ack: float | None = None
        self.last_connected: float | None = None
        self.expected_close = False
        self.soak_start: float | None = None
        self.phase_start = 0.0
        self.socket_generations: dict[int, int] = {}
        report.setdefault("protocol", [])
        report["controlled_recovery_executed"] = False
        report["manual_reconnect_executed"] = False
        report["prior_evidence_not_repeated"] = {
            "controlled_recovery": "historical_evidence_not_repeated",
            "manual_reconnect": "historical_evidence_not_repeated",
        }

    def now(self) -> float:
        """返回从本次审计的单调时钟起点开始经过的秒数。"""
        return round(time.monotonic() - self.epoch, 6)

    def set_phase(self, name: str) -> None:
        """开始测试工具的阶段计时，不改变生产环境计时器。"""
        if name != self.report["phase"]:
            self.phase_start = self.now()
            self.report["phase"] = name

    def protocol_context(self, ws: Any, gateway: Any = None) -> dict[str, Any]:
        """采集有界布尔值和代数，但不保留机密。"""
        manager = self.adapter.token_manager if self.adapter is not None else None
        if gateway is None and self.adapter is not None:
            gateway = self.adapter.gateway
        now = self.now()
        return {
            "phase": self.report["phase"],
            "t": now,
            "phase_t": max(0, now - self.phase_start),
            "wss_generation": self.socket_generations.get(id(ws)),
            "token_generation": self.generations.get(manager),
            "has_session": bool(gateway is not None and gateway._session_id),
        }

    def observe_payload(self, gateway: Any, payload: Any) -> dict[str, Any]:
        """观察传入生产代码的负载，并仅追加其安全标签。"""
        row = protocol_record(
            payload,
            direction="receive",
            **self.protocol_context(gateway._ws, gateway),
        )
        self.report["protocol"].append(row)
        return row

    def observe_send(self, ws: Any, message: Any, *args: Any, **kwargs: Any) -> dict[str, Any]:
        """检查控制帧，不保留序列化后的请求。"""
        payload = None
        if type(message) in (str, bytes, bytearray):
            try:
                payload = json.loads(message)
            except (ValueError, UnicodeError):
                pass
        manager = self.adapter.token_manager if self.adapter is not None else None
        row = protocol_record(
            payload,
            direction="send",
            current_token=manager.access_token if manager is not None else None,
            **self.protocol_context(ws),
        )
        self.report["protocol"].append(row)
        return row

    def observe_close(
        self,
        ws: Any,
        *args: Any,
        boundary: str = "close_return",
        gateway: Any = None,
        **kwargs: Any,
    ) -> dict[str, Any]:
        """仅观察 close_code，不检查 close_reason 或异常。"""
        row = close_record(
            getattr(ws, "close_code", None),
            boundary=boundary,
            **self.protocol_context(ws, gateway),
        )
        self.report["protocol"].append(row)
        return row

    def event(self, kind: str, **safe: Any) -> None:
        """仅追加明确安全的事件字段，不追加自由格式的诊断文本。"""
        self.report["events"].append({"kind": kind, "t": self.now(), **safe})

    def stop_for(self, reason: str) -> None:
        """通知协调器，并关闭后续所有网络通道。"""
        if not self.budget.reason:
            self.budget.reason = reason
        self.abort.set()
        self.event("safety_stop", reason=reason)

    def reserve(self, kind: str) -> None:
        """强制执行端点预算，不改变生产环境的重试时序。"""
        try:
            if self.now() >= self.maximum_seconds - 90:
                self.stop_for("approved_time_window_near_end")
                raise BudgetExceeded("approved_time_window_near_end")
            self.budget.reserve(kind, self.now())
        except BudgetExceeded:
            self.abort.set()
            raise

    def info(self, message: str, *args: Any, **kwargs: Any) -> None:
        """仅识别固定的 READY、RESUMED 和重连里程碑。"""
        if message.startswith("Ready!"):
            self.signal_counts["ready"] += 1
            self.last_connected = self.now()
            self.event("ready")
        elif message == "Resumed 成功！":
            self.signal_counts["resumed"] += 1
            self.last_connected = self.now()
            self.event("resumed")
        elif message.startswith("服务端要求重连"):
            self.signal_counts["server_reconnect"] += 1
            self.event("server_reconnect")

    def debug(self, message: str, *args: Any, **kwargs: Any) -> None:
        """统计自然产生的心跳确认，不合成帧。"""
        if message == "收到心跳 ACK":
            self.signal_counts["heartbeat_ack"] += 1
            self.last_ack = self.now()

    def warning(self, message: str, *args: Any, **kwargs: Any) -> None:
        """对已知警告进行分类，但不保留其原始文本。"""
        if message.startswith("/gateway"):
            label = "gateway_discovery"
        elif message.startswith("WebSocket 连接已关闭"):
            label = "expected_socket_close" if self.expected_close else "unexpected_socket_close"
            self.signal_counts[label] += 1
            self.event(label)
        elif "intents 降级" in message:
            label = "intent_fallback"
        else:
            label = "other_warning"
        self.warning_counts[label] += 1

    def error(self, message: str, *args: Any, **kwargs: Any) -> None:
        """对已知错误进行分类，并忽略异常或堆栈参数。"""
        if message.startswith("Token 刷新失败"):
            label = "token_refresh_failure"
        elif message.startswith("网关连接异常"):
            label = "gateway_connection_error"
        elif message.startswith("鉴权失败"):
            label = "gateway_authentication_error"
        elif message.startswith("等待 READY") or "重连超时" in message:
            label = "readiness_timeout"
        else:
            label = "other_error"
        self.error_counts[label] += 1

    def checkpoint(self) -> None:
        """将已净化的进度写入注入的运行目录。"""
        self.report["elapsed_seconds"] = self.now()
        self.report["signals"] = dict(self.signal_counts)
        self.report["warnings"] = dict(self.warning_counts)
        self.report["errors"] = dict(self.error_counts)
        self.report["budget_used"] = dict(self.budget.counts)
        self.directory.mkdir(parents=True, exist_ok=True)
        (self.directory / "progress.json").write_text(
            json.dumps(self.report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
        )


def observe_token_fetch_result(audit: Audit, manager: Any, natural: bool, value: str) -> dict[str, Any]:
    """为已完成的生产调用记录有界令牌获取元数据。"""
    if manager not in audit.manager_numbers:
        audit.manager_numbers[manager] = len(audit.manager_numbers) + 1
    audit.next_generation += 1
    generation = audit.next_generation
    audit.generations[manager] = generation
    row = {
        "manager": audit.manager_numbers[manager],
        "reason": "natural_refresh" if natural else "startup",
        "t": audit.now(),
        "success": True,
        "generation": generation,
        "token_changed": False,
        "had_prior_token": False,
        "valid": bool(manager.is_token_valid()),
        "completed_t": audit.now(),
    }
    remaining = manager._expires_at - time.time()
    row["effective_remaining_seconds"] = round(remaining, 6)
    delay = expected_refresh_delay(remaining)
    row["expected_delay_seconds"] = delay
    row["next_due_is_observation_estimate"] = True
    if delay is not None:
        audit.previous_due[manager] = audit.now() + delay
        row["next_expected_due_t"] = round(audit.previous_due[manager], 6)
    if natural:
        audit.refreshed.put_nowait(row)
    return row


__all__ = [
    "Audit",
    "Discard",
    "NetworkBudget",
    "BudgetExceeded",
    "observing_close",
    "observing_forward",
    "observe_token_fetch_result",
    "wait_discovery_window",
]
