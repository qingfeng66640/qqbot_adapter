"""QQBot Adapter 内部生命周期协调类型。"""
from __future__ import annotations

import asyncio
from contextvars import ContextVar, Token
from dataclasses import dataclass
from enum import Enum
from typing import Any


class LifecyclePhase(str, Enum):
    """插件适配器生命周期阶段。"""

    NEW = "new"
    STARTING = "starting"
    RUNNING = "running"
    STOPPING = "stopping"
    DRAINING = "draining"
    CLOSED = "closed"
    CLOSE_FAILED = "close_failed"


class TerminationReason(str, Enum):
    """网关可供自动恢复策略使用的固定终态原因。"""

    FATAL_CLOSE = "fatal_close"
    INTENT_EXHAUSTED = "intent_exhausted"
    RETRY_EXHAUSTED = "retry_exhausted"
    REQUESTED_STOP = "requested_stop"
    UNEXPECTED_EXIT = "unexpected_exit"


@dataclass(frozen=True, slots=True)
class GatewayTermination:
    """脱敏的网关终态通知。"""

    reason: TerminationReason
    close_code: int | None
    generation: int


@dataclass(slots=True)
class DispatchScope:
    """可失活的派发来源标记，不代表任意子任务所有权。"""

    owner: object
    load_epoch: int
    gateway_generation: int
    origin_listener: asyncio.Task[Any] | None
    active: bool = True


_dispatch_scope: ContextVar[DispatchScope | None] = ContextVar(
    "qqbot_dispatch_scope", default=None
)


def enter_dispatch_scope(
    owner: object,
    load_epoch: int,
    gateway_generation: int,
    origin_listener: asyncio.Task[Any] | None,
) -> tuple[DispatchScope, Token[DispatchScope | None]]:
    """登记一次派发回调，并返回可恢复的上下文令牌。"""
    scope = DispatchScope(
        owner=owner,
        load_epoch=load_epoch,
        gateway_generation=gateway_generation,
        origin_listener=origin_listener,
    )
    return scope, _dispatch_scope.set(scope)


def leave_dispatch_scope(
    scope: DispatchScope,
    token: Token[DispatchScope | None],
) -> None:
    """先失活派发来源，再恢复调用方原有上下文。"""
    scope.active = False
    _dispatch_scope.reset(token)


def current_dispatch_scope() -> DispatchScope | None:
    """获取当前任务继承的派发来源标记。"""
    return _dispatch_scope.get()


def detach_dispatch_scope() -> Token[DispatchScope | None]:
    """清理协调任务显式脱离继承的派发身份。"""
    return _dispatch_scope.set(None)


def restore_dispatch_scope(token: Token[DispatchScope | None]) -> None:
    """恢复清理协调任务创建前的上下文。"""
    _dispatch_scope.reset(token)


@dataclass(slots=True)
class AllocationLease:
    """覆盖整个 BaseAdapter.start 后半段的启动租约。"""

    owner: object
    load_epoch: int
    done: asyncio.Future[None]
    revoked: bool = False


@dataclass(slots=True)
class ShutdownOperation:
    """同一插件运行代次共享的两阶段停止操作。"""

    owner: object
    load_epoch: int
    gateway_generation: int
    resources_result: asyncio.Future[None]
    quiescent_result: asyncio.Future[None]
    resources_error: BaseException | None = None
    quiescent_error: BaseException | None = None
    cleanup_task: Any | None = None

    @property
    def resources_closed(self) -> bool:
        """返回资源屏障是否以成功结算。"""
        return self.resources_result.done() and not self.resources_result.cancelled() and self.resources_error is None

    @property
    def quiescent(self) -> bool:
        """返回最终退栈屏障是否以成功结算。"""
        return self.quiescent_result.done() and not self.quiescent_result.cancelled() and self.quiescent_error is None


def new_shutdown_operation(
    owner: object, load_epoch: int, gateway_generation: int
) -> ShutdownOperation:
    """在当前运行事件循环中创建可失败的停止屏障。"""
    loop = asyncio.get_running_loop()
    return ShutdownOperation(
        owner=owner,
        load_epoch=load_epoch,
        gateway_generation=gateway_generation,
        resources_result=loop.create_future(),
        quiescent_result=loop.create_future(),
    )


RECOVERABLE_TERMINATIONS: frozenset[TerminationReason] = frozenset()
BLOCKING_TERMINATIONS: frozenset[TerminationReason] = frozenset(
    {
        TerminationReason.FATAL_CLOSE,
        TerminationReason.INTENT_EXHAUSTED,
        TerminationReason.RETRY_EXHAUSTED,
        TerminationReason.REQUESTED_STOP,
    }
)


__all__ = [
    "AllocationLease",
    "BLOCKING_TERMINATIONS",
    "DispatchScope",
    "GatewayTermination",
    "LifecyclePhase",
    "RECOVERABLE_TERMINATIONS",
    "ShutdownOperation",
    "TerminationReason",
    "current_dispatch_scope",
    "detach_dispatch_scope",
    "enter_dispatch_scope",
    "leave_dispatch_scope",
    "new_shutdown_operation",
    "restore_dispatch_scope",
]