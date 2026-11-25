"""Offline gateway termination and resource-ownership boundary regressions."""
from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator, Coroutine
from typing import Any
from unittest.mock import AsyncMock

import httpx
import pytest

from src.kernel.concurrency import TaskInfo

from ..src import gateway as gateway_module
from ..src.gateway import GatewayConnection
from ..src.lifecycle import TerminationReason
from .coverage_runtime_support import RuntimeTasks, SocketBoundary, patch_asyncio


@pytest.fixture
async def gateway_tasks(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[RuntimeTasks]:
    """Track real task ownership and isolate framework logging side effects."""
    tasks = RuntimeTasks()
    monkeypatch.setattr(gateway_module, "get_task_manager", lambda: tasks)
    monkeypatch.setattr(gateway_module, "logger", logging.getLogger(__name__))
    try:
        yield tasks
    finally:
        await tasks.close()


@pytest.fixture
async def gateway_client() -> AsyncIterator[httpx.AsyncClient]:
    """Keep every discovery request inside HTTPX's offline transport."""
    async with httpx.AsyncClient(transport=httpx.MockTransport(
        lambda request: httpx.Response(200, json={"url": "wss://gateway.test/ws"}),
    )) as client:
        yield client


def make_gateway(client: httpx.AsyncClient, **options: Any) -> GatewayConnection:
    """Build the real gateway with only token acquisition replaced."""
    return GatewayConnection(
        "offline-app", AsyncMock(return_value="offline-token"), 1 << 25, client,
        **options,
    )


class ClosingSocket(SocketBoundary):
    """Expose the real asynchronous socket-close boundary for cancellation tests."""

    def __init__(self) -> None:
        """Keep close pending until the test's external peer acknowledges it."""
        super().__init__()
        self.closing = asyncio.Event()
        self.release_close = asyncio.Event()
        self.close_calls = 0

    async def close(self) -> None:
        """Wait like a transport close handshake, without swallowing cancellation."""
        self.close_calls += 1
        self.closing.set()
        await self.release_close.wait()
        await super().close()


async def test_termination_callback_generation_and_first_reason_are_stable(
    gateway_client: httpx.AsyncClient, gateway_tasks: RuntimeTasks,
) -> None:
    """Replacing callbacks updates ownership but never overwrites a latched reason."""
    gateway = make_gateway(gateway_client)
    old_notifications = []
    notifications = []
    assert gateway.termination is None
    gateway.set_termination_callback(old_notifications.append, generation=1)
    gateway.set_termination_callback(notifications.append, generation=23)
    gateway._handle_close_code(4012)
    termination = gateway.termination
    assert termination is not None
    assert termination.reason is TerminationReason.FATAL_CLOSE
    assert termination.close_code == 4012
    assert termination.generation == 23
    await gateway.stop(latch_requested=True)
    assert gateway.termination is termination
    assert notifications == [termination]
    assert old_notifications == []
    gateway.set_termination_callback(None, generation=24)
    assert gateway._on_termination is None
    assert gateway_tasks.infos == []


async def test_reentrant_token_provider_stop_does_not_leave_connected_resources(
    monkeypatch: pytest.MonkeyPatch, gateway_client: httpx.AsyncClient,
    gateway_tasks: RuntimeTasks,
) -> None:
    """A supplied token callback may request shutdown before connect returns."""
    gateway = make_gateway(gateway_client)
    socket = SocketBoundary()
    token_calls = 0

    async def token() -> str:
        """Request shutdown from the connection owner, so it must not self-cancel."""
        nonlocal token_calls
        token_calls += 1
        if token_calls == 2:
            await gateway.stop(wait_for_lifecycle=False, latch_requested=True)
        return "offline-token"

    gateway._token_provider = token
    connect = AsyncMock(return_value=socket)
    monkeypatch.setattr(gateway_module.websockets, "connect", connect)
    await gateway.start()
    assert token_calls == 2
    connect.assert_awaited_once()
    assert socket.closed
    assert gateway._ws is None
    assert gateway._start_task is None
    assert gateway._listen_task is None
    assert not gateway._running
    assert gateway.termination.reason is TerminationReason.REQUESTED_STOP
    assert all(info.is_done() for info in gateway_tasks.infos)


async def test_detached_listener_handle_does_not_skip_retry_limit_or_cleanup(
    monkeypatch: pytest.MonkeyPatch, gateway_client: httpx.AsyncClient,
    gateway_tasks: RuntimeTasks,
) -> None:
    """A scheduler returning a handle without a task cannot prevent socket cleanup."""
    gateway = make_gateway(gateway_client, max_reconnect_attempts=1)
    sockets = [SocketBoundary(), SocketBoundary()]
    connect = AsyncMock(side_effect=sockets)
    monkeypatch.setattr(gateway_module.websockets, "connect", connect)
    schedule = gateway_tasks.create_task
    rejected_handles: list[TaskInfo] = []

    def detached_listener(coro: Coroutine[Any, Any, Any], name: str = "") -> TaskInfo:
        """Inject a malformed scheduler result, closing the unowned coroutine."""
        if name != "qqbot_gateway_listen":
            return schedule(coro, name=name)
        coro.close()
        info = TaskInfo(name=name)
        rejected_handles.append(info)
        return info

    async def no_wait(delay: float) -> None:
        """Remove retry timer latency without changing lifecycle flags."""
        assert delay >= 0

    monkeypatch.setattr(gateway_tasks, "create_task", detached_listener)
    patch_asyncio(monkeypatch, gateway_module, sleep=no_wait)
    await gateway.start()
    assert connect.await_count == 2
    assert len(rejected_handles) == 2
    assert all(info.task is None for info in rejected_handles)
    assert all(socket.closed for socket in sockets)
    assert gateway.termination.reason is TerminationReason.RETRY_EXHAUSTED
    assert gateway._listen_task is None
    assert gateway._ws is None
    assert gateway._start_task is None
    assert all(info.is_done() for info in gateway_tasks.infos)


async def test_resource_stop_during_backoff_with_historical_parent_cancellation(
    monkeypatch: pytest.MonkeyPatch, gateway_client: httpx.AsyncClient,
    gateway_tasks: RuntimeTasks,
) -> None:
    """A previously caught cancellation must still allow a stopped retry loop to exit."""
    gateway = make_gateway(gateway_client)
    backoff = asyncio.Event()
    release_timer = asyncio.Event()
    connect = AsyncMock(side_effect=OSError("offline connection failure"))
    monkeypatch.setattr(gateway_module.websockets, "connect", connect)

    async def timer(delay: float) -> None:
        """Hold the actual retry await until shutdown has changed running state."""
        assert delay > 0
        backoff.set()
        await release_timer.wait()

    async def caller_with_caught_cancellation() -> None:
        """Model a caller that has consumed CancelledError without using uncancel."""
        current = asyncio.current_task()
        assert current is not None
        current.cancel("earlier caller cancellation")
        with pytest.raises(asyncio.CancelledError):
            await asyncio.sleep(0)
        assert current.cancelling() == 1
        await gateway.start()

    patch_asyncio(monkeypatch, gateway_module, sleep=timer)
    starter = gateway_tasks.create_task(caller_with_caught_cancellation(), "historical-cancel")
    assert starter.task is not None
    try:
        async with asyncio.timeout(2):
            await backoff.wait()
        await gateway.stop(wait_for_lifecycle=False)
        assert not gateway._running
        assert not starter.is_done()
        assert starter.task.cancelling() == 1
        release_timer.set()
        async with asyncio.timeout(2):
            await starter.task
        assert not starter.task.cancelled()
        assert starter.task.result() is None
        connect.assert_awaited_once()
        assert gateway._start_task is None
        assert gateway._ws is None
        assert not gateway._ready_event.is_set()
    finally:
        release_timer.set()
        await gateway.stop()


async def test_cancelled_socket_discard_keeps_reference_for_a_later_cleanup(
    gateway_client: httpx.AsyncClient, gateway_tasks: RuntimeTasks,
) -> None:
    """Interrupted close must not claim ownership was released before actual close."""
    gateway = make_gateway(gateway_client)
    socket = ClosingSocket()
    gateway._ws = socket
    discard = gateway_tasks.create_task(gateway._discard_ws(), "cancel-discard")
    assert discard.task is not None
    try:
        async with asyncio.timeout(2):
            await socket.closing.wait()
        discard.cancel()
        with pytest.raises(asyncio.CancelledError):
            await discard.task
        assert gateway._ws is socket
        assert not gateway._ws_closed
        assert not socket.closed
    finally:
        socket.release_close.set()
        await gateway.stop()
    assert socket.closed
    assert socket.close_calls == 2
    assert gateway._ws is None
    assert gateway._cleanup_task is None


@pytest.mark.parametrize("attached", [False, True])
async def test_resource_only_stop_accepts_detached_or_completed_heartbeat(
    gateway_client: httpx.AsyncClient, gateway_tasks: RuntimeTasks, attached: bool,
) -> None:
    """The resource-only shutdown stage handles incomplete and completed scheduler state."""
    gateway = make_gateway(gateway_client)
    socket = SocketBoundary()
    gateway._ws = socket
    gateway._running = True
    heartbeat = TaskInfo(name="detached-heartbeat")
    if attached:
        heartbeat = gateway_tasks.create_task(asyncio.sleep(0), "completed-heartbeat")
        assert heartbeat.task is not None
        await heartbeat.task
    gateway._heartbeat_task = heartbeat
    await gateway.stop(wait_for_lifecycle=False)
    assert not gateway._running
    assert socket.closed
    assert gateway._heartbeat_task is heartbeat
    if attached:
        assert heartbeat.task.result() is None
        assert heartbeat.task.cancelling() == 0
    else:
        assert heartbeat.task is None
    await gateway.stop()
    assert gateway._heartbeat_task is None
    assert gateway._ws is None


async def test_old_cleanup_preserves_handles_installed_by_a_new_connection(
    monkeypatch: pytest.MonkeyPatch, gateway_client: httpx.AsyncClient,
    gateway_tasks: RuntimeTasks,
) -> None:
    """Low-level connect/Hello during an old close must retain the new owner references."""
    gateway = make_gateway(gateway_client)
    old_socket = ClosingSocket()
    new_socket = SocketBoundary()
    gateway._ws = old_socket
    cleanup = gateway_tasks.create_task(gateway._cleanup_resources(None), "old-cleanup")
    assert cleanup.task is not None
    monkeypatch.setattr(gateway_module.websockets, "connect", AsyncMock(return_value=new_socket))
    try:
        async with asyncio.timeout(2):
            await old_socket.closing.wait()
        await gateway.connect()
        await gateway._handle_payload({"op": 10, "d": {"heartbeat_interval": 45000}})
        listener, heartbeat = gateway._listen_task, gateway._heartbeat_task
        assert listener is not None and heartbeat is not None
        old_socket.release_close.set()
        async with asyncio.timeout(2):
            await cleanup.task
        assert old_socket.closed
        assert gateway._ws is new_socket
        assert gateway._listen_task is listener
        assert gateway._heartbeat_task is heartbeat
        assert not new_socket.closed
        assert not gateway._ready_event.is_set()
    finally:
        old_socket.release_close.set()
        await gateway.stop()
        # The injected transport remains the fixture's resource even if ownership
        # flags from the preceding generation prevent a second gateway close.
        await new_socket.close()
    assert new_socket.closed
    assert all(info.is_done() for info in gateway_tasks.infos)
