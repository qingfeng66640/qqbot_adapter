"""Offline gateway lifecycle regressions using an isolated real TaskManager."""
from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator, Coroutine
from types import SimpleNamespace
from typing import Any

import httpx
import pytest

from src.kernel.concurrency import TaskManager

from ..src import gateway as gateway_module
from ..src.gateway import GatewayConnection


class LifecycleSocket:
    """Synthetic socket with explicit receive and asynchronous close barriers."""

    def __init__(self, *, ready: bool = True) -> None:
        """Queue a real Hello/READY exchange without opening any transport."""
        self.messages: asyncio.Queue[str | Exception | None] = asyncio.Queue()
        self.close_started = asyncio.Event()
        self.release_close = asyncio.Event()
        self.release_close.set()
        self.close_finished = asyncio.Event()
        self.close_cancelled = False
        self.close_calls = 0
        self.sent: list[dict[str, Any]] = []
        self.messages.put_nowait(json.dumps({"op": 10, "d": {"heartbeat_interval": 120000}}))
        if ready:
            self.messages.put_nowait(json.dumps({
                "op": 0, "s": 7, "t": "READY",
                "d": {"session_id": "session", "user": {"id": "bot"}},
            }))

    def __aiter__(self) -> LifecycleSocket:
        """Expose the socket itself as the asynchronous message iterator."""
        return self

    async def __anext__(self) -> str:
        """Receive a queued frame, peer EOF, or synthetic transport exception."""
        message = await self.messages.get()
        if message is None:
            raise StopAsyncIteration
        if isinstance(message, Exception):
            raise message
        return message

    async def send(self, payload: str) -> None:
        """Record Identify, Resume, and heartbeat frames locally."""
        self.sent.append(json.loads(payload))

    async def close(self) -> None:
        """Record cancellation separately from a completed asynchronous close."""
        self.close_calls += 1
        self.close_started.set()
        try:
            await self.release_close.wait()
        except asyncio.CancelledError:
            self.close_cancelled = True
            raise
        self.close_finished.set()
        self.messages.put_nowait(None)


class LifecycleHarness:
    """Own the gateway, fake sockets, and independently managed real tasks."""

    def __init__(self, client: httpx.AsyncClient, manager: TaskManager) -> None:
        """Build one gateway with deterministic offline boundaries."""
        self.manager = manager
        self.gateway = GatewayConnection(
            "app", self.token, 1 << 25, client, reconnect_interval=0,
            max_reconnect_attempts=1,
        )
        self.sockets = [LifecycleSocket()]
        self.connect_calls = 0
        self.reconnect_clean: list[bool] = []

    async def token(self) -> str:
        """Supply a synthetic token without consulting the application."""
        return "offline-token"

    async def connect(self, url: str, **kwargs: Any) -> LifecycleSocket:
        """Check the previous connection is fully retired before returning another."""
        if self.connect_calls:
            self.reconnect_clean.append(
                self.sockets[self.connect_calls - 1].close_finished.is_set()
                and self.gateway._ws is None
                and self.gateway._listen_task is None
                and self.gateway._heartbeat_task is None
            )
        attempt = self.connect_calls
        self.connect_calls += 1
        return self.sockets[attempt]

    def task(self, coro: Coroutine[Any, Any, None], name: str) -> asyncio.Task[None]:
        """Schedule all test and production background work through TaskManager."""
        info = self.manager.create_task(coro, name=name)
        assert info.task is not None
        return info.task

    async def start_ready(self) -> asyncio.Task[None]:
        """Start the actual gateway and wait at its authenticated-ready barrier."""
        runner = self.task(self.gateway.start(), "gateway-parent")
        await asyncio.wait_for(self.gateway._ready_event.wait(), timeout=1)
        return runner

    def assert_clean(self, *, sockets: bool = True) -> None:
        """Verify resource completion before fixture teardown can hide a leak."""
        assert not self.gateway._running
        assert not self.gateway._ready_event.is_set()
        assert self.gateway._ws is None
        assert self.gateway._heartbeat_task is None
        assert self.gateway._listen_task is None
        assert getattr(self.gateway, "_start_task", None) is None
        assert getattr(self.gateway, "_cleanup_task", None) is None
        assert self.manager.get_active_tasks() == []
        if sockets:
            assert all(socket.close_finished.is_set() for socket in self.sockets)


@pytest.fixture
async def lifecycle(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[LifecycleHarness]:
    """Keep all HTTP, websocket, task, and teardown ownership local to one test."""
    manager = TaskManager(process_workers=1)

    def respond(request: httpx.Request) -> httpx.Response:
        """Serve gateway discovery entirely in process."""
        return httpx.Response(200, json={"url": "wss://offline.invalid/ws"})

    def get_manager() -> TaskManager:
        """Return the isolated real manager used by this test."""
        return manager

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        harness = LifecycleHarness(client, manager)
        monkeypatch.setattr(gateway_module, "get_task_manager", get_manager)
        monkeypatch.setattr(gateway_module.websockets, "connect", harness.connect)
        try:
            yield harness
        finally:
            for socket in harness.sockets:
                socket.release_close.set()
            tasks = [info.task for info in manager.get_active_tasks() if info.task is not None]
            for task in tasks:
                if not task.cancelling():
                    task.cancel()
            if tasks:
                await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True), timeout=2)
            manager.shutdown_process_pool(wait=True, cancel_futures=True)


async def join(task: asyncio.Task[None]) -> None:
    """Bound completion waits without canceling the resource owner on timeout."""
    try:
        await asyncio.wait_for(asyncio.shield(task), timeout=1)
    except asyncio.CancelledError:
        assert task.done() and task.cancelled()


async def test_parent_cancel_while_listening_finishes_close_despite_recancel(
    lifecycle: LifecycleHarness,
) -> None:
    """Parent cancellation must not lose the socket or interrupt final close twice."""
    socket = lifecycle.sockets[0]
    socket.release_close.clear()
    runner = await lifecycle.start_ready()
    runner.cancel()
    try:
        await asyncio.wait_for(socket.close_started.wait(), timeout=1)
        assert not runner.done()
        runner.cancel()
        await asyncio.sleep(0)
        assert not socket.close_cancelled
    finally:
        socket.release_close.set()
    await join(runner)
    assert socket.close_calls == 1
    lifecycle.assert_clean()


async def test_parent_cancel_during_backoff_keeps_completed_round_clean(
    lifecycle: LifecycleHarness, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Canceling the retry sleep must reset running as well as per-round resources."""
    backoff = asyncio.Event()

    async def sleep(delay: float) -> None:
        """Block only reconnect timing, leaving the real heartbeat sleep intact."""
        current = asyncio.current_task()
        if current is not None and current.get_name() == "qqbot_gateway_heartbeat":
            await asyncio.sleep(delay)
        else:
            backoff.set()
            await asyncio.Event().wait()

    monkeypatch.setattr(gateway_module, "asyncio", SimpleNamespace(**(vars(asyncio) | {"sleep": sleep})))
    runner = await lifecycle.start_ready()
    lifecycle.sockets[0].messages.put_nowait(None)
    await asyncio.wait_for(backoff.wait(), timeout=1)
    runner.cancel()
    await join(runner)
    assert lifecycle.gateway.session_id == "session"
    assert lifecycle.gateway.last_seq == 7
    lifecycle.assert_clean()


@pytest.mark.parametrize("exit_mode", ["eof", "iterator_error", "listener_error"])
async def test_reconnect_retires_each_round_before_replacing_socket(
    lifecycle: LifecycleHarness, monkeypatch: pytest.MonkeyPatch, exit_mode: str,
) -> None:
    """Normal and exceptional listener exits retire every socket and child task."""
    lifecycle.sockets.append(LifecycleSocket())
    original_listen = lifecycle.gateway._listen_loop

    async def listen() -> None:
        """Inject an escaped listener error after exercising the actual protocol loop."""
        await original_listen()
        raise RuntimeError("listener failed")

    if exit_mode == "listener_error":
        monkeypatch.setattr(lifecycle.gateway, "_listen_loop", listen)
    for socket in lifecycle.sockets:
        socket.messages.put_nowait(OSError("transport failed") if exit_mode == "iterator_error" else None)
    runner = lifecycle.task(lifecycle.gateway.start(), "gateway-parent")
    await join(runner)
    assert lifecycle.connect_calls == 2
    assert lifecycle.reconnect_clean == [True]
    assert lifecycle.gateway.session_id == "session"
    assert lifecycle.sockets[1].sent[0]["op"] == 6
    lifecycle.assert_clean()


async def test_connect_partial_failure_closes_socket_and_both_children(
    lifecycle: LifecycleHarness, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A connect exception after socket/listener creation cannot bypass cleanup."""
    lifecycle.sockets.append(LifecycleSocket())
    original_connect = lifecycle.gateway.connect

    async def connect() -> None:
        """Fail only after the actual connect and handshake have allocated children."""
        await original_connect()
        await lifecycle.gateway._ready_event.wait()
        raise OSError("partial connection failure")

    monkeypatch.setattr(lifecycle.gateway, "connect", connect)
    runner = lifecycle.task(lifecycle.gateway.start(), "gateway-parent")
    await join(runner)
    assert lifecycle.connect_calls == 2
    assert lifecycle.reconnect_clean == [True]
    lifecycle.assert_clean()


async def test_max_reconnect_exhaustion_resets_running_without_external_stop(
    lifecycle: LifecycleHarness, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Failure before socket creation still leaves the gateway fully stopped."""
    attempts = 0

    async def connect(url: str, **kwargs: Any) -> LifecycleSocket:
        """Count synthetic connection failures without opening a socket."""
        nonlocal attempts
        attempts += 1
        raise OSError("offline")

    monkeypatch.setattr(gateway_module.websockets, "connect", connect)
    lifecycle.gateway._max_reconnect_attempts = 2
    runner = lifecycle.task(lifecycle.gateway.start(), "gateway-parent")
    await join(runner)
    assert attempts == 3
    lifecycle.assert_clean(sockets=False)


@pytest.mark.parametrize("failed", [False, True])
async def test_stop_releases_done_children_and_preserves_unrelated_tasks(
    lifecycle: LifecycleHarness, failed: bool,
) -> None:
    """Done/failed children are detached; repeated stop never cancels other owners."""
    release_unrelated = asyncio.Event()
    unrelated = lifecycle.task(release_unrelated.wait(), "unrelated-owner")

    async def child() -> None:
        """Complete with an optional stored exception before stop sees the handle."""
        if failed:
            raise RuntimeError("already failed")

    gateway = lifecycle.gateway
    gateway._heartbeat_task = lifecycle.manager.create_task(child(), name="finished-heartbeat")
    gateway._listen_task = lifecycle.manager.create_task(child(), name="finished-listener")
    children = [gateway._heartbeat_task.task, gateway._listen_task.task]
    await asyncio.gather(*children, return_exceptions=True)
    gateway._ws = lifecycle.sockets[0]
    gateway._running = True
    gateway._ready_event.set()
    await gateway.stop()
    await gateway.stop()
    assert not unrelated.done()
    assert unrelated.cancelling() == 0
    assert lifecycle.sockets[0].close_calls == 1
    release_unrelated.set()
    await join(unrelated)
    lifecycle.assert_clean()


@pytest.mark.parametrize("failing_child", ["heartbeat", "listener"])
async def test_stop_continues_when_cancelled_child_finalizer_raises(
    lifecycle: LifecycleHarness, failing_child: str,
) -> None:
    """One child's shutdown exception cannot strand its sibling or the socket."""
    entered = {name: asyncio.Event() for name in ("heartbeat", "listener")}

    async def child(name: str) -> None:
        """Raise only after cancellation has entered the child's finalizer."""
        entered[name].set()
        try:
            await asyncio.Event().wait()
        finally:
            if name == failing_child:
                raise RuntimeError("child close failed")

    gateway = lifecycle.gateway
    gateway._heartbeat_task = lifecycle.manager.create_task(child("heartbeat"), name="heartbeat")
    gateway._listen_task = lifecycle.manager.create_task(child("listener"), name="listener")
    await entered["heartbeat"].wait()
    await entered["listener"].wait()
    gateway._ws = lifecycle.sockets[0]
    gateway._running = True
    await gateway.stop()
    lifecycle.assert_clean()


async def test_concurrent_stops_share_uninterruptible_socket_cleanup(
    lifecycle: LifecycleHarness,
) -> None:
    """Repeated stop and parent/stopper cancellations join one close operation."""
    socket = lifecycle.sockets[0]
    socket.release_close.clear()
    runner = await lifecycle.start_ready()
    first_stop = lifecycle.task(lifecycle.gateway.stop(), "first-stop")
    second_entered = asyncio.Event()

    async def stop_again() -> None:
        """Signal when the second stopper is actually running."""
        second_entered.set()
        await lifecycle.gateway.stop()

    try:
        await asyncio.wait_for(socket.close_started.wait(), timeout=1)
        second_stop = lifecycle.task(stop_again(), "second-stop")
        await second_entered.wait()
        first_stop.cancel()
        runner.cancel()
        await asyncio.sleep(0)
        assert not socket.close_cancelled
        assert socket.close_calls == 1
    finally:
        socket.release_close.set()
    await join(first_stop)
    await join(second_stop)
    await join(runner)
    lifecycle.assert_clean()


async def test_dispatch_callback_can_stop_without_cancelling_itself(
    lifecycle: LifecycleHarness,
) -> None:
    """A listener-originated stop neither awaits nor cancels its own task."""
    stopped = asyncio.Event()

    async def dispatch(event: str, data: dict[str, Any], sequence: int) -> None:
        """Exercise stop from inside the actual listener dispatch callback."""
        await lifecycle.gateway.stop()
        current = asyncio.current_task()
        assert current is not None and current.cancelling() == 0
        stopped.set()

    lifecycle.gateway.set_dispatch_callback(dispatch)
    runner = await lifecycle.start_ready()
    listener = lifecycle.gateway._listen_task.task
    assert listener is not None
    lifecycle.sockets[0].messages.put_nowait(json.dumps({"op": 0, "t": "MESSAGE", "d": {}}))
    await asyncio.wait_for(stopped.wait(), timeout=1)
    await join(listener)
    await join(runner)
    lifecycle.assert_clean()


async def test_listener_finalizer_can_join_external_stop_without_deadlock(
    lifecycle: LifecycleHarness, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cleanup must not await a child that is itself waiting for the same cleanup."""
    original_listen = lifecycle.gateway._listen_loop
    finalizer_done = asyncio.Event()

    async def listen() -> None:
        """Re-enter stop from the listener cancellation finalizer."""
        try:
            await original_listen()
        finally:
            await lifecycle.gateway.stop()
            finalizer_done.set()

    monkeypatch.setattr(lifecycle.gateway, "_listen_loop", listen)
    runner = await lifecycle.start_ready()
    stopper = lifecycle.task(lifecycle.gateway.stop(), "external-stop")
    await join(stopper)
    await join(runner)
    assert finalizer_done.is_set()
    lifecycle.assert_clean()


async def test_concurrent_start_does_not_replace_live_connection(
    lifecycle: LifecycleHarness,
) -> None:
    """A second start is idempotent while the first lifecycle owns the gateway."""
    runner = await lifecycle.start_ready()
    duplicate = lifecycle.task(lifecycle.gateway.start(), "duplicate-start")
    await join(duplicate)
    assert lifecycle.connect_calls == 1
    await lifecycle.gateway.stop()
    await join(runner)
    lifecycle.assert_clean()


async def test_repeated_stop_does_not_recancel_connect_finalizer(
    lifecycle: LifecycleHarness, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Stop interrupts connection setup once, then lets its async finalizer finish."""
    entered = asyncio.Event()
    finalizing = asyncio.Event()
    release = asyncio.Event()
    finished = asyncio.Event()
    interrupted = False

    async def connect(url: str, **kwargs: Any) -> LifecycleSocket:
        """Model an HTTP/transport connection owner with an asynchronous finalizer."""
        nonlocal interrupted
        entered.set()
        try:
            await asyncio.Event().wait()
        finally:
            finalizing.set()
            try:
                await release.wait()
            except asyncio.CancelledError:
                interrupted = True
                raise
            finished.set()
        raise AssertionError("unreachable")

    monkeypatch.setattr(gateway_module.websockets, "connect", connect)
    runner = lifecycle.task(lifecycle.gateway.start(), "gateway-parent")
    await entered.wait()
    first_stop = lifecycle.task(lifecycle.gateway.stop(), "first-stop")
    try:
        await asyncio.wait_for(finalizing.wait(), timeout=1)
        second_stop = lifecycle.task(lifecycle.gateway.stop(), "second-stop")
        await asyncio.sleep(0)
        assert not interrupted
        assert runner.cancelling() == 1
    finally:
        release.set()
    await join(first_stop)
    await join(second_stop)
    await join(runner)
    assert finished.is_set()
    lifecycle.assert_clean(sockets=False)


async def test_authentication_exhaustion_retires_heartbeat_without_external_stop(
    lifecycle: LifecycleHarness,
) -> None:
    """Confirmed intent exhaustion stops retries and the owner drains all children."""
    socket = LifecycleSocket(ready=False)
    socket.messages.put_nowait(json.dumps({"op": 9, "d": False}))
    socket.close_code = 4014
    lifecycle.sockets = [socket]
    lifecycle.gateway._intents = 1 << 26
    runner = lifecycle.task(lifecycle.gateway.start(), "gateway-parent")
    await join(runner)
    assert lifecycle.connect_calls == 1
    assert socket.close_calls == 1  # OP9 关闭握手后，生命周期所有者不得重复 close。
    lifecycle.assert_clean()
