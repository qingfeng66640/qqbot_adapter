"""Cover real gateway protocol and retry loops with offline transport boundaries."""
from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from typing import Any
from unittest.mock import AsyncMock

import httpx
import pytest
from websockets.exceptions import ConnectionClosed
from websockets.frames import Close

from ..src import gateway as gateway_module
from ..src.gateway import GatewayConnection
from .conftest import FakeTaskInfo
from .coverage_runtime_support import RuntimeTasks, SocketBoundary, patch_asyncio, wait_until_cancelled


@pytest.fixture
async def gateway_client() -> AsyncIterator[httpx.AsyncClient]:
    """Provide only the gateway discovery endpoint, never a real connection."""
    async with httpx.AsyncClient(transport=httpx.MockTransport(
        lambda request: httpx.Response(200, json={"url": "wss://gateway.test/ws"})
    )) as client:
        yield client


@pytest.fixture
async def runtime_tasks(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[RuntimeTasks]:
    """Schedule gateway loops with an isolated framework TaskManager."""
    tasks = RuntimeTasks()
    monkeypatch.setattr(gateway_module, "get_task_manager", lambda: tasks)
    try:
        yield tasks
    finally:
        await tasks.close()


def make_gateway(client: httpx.AsyncClient, **kwargs: Any) -> GatewayConnection:
    """Construct the actual gateway with a deterministic authentication boundary."""
    return GatewayConnection(
        "app", AsyncMock(return_value="token"), kwargs.pop("intents", 1 << 25),
        client, **kwargs,
    )


def closed_connection() -> ConnectionClosed:
    """Construct the transport's standard remote-close exception."""
    return ConnectionClosed(Close(1000, "peer closed"), Close(1000, "ack"), True)


@pytest.mark.parametrize("env", ["sandbox", "production"])
async def test_empty_gateway_discovery_uses_environment_fallback(env: str) -> None:
    """A successful API response without a URL still selects the documented WSS."""
    requests: list[httpx.Request] = []

    def respond(request: httpx.Request) -> httpx.Response:
        """Capture discovery authorization and return an empty object."""
        requests.append(request)
        return httpx.Response(200, json={})

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        gateway = make_gateway(client, env=env)
        assert await gateway._get_gateway_url() == "wss://api.bot.qq.com/websocket/"
    assert requests[0].headers["Authorization"] == "QQBot token"


@pytest.mark.parametrize(
    "payload",
    [
        {"op": 10, "d": None},
        {"op": 0, "t": None, "d": {}},
        {"op": 0, "t": "", "d": {}},
        {"op": 0, "t": "READY", "d": []},
        {"op": 0, "t": "READY", "d": {"session_id": "", "user": {}}},
        {"op": 0, "t": "READY", "d": {"session_id": 123, "user": {}}},
        {"op": 0, "t": "C2C_MESSAGE_CREATE", "d": "not an object"},
        {"op": 123, "d": {}},
    ],
)
async def test_malformed_protocol_frames_leave_session_unready(
    gateway_client: httpx.AsyncClient, payload: dict[str, Any],
) -> None:
    """Invalid Hello/Dispatch content is ignored before readiness or callbacks."""
    gateway = make_gateway(gateway_client)
    callback = AsyncMock()
    gateway.set_dispatch_callback(callback)
    await gateway._handle_payload(payload)
    assert gateway.session_id is None
    assert gateway.bot_user == {}
    assert not gateway._ready_event.is_set()
    callback.assert_not_awaited()


@pytest.mark.parametrize("session", ["short", "long-session-identifier-over-sixteen"])
async def test_ready_invalid_user_and_lost_session_reidentify(
    gateway_client: httpx.AsyncClient, session: str,
) -> None:
    """A lost session is cleared and closed before the next connection identifies."""
    gateway = make_gateway(gateway_client)
    socket = SocketBoundary()
    gateway._ws = socket
    gateway._running = True
    await gateway._handle_payload({
        "op": 0, "t": "READY", "s": 0,
        "d": {"session_id": session, "user": "invalid"},
    })
    assert gateway.is_connected
    assert gateway.bot_user == {}
    assert gateway.last_seq == 0
    await gateway._handle_payload({"op": 9})
    assert gateway.session_id is None
    assert gateway.last_seq is None
    assert not gateway.is_connected
    assert socket.sent == []  # 不在即将关闭的连接上立即 Identify。
    assert socket.closed
    assert gateway._ws is socket
    assert gateway._intents == 1 << 25


@pytest.mark.parametrize(
    "data,expected",
    [
        ({"user": {"id": "new"}}, {"id": "new"}),
        ({"user": []}, {"id": "cached"}),
        ({}, {"id": "cached"}),
        (None, {"id": "cached"}),
        ("", {"id": "cached"}),
        (["non-object"], {"id": "cached"}),
    ],
)
async def test_resumed_refreshes_only_valid_user_data(
    gateway_client: httpx.AsyncClient, data: Any, expected: dict[str, str],
) -> None:
    """Resume marks the connection ready while preserving cached identity safely."""
    gateway = make_gateway(gateway_client)
    gateway._ws = SocketBoundary()
    gateway._running = True
    gateway._bot_user = {"id": "cached"}
    await gateway._handle_payload({"op": 0, "t": "RESUMED", "d": data})
    assert gateway.is_connected
    assert gateway.bot_user == expected


async def test_dispatch_absent_callback_and_callback_failure_are_isolated(
    gateway_client: httpx.AsyncClient,
) -> None:
    """Dispatch accepts no subscriber and isolates subscriber failures from later events."""
    gateway = make_gateway(gateway_client)
    await gateway._handle_payload({"op": 0, "t": "EVENT", "d": {}})
    callback = AsyncMock(side_effect=[RuntimeError("consumer failed"), None])
    gateway.set_dispatch_callback(callback)
    await gateway._handle_payload({"op": 0, "t": "EVENT", "d": {"id": "first"}, "s": True})
    await gateway._handle_payload({"op": 0, "t": "EVENT", "d": {"id": "second"}, "s": 7})
    assert callback.await_args_list[0].args == ("EVENT", {"id": "first"}, 0)
    assert callback.await_args_list[1].args == ("EVENT", {"id": "second"}, 7)
    assert gateway.last_seq == 7
    gateway.set_dispatch_callback(None)
    await gateway._handle_payload({"op": 0, "t": "EVENT", "d": {}, "s": "8"})
    assert gateway.last_seq == 7
    assert callback.await_count == 2


async def test_listener_skips_bad_frames_and_continues_to_ready(
    gateway_client: httpx.AsyncClient,
) -> None:
    """Malformed JSON and invalid heartbeat types do not terminate reception."""
    gateway = make_gateway(gateway_client)
    socket = SocketBoundary([
        "not-json",
        json.dumps({"op": 10, "d": {"heartbeat_interval": "bad"}}),
        json.dumps({"op": 0, "t": "READY", "s": 2,
                    "d": {"session_id": "session", "user": {"id": "bot"}}}),
    ])
    await socket.close()
    gateway._ws = socket
    gateway._running = True
    await gateway._listen_loop()
    assert gateway.session_id == "session"
    assert gateway.last_seq == 2
    assert gateway.bot_user == {"id": "bot"}


@pytest.mark.parametrize("failure", ["closed", "error", "cancelled", "stopped", "missing"])
async def test_listener_termination_modes(
    gateway_client: httpx.AsyncClient, failure: str,
) -> None:
    """Handle close/error/stop races while propagating task cancellation."""
    gateway = make_gateway(gateway_client)
    gateway._running = failure != "stopped"
    errors: dict[str, str | BaseException] = {
        "closed": closed_connection(), "error": OSError("read failed"),
        "cancelled": asyncio.CancelledError(), "stopped": "not parsed",
    }
    if failure != "missing":
        gateway._ws = SocketBoundary([errors[failure]])
    if failure == "cancelled":
        with pytest.raises(asyncio.CancelledError):
            await gateway._listen_loop()
    else:
        await gateway._listen_loop()
    assert gateway.session_id is None


async def test_hello_replaces_old_heartbeat_and_resumes_zero_sequence(
    gateway_client: httpx.AsyncClient, runtime_tasks: RuntimeTasks,
) -> None:
    """Hello cancels an old heartbeat and sends Resume even when sequence is zero."""
    gateway = make_gateway(gateway_client)
    socket = SocketBoundary()
    gateway._ws = socket
    gateway._session_id = "session"
    gateway._last_seq = 0
    started = asyncio.Event()
    previous = runtime_tasks.create_task(wait_until_cancelled(started), "old-heartbeat")
    gateway._heartbeat_task = previous
    await started.wait()
    await gateway._handle_payload({"op": 10, "d": {}})
    assert previous.task.cancelled()
    assert json.loads(socket.sent[-1]) == {
        "op": 6, "d": {"token": "QQBot token", "session_id": "session", "seq": 0},
    }
    assert gateway._heartbeat_task.name == "qqbot_gateway_heartbeat"
    await gateway.stop()


@pytest.mark.parametrize("close_fails", [False, True])
async def test_authentication_fallback_peels_intents_and_retains_history(
    gateway_client: httpx.AsyncClient, close_fails: bool,
) -> None:
    """Unauthorised optional intents are peeled without losing the useful subscription."""
    original = (1 << 1) | (1 << 24) | (1 << 25)
    gateway = make_gateway(gateway_client, intents=original)
    socket = SocketBoundary([json.dumps({"op": 9})])
    socket.close_code = 4014  # OP9 本身不能证明 intents 无权限。
    if close_fails:
        socket.close_error = OSError("peer already closed")
    gateway._ws = socket
    gateway._running = True
    await gateway._listen_loop()
    assert gateway._intents == (1 << 24) | (1 << 25)
    assert gateway._intent_history == [original, (1 << 24) | (1 << 25)]
    assert socket.closed
    assert gateway._running
    gateway._ws = None
    await gateway._handle_payload({"op": 7})
    assert gateway._running
    assert gateway_module._describe_intents(0) == "NONE"


@pytest.mark.parametrize("intents", [1 << 25, 1 << 26, 0])
async def test_authentication_exhaustion_stops_retrying(
    gateway_client: httpx.AsyncClient, intents: int,
) -> None:
    """No usable smaller intent mask means no further retry loop."""
    gateway = make_gateway(gateway_client, intents=intents)
    gateway._running = True
    socket = SocketBoundary([json.dumps({"op": 9})])
    socket.close_code = 4013
    gateway._ws = socket
    await gateway._listen_loop()
    assert not gateway._running
    await gateway._discard_ws()
    assert gateway._ws is None
    assert gateway._intent_history == [intents]


@pytest.mark.parametrize("sequence", [None, 9])
async def test_heartbeat_jitter_period_and_sequence(
    monkeypatch: pytest.MonkeyPatch, gateway_client: httpx.AsyncClient,
    sequence: int | None,
) -> None:
    """First heartbeat is jittered, subsequent frames carry the latest sequence."""
    gateway = make_gateway(gateway_client)
    socket = SocketBoundary()
    gateway._ws = socket
    gateway._running = True
    gateway._last_seq = sequence
    sleeps: list[float] = []

    async def sleep(delay: float) -> None:
        """Stop after two frames without changing the loop's protocol logic."""
        sleeps.append(delay)
        if len(socket.sent) == 2:
            gateway._running = False

    monkeypatch.setattr(gateway_module.random, "random", lambda: 0.25)
    patch_asyncio(monkeypatch, gateway_module, sleep=sleep)
    await gateway._heartbeat_loop(4.0)
    assert sleeps == [1.0, 4.0, 4.0]
    assert [json.loads(frame) for frame in socket.sent] == [{"op": 1, "d": sequence}] * 2


@pytest.mark.parametrize("failure", ["closed", "error", "cancelled", "no_socket"])
async def test_heartbeat_handles_transport_failure_and_cancellation(
    monkeypatch: pytest.MonkeyPatch, gateway_client: httpx.AsyncClient, failure: str,
) -> None:
    """Heartbeat exits cleanly on closed sockets, I/O failures and cancellation."""
    gateway = make_gateway(gateway_client)
    socket = SocketBoundary()
    socket.send_error = closed_connection() if failure == "closed" else OSError("write failed")
    gateway._ws = None if failure == "no_socket" else socket
    gateway._running = True

    async def sleep(delay: float) -> None:
        """Eliminate timing and optionally cancel during initial jitter."""
        if failure == "cancelled":
            raise asyncio.CancelledError

    patch_asyncio(monkeypatch, gateway_module, sleep=sleep)
    await gateway._heartbeat_loop(1)
    assert socket.sent == []


async def test_reconnect_backoff_cap_and_attempt_limit(
    monkeypatch: pytest.MonkeyPatch, gateway_client: httpx.AsyncClient,
) -> None:
    """Real connect failures trigger bounded exponential backoff including its cap."""
    gateway = make_gateway(gateway_client, reconnect_interval=2, max_reconnect_attempts=7)
    connect = AsyncMock(side_effect=OSError("offline"))
    monkeypatch.setattr(gateway_module.websockets, "connect", connect)
    monkeypatch.setattr(gateway_module.random, "uniform", lambda low, high: 0.25)
    sleeps: list[float] = []

    async def sleep(delay: float) -> None:
        """Observe retry timing without blocking the test."""
        sleeps.append(delay)

    patch_asyncio(monkeypatch, gateway_module, sleep=sleep)
    await gateway.start()
    assert connect.await_count == 8
    assert sleeps == [2.25, 4.25, 8.25, 16.25, 30.25, 30.25, 30.25]
    await gateway.stop()


async def test_stop_during_reconnect_backoff_prevents_another_connection(
    monkeypatch: pytest.MonkeyPatch, gateway_client: httpx.AsyncClient,
    runtime_tasks: RuntimeTasks,
) -> None:
    """Normal shutdown during a retry delay exits start without reconnecting."""
    gateway = make_gateway(gateway_client, reconnect_interval=1)
    connect = AsyncMock(side_effect=OSError("offline"))
    monkeypatch.setattr(gateway_module.websockets, "connect", connect)
    monkeypatch.setattr(gateway_module.random, "uniform", lambda low, high: 0.0)
    backoff_started = asyncio.Event()
    release_backoff = asyncio.Event()
    sleeps: list[float] = []

    async def sleep(delay: float) -> None:
        """Hold the timer boundary so stop can run during a real retry wait."""
        sleeps.append(delay)
        backoff_started.set()
        await release_backoff.wait()

    patch_asyncio(monkeypatch, gateway_module, sleep=sleep)
    runner = runtime_tasks.create_task(gateway.start(), "stop-during-backoff")
    assert runner.task is not None
    try:
        await asyncio.wait_for(backoff_started.wait(), timeout=1)
        await gateway.stop()
        assert not gateway.is_connected
        assert runner.is_done()
        release_backoff.set()
        await asyncio.wait_for(runner.task, timeout=1)
        assert not runner.task.cancelled()
        assert sleeps == [1.0]
        connect.assert_awaited_once()
    finally:
        release_backoff.set()


@pytest.mark.parametrize("mode", ["connect_cancel", "listen_cancel", "peer_close", "auth_stop"])
async def test_start_handles_listener_exit_and_cancellation(
    monkeypatch: pytest.MonkeyPatch, gateway_client: httpx.AsyncClient,
    runtime_tasks: RuntimeTasks, mode: str,
) -> None:
    """Exercise start/connect/listen together rather than replacing gateway methods."""
    gateway = make_gateway(gateway_client, intents=1 << 26, reconnect_interval=1)
    ready = json.dumps({"op": 0, "t": "READY", "s": 4,
                        "d": {"session_id": "session", "user": {"id": "bot"}}})
    frames: list[str | BaseException] = [ready]
    if mode == "listen_cancel":
        frames.append(asyncio.CancelledError())
    elif mode == "peer_close":
        frames.append(closed_connection())
    elif mode == "auth_stop":
        frames = [json.dumps({"op": 9})]
    socket = SocketBoundary(frames)
    socket.close_code = 4014 if mode == "auth_stop" else None
    socket.messages.put_nowait(None)
    connect = AsyncMock(side_effect=[
        asyncio.CancelledError() if mode == "connect_cancel" else socket,
        asyncio.CancelledError(),
    ])
    monkeypatch.setattr(gateway_module.websockets, "connect", connect)
    sleeps: list[float] = []

    async def sleep(delay: float) -> None:
        """Capture whether reconnect was attempted."""
        sleeps.append(delay)

    patch_asyncio(monkeypatch, gateway_module, sleep=sleep)
    await gateway.start()
    assert connect.await_count == (2 if mode == "peer_close" else 1)
    assert bool(sleeps) is (mode == "peer_close")
    assert not gateway.is_connected
    if mode in {"listen_cancel", "peer_close"}:
        assert gateway.session_id == "session"
        assert gateway.bot_user == {"id": "bot"}
    assert all(info.is_done() for info in runtime_tasks.infos)
    await gateway.stop()


@pytest.mark.parametrize("done", [False, True])
async def test_stop_cleans_handles_without_tasks_and_ignores_close_error(
    gateway_client: httpx.AsyncClient, done: bool,
) -> None:
    """Incomplete scheduler handles and socket close failures remain safe on shutdown."""
    gateway = make_gateway(gateway_client)
    handles = [FakeTaskInfo(done=done), FakeTaskInfo(done=done)]
    gateway._heartbeat_task, gateway._listen_task = handles
    socket = SocketBoundary()
    socket.close_error = OSError("close failed")
    gateway._ws = socket
    gateway._running = True
    gateway._ready_event.set()
    await gateway.stop()
    assert socket.closed
    assert gateway._ws is None
    assert not gateway._ready_event.is_set()
    assert not gateway._running
    assert all(handle.cancelled is (not done) for handle in handles)
    await gateway.stop()
