"""Offline OP9/close recovery regressions using real gateway and Sans-I/O frames."""
from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator, Coroutine
from typing import Any
from unittest.mock import MagicMock

import httpx
import pytest
from websockets.exceptions import ConnectionClosed
from websockets.frames import Close, CloseCode, Frame, Opcode
from websockets.protocol import CLIENT, OPEN, Protocol

from src.kernel.concurrency import TaskManager

from ..src import gateway as gateway_module
from ..src.gateway import GatewayConnection
from .coverage_runtime_support import patch_asyncio


class RecoverySocket:
    """Drive receive/close with actual websockets parsing, without network I/O."""

    def __init__(self, *, ready: bool = False, peer_code: int = 4903) -> None:
        """Leave the peer close code unavailable until the close handshake ends."""
        self.protocol = Protocol(CLIENT, state=OPEN)
        self.peer_code = peer_code
        self.reason = "private-reason-intents-4014-token-session"
        self.messages: asyncio.Queue[dict[str, Any] | None] = asyncio.Queue()
        self.messages.put_nowait({"op": 10, "d": {"heartbeat_interval": 120000}})
        if ready:
            self.messages.put_nowait({
                "op": 0, "s": 7, "t": "READY",
                "d": {"session_id": "synthetic-session", "user": {}},
            })
        else:
            self.messages.put_nowait({"op": 9, "d": False})
        self.close_started = asyncio.Event()
        self.release_close = asyncio.Event()
        self.release_close.set()
        self.close_finished = asyncio.Event()
        self.close_calls = 0
        self.close_cancelled = False
        self.sent: list[dict[str, Any]] = []
        self.sent_event = asyncio.Event()

    @property
    def close_code(self) -> int | None:
        """Match ClientConnection's connection-finalized close-code property."""
        return self.protocol.close_code

    def __aiter__(self) -> RecoverySocket:
        """Return the live connection iterator."""
        return self

    async def __anext__(self) -> str:
        """Parse server text frames or raise the real finalized close exception."""
        message = await self.messages.get()
        if message is None:
            raise self.protocol.close_exc
        frame = Frame(Opcode.TEXT, json.dumps(message).encode())
        self.protocol.receive_data(frame.serialize(mask=False))
        events = self.protocol.events_received()
        assert len(events) == 1 and events[0].opcode == Opcode.TEXT
        return events[0].data.decode()

    async def send(self, payload: str) -> None:
        """Serialize client frames through websockets and retain decoded payloads."""
        self.protocol.send_text(payload.encode())
        self.protocol.data_to_send()
        self.sent.append(json.loads(payload))
        self.sent_event.set()

    def peer_close(self) -> None:
        """Complete the server close and EOF with the actual Sans-I/O protocol."""
        if self.close_finished.is_set():
            return
        frame = Frame(Opcode.CLOSE, Close(self.peer_code, self.reason).serialize())
        self.protocol.receive_data(frame.serialize(mask=False))
        self.protocol.events_received()
        self.protocol.data_to_send()
        self.protocol.receive_eof()
        assert isinstance(self.protocol.close_exc, ConnectionClosed)
        self.close_finished.set()
        self.messages.put_nowait(None)

    async def close(self) -> None:
        """Allow stop/cancel races while retaining the server's eventual close code."""
        self.close_calls += 1
        self.close_started.set()
        try:
            await self.release_close.wait()
        except asyncio.CancelledError:
            self.close_cancelled = True
            raise
        self.peer_close()


class RecoveryHarness:
    """Keep the real lifecycle and TaskManager behind only offline boundaries."""

    def __init__(self, client: httpx.AsyncClient, manager: TaskManager) -> None:
        """Use production reconnect defaults and an explicitly bounded test retry."""
        self.manager = manager
        self.gateway = GatewayConnection(
            "offline-app", self.token, 1 << 25, client, max_reconnect_attempts=1,
        )
        self.sockets = [RecoverySocket(), RecoverySocket(ready=True)]
        self.connect_calls = 0
        self.reconnect_clean: list[bool] = []
        self.delays: list[float] = []
        self.uniform_calls: list[tuple[float, float]] = []
        self.backoff_entered = asyncio.Event()
        self.release_backoff = asyncio.Event()
        self.release_backoff.set()
        self.connect_entered = asyncio.Event()
        self.release_connect = asyncio.Event()
        self.release_connect.set()

    async def token(self) -> str:
        """Return only a synthetic value; never access runtime configuration."""
        return "synthetic-token"

    async def connect(self, url: str, **kwargs: Any) -> RecoverySocket:
        """Replace only websockets.connect and check old ownership is released."""
        assert url == "wss://offline.invalid/ws"
        assert kwargs["additional_headers"]["Authorization"] == "QQBot synthetic-token"
        index = self.connect_calls
        self.connect_calls += 1
        if index:
            self.reconnect_clean.append(
                self.sockets[index - 1].close_finished.is_set()
                and self.gateway._ws is None
                and self.gateway._listen_task is None
                and self.gateway._heartbeat_task is None
                and self.gateway._cleanup_task is None
            )
            self.connect_entered.set()
            await self.release_connect.wait()
        assert index < len(self.sockets), "unexpected extra reconnect"
        return self.sockets[index]

    def uniform(self, low: float, high: float) -> float:
        """Observe the existing jitter range without mutating the retry formula."""
        self.uniform_calls.append((low, high))
        return 0.25

    async def sleep(self, delay: float) -> None:
        """Observe production delay values; leave real heartbeat waiting cancellable."""
        current = asyncio.current_task()
        if current is not None and current.get_name() == "qqbot_gateway_heartbeat":
            await asyncio.sleep(delay)
            return
        self.delays.append(delay)
        self.backoff_entered.set()
        await self.release_backoff.wait()
        await asyncio.sleep(0)  # 保证失败回归也能被测试超时/取消收束。

    def task(self, coro: Coroutine[Any, Any, None], name: str) -> asyncio.Task[None]:
        """Schedule every background coroutine through the project manager."""
        info = self.manager.create_task(coro, name=name)
        assert info.task is not None
        return info.task

    def assert_clean(self) -> None:
        """Check resource ownership before fixture cleanup can conceal a leak."""
        assert not self.gateway._running
        assert not self.gateway.is_connected
        assert self.gateway._ws is None
        assert self.gateway._listen_task is None
        assert self.gateway._heartbeat_task is None
        assert self.gateway._cleanup_task is None
        assert self.gateway._start_task is None
        assert self.manager.get_active_tasks() == []


@pytest.fixture
async def recovery(
    monkeypatch: pytest.MonkeyPatch, local_task_manager: TaskManager,
) -> AsyncIterator[RecoveryHarness]:
    """Install transport/timer boundaries only; keep all gateway methods real."""
    def respond(request: httpx.Request) -> httpx.Response:
        """Serve discovery entirely in memory."""
        return httpx.Response(200, json={"url": "wss://offline.invalid/ws"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        harness = RecoveryHarness(client, local_task_manager)
        monkeypatch.setattr(gateway_module, "get_task_manager", lambda: local_task_manager)
        monkeypatch.setattr(gateway_module.websockets, "connect", harness.connect)
        monkeypatch.setattr(gateway_module.random, "uniform", harness.uniform)
        monkeypatch.setattr(gateway_module.random, "random", lambda: 0.5)
        patch_asyncio(monkeypatch, gateway_module, sleep=harness.sleep)
        try:
            yield harness
        finally:
            harness.release_backoff.set()
            harness.release_connect.set()
            for socket in harness.sockets:
                socket.release_close.set()
            await harness.gateway.stop()


async def join(task: asyncio.Task[None]) -> None:
    """Bound a test join without taking ownership away from the real lifecycle."""
    try:
        await asyncio.wait_for(asyncio.shield(task), timeout=1)
    except asyncio.CancelledError:
        assert task.cancelled()


async def test_op9_then_4903_reconnects_with_original_intents_and_ready(
    recovery: RecoveryHarness,
) -> None:
    """A late close code must not turn OP9 into fatal authentication failure."""
    gateway = recovery.gateway
    first, second = recovery.sockets
    first.release_close.clear()
    runner = recovery.task(gateway.start(), "recovery-start")
    await asyncio.wait_for(first.close_started.wait(), timeout=1)
    assert first.close_code is None
    assert gateway._running
    assert gateway._intents == 1 << 25
    first.release_close.set()
    assert await gateway.wait_ready(timeout=1)
    assert recovery.connect_calls == 2
    assert recovery.delays == [5.25]
    assert recovery.uniform_calls == [(0, 2.5)]
    assert recovery.reconnect_clean == [True]
    assert [socket.sent[0]["op"] for socket in (first, second)] == [2, 2]
    assert [socket.sent[0]["d"]["intents"] for socket in (first, second)] == [1 << 25] * 2
    assert gateway._intent_history == [1 << 25]
    await gateway.stop()
    await join(runner)
    recovery.assert_clean()


async def test_repeated_internal_failure_respects_original_attempt_limit(
    recovery: RecoveryHarness,
) -> None:
    """A positive retry limit still means initial attempt plus that many retries."""
    recovery.gateway._max_reconnect_attempts = 2
    recovery.sockets = [RecoverySocket() for _ in range(3)]
    runner = recovery.task(recovery.gateway.start(), "limited-recovery")
    await join(runner)
    assert recovery.connect_calls == 3
    assert recovery.delays == [5.25, 10.25]
    assert recovery.uniform_calls == [(0, 2.5)] * 2
    assert recovery.reconnect_clean == [True, True]
    assert all(socket.sent[0]["d"]["intents"] == 1 << 25 for socket in recovery.sockets)
    recovery.assert_clean()


@pytest.mark.parametrize("code", [1000, 4009, 4999])
@pytest.mark.parametrize("intents", [1 << 25, (1 << 1) | (1 << 25)])
async def test_op9_without_intent_error_preserves_subscriptions(
    recovery: RecoveryHarness, code: int, intents: int,
) -> None:
    """Neither generic OP9 nor a misleading reason is evidence of intent denial."""
    recovery.gateway._intents = intents
    recovery.gateway._intent_history = [intents]
    recovery.sockets[0].peer_code = code
    runner = recovery.task(recovery.gateway.start(), "generic-op9")
    assert await recovery.gateway.wait_ready(timeout=1)
    assert recovery.gateway._intents == intents
    assert recovery.gateway._intent_history == [intents]
    assert recovery.delays == [5.25]
    await recovery.gateway.stop()
    await join(runner)
    recovery.assert_clean()


@pytest.mark.parametrize("code", [4013, 4014])
async def test_explicit_intent_errors_fallback_finitely_then_stop(
    recovery: RecoveryHarness, code: int,
) -> None:
    """Even unlimited reconnect configuration cannot endlessly peel one final bit."""
    original = (1 << 1) | (1 << 24) | (1 << 25)
    recovery.gateway._intents = original
    recovery.gateway._intent_history = [original]
    recovery.gateway._max_reconnect_attempts = 0
    recovery.sockets = [RecoverySocket(peer_code=code) for _ in range(3)]
    runner = recovery.task(recovery.gateway.start(), "intent-exhaustion")
    await join(runner)
    masks = [original, (1 << 24) | (1 << 25), 1 << 25]
    assert recovery.connect_calls == 3
    assert recovery.gateway._intent_history == masks
    assert [socket.sent[0]["d"]["intents"] for socket in recovery.sockets] == masks
    assert recovery.delays == [5.25, 10.25]
    recovery.assert_clean()


@pytest.mark.parametrize("code", [4001, 4002, 4010, 4011, 4012, 4914, 4915])
async def test_confirmed_fatal_close_cannot_reconnect_forever(
    recovery: RecoveryHarness, code: int,
) -> None:
    """Documented nonretryable codes stop even when no retry maximum is configured."""
    recovery.gateway._max_reconnect_attempts = 0
    recovery.gateway._intents = (1 << 1) | (1 << 25)
    recovery.sockets[0].peer_code = code
    runner = recovery.task(recovery.gateway.start(), "fatal-close")
    await join(runner)
    assert recovery.connect_calls == 1
    assert recovery.delays == []
    assert recovery.gateway._intents == (1 << 1) | (1 << 25)
    recovery.assert_clean()


@pytest.mark.parametrize("code", [4006, 4007, 4008, 4009, *range(4900, 4914)])
async def test_close_code_selects_resume_or_identify(
    recovery: RecoveryHarness, code: int,
) -> None:
    """Nonresumable codes require Identify; 4008/4009 preserve valid session state."""
    gateway = recovery.gateway
    gateway._session_id = "old-synthetic-session"
    gateway._last_seq = 42
    first = recovery.sockets[0]
    first.messages = asyncio.Queue()
    first.messages.put_nowait({"op": 10, "d": {"heartbeat_interval": 120000}})
    runner = recovery.task(gateway.start(), "nonresumable-close")
    await asyncio.wait_for(first.sent_event.wait(), timeout=1)
    first.peer_code = code
    first.peer_close()
    assert await gateway.wait_ready(timeout=1)
    assert first.sent[0]["op"] == 6
    second_payload = recovery.sockets[1].sent[0]
    if code in (4008, 4009):
        assert second_payload["op"] == 6
        assert second_payload["d"]["session_id"] == "old-synthetic-session"
        assert second_payload["d"]["seq"] == 42
    else:
        assert second_payload["op"] == 2
        assert second_payload["d"]["intents"] == 1 << 25
    assert recovery.delays == [5.25]
    await gateway.stop()
    await join(runner)
    recovery.assert_clean()


async def test_existing_session_op9_closes_before_reidentify(
    recovery: RecoveryHarness,
) -> None:
    """An invalid resumed session must not Identify again on the dying socket."""
    gateway = recovery.gateway
    gateway._session_id = "old-synthetic-session"
    gateway._last_seq = 42
    first = recovery.sockets[0]
    first.release_close.clear()
    runner = recovery.task(gateway.start(), "expired-session")
    await asyncio.wait_for(first.close_started.wait(), timeout=1)
    assert gateway.session_id is None
    assert gateway.last_seq is None
    assert [payload["op"] for payload in first.sent] == [6]
    first.release_close.set()
    assert await gateway.wait_ready(timeout=1)
    assert recovery.sockets[1].sent[0]["op"] == 2
    await gateway.stop()
    await join(runner)
    recovery.assert_clean()


@pytest.mark.parametrize("mode", ["stop", "cancel"])
@pytest.mark.parametrize("phase", ["closing", "backoff", "reconnecting"])
async def test_stop_and_cancel_during_op9_recovery_do_not_reconnect_again(
    recovery: RecoveryHarness, monkeypatch: pytest.MonkeyPatch, mode: str, phase: str,
) -> None:
    """Cancellation remains effective in OP9 close, original backoff, and connect."""
    log = MagicMock()
    monkeypatch.setattr(gateway_module, "logger", log)
    first = recovery.sockets[0]
    if phase == "closing":
        first.release_close.clear()
        barrier = first.close_started
    elif phase == "backoff":
        recovery.release_backoff.clear()
        barrier = recovery.backoff_entered
    else:
        recovery.release_connect.clear()
        barrier = recovery.connect_entered
    runner = recovery.task(recovery.gateway.start(), "cancel-recovery")
    await asyncio.wait_for(barrier.wait(), timeout=1)
    if mode == "stop":
        stopper = recovery.task(recovery.gateway.stop(), "stop-recovery")
    else:
        runner.cancel()
        stopper = None
    await asyncio.sleep(0)
    first.release_close.set()
    if stopper is not None:
        await join(stopper)
    await join(runner)
    recovery.release_backoff.set()
    recovery.release_connect.set()
    await asyncio.sleep(0)
    assert recovery.connect_calls == (2 if phase == "reconnecting" else 1)
    assert recovery.sockets[1].sent == []
    classifications = [call for call in log.method_calls if "code=" in str(call)]
    assert len(classifications) == (0 if phase == "closing" else 1)
    recovery.assert_clean()


@pytest.mark.parametrize("code", [CloseCode.INTERNAL_ERROR, 4903, True, False, "4014", 4014.0, None])
async def test_listener_accepts_only_integer_codes_and_never_logs_reason(
    recovery: RecoveryHarness, monkeypatch: pytest.MonkeyPatch, code: object,
) -> None:
    """CloseCode IntEnums are numeric; bool/text/float must not trigger policy."""
    class EndedSocket:
        """Expose synthetic invalid property types that cannot occur on the wire."""

        close_code = code
        close_reason = "private-reason-intents-4014-token-session"

        def __aiter__(self) -> EndedSocket:
            """Provide a completed connection."""
            return self

        async def __anext__(self) -> str:
            """End reception without a close exception, as normal closes do."""
            raise StopAsyncIteration

    gateway = recovery.gateway
    gateway._running = True
    gateway._ws = EndedSocket()
    gateway._session_id = "old-synthetic-session"
    gateway._last_seq = 42
    log = MagicMock()
    monkeypatch.setattr(gateway_module, "logger", log)
    await gateway._listen_loop()
    assert gateway._running
    assert gateway._intents == 1 << 25
    assert (gateway.session_id is None) is (code == 4903)
    text = str(log.method_calls)
    assert "private-reason" not in text
    assert "old-synthetic-session" not in text
    if isinstance(code, int) and not isinstance(code, bool):
        assert f"code={int(code)}" in text
    else:
        assert "code=unknown" in text
    gateway._ws = None


async def test_close_diagnostics_do_not_include_remote_reason(
    recovery: RecoveryHarness, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Real ConnectionClosedError strings may contain secrets and are not logged."""
    log = MagicMock()
    monkeypatch.setattr(gateway_module, "logger", log)
    runner = recovery.task(recovery.gateway.start(), "safe-close-diagnostics")
    assert await recovery.gateway.wait_ready(timeout=1)
    assert "private-reason" not in str(log.method_calls)
    assert "code=4903" in str(log.method_calls)
    await recovery.gateway.stop()
    await join(runner)
    recovery.assert_clean()


@pytest.mark.parametrize("mode", ["stopped", "replaced", "cancelled"])
async def test_listener_skips_close_policy_when_ownership_ends(
    recovery: RecoveryHarness, monkeypatch: pytest.MonkeyPatch, mode: str,
) -> None:
    """A stopped/cancelled/retired listener must not classify any socket's code."""
    gateway = recovery.gateway
    replacement = RecoverySocket(ready=True)

    class RetiredSocket:
        """Return an explicit intent error only after ownership has changed."""

        close_code = 4014

        def __aiter__(self) -> RetiredSocket:
            """Provide the retiring connection iterator."""
            return self

        async def __anext__(self) -> str:
            """Inject retirement at the receive boundary, not in gateway methods."""
            if mode == "cancelled":
                raise asyncio.CancelledError
            if mode == "stopped":
                gateway._running = False
            else:
                gateway._ws = replacement
            raise StopAsyncIteration

    gateway._ws = RetiredSocket()
    gateway._running = True
    original = (1 << 1) | (1 << 25)
    gateway._intents = original
    gateway._intent_history = [original]
    gateway._session_id = "untouched-synthetic-session"
    gateway._last_seq = 42
    log = MagicMock()
    monkeypatch.setattr(gateway_module, "logger", log)
    if mode == "cancelled":
        with pytest.raises(asyncio.CancelledError):
            await gateway._listen_loop()
    else:
        await gateway._listen_loop()
    assert gateway._intents == original
    assert gateway._intent_history == [original]
    assert gateway.session_id == "untouched-synthetic-session"
    assert gateway.last_seq == 42
    assert log.method_calls == []
    if mode == "stopped":
        assert not gateway._running
    gateway._ws = None
