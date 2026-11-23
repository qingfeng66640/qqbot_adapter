from __future__ import annotations

import asyncio
import json
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest

from src.kernel.concurrency import TaskManager

from .conftest import FakeTaskInfo
from ..src import gateway as gateway_module
from ..src.gateway import GatewayConnection


def make_gateway(*, intents: int = 1 << 25, env: str = "sandbox") -> GatewayConnection:
    return GatewayConnection(
        app_id="app",
        token_provider=AsyncMock(return_value="token"),
        intents=intents,
        http_client=MagicMock(),
        env=env,
    )


def test_intent_description_and_fallback_order() -> None:
    intents = (1 << 1) | (1 << 24) | (1 << 25)
    description = gateway_module._describe_intents(intents)
    assert "GUILD_MEMBERS" in description
    assert "GROUP_MEMBER_EVENT" in description
    assert gateway_module._compute_fallback_intents(intents) == (1 << 24) | (1 << 25)
    assert gateway_module._compute_fallback_intents((1 << 24) | (1 << 25)) == 1 << 25
    assert gateway_module._compute_fallback_intents(1 << 26) == 1 << 26


async def test_get_gateway_url_success_and_fallback() -> None:
    gateway = make_gateway()
    response = MagicMock()
    response.raise_for_status.return_value = None
    response.json.return_value = {"url": "wss://gateway.test/ws"}
    gateway._http_client.get = AsyncMock(return_value=response)

    assert await gateway._get_gateway_url() == "wss://gateway.test/ws"
    gateway._http_client.get.assert_awaited_once_with(
        "https://api.bot.qq.com/gateway",
        headers={"Authorization": "QQBot token"},
        timeout=gateway_module.GATEWAY_FETCH_TIMEOUT,
    )

    gateway._http_client.get = AsyncMock(side_effect=httpx.ConnectError("down"))
    assert await gateway._get_gateway_url() == "wss://api.bot.qq.com/websocket/"

    production = make_gateway(env="production")
    production._http_client.get = AsyncMock(side_effect=httpx.ConnectError("down"))
    assert await production._get_gateway_url() == "wss://api.bot.qq.com/websocket/"
    production._http_client.get.assert_awaited_once_with(
        "https://api.bot.qq.com/gateway",
        headers={"Authorization": "QQBot token"},
        timeout=gateway_module.GATEWAY_FETCH_TIMEOUT,
    )


async def test_connect_passes_headers_and_creates_listener(monkeypatch: pytest.MonkeyPatch, fake_task_manager, fake_ws) -> None:
    gateway = make_gateway()
    gateway._get_gateway_url = AsyncMock(return_value="wss://gateway.test/ws")  # type: ignore[method-assign]
    connect = AsyncMock(return_value=fake_ws)
    monkeypatch.setattr(gateway_module.websockets, "connect", connect)
    monkeypatch.setattr(gateway_module, "get_task_manager", lambda: fake_task_manager)

    await gateway.connect()

    connect.assert_awaited_once_with(
        "wss://gateway.test/ws",
        additional_headers={"Authorization": "QQBot token", "X-Union-Appid": "app"},
        max_size=32 * 1024 * 1024,
        ping_interval=None,
    )
    assert gateway._ws is fake_ws
    assert fake_task_manager.created[0][1] == "qqbot_gateway_listen"


async def test_payload_validation_and_sequence_update() -> None:
    gateway = make_gateway()
    gateway._last_seq = 5
    await gateway._handle_payload("invalid")
    await gateway._handle_payload({"op": 11, "s": True})
    assert gateway.last_seq == 5
    await gateway._handle_payload({"op": 11, "s": 9})
    assert gateway.last_seq == 9


async def test_hello_identify_or_resume(monkeypatch: pytest.MonkeyPatch, fake_task_manager) -> None:
    gateway = make_gateway()
    gateway._send_identify = AsyncMock()  # type: ignore[method-assign]
    gateway._send_resume = AsyncMock()  # type: ignore[method-assign]
    monkeypatch.setattr(gateway_module, "get_task_manager", lambda: fake_task_manager)

    await gateway._handle_hello({"heartbeat_interval": 1000})
    gateway._send_identify.assert_awaited_once()
    gateway._send_resume.assert_not_awaited()

    gateway._session_id = "session"
    gateway._last_seq = 3
    await gateway._handle_hello({"heartbeat_interval": 2000})
    gateway._send_resume.assert_awaited_once()
    assert [name for _, name in fake_task_manager.created] == [
        "qqbot_gateway_heartbeat",
        "qqbot_gateway_heartbeat",
    ]


async def test_ready_resumed_and_dispatch_callback() -> None:
    gateway = make_gateway()
    callback = AsyncMock()
    gateway.set_dispatch_callback(callback)

    await gateway._handle_dispatch(
        {"session_id": "session", "user": {"id": "bot", "username": "name"}},
        1,
        "READY",
    )
    assert gateway.is_connected is False  # READY 无 WS 时仍不视为连接
    assert gateway.session_id == "session"
    assert gateway.bot_user["id"] == "bot"
    assert gateway._ready_event.is_set()

    await gateway._handle_dispatch("", 2, "RESUMED")
    assert gateway._ready_event.is_set()

    interaction = {"id": "i1", "type": 11, "data": {}}
    await gateway._handle_payload({
        "op": 0, "t": "INTERACTION_CREATE", "s": 7,
        "id": "INTERACTION_CREATE:wire-id", "d": interaction,
    })
    callback.assert_awaited_once_with("INTERACTION_CREATE", interaction, 7)

    callback.reset_mock()
    await gateway._handle_dispatch("", 8, "RESUMED")
    join_request = {
        "group_openid": "group",
        "join_request_id": "request",
        "member_openid": "member",
    }
    await gateway._handle_dispatch(join_request, 10, "GROUP_JOIN_REQUEST")
    callback.assert_awaited_once_with("GROUP_JOIN_REQUEST", join_request, 10)


async def test_invalid_session_paths(fake_ws) -> None:
    gateway = make_gateway(intents=(1 << 1) | (1 << 25))
    gateway._ws = fake_ws
    gateway._running = True
    gateway._send_identify = AsyncMock()  # type: ignore[method-assign]
    gateway._session_id = "session"
    gateway._last_seq = 5
    gateway._ready_event.set()

    await gateway._handle_invalid_session()
    assert gateway.session_id is None
    assert gateway.last_seq is None
    gateway._send_identify.assert_not_awaited()
    assert fake_ws.closed
    assert not gateway._ready_event.is_set()

    gateway._session_id = None
    gateway._intents = (1 << 1) | (1 << 25)
    gateway._listen_task = FakeTaskInfo(done=False)
    gateway._ws = fake_ws
    await gateway._handle_invalid_session()
    assert gateway._intents == (1 << 1) | (1 << 25)
    assert fake_ws.closed is True

    gateway._intents = 1 << 26
    gateway._running = True
    await gateway._handle_invalid_session()
    assert gateway._running is True


async def test_invalid_session_without_intent_error_retains_ws_for_cleanup() -> None:
    gateway = make_gateway(intents=1 << 26)
    websocket = MagicMock()
    websocket.close = AsyncMock()
    gateway._ws = websocket
    gateway._running = True

    await gateway._handle_invalid_session()

    websocket.close.assert_awaited_once_with()
    assert gateway._running is True
    assert gateway._ws is websocket


async def test_discard_ws_is_idempotent_and_clears_reference_after_close() -> None:
    gateway = make_gateway()
    websocket = MagicMock()

    async def close() -> None:
        assert gateway._ws is websocket

    websocket.close = AsyncMock(side_effect=close)
    gateway._ws = websocket

    await gateway._discard_ws()
    await gateway._discard_ws()

    websocket.close.assert_awaited_once_with()
    assert gateway._ws is None


async def test_stop_retries_ws_close_cancelled_with_listener(
    local_task_manager: TaskManager,
) -> None:
    gateway = make_gateway(intents=1 << 26)
    websocket = MagicMock()
    close_started = asyncio.Event()
    first_close_cancelled = asyncio.Event()
    close_calls = 0

    async def close() -> None:
        nonlocal close_calls
        close_calls += 1
        if close_calls == 1:
            close_started.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                first_close_cancelled.set()
                raise

    websocket.close = AsyncMock(side_effect=close)
    gateway._ws = websocket
    gateway._running = True
    listener = local_task_manager.create_task(
        gateway._handle_invalid_session(), name="test_invalid_session_listener"
    ).task
    assert listener is not None
    gateway._listen_task = FakeTaskInfo(listener)

    await close_started.wait()
    await gateway.stop()

    assert listener.cancelled()
    assert first_close_cancelled.is_set()
    assert close_calls == 2
    assert gateway._ws is None


async def test_discard_ws_clears_reference_when_close_fails() -> None:
    gateway = make_gateway()
    websocket = MagicMock()
    websocket.close = AsyncMock(side_effect=RuntimeError("close failed"))
    gateway._ws = websocket

    await gateway._discard_ws()

    websocket.close.assert_awaited_once_with()
    assert gateway._ws is None


async def test_reconnect_closes_ws_but_retains_reference() -> None:
    gateway = make_gateway()
    websocket = MagicMock()
    websocket.close = AsyncMock()
    gateway._ws = websocket

    await gateway._handle_reconnect()

    websocket.close.assert_awaited_once_with()
    assert gateway._ws is websocket


async def test_send_identify_and_resume(fake_ws) -> None:
    gateway = make_gateway()
    gateway._ws = fake_ws
    await gateway._send_identify()
    identify = json.loads(fake_ws.sent[-1])
    assert identify["op"] == 2
    assert identify["d"]["token"] == "QQBot token"
    assert identify["d"]["shard"] == [0, 1]
    assert identify["d"]["intents"] == 1 << 25

    combined = make_gateway(intents=(1 << 24) | (1 << 25))
    combined._ws = fake_ws
    await combined._send_identify()
    combined_identify = json.loads(fake_ws.sent[-1])
    assert combined_identify["d"]["intents"] == (1 << 24) | (1 << 25)

    gateway._session_id = "session"
    gateway._last_seq = 8
    await gateway._send_resume()
    resume = json.loads(fake_ws.sent[-1])
    assert resume == {"op": 6, "d": {"token": "QQBot token", "session_id": "session", "seq": 8}}


async def test_server_reconnect_restarts_gateway(
    monkeypatch: pytest.MonkeyPatch, local_task_manager: TaskManager,
) -> None:
    """服务端 op=7 关闭旧连接后，网关循环应建立第二条连接。"""
    gateway = make_gateway()
    gateway._reconnect_interval = 0.01

    class ReconnectSocket:
        def __init__(self) -> None:
            self.messages: asyncio.Queue[str | None] = asyncio.Queue()
            self.closed = False

        async def close(self) -> None:
            self.closed = True
            await self.messages.put(None)

        async def __aiter__(self):
            while (message := await self.messages.get()) is not None:
                yield message

    first = ReconnectSocket()
    second = ReconnectSocket()
    await first.messages.put(json.dumps({"op": 7, "d": None}))
    connected_again = asyncio.Event()
    attempts = 0

    async def connect() -> None:
        nonlocal attempts
        attempts += 1
        gateway._ws = first if attempts == 1 else second
        listener = local_task_manager.create_task(
            gateway._listen_loop(), name="test_gateway_listen"
        ).task
        assert listener is not None
        gateway._listen_task = FakeTaskInfo(listener)
        if attempts == 2:
            connected_again.set()

    monkeypatch.setattr(gateway, "connect", connect)
    monkeypatch.setattr(gateway_module.random, "uniform", lambda *_: 0)
    runner = local_task_manager.create_task(gateway.start(), name="test_gateway_start").task
    assert runner is not None
    try:
        await asyncio.wait_for(connected_again.wait(), timeout=0.3)
        assert attempts == 2
        assert first.closed is True
    finally:
        await gateway.stop()
        await asyncio.wait_for(runner, timeout=1)


async def test_stop_cancels_tasks_and_closes_ws(
    fake_ws, local_task_manager: TaskManager,
) -> None:
    gateway = make_gateway()

    async def forever() -> None:
        await asyncio.Event().wait()

    heartbeat = local_task_manager.create_task(forever(), name="test_gateway_heartbeat").task
    assert heartbeat is not None
    listener = local_task_manager.create_task(forever(), name="test_gateway_listener").task
    assert listener is not None
    gateway._heartbeat_task = FakeTaskInfo(heartbeat)
    gateway._listen_task = FakeTaskInfo(listener)
    gateway._ws = fake_ws
    gateway._ready_event.set()

    await gateway.stop()
    assert heartbeat.cancelled()
    assert listener.cancelled()
    assert fake_ws.closed is True
    assert gateway._ws is None
    assert not gateway._ready_event.is_set()


async def test_wait_ready_success_and_timeout() -> None:
    gateway = make_gateway()
    gateway._ready_event.set()
    assert await gateway.wait_ready(0.01) is True
    gateway._ready_event.clear()
    assert await gateway.wait_ready(0.001) is False
