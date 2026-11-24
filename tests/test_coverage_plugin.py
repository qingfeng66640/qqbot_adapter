"""Offline Adapter assembly, lifecycle and configuration contract tests."""
from __future__ import annotations

import asyncio
import importlib
import json
from collections.abc import AsyncIterator, Iterator
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest
from pydantic import ValidationError

from src.core.components import loader
from src.kernel.event import EventBus, EventDecision

from ..config import QQBotAdapterConfig
from ..services.qqbot_service import QQBotService
from ..src import gateway as gateway_module
from ..src import token_manager as token_module
from ..src.gateway import GatewayConnection
from ..src.handlers.inbound import MessageHandler
from ..src.handlers.outbound import SendHandler
from ..src.token_manager import TokenManager
from .conftest import FakeTaskInfo
from .coverage_runtime_support import (
    MemoryStore,
    RuntimeTasks,
    SocketBoundary,
    patch_asyncio,
    wait_until_cancelled,
)


@pytest.fixture
def plugin_module(monkeypatch: pytest.MonkeyPatch) -> Iterator[ModuleType]:
    """Import the real plugin without leaking decorator registrations to other tests."""
    with monkeypatch.context() as patch:
        patch.setattr(loader, "_plugin_registry", dict(loader._plugin_registry))
        patch.delitem(loader._plugin_registry, "qqbot_adapter", raising=False)
        yield importlib.import_module("..plugin", __package__)


def make_config(**overrides: Any) -> QQBotAdapterConfig:
    """Build validated configuration in memory, never loading a user config file."""
    return QQBotAdapterConfig.model_validate({
        "bot": {"app_id": "app", "app_secret": "secret", "bot_name": "Configured Bot"},
        **overrides,
    })


@pytest.fixture
async def offline_runtime(
    monkeypatch: pytest.MonkeyPatch, plugin_module: ModuleType,
) -> AsyncIterator[SimpleNamespace]:
    """Replace only network, storage and global TaskManager access for real assembly."""
    tasks = RuntimeTasks()
    memory = MemoryStore()
    memory.install(monkeypatch)
    runtime = SimpleNamespace(
        tasks=tasks, memory=memory, clients=[], options=[], requests=[], sockets=[],
        ready=True, token_status=200, send_status=200, connect_calls=0,
        connect_gate=None, connection_started=asyncio.Event(),
    )
    original_client = httpx.AsyncClient

    def respond(request: httpx.Request) -> httpx.Response:
        """Serve token, discovery and plain-message endpoints entirely in memory."""
        runtime.requests.append(request)
        if request.url.path == "/app/getAppAccessToken":
            return httpx.Response(runtime.token_status, json={
                "access_token": "offline-token", "expires_in": 7200,
            })
        if request.url.path == "/gateway":
            return httpx.Response(200, json={"url": "wss://gateway.test/ws"})
        if request.url.path == "/v2/users/user/messages":
            return httpx.Response(runtime.send_status, json={"id": "sent-message"})
        raise AssertionError(f"Unexpected offline HTTP request: {request.method} {request.url}")

    def client_factory(**kwargs: Any) -> httpx.AsyncClient:
        """Retain production client settings while injecting a no-network transport."""
        runtime.options.append(kwargs)
        client = original_client(transport=httpx.MockTransport(respond), **kwargs)
        runtime.clients.append(client)
        return client

    async def connect(url: str, **kwargs: Any) -> SocketBoundary:
        """Open a fake peer that sends real Hello/READY protocol frames."""
        assert url == "wss://gateway.test/ws"
        assert kwargs["additional_headers"] == {
            "Authorization": "QQBot offline-token", "X-Union-Appid": "app",
        }
        runtime.connect_calls += 1
        runtime.connection_started.set()
        if runtime.connect_gate is not None:
            await runtime.connect_gate.wait()
        frames = [json.dumps({"op": 10, "d": {"heartbeat_interval": 45000}})]
        if runtime.ready:
            frames.append(json.dumps({
                "op": 0, "t": "READY", "s": 1,
                "d": {"session_id": "session", "user": {"id": "bot-user", "username": "Live Bot"}},
            }))
        socket = SocketBoundary(frames)
        runtime.sockets.append(socket)
        return socket

    async def bounded_wait(awaitable: Any, timeout: float) -> Any:
        """Exercise the actual readiness timeout with a test-sized time budget."""
        assert timeout == 30.0
        return await asyncio.wait_for(awaitable, timeout=0.05)

    monkeypatch.setattr(plugin_module.httpx, "AsyncClient", client_factory)
    monkeypatch.setattr(gateway_module.websockets, "connect", connect)
    for module in (plugin_module, gateway_module, token_module):
        monkeypatch.setattr(module, "get_task_manager", lambda: tasks)
    patch_asyncio(monkeypatch, gateway_module, wait_for=bounded_wait)
    try:
        yield runtime
    finally:
        await tasks.close()
        for client in runtime.clients:
            if not client.is_closed:
                await client.aclose()


def test_configuration_defaults_and_mutable_fields_are_independent() -> None:
    """Config defaults expose supported settings without sharing mutable lists."""
    first, second = make_config(), make_config()
    assert first.plugin.enabled
    assert first.bot.bot_name == "Configured Bot"
    assert first.connection.env == "sandbox"
    assert first.connection.intents == 33554432
    assert first.connection.shard_count == 1
    assert first.features.media_upload_mode == "chunked"
    assert first.features.streaming_content_type == "markdown"
    assert first.features.streaming_update_interval_ms == 500
    assert first.http.http2
    assert first.http.retry_max_attempts == 3
    first.features.group_list.append("group")
    first.features.private_list.append("user")
    first.features.ban_user_id.append("banned")
    first.features.user_alias_map.append("user:alias")
    assert second.features.group_list == second.features.private_list == []
    assert second.features.ban_user_id == second.features.user_alias_map == []


@pytest.mark.parametrize(
    "section,field,value",
    [
        ("connection", "shard_count", 2), ("connection", "reconnect_interval", 0),
        ("connection", "max_reconnect_attempts", -1),
        ("features", "streaming_update_interval_ms", 299),
        ("features", "passive_reply_rate", 1.1),
        ("http", "max_connections", 0), ("http", "request_timeout", 301),
        ("http", "retry_jitter", -0.1),
    ],
)
def test_configuration_rejects_invalid_runtime_bounds(
    section: str, field: str, value: int | float,
) -> None:
    """Declared bounds reject settings that cannot support the runtime contract."""
    with pytest.raises(ValidationError):
        make_config(**{section: {field: value}})


@pytest.mark.parametrize("field", ["app_id", "app_secret"])
@pytest.mark.parametrize("invalid", ["", "  ", "NoNe", "null", "UNDEFINED", "PydanticUndefined"])
def test_identity_placeholders_are_rejected(
    plugin_module: ModuleType, field: str, invalid: str,
) -> None:
    """Reject user-editable placeholder credentials before allocating resources."""
    config = make_config()
    setattr(config.bot, field, invalid)
    with pytest.raises(ValueError, match=field):
        plugin_module._validate_bot_identity(config)
    setattr(config.bot, field, " real-value ")
    plugin_module._validate_bot_identity(config)


def test_plugin_components_and_identity_safe_binding(plugin_module: ModuleType) -> None:
    """Disabled plugins expose no components and stale adapters cannot unbind a new one."""
    config = make_config()
    plugin = plugin_module.QQBotAdapterPlugin(config)
    first = plugin_module.QQBotAdapter(AsyncMock(), plugin)
    second = plugin_module.QQBotAdapter(AsyncMock(), plugin)
    assert plugin.adapter is None
    assert plugin.get_components() == [plugin_module.QQBotAdapter, QQBotService]
    config.plugin.enabled = False
    assert plugin.get_components() == []
    plugin.bind_adapter(first)
    plugin.unbind_adapter(second)
    assert plugin.adapter is first
    plugin.unbind_adapter(first)
    assert plugin.adapter is None


@pytest.mark.parametrize("state", ["no_plugin", "no_config", "no_handlers"])
async def test_uninitialised_adapter_guards(
    plugin_module: ModuleType, state: str,
) -> None:
    """Pre-start receive/send/health/info/reconnect operations remain predictable."""
    plugin = None if state == "no_plugin" else plugin_module.QQBotAdapterPlugin(
        None if state == "no_config" else make_config()
    )
    adapter = plugin_module.QQBotAdapter(AsyncMock(), plugin)
    assert adapter.send_handler is adapter.gateway is adapter.token_manager is None
    assert await adapter.from_platform_message({}) is None
    result = await adapter._send_platform_message({})
    assert result.success is False
    assert result.error == "发送处理器未初始化"
    assert await adapter.health_check() is False
    assert await adapter.get_bot_info() == {
        "bot_id": "unknown_bot", "bot_name": "Configured Bot" if state == "no_handlers" else "Unknown Bot",
        "platform": "qq",
    }
    await adapter.reconnect()
    if state != "no_handlers":
        with pytest.raises(RuntimeError, match="缺少插件配置"):
            await adapter.on_adapter_loaded()
    await adapter.on_adapter_unloaded()


async def test_startup_shares_client_dispatches_and_sends_then_unloads(
    plugin_module: ModuleType, offline_runtime: SimpleNamespace,
) -> None:
    """Run the assembled Adapter through READY, inbound/outbound I/O and shutdown."""
    config = make_config(
        connection={"env": "production", "reconnect_interval": 3, "max_reconnect_attempts": 2},
        features={"markdown_support": True, "media_upload_mode": "url", "user_alias_map": ["user:Alias"]},
        http={"retry_max_attempts": 0, "request_timeout": 12, "connect_timeout": 4},
    )
    plugin = plugin_module.QQBotAdapterPlugin(config)
    sink = SimpleNamespace(send=AsyncMock())
    adapter = plugin_module.QQBotAdapter(sink, plugin)
    try:
        await adapter.on_adapter_loaded()
        assert plugin.adapter is adapter
        assert isinstance(adapter.gateway, GatewayConnection)
        assert isinstance(adapter.token_manager, TokenManager)
        assert isinstance(adapter.send_handler, SendHandler)
        assert isinstance(adapter._message_handler, MessageHandler)
        client = offline_runtime.clients[0]
        assert all(component._http_client is client for component in (
            adapter.gateway, adapter.token_manager, adapter.send_handler, adapter._message_handler,
        ))
        assert offline_runtime.options[0]["trust_env"] is False
        assert offline_runtime.options[0]["timeout"].read == 12
        assert offline_runtime.options[0]["timeout"].connect == 4
        assert offline_runtime.options[0]["limits"].max_connections == config.http.max_connections
        assert adapter.send_handler._markdown_support
        assert adapter.send_handler._media_upload_mode == "url"
        assert adapter.send_handler._retry_max_attempts == 0
        assert await adapter.health_check()
        assert await adapter.get_bot_info() == {
            "bot_id": "bot-user", "bot_name": "Live Bot", "bot_is_bot": True, "platform": "qq",
        }
        await adapter.gateway._handle_payload({
            "op": 0, "t": "C2C_MESSAGE_CREATE", "s": 2,
            "d": {"id": "incoming", "author": {"user_openid": "user"}, "content": "hello"},
        })
        sink.send.assert_awaited_once()
        envelope = sink.send.await_args.args[0]
        assert envelope["message_info"]["user_info"]["user_nickname"] == "Alias"
        assert envelope["message_segment"] == {"type": "text", "data": "hello"}
        assert "default:c2c:user" in offline_runtime.memory.data
        assert await adapter.from_platform_message({}) is None
        result = await adapter._send_platform_message({
            "message_info": {"user_info": {"user_id": "user"}},
            "message_segment": {"type": "text", "data": "reply"},
        })
        assert result.success
        message_request = next(r for r in offline_runtime.requests if r.url.path == "/v2/users/user/messages")
        assert json.loads(message_request.content)["markdown"] == {"content": "reply"}
        offline_runtime.send_status = 503
        assert not (await adapter._send_platform_message({
            "message_info": {"user_info": {"user_id": "user"}},
            "message_segment": {"type": "text", "data": "reply"},
        })).success
    finally:
        await adapter.on_adapter_unloaded()
    assert plugin.adapter is None
    assert client.is_closed
    assert all(socket.closed for socket in offline_runtime.sockets)
    assert all(info.is_done() for info in offline_runtime.tasks.infos)
    assert adapter.gateway is adapter.token_manager is adapter.send_handler is None
    assert adapter._http_client is adapter._gateway_task is adapter._message_handler is None


@pytest.mark.parametrize("failure", ["ready_timeout", "token_http", "identity"])
async def test_startup_failures_never_bind_adapter(
    plugin_module: ModuleType, offline_runtime: SimpleNamespace, failure: str,
) -> None:
    """Unready or invalid startup cannot become the service's active Adapter."""
    config = make_config()
    if failure == "identity":
        config.bot.app_secret = "null"
    offline_runtime.ready = failure != "ready_timeout"
    offline_runtime.token_status = 503 if failure == "token_http" else 200
    plugin = plugin_module.QQBotAdapterPlugin(config)
    adapter = plugin_module.QQBotAdapter(SimpleNamespace(send=AsyncMock()), plugin)
    try:
        with pytest.raises((ValueError, RuntimeError)):
            await adapter.on_adapter_loaded()
        assert not await adapter.health_check()
        assert plugin.adapter is None
        if failure == "identity":
            assert offline_runtime.clients == []
    finally:
        await adapter.on_adapter_unloaded()
    assert all(client.is_closed for client in offline_runtime.clients)


@pytest.fixture
def readiness_manager(
    monkeypatch: pytest.MonkeyPatch, plugin_module: ModuleType, offline_runtime: SimpleNamespace,
) -> tuple[Any, Any, str]:
    """Keep the real start/active registration sequence, using isolated framework globals."""
    from src.core.components.base import adapter as base_adapter
    from src.core.components.state_manager import StateManager
    from src.core.managers import adapter_manager
    from src.core.transport.sink import sink_manager

    def no_sink() -> None:
        """Match a framework without a configured transport sink."""
        raise RuntimeError("no test sink")

    plugin = plugin_module.QQBotAdapterPlugin(make_config())
    manager = adapter_manager.AdapterManager()
    state = StateManager()
    monkeypatch.setattr(adapter_manager, "_global_adapter_manager", manager)
    monkeypatch.setattr(adapter_manager, "_get_plugin_manager", lambda: SimpleNamespace(get_plugin=lambda _: plugin))
    monkeypatch.setattr(adapter_manager, "get_global_registry", lambda: {"qqbot_adapter:adapter:qqbot_adapter": plugin_module.QQBotAdapter})
    monkeypatch.setattr(adapter_manager, "get_global_state_manager", lambda: state)
    monkeypatch.setattr(base_adapter, "get_task_manager", lambda: offline_runtime.tasks.manager)
    monkeypatch.setattr(sink_manager, "get_sink_manager", no_sink)
    return QQBotService(plugin=plugin), manager, "qqbot_adapter:adapter:qqbot_adapter"


async def test_service_waits_for_gateway_and_framework_publication(
    readiness_manager: tuple[Any, Any, str], offline_runtime: SimpleNamespace,
) -> None:
    """A dependent may wait before startup, but must not run before the real manager publishes the adapter."""
    service, manager, signature = readiness_manager
    offline_runtime.connect_gate = asyncio.Event()
    cancelled = asyncio.create_task(service.wait_until_ready(timeout=10.0))
    surviving = asyncio.create_task(service.wait_until_ready(timeout=10.0))
    starting = asyncio.create_task(manager.start_adapter(signature))
    try:
        await asyncio.wait_for(offline_runtime.connection_started.wait(), timeout=2.0)
        assert manager.get_adapter(signature) is None
        assert not cancelled.done()
        assert not surviving.done()
        assert await service.wait_until_ready(timeout=0) is False
        cancelled.cancel()
        with pytest.raises(asyncio.CancelledError):
            await cancelled
        offline_runtime.connect_gate.set()
        assert await asyncio.wait_for(surviving, timeout=2.0) is True
        assert manager.get_adapter(signature) is service.plugin.adapter
        assert await starting is True
        assert await service.wait_until_ready(timeout=0) is True
    finally:
        offline_runtime.connect_gate.set()
        await starting
        for waiter in (cancelled, surviving):
            if not waiter.done():
                waiter.cancel()
        await asyncio.gather(cancelled, surviving, return_exceptions=True)
        if manager.get_adapter(signature) is not None:
            assert await manager.stop_adapter(signature) is True
    assert await service.wait_until_ready(timeout=0) is False


async def test_service_waiter_settles_on_start_failure_and_next_start_can_succeed(
    readiness_manager: tuple[Any, Any, str], offline_runtime: SimpleNamespace,
) -> None:
    """Failed allocation wakes existing waiters, and a fresh generation can become ready."""
    service, manager, signature = readiness_manager
    offline_runtime.token_status = 503
    waiter = asyncio.create_task(service.wait_until_ready(timeout=10.0))
    try:
        assert await manager.start_adapter(signature) is False
        assert await asyncio.wait_for(waiter, timeout=2.0) is False
        assert await service.wait_until_ready(timeout=0) is False
        assert manager.get_adapter(signature) is None
        offline_runtime.token_status = 200
        assert await manager.start_adapter(signature) is True
        assert await service.wait_until_ready(timeout=0) is True
    finally:
        if not waiter.done():
            waiter.cancel()
        await asyncio.gather(waiter, return_exceptions=True)
        if manager.get_adapter(signature) is not None:
            assert await manager.stop_adapter(signature) is True


@pytest.mark.parametrize("timeout", [-1.0, float("inf"), float("nan")])
async def test_service_rejects_unbounded_readiness_timeout(
    plugin_module: ModuleType, timeout: float,
) -> None:
    """A startup waiter must have a finite, non-negative budget."""
    service = QQBotService(plugin=plugin_module.QQBotAdapterPlugin(make_config()))
    with pytest.raises(ValueError, match="timeout"):
        await service.wait_until_ready(timeout=timeout)


async def test_service_rechecks_active_instance_and_does_not_accept_next_generation(
    monkeypatch: pytest.MonkeyPatch, plugin_module: ModuleType, offline_runtime: SimpleNamespace,
) -> None:
    """A waiter woken by a failed generation cannot accept a different active adapter."""
    plugin = plugin_module.QQBotAdapterPlugin(make_config())
    service = QQBotService(plugin=plugin)
    assert await service.wait_until_ready(timeout=0) is False
    old = plugin_module.QQBotAdapter(None, plugin)
    old_lease = await plugin.begin_allocation(old)
    entered = asyncio.Event()
    resume = asyncio.Event()
    wait_for_settlement = plugin._startup_settled.wait

    async def delayed_wait() -> bool:
        """Hold just the old waiter after its startup signal arrives."""
        entered.set()
        settled = await wait_for_settlement()
        await resume.wait()
        return settled

    monkeypatch.setattr(plugin._startup_settled, "wait", delayed_wait)
    waiter = asyncio.create_task(service.wait_until_ready(timeout=10.0))
    await asyncio.wait_for(entered.wait(), timeout=2.0)
    try:
        await plugin.finish_allocation(old_lease, success=False)
        await plugin.request_stop(old)
        new = plugin_module.QQBotAdapter(None, plugin)
        new_lease = await plugin.begin_allocation(new)
        new._gateway = SimpleNamespace(is_connected=True)
        new._send_handler = object()
        plugin.bind_adapter(new)
        await plugin.finish_allocation(new_lease, success=True)
        # READY + the plugin binding alone is not the framework's active registration.
        monkeypatch.setattr(plugin_module.adapter_api, "get_adapter", lambda _: old)
        assert await service.wait_until_ready(timeout=0) is False
        monkeypatch.setattr(plugin_module.adapter_api, "get_adapter", lambda _: new)
        assert await service.wait_until_ready(timeout=0) is True
        new._gateway.is_connected = False
        assert await service.wait_until_ready(timeout=0) is False
        new._gateway.is_connected = True
        new._send_handler = None
        assert await service.wait_until_ready(timeout=0) is False
        new._send_handler = object()
        assert await service.wait_until_ready(timeout=0) is True
        resume.set()
        assert await asyncio.wait_for(waiter, timeout=2.0) is False
    finally:
        if not waiter.done():
            waiter.cancel()
        await asyncio.gather(waiter, return_exceptions=True)


@pytest.mark.parametrize("client_state", ["absent", "closed"])
async def test_reconnect_requires_an_open_shared_client(
    plugin_module: ModuleType, offline_runtime: SimpleNamespace, client_state: str,
) -> None:
    """A configured token manager alone is insufficient for reconnect."""
    plugin = plugin_module.QQBotAdapterPlugin(make_config())
    adapter = plugin_module.QQBotAdapter(AsyncMock(), plugin)
    client = plugin_module.httpx.AsyncClient()
    adapter._token_mgr = TokenManager("app", "secret", client)
    if client_state == "closed":
        await client.aclose()
        adapter._http_client = client
    await adapter.reconnect()
    assert offline_runtime.connect_calls == 0
    assert adapter.gateway is None
    await adapter.on_adapter_unloaded()


@pytest.mark.parametrize("old_task", ["absent", "detached", "done", "cancel", "error"])
@pytest.mark.parametrize("ready", [False, True])
async def test_manual_reconnect_replaces_gateway_and_preserves_dispatch(
    monkeypatch: pytest.MonkeyPatch,
    plugin_module: ModuleType, offline_runtime: SimpleNamespace, old_task: str, ready: bool,
) -> None:
    """Reconnect drains old scheduler handles and keeps real protocol callbacks attached."""
    plugin = plugin_module.QQBotAdapterPlugin(make_config())
    sink = SimpleNamespace(send=AsyncMock())
    adapter = plugin_module.QQBotAdapter(sink, plugin)
    try:
        await adapter.on_adapter_loaded()
        original = adapter.gateway
        await original.stop()
        if adapter._gateway_task.task is not None:
            await adapter._gateway_task.task
        if old_task == "absent":
            adapter._gateway = None
            handle = None
        elif old_task in {"detached", "done"}:
            handle = FakeTaskInfo(done=old_task == "done")
        else:
            started = asyncio.Event()
            handle = offline_runtime.tasks.create_task(
                wait_until_cancelled(started, fail_on_cancel=old_task == "error"), "old-gateway",
            )
            await started.wait()
        adapter._gateway_task = handle
        offline_runtime.ready = ready
        await adapter.reconnect()
        assert adapter.gateway is not original
        assert adapter._gateway_task.name == "qqbot_gateway_reconnect"
        assert adapter.gateway._http_client is offline_runtime.clients[0]
        assert await adapter.health_check() is ready
        if old_task in {"cancel", "error"}:
            assert handle.is_done()
        elif old_task == "detached":
            assert handle.cancelled
        await adapter.gateway._handle_payload({
            "op": 0, "t": "C2C_MESSAGE_CREATE", "s": 3,
            "d": {"id": "after-reconnect", "author": {"user_openid": "user"}, "content": "still routed"},
        })
        sink.send.assert_awaited_once()
        assert sink.send.await_args.args[0]["message_segment"]["data"] == "still routed"

        from ..src.handlers import inbound

        publish = AsyncMock()
        bus = SimpleNamespace(publish=publish, get_subscribers=lambda _event: [object()])
        monkeypatch.setattr(inbound, "get_event_bus", lambda: bus)
        await adapter.gateway._handle_payload({
            "op": 0, "t": "INTERACTION_CREATE", "s": 4, "id": "INTERACTION_CREATE:resume-event",
            "d": {"id": "resume-ack", "type": 11},
        })
        publish.assert_awaited_once()
        event, params = publish.await_args.args
        assert event == inbound.QQBOT_INTERACTION_CREATE_EVENT
        assert params["event_id"] == "INTERACTION_CREATE:resume-event"
        assert params["interaction_id"] == "resume-ack"
        assert sink.send.await_count == 1
    finally:
        await adapter.on_adapter_unloaded()


async def test_concurrent_manual_reconnects_are_serialized(
    plugin_module: ModuleType, offline_runtime: SimpleNamespace,
) -> None:
    """The reconnect lock prevents a second connection while the first awaits READY."""
    plugin = plugin_module.QQBotAdapterPlugin(make_config())
    adapter = plugin_module.QQBotAdapter(SimpleNamespace(send=AsyncMock()), plugin)
    try:
        await adapter.on_adapter_loaded()
        offline_runtime.connection_started.clear()
        offline_runtime.connect_gate = asyncio.Event()
        first = offline_runtime.tasks.create_task(adapter.reconnect(), "first-reconnect")
        await offline_runtime.connection_started.wait()
        second = offline_runtime.tasks.create_task(adapter.reconnect(), "second-reconnect")
        await asyncio.sleep(0)
        assert offline_runtime.connect_calls == 2
        assert not first.is_done() and not second.is_done()
        offline_runtime.connect_gate.set()
        await asyncio.gather(first.task, second.task)
        assert offline_runtime.connect_calls == 3
        assert await adapter.health_check()
    finally:
        await adapter.on_adapter_unloaded()


@pytest.mark.parametrize("fail_cleanup", [False, True])
async def test_unload_drains_tasks_and_preserves_failed_resources(
    monkeypatch: pytest.MonkeyPatch, plugin_module: ModuleType, fail_cleanup: bool,
) -> None:
    """Successful shutdown clears all handles; resource failure stays observable and retained."""
    tasks = RuntimeTasks()
    plugin = plugin_module.QQBotAdapterPlugin(make_config())
    adapter = plugin_module.QQBotAdapter(SimpleNamespace(send=AsyncMock()), plugin)
    plugin.bind_adapter(adapter)
    logger = MagicMock()
    monkeypatch.setattr(plugin_module, "logger", logger)
    client = httpx.AsyncClient(transport=httpx.MockTransport(lambda request: httpx.Response(200)))
    adapter._http_client = client
    adapter._token_mgr = TokenManager("app", "secret", client)
    adapter._gateway = GatewayConnection("app", adapter._token_mgr.ensure_token, 1 << 25, client)
    handles = []
    try:
        for name in ("heartbeat", "gateway", "token"):
            started = asyncio.Event()
            handle = tasks.create_task(wait_until_cancelled(started, fail_on_cancel=fail_cleanup), name)
            await started.wait()
            handles.append(handle)
        adapter._gateway._heartbeat_task, adapter._gateway_task, adapter._token_mgr._refresh_task = handles
        if fail_cleanup:
            monkeypatch.setattr(client._transport, "aclose", AsyncMock(side_effect=OSError("close failed")))
            with pytest.raises(RuntimeError, match="资源关闭失败"):
                await adapter.on_adapter_unloaded()
            assert plugin.adapter is adapter
            assert adapter._http_client is client
            # HTTPX may mark the client closed before its transport raises; the handle is retained.
            assert client.is_closed
        else:
            await adapter.on_adapter_unloaded()
            assert plugin.adapter is None
            assert adapter.gateway is adapter.token_manager is adapter._gateway_task is None
            assert adapter._http_client is adapter._send_handler is adapter._message_handler is None
            assert client.is_closed
        assert all(handle.is_done() for handle in handles)
    finally:
        await tasks.close()
        monkeypatch.undo()
        if not client.is_closed:
            await client.aclose()


@pytest.mark.parametrize("done", [False, True])
async def test_unload_accepts_detached_or_finished_task_handle(
    plugin_module: ModuleType, done: bool,
) -> None:
    """Shutdown tolerates scheduler handles before attachment or after completion."""
    adapter = plugin_module.QQBotAdapter(AsyncMock())
    handle = FakeTaskInfo(done=done)
    adapter._gateway_task = handle
    await adapter.on_adapter_unloaded()
    assert handle.cancelled is (not done)
    assert adapter._gateway_task is None


@pytest.mark.parametrize(
    "user,expected",
    [({}, {"bot_id": "unknown_bot", "bot_name": "Configured Bot", "platform": "qq"}),
     ({"id": "cached", "username": "", "bot": False},
      {"bot_id": "cached", "bot_name": "Configured Bot", "bot_is_bot": False, "platform": "qq"})],
)
async def test_bot_info_uses_cached_user_identity_not_app_id(
    plugin_module: ModuleType, user: dict[str, Any], expected: dict[str, Any],
) -> None:
    """Cached user identity is valid while disconnected and never falls back to AppID."""
    plugin = plugin_module.QQBotAdapterPlugin(make_config())
    adapter = plugin_module.QQBotAdapter(AsyncMock(), plugin)
    async with httpx.AsyncClient(transport=httpx.MockTransport(lambda request: httpx.Response(200))) as client:
        gateway = GatewayConnection("app", AsyncMock(return_value="token"), 1 << 25, client)
        gateway._bot_user = user
        adapter._gateway = gateway
        assert not await adapter.health_check()
        assert await adapter.get_bot_info() == expected


async def test_interaction_ids_reach_real_bus_before_and_after_reconnect(
    monkeypatch: pytest.MonkeyPatch,
    plugin_module: ModuleType,
    offline_runtime: SimpleNamespace,
) -> None:
    """Keep wire reply and ACK IDs independent across both listener lifetimes."""
    from ..src.handlers import inbound

    bus = EventBus("offline-qqbot-interaction")
    monkeypatch.setattr(inbound, "get_event_bus", lambda: bus)
    received: asyncio.Queue[tuple[str, dict[str, Any]]] = asyncio.Queue()

    async def capture(event: str, params: dict[str, Any]) -> tuple[EventDecision, dict[str, Any]]:
        """Act as the isolated downstream EventBus consumer."""
        received.put_nowait((event, params))
        return EventDecision.SUCCESS, params

    unsubscribe = bus.subscribe(inbound.QQBOT_INTERACTION_CREATE_EVENT, capture)
    sink = SimpleNamespace(send=AsyncMock())
    adapter = plugin_module.QQBotAdapter(sink, plugin_module.QQBotAdapterPlugin(make_config()))
    try:
        await adapter.on_adapter_loaded()
        for round_number in (1, 2):
            if round_number == 2:
                await adapter.reconnect()
                assert offline_runtime.sockets[0].closed
            assert offline_runtime.connect_calls == round_number
            assert await adapter.health_check()
            socket = offline_runtime.sockets[-1]
            socket.messages.put_nowait(json.dumps({
                "op": 0, "t": "INTERACTION_CREATE", "s": 2,
                "id": f"INTERACTION_CREATE:wire-{round_number}",
                "d": {"id": f"ack-{round_number}", "type": 11, "scene": "group",
                      "group_openid": "group", "group_member_openid": "member"},
            }))
            socket.messages.put_nowait(json.dumps({
                "op": 0, "t": "INTERACTION_CREATE", "s": 3,
                "d": {"id": f"ack-only-{round_number}", "type": 11},
            }))
            for event_id, interaction_id in (
                (f"INTERACTION_CREATE:wire-{round_number}", f"ack-{round_number}"),
                ("", f"ack-only-{round_number}"),
            ):
                event, params = await asyncio.wait_for(received.get(), timeout=1)
                assert event == inbound.QQBOT_INTERACTION_CREATE_EVENT
                assert params["event_id"] == event_id
                assert params["interaction_id"] == params["raw_event"]["id"] == interaction_id
        assert received.empty()
        sink.send.assert_not_awaited()
        assert {req.url.path for req in offline_runtime.requests} == {"/gateway", "/app/getAppAccessToken"}
    finally:
        unsubscribe()
        await adapter.on_adapter_unloaded()
