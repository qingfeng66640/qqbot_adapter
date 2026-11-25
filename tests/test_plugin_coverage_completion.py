"""Offline failure and ownership contracts for the real QQBot plugin lifecycle."""
from __future__ import annotations

import asyncio
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest

from src.core.components.base import adapter as base_adapter_module

from ..src.handlers import outbound as outbound_module
from ..src.gateway import GatewayConnection
from ..src.handlers.outbound import SendHandler
from ..src.lifecycle import (
    GatewayTermination,
    LifecyclePhase,
    TerminationReason,
    current_dispatch_scope,
    enter_dispatch_scope,
    leave_dispatch_scope,
    new_shutdown_operation,
)
from ..src.token_manager import TokenManager
from . import test_coverage_plugin as plugin_test_support
from .coverage_runtime_support import SocketBoundary, patch_asyncio, wait_until_cancelled
from .test_coverage_plugin import make_config


plugin_module = plugin_test_support.plugin_module
offline_runtime = plugin_test_support.offline_runtime


async def mark_allocated(plugin: Any, adapter: Any) -> None:
    """Publish a resource-free generation through the real lease/binding APIs."""
    lease = await plugin.begin_allocation(adapter)
    adapter._startup_lease = lease
    assert plugin.allocation_active(adapter)
    plugin.bind_adapter(adapter)
    await plugin.finish_allocation(lease, success=True)
    adapter._startup_lease = None
    assert plugin.reconnect_allowed(adapter)


@pytest.mark.parametrize("borrowed", [False, True])
async def test_duplicate_load_preserves_existing_http_resource(
    plugin_module: ModuleType, offline_runtime: SimpleNamespace, borrowed: bool,
) -> None:
    """A partially allocated Adapter cannot overwrite its existing client or lease."""
    plugin = plugin_module.QQBotAdapterPlugin(make_config())
    adapter = plugin_module.QQBotAdapter(SimpleNamespace(send=AsyncMock()), plugin)
    client = plugin_module.httpx.AsyncClient()
    adapter._http_client = client
    # Model entry with an existing allocation, before resource publication.
    lease = None
    if borrowed:
        lease = await plugin.begin_allocation(adapter)
        adapter._startup_lease = lease
    with pytest.raises(RuntimeError, match="不能重复加载"):
        await adapter.on_adapter_loaded()
    assert adapter._http_client is client
    assert not client.is_closed
    assert len(offline_runtime.clients) == 1
    assert not offline_runtime.requests
    if borrowed:
        assert plugin._allocation is lease
        assert not lease.done.done()
        await plugin.finish_allocation(lease, success=False)
    else:
        assert plugin._allocation is None
        assert adapter._startup_lease.done.done()
    await adapter._release_resources()
    assert client.is_closed
    assert plugin.lifecycle_phase is LifecyclePhase.CLOSED
    assert all(info.is_done() for info in offline_runtime.tasks.infos)


async def test_base_start_finishes_borrowed_lease_and_health_task(
    monkeypatch: pytest.MonkeyPatch, plugin_module: ModuleType,
    offline_runtime: SimpleNamespace,
) -> None:
    """Real BaseAdapter start/stop preserve outgoing registration and task ownership."""
    monkeypatch.setattr(
        base_adapter_module, "get_task_manager", lambda: offline_runtime.tasks.manager,
    )
    sink = SimpleNamespace(send=AsyncMock(), set_outgoing_handler=MagicMock())
    plugin = plugin_module.QQBotAdapterPlugin(make_config())
    adapter = plugin_module.QQBotAdapter(sink, plugin)
    await adapter.start()
    health = adapter._health_check_task_info
    assert plugin.lifecycle_phase is LifecyclePhase.RUNNING
    assert plugin._allocation is adapter._startup_lease is None
    assert adapter._stopped_health_task is health
    assert adapter._running and not adapter._closed
    sink.set_outgoing_handler.assert_called_once_with(adapter._on_outgoing_from_core)
    await adapter.stop()
    assert health.is_done()
    assert not adapter._running and adapter._closed
    assert adapter._health_check_task_info is None
    assert plugin.adapter is None
    assert plugin._shutdown.resources_closed and plugin._shutdown.quiescent
    assert sink.set_outgoing_handler.call_args.args == (None,)
    assert all(info.is_done() for info in offline_runtime.tasks.infos)


@pytest.mark.parametrize("missing", ["plugin", "config"])
async def test_internal_load_rechecks_configuration(
    plugin_module: ModuleType, missing: str,
) -> None:
    """The resource allocation entry rejects missing configuration without I/O."""
    plugin = None if missing == "plugin" else plugin_module.QQBotAdapterPlugin(None)
    adapter = plugin_module.QQBotAdapter(SimpleNamespace(send=AsyncMock()), plugin)
    with pytest.raises(RuntimeError, match="缺少插件配置"):
        await adapter._load_adapter()
    assert adapter.gateway is adapter.token_manager is adapter._http_client is None


async def test_start_failure_preserves_original_error_when_rollback_fails(
    monkeypatch: pytest.MonkeyPatch, plugin_module: ModuleType,
    offline_runtime: SimpleNamespace,
) -> None:
    """Transport close failure stays visible without replacing the startup error."""
    offline_runtime.token_status = 503
    close_error = OSError("HTTP pool close failed")
    close = AsyncMock(side_effect=close_error)
    monkeypatch.setattr(httpx.MockTransport, "aclose", close)
    log = MagicMock()
    monkeypatch.setattr(plugin_module, "logger", log)
    plugin = plugin_module.QQBotAdapterPlugin(make_config())
    adapter = plugin_module.QQBotAdapter(SimpleNamespace(send=AsyncMock()), plugin)
    with pytest.raises(RuntimeError) as caught:
        await adapter.on_adapter_loaded()
    assert "资源关闭失败" not in str(caught.value)
    assert plugin.lifecycle_phase is LifecyclePhase.CLOSE_FAILED
    assert adapter._startup_lease is plugin._allocation is None
    assert plugin.adapter is None
    operation = plugin._shutdown
    assert operation.resources_error.__cause__ is close_error
    assert operation.quiescent_error is operation.resources_error
    assert not operation.resources_closed and not operation.quiescent
    assert adapter._http_client is offline_runtime.clients[0]
    assert adapter._http_client.is_closed
    log.error.assert_called_once_with("启动失败后的资源回滚失败", exc_info=True)
    close.assert_awaited_once()
    assert all(info.is_done() for info in offline_runtime.tasks.infos)
    with pytest.raises(RuntimeError, match="上一次关闭失败"):
        await plugin.begin_allocation(adapter)


async def test_stop_during_first_token_fetch_revokes_startup(
    monkeypatch: pytest.MonkeyPatch, plugin_module: ModuleType,
    offline_runtime: SimpleNamespace,
) -> None:
    """A real concurrent stop revokes publication while the HTTP token request waits."""
    entered, release = asyncio.Event(), asyncio.Event()
    original = httpx.MockTransport.handle_async_request

    async def blocked_token(transport: Any, request: httpx.Request) -> httpx.Response:
        """Hold only the first token HTTP exchange, not any plugin method."""
        if request.url.path == "/app/getAppAccessToken":
            entered.set()
            await release.wait()
        return await original(transport, request)

    monkeypatch.setattr(httpx.MockTransport, "handle_async_request", blocked_token)
    plugin = plugin_module.QQBotAdapterPlugin(make_config())
    adapter = plugin_module.QQBotAdapter(SimpleNamespace(send=AsyncMock()), plugin)
    start = offline_runtime.tasks.create_task(adapter.on_adapter_loaded(), "start-at-token")
    await entered.wait()
    lease = plugin._allocation
    stop = offline_runtime.tasks.create_task(plugin.request_stop(adapter), "stop-at-token")
    await asyncio.sleep(0)
    assert lease.revoked
    assert not plugin.allocation_active(adapter)
    release.set()
    with pytest.raises(RuntimeError, match="停止请求撤销"):
        await start.task
    await stop.task
    assert lease.done.done()
    assert plugin.lifecycle_phase is LifecyclePhase.CLOSED
    assert plugin.adapter is adapter.gateway is adapter.token_manager is None
    assert offline_runtime.connect_calls == 0
    assert all(client.is_closed for client in offline_runtime.clients)
    assert all(info.is_done() for info in offline_runtime.tasks.infos)


async def test_constructor_boundary_revocation_prevents_gateway_publication(
    monkeypatch: pytest.MonkeyPatch, plugin_module: ModuleType,
    offline_runtime: SimpleNamespace,
) -> None:
    """A revoked lease remains invalid even after real handler construction completes."""
    plugin = plugin_module.QQBotAdapterPlugin(make_config())
    adapter = plugin_module.QQBotAdapter(SimpleNamespace(send=AsyncMock()), plugin)
    original_lock = asyncio.Lock
    allocations = []

    def outbound_lock() -> asyncio.Lock:
        """Inject revocation at handler allocation, without replacing either handler."""
        # Handler construction is synchronous. This is deliberate state injection
        # at its external lock factory, not a claim that an async stop interleaves.
        lease = plugin._allocation
        assert lease is not None and lease.owner is adapter
        lease.revoked = True
        lock = original_lock()
        allocations.append(lock)
        return lock

    patch_asyncio(monkeypatch, outbound_module, Lock=outbound_lock)
    with pytest.raises(RuntimeError, match="停止请求撤销"):
        await adapter.on_adapter_loaded()
    assert len(allocations) == 64
    assert plugin.lifecycle_phase is LifecyclePhase.CLOSED
    assert adapter.gateway is adapter.send_handler is adapter._message_handler is None
    assert adapter.token_manager is adapter._http_client is None
    assert plugin.adapter is plugin._allocation is None
    assert offline_runtime.connect_calls == 0
    assert all(client.is_closed for client in offline_runtime.clients)
    assert all(info.is_done() for info in offline_runtime.tasks.infos)


@pytest.mark.parametrize("exit_kind", ["cancelled", "failed", "completed"])
async def test_standalone_release_observes_gateway_task_and_closes_resources(
    monkeypatch: pytest.MonkeyPatch, plugin_module: ModuleType,
    offline_runtime: SimpleNamespace, exit_kind: str,
) -> None:
    """The no-plugin compatibility entry drains tasks before clearing all handles."""
    adapter = plugin_module.QQBotAdapter(SimpleNamespace(send=AsyncMock()))
    client = plugin_module.httpx.AsyncClient()
    token = TokenManager("app", "secret", client)
    gateway = GatewayConnection("app", token.ensure_token, 1 << 25, client)
    adapter._http_client, adapter._token_mgr, adapter._gateway = client, token, gateway
    started = asyncio.Event()

    async def completed_gateway() -> None:
        """Represent a gateway owner which has already returned normally."""
        started.set()

    coro = (
        completed_gateway() if exit_kind == "completed"
        else wait_until_cancelled(started, fail_on_cancel=exit_kind == "failed")
    )
    info = offline_runtime.tasks.create_task(coro, "standalone-gateway")
    await started.wait()
    if exit_kind == "completed":
        await info.task
        assert info.task.exception() is None and not info.task.cancelled()
    adapter._gateway_task = info
    log = MagicMock()
    monkeypatch.setattr(plugin_module, "logger", log)
    await adapter.on_adapter_unloaded()
    assert info.is_done()
    assert client.is_closed and not token._running and not gateway._running
    assert adapter.gateway is adapter.token_manager is adapter._http_client is None
    assert adapter._gateway_task is adapter._message_handler is adapter.send_handler is None
    assert log.warning.call_count == (exit_kind == "failed")


async def test_resource_close_collects_token_cancellation_and_still_closes_http(
    plugin_module: ModuleType, offline_runtime: SimpleNamespace,
) -> None:
    """Cancellation during TokenManager.stop must not skip the HTTP close attempt."""
    adapter = plugin_module.QQBotAdapter(SimpleNamespace(send=AsyncMock()))
    client = plugin_module.httpx.AsyncClient()
    token = TokenManager("app", "secret", client)
    adapter._http_client, adapter._token_mgr = client, token
    await token._lifecycle_lock.acquire()
    info = offline_runtime.tasks.create_task(adapter._close_resources(), "cancel-token-close")
    try:
        await asyncio.sleep(0)
        assert not info.is_done()
        info.cancel()
        with pytest.raises(RuntimeError, match="资源关闭失败") as caught:
            await info.task
        assert isinstance(caught.value.__cause__, asyncio.CancelledError)
        assert adapter.token_manager is token
        assert client.is_closed and adapter._http_client is None
        assert adapter._message_handler is adapter.send_handler is None
    finally:
        token._lifecycle_lock.release()
        await adapter.on_adapter_unloaded()
    assert info.is_done() and adapter.token_manager is None


async def test_resource_close_does_not_clear_replaced_token_or_http_client(
    monkeypatch: pytest.MonkeyPatch, plugin_module: ModuleType,
    offline_runtime: SimpleNamespace,
) -> None:
    """An old resource finalizer cannot erase handles published while it awaited."""
    adapter = plugin_module.QQBotAdapter(SimpleNamespace(send=AsyncMock()))
    old_client, new_client = plugin_module.httpx.AsyncClient(), plugin_module.httpx.AsyncClient()
    old_token = TokenManager("app", "secret", old_client)
    new_token = TokenManager("app", "secret", new_client)
    adapter._token_mgr, adapter._http_client = old_token, old_client
    ready = asyncio.Event()

    async def token_boundary() -> None:
        """Represent an in-flight token task releasing ownership during cancellation."""
        ready.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            # Like TokenManager's own refresh loop, this boundary finishes normally
            # after observing cancellation and relinquishing the old owner.
            adapter._token_mgr = new_token

    async def replace_client() -> None:
        """Simulate a later HTTP pool becoming current during old transport close."""
        adapter._http_client = new_client

    info = offline_runtime.tasks.create_task(token_boundary(), "old-token-owner")
    old_token._refresh_task = info
    await ready.wait()
    monkeypatch.setattr(old_client._transport, "aclose", replace_client)
    await adapter._close_resources()
    assert info.is_done() and old_client.is_closed
    assert adapter.token_manager is new_token and adapter._http_client is new_client
    assert not new_client.is_closed
    await adapter.on_adapter_unloaded()
    assert new_client.is_closed
    assert adapter.token_manager is adapter._http_client is None


@pytest.mark.parametrize("fail_on_cancel", [False, True])
async def test_drain_observes_stopped_health_task_outcome(
    monkeypatch: pytest.MonkeyPatch, plugin_module: ModuleType,
    offline_runtime: SimpleNamespace, fail_on_cancel: bool,
) -> None:
    """Health task cancellation/error is retrieved without blocking standalone drain."""
    adapter = plugin_module.QQBotAdapter(SimpleNamespace(send=AsyncMock()))
    ready = asyncio.Event()
    info = offline_runtime.tasks.create_task(
        wait_until_cancelled(ready, fail_on_cancel=fail_on_cancel), "stopped-health",
    )
    await ready.wait()
    info.cancel()
    adapter._stopped_health_task = info
    log = MagicMock()
    monkeypatch.setattr(plugin_module, "logger", log)
    await adapter._drain_resources()
    assert info.is_done()
    assert log.warning.call_count == int(fail_on_cancel)
    if fail_on_cancel:
        assert isinstance(info.task.exception(), RuntimeError)
    else:
        assert info.task.cancelled()


async def test_drain_does_not_clear_or_await_current_gateway_task(
    plugin_module: ModuleType, offline_runtime: SimpleNamespace,
) -> None:
    """A current gateway callback cannot await itself or claim its own stack drained."""
    adapter = plugin_module.QQBotAdapter(SimpleNamespace(send=AsyncMock()))

    async def drain_from_owner() -> None:
        """Exercise self-task protection with a real TaskManager-owned task."""
        await adapter._drain_resources()
        assert adapter._gateway_task.task is asyncio.current_task()
        assert not adapter._gateway_task.is_done()

    info = offline_runtime.tasks.create_task(drain_from_owner(), "drain-from-owner")
    adapter._gateway_task = info
    await info.task
    assert info.is_done() and adapter._gateway_task is info
    await adapter._drain_resources()
    assert adapter._gateway_task is None


async def test_late_socket_drain_failure_marks_quiescence_failed(
    monkeypatch: pytest.MonkeyPatch, plugin_module: ModuleType,
    offline_runtime: SimpleNamespace,
) -> None:
    """A socket arriving during close fails drain without undoing the resource barrier."""
    plugin = plugin_module.QQBotAdapterPlugin(make_config())
    adapter = plugin_module.QQBotAdapter(SimpleNamespace(send=AsyncMock()), plugin)
    await mark_allocated(plugin, adapter)
    client = plugin_module.httpx.AsyncClient()
    token = TokenManager("app", "secret", client)
    gateway = GatewayConnection("app", token.ensure_token, 1 << 25, client)
    adapter._http_client, adapter._token_mgr, adapter._gateway = client, token, gateway
    late_socket = SocketBoundary()
    late_socket.close_error = asyncio.CancelledError("socket close cancelled")

    async def publish_late_socket() -> None:
        """Model a previously in-flight connect finishing while HTTP teardown awaits."""
        gateway._ws = late_socket

    monkeypatch.setattr(client._transport, "aclose", publish_late_socket)
    with pytest.raises(RuntimeError, match="任务退栈失败") as caught:
        await adapter._release_resources()
    operation = plugin._shutdown
    assert isinstance(caught.value.__cause__, asyncio.CancelledError)
    assert operation.resources_closed and not operation.quiescent
    assert operation.quiescent_error is caught.value
    assert plugin.lifecycle_phase is LifecyclePhase.CLOSE_FAILED
    assert plugin.adapter is adapter and adapter.gateway is gateway
    assert client.is_closed and adapter._http_client is adapter.token_manager is None
    assert all(info.is_done() for info in offline_runtime.tasks.infos)
    late_socket.close_error = None
    await adapter._drain_resources()
    assert plugin.adapter is adapter.gateway is None


async def test_send_handler_logging_failure_becomes_platform_failure(
    monkeypatch: pytest.MonkeyPatch, plugin_module: ModuleType,
    offline_runtime: SimpleNamespace,
) -> None:
    """Even a failing lower-layer error sink must not leak an exception to CoreSink."""
    adapter = plugin_module.QQBotAdapter(SimpleNamespace(send=AsyncMock()))
    client = plugin_module.httpx.AsyncClient()
    token = TokenManager("app", "secret", client)
    adapter._send_handler = SendHandler(token, client)
    lower_log, adapter_log = MagicMock(), MagicMock()
    lower_log.error.side_effect = OSError("logging sink unavailable")
    monkeypatch.setattr(outbound_module, "logger", lower_log)
    monkeypatch.setattr(plugin_module, "logger", adapter_log)
    result = await adapter._send_platform_message({})
    assert not result.success and result.error == "QQ 消息发送失败"
    assert lower_log.error.call_count == 2
    adapter_log.error.assert_called_once_with("发送 QQ 消息失败", exc_info=True)
    assert not offline_runtime.requests
    await client.aclose()


@pytest.mark.parametrize("exit_kind", ["cancelled", "stopped", "not_running"])
async def test_health_loop_respects_cancellation_and_reconnect_latch(
    monkeypatch: pytest.MonkeyPatch, plugin_module: ModuleType,
    offline_runtime: SimpleNamespace, exit_kind: str,
) -> None:
    """The real framework health loop cannot restart an Adapter after stop/cancel."""
    plugin = plugin_module.QQBotAdapterPlugin(make_config())
    adapter = plugin_module.QQBotAdapter(SimpleNamespace(send=AsyncMock()), plugin)
    await mark_allocated(plugin, adapter)
    entered, release = asyncio.Event(), asyncio.Event()
    sleeps = []

    async def health_tick(delay: float) -> None:
        """Control only the framework timer, leaving both health loops unchanged."""
        sleeps.append(delay)
        entered.set()
        await release.wait()

    patch_asyncio(monkeypatch, base_adapter_module, sleep=health_tick)
    adapter._running = exit_kind != "not_running"
    info = offline_runtime.tasks.create_task(adapter._health_check_loop(), "health-stop-boundary")
    if exit_kind != "not_running":
        await entered.wait()
        if exit_kind == "cancelled":
            info.cancel()
        else:
            plugin.on_gateway_termination(plugin.load_epoch, GatewayTermination(
                TerminationReason.REQUESTED_STOP, None, plugin._gateway_generation,
            ))
            release.set()
    await info.task
    assert info.is_done()
    if exit_kind == "cancelled":
        assert info.task.cancelling() == 1
        assert not info.task.cancelled()
    assert sleeps == ([] if exit_kind == "not_running" else [30])
    assert offline_runtime.connect_calls == 0
    assert adapter.gateway is None
    await adapter.on_adapter_unloaded()


async def test_health_loop_does_not_continue_an_already_cancelled_owner(
    monkeypatch: pytest.MonkeyPatch, plugin_module: ModuleType,
    offline_runtime: SimpleNamespace,
) -> None:
    """A cancellation already observed by the owner still forbids another health round."""
    plugin = plugin_module.QQBotAdapterPlugin(make_config())
    adapter = plugin_module.QQBotAdapter(SimpleNamespace(send=AsyncMock()), plugin)
    await mark_allocated(plugin, adapter)
    adapter._running = True
    ticks = []

    async def stopped_tick(delay: float) -> None:
        """Expose the stop flag at the real framework health timer boundary."""
        ticks.append(delay)
        adapter._running = False

    async def cancelled_owner() -> None:
        """Carry a real, previously observed cancellation into the health loop."""
        current = asyncio.current_task()
        assert current is not None
        current.cancel()
        try:
            await asyncio.sleep(0)
        except asyncio.CancelledError:
            pass
        assert current.cancelling() == 1
        await adapter._health_check_loop()

    patch_asyncio(monkeypatch, base_adapter_module, sleep=stopped_tick)
    info = offline_runtime.tasks.create_task(cancelled_owner(), "already-cancelled-health")
    await info.task
    assert info.is_done() and info.task.cancelling() == 1
    assert ticks == [30] and not adapter._running
    assert adapter.gateway is None and offline_runtime.connect_calls == 0
    await adapter.on_adapter_unloaded()


@pytest.mark.parametrize("missing", ["token", "http", "closed_http", "permission"])
async def test_internal_reconnect_rechecks_resource_and_lifecycle_guards(
    plugin_module: ModuleType, offline_runtime: SimpleNamespace, missing: str,
) -> None:
    """The internal reconnect entry must not allocate a Gateway with stale prerequisites."""
    plugin = plugin_module.QQBotAdapterPlugin(make_config())
    adapter = plugin_module.QQBotAdapter(SimpleNamespace(send=AsyncMock()), plugin)
    client = plugin_module.httpx.AsyncClient()
    if missing != "token":
        adapter._token_mgr = TokenManager("app", "secret", client)
    if missing != "http":
        adapter._http_client = client
    if missing == "closed_http":
        await client.aclose()
    await adapter._reconnect()
    assert adapter.gateway is adapter._gateway_task is None
    assert plugin._gateway_generation == 0
    assert not offline_runtime.requests and offline_runtime.connect_calls == 0
    await adapter.on_adapter_unloaded()
    if not client.is_closed:
        await client.aclose()


async def test_reconnect_rechecks_terminal_latch_after_token_refresh(
    monkeypatch: pytest.MonkeyPatch, plugin_module: ModuleType,
    offline_runtime: SimpleNamespace,
) -> None:
    """A termination delivered during token HTTP I/O prevents replacement of the gateway."""
    plugin = plugin_module.QQBotAdapterPlugin(make_config())
    adapter = plugin_module.QQBotAdapter(SimpleNamespace(send=AsyncMock()), plugin)
    await adapter.on_adapter_loaded()
    original_gateway, original_info = adapter.gateway, adapter._gateway_task
    adapter.token_manager._expires_at = 0
    original = httpx.MockTransport.handle_async_request

    async def latch_after_refresh(transport: Any, request: httpx.Request) -> httpx.Response:
        """Deliver the terminal event while the token HTTP request is in flight."""
        response = await original(transport, request)
        plugin.on_gateway_termination(plugin.load_epoch, GatewayTermination(
            TerminationReason.FATAL_CLOSE, 4004, plugin._gateway_generation,
        ))
        return response

    monkeypatch.setattr(httpx.MockTransport, "handle_async_request", latch_after_refresh)
    await adapter.reconnect()
    assert adapter.gateway is original_gateway and adapter._gateway_task is original_info
    assert offline_runtime.connect_calls == 1
    assert not plugin.reconnect_allowed(adapter)
    await adapter.on_adapter_unloaded()
    assert all(info.is_done() for info in offline_runtime.tasks.infos)


@pytest.mark.parametrize("lost", ["token", "http", "closed_http"])
async def test_reconnect_rechecks_resources_after_old_socket_closes(
    monkeypatch: pytest.MonkeyPatch, plugin_module: ModuleType,
    offline_runtime: SimpleNamespace, lost: str,
) -> None:
    """Resources withdrawn during old-gateway teardown cannot create a new gateway."""
    plugin = plugin_module.QQBotAdapterPlugin(make_config())
    adapter = plugin_module.QQBotAdapter(SimpleNamespace(send=AsyncMock()), plugin)
    await mark_allocated(plugin, adapter)
    client = plugin_module.httpx.AsyncClient()
    token = TokenManager("app", "secret", client)
    gateway = GatewayConnection("app", token.ensure_token, 1 << 25, client)
    adapter._http_client, adapter._token_mgr, adapter._gateway = client, token, gateway
    socket = SocketBoundary()
    gateway._ws = socket

    async def close_and_withdraw() -> None:
        """Model concurrent resource withdrawal at the WebSocket close await point."""
        socket.closed = True
        if lost == "token":
            adapter._token_mgr = None
        elif lost == "http":
            adapter._http_client = None
        else:
            await client.aclose()

    monkeypatch.setattr(socket, "close", close_and_withdraw)
    await adapter._reconnect()
    assert socket.closed and adapter.gateway is gateway
    assert adapter._gateway_task is None and plugin._gateway_generation == 0
    assert offline_runtime.connect_calls == 0
    assert len(offline_runtime.requests) == 1
    await adapter.on_adapter_unloaded()
    if not client.is_closed:
        await client.aclose()
    assert plugin.lifecycle_phase is LifecyclePhase.CLOSED


async def test_begin_allocation_rejects_existing_lease_and_broken_stop_state(
    plugin_module: ModuleType,
) -> None:
    """An active lease or stop without its coordinator must fail instead of allocating."""
    plugin = plugin_module.QQBotAdapterPlugin(make_config())
    adapter = plugin_module.QQBotAdapter(SimpleNamespace(send=AsyncMock()), plugin)
    lease = await plugin.begin_allocation(adapter)
    with pytest.raises(RuntimeError, match="不能重复启动"):
        await plugin.begin_allocation(adapter)
    assert plugin._allocation is lease and not lease.done.done()
    await plugin.finish_allocation(lease, success=False)
    # A missing coordinator is invalid state; explicitly verify the diagnostic guard.
    plugin._phase = LifecyclePhase.STOPPING
    with pytest.raises(RuntimeError, match="停止阶段缺少共享生命周期操作"):
        await plugin.begin_allocation(adapter)
    assert plugin._allocation is None and plugin.load_epoch == 1


@pytest.mark.parametrize("phase", [LifecyclePhase.STOPPING, LifecyclePhase.DRAINING])
async def test_dispatch_origin_cannot_restart_busy_generation(
    plugin_module: ModuleType, phase: LifecyclePhase,
) -> None:
    """Reject restart inside the same dispatch scope without waiting on its own barrier."""
    plugin = plugin_module.QQBotAdapterPlugin(make_config())
    adapter = plugin_module.QQBotAdapter(SimpleNamespace(send=AsyncMock()), plugin)
    plugin._phase = phase
    operation = new_shutdown_operation(adapter, plugin.load_epoch, 0)
    plugin._shutdown = operation
    scope, token = enter_dispatch_scope(plugin, plugin.load_epoch, 0, asyncio.current_task())
    try:
        with pytest.raises(RuntimeError, match="不能在派发链内重启"):
            await plugin.begin_allocation(adapter)
        assert current_dispatch_scope() is scope and scope.active
        assert not operation.resources_result.done() and not operation.quiescent_result.done()
    finally:
        leave_dispatch_scope(scope, token)
    assert current_dispatch_scope() is None


def test_terminal_latch_ignores_wrong_generation_and_preserves_first_failure(
    plugin_module: ModuleType,
) -> None:
    """Only the first blocking termination of the exact current generation wins."""
    plugin = plugin_module.QQBotAdapterPlugin(make_config())
    generation = plugin.next_gateway_generation()
    stale = GatewayTermination(TerminationReason.FATAL_CLOSE, 4004, generation - 1)
    plugin.on_gateway_termination(plugin.load_epoch, stale)
    assert plugin._termination is None
    unexpected = GatewayTermination(TerminationReason.UNEXPECTED_EXIT, None, generation)
    plugin.on_gateway_termination(plugin.load_epoch, unexpected)
    assert plugin._termination is None
    first = GatewayTermination(TerminationReason.RETRY_EXHAUSTED, None, generation)
    plugin.on_gateway_termination(plugin.load_epoch, first)
    plugin.on_gateway_termination(plugin.load_epoch, GatewayTermination(
        TerminationReason.REQUESTED_STOP, None, generation,
    ))
    assert plugin._termination is first


@pytest.mark.parametrize("mismatch", ["owner", "epoch", "already_closed"])
async def test_stop_ignores_foreign_operations_or_closed_unallocated_adapter(
    plugin_module: ModuleType, offline_runtime: SimpleNamespace, mismatch: str,
) -> None:
    """A stale stop caller cannot join or replace another generation's shutdown."""
    plugin = plugin_module.QQBotAdapterPlugin(make_config())
    adapter = plugin_module.QQBotAdapter(SimpleNamespace(send=AsyncMock()), plugin)
    operation = None
    if mismatch == "already_closed":
        plugin._phase = LifecyclePhase.CLOSED
    else:
        owner = object() if mismatch == "owner" else adapter
        epoch = adapter._load_epoch + (mismatch == "epoch")
        operation = new_shutdown_operation(owner, epoch, 0)
        plugin._shutdown = operation
    await plugin.request_stop(adapter)
    assert plugin._shutdown is operation
    assert not offline_runtime.tasks.infos
    if operation is not None:
        assert not operation.resources_result.done() and not operation.quiescent_result.done()


@pytest.mark.parametrize("fail_close", [False, True])
async def test_shutdown_preserves_pre_settled_barriers_and_records_later_failure(
    monkeypatch: pytest.MonkeyPatch, plugin_module: ModuleType,
    offline_runtime: SimpleNamespace, fail_close: bool,
) -> None:
    """Re-observation of settled barriers must not overwrite them or lose close errors."""
    plugin = plugin_module.QQBotAdapterPlugin(make_config())
    adapter = plugin_module.QQBotAdapter(SimpleNamespace(send=AsyncMock()), plugin)
    operation = new_shutdown_operation(adapter, 0, 0)
    # Defensive state injection: the coordinator encounters barriers already settled
    # by an earlier observer. Real asyncio Futures retain their original outcomes.
    operation.resources_result.set_result(None)
    operation.quiescent_result.set_result(None)
    error = OSError("later close failed")
    if fail_close:
        client = plugin_module.httpx.AsyncClient()
        adapter._http_client = client
        monkeypatch.setattr(client._transport, "aclose", AsyncMock(side_effect=error))
    await plugin._run_shutdown(operation, adapter)
    assert operation.resources_result.result() is None
    assert operation.quiescent_result.result() is None
    assert operation.resources_closed is (not fail_close)
    assert operation.quiescent is (not fail_close)
    assert plugin.lifecycle_phase is (
        LifecyclePhase.CLOSE_FAILED if fail_close else LifecyclePhase.CLOSED
    )
    if fail_close:
        assert operation.resources_error.__cause__ is error
        assert operation.quiescent_error is operation.resources_error
    assert current_dispatch_scope() is None
