"""Offline Adapter reconnect/unload/restart serialization acceptance."""
from __future__ import annotations

import asyncio
from types import ModuleType, SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from .test_adapter_lifecycle import assert_released
from .test_coverage_plugin import (
    make_config,
    offline_runtime as offline_runtime,
    plugin_module as plugin_module,
)
from ..src.lifecycle import GatewayTermination, TerminationReason


async def test_unload_waits_for_inflight_reconnect_then_releases_all_resources(
    monkeypatch: pytest.MonkeyPatch, plugin_module: ModuleType,
    offline_runtime: SimpleNamespace,
) -> None:
    """Concurrent unload cannot close the pool beneath an in-flight reconnect."""
    runtime = offline_runtime
    plugin = plugin_module.QQBotAdapterPlugin(make_config())
    adapter = plugin_module.QQBotAdapter(SimpleNamespace(send=AsyncMock()), plugin)
    await adapter.on_adapter_loaded()
    old_gateway = adapter.gateway
    original_stop = old_gateway.stop
    entered, release = asyncio.Event(), asyncio.Event()

    async def gated_stop(**kwargs: object) -> None:
        """Hold only the network boundary of the existing Gateway stop."""
        entered.set()
        await release.wait()
        await original_stop(**kwargs)

    monkeypatch.setattr(old_gateway, "stop", gated_stop)
    reconnect = runtime.tasks.create_task(adapter.reconnect(), "reconnect-owner")
    await asyncio.wait_for(entered.wait(), timeout=2)
    unload = runtime.tasks.create_task(adapter.on_adapter_unloaded(), "unload-owner")
    await asyncio.sleep(0)
    assert unload.task is not None and not unload.task.done()
    assert adapter._http_client is not None and not adapter._http_client.is_closed
    release.set()
    await asyncio.wait_for(asyncio.gather(reconnect.task, unload.task), timeout=2)
    assert runtime.connect_calls == 1  # STOPPING 已撤销重连租约，不创建旧代 Gateway。
    assert_released(adapter, runtime)


async def test_immediate_load_waits_for_unload_finalizer_before_new_resources(
    monkeypatch: pytest.MonkeyPatch, plugin_module: ModuleType,
    offline_runtime: SimpleNamespace,
) -> None:
    """A quick restart cannot overlap old HTTP cleanup with new pool creation."""
    runtime = offline_runtime
    plugin = plugin_module.QQBotAdapterPlugin(make_config())
    adapter = plugin_module.QQBotAdapter(SimpleNamespace(send=AsyncMock()), plugin)
    await adapter.on_adapter_loaded()
    old_client = adapter._http_client
    original_close = old_client.aclose
    entered, release = asyncio.Event(), asyncio.Event()

    async def gated_close() -> None:
        """Observe and gate the real asynchronous HTTP finalizer."""
        entered.set()
        await release.wait()
        await original_close()

    monkeypatch.setattr(old_client, "aclose", gated_close)
    unload = runtime.tasks.create_task(adapter.on_adapter_unloaded(), "unload-owner")
    await asyncio.wait_for(entered.wait(), timeout=2)
    restart = runtime.tasks.create_task(adapter.on_adapter_loaded(), "restart-owner")
    await asyncio.sleep(0)
    assert restart.task is not None and not restart.task.done()
    assert len(runtime.clients) == 1
    release.set()
    await asyncio.wait_for(asyncio.gather(unload.task, restart.task), timeout=2)
    assert old_client.is_closed
    assert len(runtime.clients) == 2 and adapter._http_client is runtime.clients[1]
    assert plugin.adapter is adapter and await adapter.health_check()
    assert runtime.sockets[0].closed
    await adapter.on_adapter_unloaded()
    assert_released(adapter, runtime)


async def test_stale_adapter_unload_cannot_stop_new_epoch(
    plugin_module: ModuleType, offline_runtime: SimpleNamespace,
) -> None:
    """A late unload from an old Adapter cannot close the current epoch."""
    runtime = offline_runtime
    plugin = plugin_module.QQBotAdapterPlugin(make_config())
    stale = plugin_module.QQBotAdapter(SimpleNamespace(send=AsyncMock()), plugin)
    await stale.on_adapter_loaded()
    await stale.on_adapter_unloaded()

    current = plugin_module.QQBotAdapter(SimpleNamespace(send=AsyncMock()), plugin)
    await current.on_adapter_loaded()
    client, gateway = current._http_client, current.gateway
    await stale.on_adapter_unloaded()

    assert plugin.lifecycle_phase.value == "running"
    assert plugin.adapter is current
    assert current._http_client is client and client is not None and not client.is_closed
    assert current.gateway is gateway
    assert await current.health_check()
    await current.on_adapter_unloaded()
    assert_released(current, runtime)


async def test_starting_rejects_same_epoch_foreign_allocation_owner(
    plugin_module: ModuleType, offline_runtime: SimpleNamespace,
) -> None:
    """Even a matching epoch cannot authorize a foreign owner during startup."""
    runtime = offline_runtime
    runtime.connect_gate = asyncio.Event()
    plugin = plugin_module.QQBotAdapterPlugin(make_config())
    adapter = plugin_module.QQBotAdapter(SimpleNamespace(send=AsyncMock()), plugin)
    foreign = plugin_module.QQBotAdapter(SimpleNamespace(send=AsyncMock()), plugin)
    startup = runtime.tasks.create_task(adapter.on_adapter_loaded(), "startup-owner")
    try:
        await asyncio.wait_for(runtime.connection_started.wait(), timeout=2)
        lease = plugin._allocation
        assert lease is not None and lease.owner is adapter
        assert plugin.adapter is None
        # Model the adversarial same-epoch case without replacing lifecycle logic.
        foreign._load_epoch = plugin.load_epoch
        await foreign.on_adapter_unloaded()
        assert plugin.lifecycle_phase.value == "starting"
        assert plugin._allocation is lease and not lease.revoked
        assert plugin._shutdown is None
        assert adapter._http_client is not None and not adapter._http_client.is_closed
        runtime.connect_gate.set()
        await asyncio.wait_for(startup.task, timeout=2)
        assert plugin.adapter is adapter and await adapter.health_check()
    finally:
        runtime.connect_gate.set()
        await asyncio.gather(startup.task, return_exceptions=True)
        await adapter.on_adapter_unloaded()
    assert_released(adapter, runtime)


async def test_health_monitor_survives_real_custom_reconnect(
    monkeypatch: pytest.MonkeyPatch, plugin_module: ModuleType,
    offline_runtime: SimpleNamespace,
) -> None:
    """The framework loop assumes reconnect restarts monitoring; QQ must preserve it."""
    import importlib

    base = importlib.import_module("src.core.components.base.adapter")
    runtime = offline_runtime
    monkeypatch.setattr(base, "get_task_manager", lambda: runtime.tasks.manager)
    plugin = plugin_module.QQBotAdapterPlugin(make_config())
    adapter = plugin_module.QQBotAdapter(SimpleNamespace(send=AsyncMock()), plugin)
    await adapter.on_adapter_loaded()
    adapter._running = True
    adapter.gateway._ready_event.clear()
    second_poll = asyncio.Event()
    polls = 0

    async def poll_sleep(seconds: float) -> None:
        """Advance only the offline monitor boundary, not Gateway/Token scheduling."""
        nonlocal polls
        assert seconds == 30
        polls += 1
        if polls >= 2:
            second_poll.set()
            await asyncio.Event().wait()

    facade = SimpleNamespace(**{**vars(asyncio), "sleep": poll_sleep})
    monkeypatch.setattr(base, "asyncio", facade)
    monitor = runtime.tasks.create_task(adapter._health_check_loop(), "health-monitor")
    adapter._health_check_task_info = monitor
    try:
        await asyncio.wait_for(second_poll.wait(), timeout=1)
        assert monitor.task is not None and not monitor.task.done()
        assert runtime.connect_calls == 2
        assert await adapter.health_check()
    finally:
        await adapter.stop()
        if monitor.task is not None:
            await asyncio.gather(monitor.task, return_exceptions=True)
    assert_released(adapter, runtime)


async def test_fatal_gateway_termination_blocks_health_reconnect_until_new_epoch(
    plugin_module: ModuleType, offline_runtime: SimpleNamespace,
) -> None:
    """Fatal close is latched before cleanup; full stop/start is the only reset."""
    runtime = offline_runtime
    plugin = plugin_module.QQBotAdapterPlugin(make_config())
    adapter = plugin_module.QQBotAdapter(SimpleNamespace(send=AsyncMock()), plugin)
    await adapter.on_adapter_loaded()
    initial_calls = runtime.connect_calls
    gateway = adapter.gateway
    gateway._handle_close_code(4010)
    assert plugin._termination is not None
    assert plugin._termination.reason.value == "fatal_close"
    await adapter.reconnect()
    assert runtime.connect_calls == initial_calls
    await adapter.on_adapter_unloaded()
    await adapter.on_adapter_loaded()
    assert runtime.connect_calls == initial_calls + 1
    await adapter.on_adapter_unloaded()
    assert_released(adapter, runtime)


async def test_late_old_gateway_termination_cannot_poison_new_epoch(
    plugin_module: ModuleType, offline_runtime: SimpleNamespace,
) -> None:
    """A delayed callback from an old Gateway generation is ignored after reload."""
    runtime = offline_runtime
    plugin = plugin_module.QQBotAdapterPlugin(make_config())
    adapter = plugin_module.QQBotAdapter(SimpleNamespace(send=AsyncMock()), plugin)
    await adapter.on_adapter_loaded()
    old_gateway = adapter.gateway
    old_callback = old_gateway._on_termination
    await adapter.on_adapter_unloaded()
    await adapter.on_adapter_loaded()
    new_gateway = adapter.gateway
    assert old_callback is not None
    old_callback(
        GatewayTermination(
            TerminationReason.FATAL_CLOSE, 4010, old_gateway._generation
        )
    )
    assert adapter.gateway is new_gateway
    assert plugin._termination is None
    await adapter.on_adapter_unloaded()
    assert_released(adapter, runtime)


async def test_external_stop_wakes_ready_wait_and_returns_without_start_deadlock(
    plugin_module: ModuleType, offline_runtime: SimpleNamespace,
) -> None:
    """Stopping while Gateway connect waits must revoke the lease and drain cleanly."""
    runtime = offline_runtime
    runtime.connect_gate = asyncio.Event()
    plugin = plugin_module.QQBotAdapterPlugin(make_config())
    adapter = plugin_module.QQBotAdapter(SimpleNamespace(send=AsyncMock()), plugin)
    startup = runtime.tasks.create_task(adapter.start(), "startup-owner")
    await asyncio.wait_for(runtime.connection_started.wait(), timeout=2)
    stopper = runtime.tasks.create_task(adapter.stop(), "external-stop")
    results = await asyncio.wait_for(
        asyncio.gather(startup.task, stopper.task, return_exceptions=True), timeout=2
    )
    assert isinstance(results[0], RuntimeError)
    assert str(results[0]) == "QQ Bot 适配器启动已被停止请求撤销"
    assert results[1] is None
    assert runtime.connect_calls == 1
    assert adapter.plugin.lifecycle_phase.value == "closed"
    assert adapter.plugin.adapter is None
    assert adapter._http_client is None
    assert runtime.tasks.manager.get_active_tasks() == []
