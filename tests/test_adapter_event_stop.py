"""真实 AdapterManager/EventBus 停止链的离线端到端回归。"""
from __future__ import annotations

import asyncio
import json
from types import ModuleType, SimpleNamespace
from typing import Any
import pytest

from src.app.plugin_system.api import adapter_api
from src.core.components.registry import ComponentRegistry
from src.core.managers import adapter_manager as manager_module
from src.kernel.event import EventBus, EventDecision

from ..src.handlers import inbound as inbound_module
from .test_coverage_plugin import (
    make_config,
    offline_runtime as offline_runtime,
    plugin_module as plugin_module,
)


@pytest.mark.parametrize("event_kind", ["interaction", "join_request"])
@pytest.mark.parametrize("timeout", [0.0, None])
async def test_real_manager_event_handler_can_stop_adapter_without_wait_cycle(
    monkeypatch: pytest.MonkeyPatch,
    event_kind: str,
    timeout: float | None,
    plugin_module: ModuleType,
    offline_runtime: SimpleNamespace,
) -> None:
    """Manager public stop returns after resources; listener later drains to quiescence."""
    runtime = offline_runtime
    signature = "qqbot_adapter:adapter:qqbot_adapter"
    plugin = plugin_module.QQBotAdapterPlugin(make_config())
    registry = ComponentRegistry()
    registry.register(plugin_module.QQBotAdapter, signature)
    manager = manager_module.AdapterManager()
    state_writes: list[tuple[str, Any]] = []

    class PluginLookup:
        """Return the real plugin instance through the framework lookup boundary."""

        def get_plugin(self, name: str) -> Any:
            """Resolve only the Adapter plugin under test."""
            assert name == "qqbot_adapter"
            return plugin

    class StateLookup:
        """Record real Manager state writes without global application state."""

        async def set_state_async(self, component: str, state: Any) -> None:
            """Capture the Manager's requested lifecycle state."""
            state_writes.append((component, state))

    monkeypatch.setattr(manager_module, "get_global_registry", lambda: registry)
    monkeypatch.setattr(manager_module, "_get_plugin_manager", lambda: PluginLookup())
    monkeypatch.setattr(manager_module, "get_global_state_manager", lambda: StateLookup())
    monkeypatch.setattr(manager_module, "get_adapter_manager", lambda: manager)
    monkeypatch.setattr(manager_module, "_global_adapter_manager", manager)

    import src.core.components.base.adapter as base_adapter_module

    monkeypatch.setattr(
        base_adapter_module, "get_task_manager", lambda: runtime.tasks.manager
    )
    event_bus = EventBus()
    monkeypatch.setattr(inbound_module, "get_event_bus", lambda: event_bus)
    event_name = (
        inbound_module.QQBOT_INTERACTION_CREATE_EVENT
        if event_kind == "interaction"
        else inbound_module.QQBOT_GROUP_JOIN_REQUEST_EVENT
    )
    callback_returned = asyncio.Event()
    observations: list[dict[str, Any]] = []
    holder: dict[str, Any] = {}

    async def stop_handler(name: str, params: dict[str, Any]) -> tuple[EventDecision, dict[str, Any]]:
        """Check the dispatch identity and invoke the same public Adapter API."""
        if event_kind == "interaction":
            assert params["event_id"] == "INTERACTION_CREATE:offline-envelope"
            assert params["interaction_id"] == "offline-interaction"
        else:
            assert params["event_id"] == "offline-request"
        current = asyncio.current_task()
        saved_gateway = holder["gateway"]
        listener = saved_gateway._listen_task.task
        assert current is not None and listener is not None
        stopped = await adapter_api.stop_adapter(signature)
        observations.append({
            "stopped": stopped,
            "client_closed": holder["client"].is_closed,
            "callback_alive": not current.done(),
            "wait_for_subtask": current is not listener,
            "manager_removed": adapter_api.get_adapter(signature) is None,
            "active_owned_tasks": len(runtime.tasks.manager.get_active_tasks()),
        })
        callback_returned.set()
        return EventDecision.SUCCESS, params

    event_bus.subscribe(event_name, stop_handler, timeout=timeout)
    assert await adapter_api.start_adapter(signature) is True
    adapter = adapter_api.get_adapter(signature)
    assert adapter is not None and plugin.adapter is adapter
    gateway = adapter.gateway
    assert gateway is not None
    holder["gateway"] = gateway
    holder["client"] = adapter._http_client
    assert adapter._http_client is not None

    if event_kind == "interaction":
        payload = {
            "id": "offline-interaction",
            "type": 11,
            "scene": "c2c",
            "chat_type": 1,
            "user_openid": "offline-user",
            "data": {"resolved": {}},
        }
        event_type = "INTERACTION_CREATE"
    else:
        payload = {
            "group_openid": "offline-group",
            "join_request_id": "offline-request",
            "member_openid": "offline-user",
        }
        event_type = "GROUP_JOIN_REQUEST"
    socket = runtime.sockets[0]
    socket.messages.put_nowait(json.dumps({
        "op": 0, "t": event_type, "s": 2, "d": payload,
        "id": f"{event_type}:offline-envelope",
    }))
    await asyncio.wait_for(callback_returned.wait(), timeout=2)
    observation = observations[0]
    assert observation["stopped"] is True
    assert observation["client_closed"] is True
    assert observation["callback_alive"] is True
    assert observation["manager_removed"] is True
    assert observation["active_owned_tasks"] > 0
    assert observation["wait_for_subtask"] is (timeout != 0.0)
    assert socket.closed
    assert manager.get_adapter(signature) is None

    owned_tasks = [
        info.task for info in runtime.tasks.manager.get_all_tasks()
        if info.task is not None and info.task is not asyncio.current_task()
    ]
    await asyncio.wait_for(
        asyncio.gather(*owned_tasks, return_exceptions=True), timeout=2
    )
    assert runtime.tasks.manager.get_active_tasks() == []
    assert all(client.is_closed for client in runtime.clients)
    assert state_writes
    assert state_writes[-1][0] == signature
    runtime.tasks.manager.cleanup_tasks()
    assert runtime.tasks.manager.get_all_tasks() == []


async def test_real_manager_double_stop_keeps_framework_race_visible(
    monkeypatch: pytest.MonkeyPatch,
    plugin_module: ModuleType,
    offline_runtime: SimpleNamespace,
) -> None:
    """The plugin drains safely while the unmodified Manager still double-deletes."""
    runtime = offline_runtime
    signature = "qqbot_adapter:adapter:qqbot_adapter"
    plugin = plugin_module.QQBotAdapterPlugin(make_config())
    registry = ComponentRegistry()
    registry.register(plugin_module.QQBotAdapter, signature)
    manager = manager_module.AdapterManager()
    state_writes: list[tuple[str, Any]] = []

    class PluginLookup:
        """Resolve the real plugin through AdapterManager's normal lookup."""

        def get_plugin(self, name: str) -> Any:
            """Return only the plugin under test."""
            assert name == "qqbot_adapter"
            return plugin

    class StateLookup:
        """Capture manager state updates without framework global state."""

        async def set_state_async(self, component: str, state: Any) -> None:
            """Record state updates produced by the real Manager."""
            state_writes.append((component, state))

    monkeypatch.setattr(manager_module, "get_global_registry", lambda: registry)
    monkeypatch.setattr(manager_module, "_get_plugin_manager", lambda: PluginLookup())
    monkeypatch.setattr(manager_module, "get_global_state_manager", lambda: StateLookup())
    monkeypatch.setattr(manager_module, "get_adapter_manager", lambda: manager)
    monkeypatch.setattr(manager_module, "_global_adapter_manager", manager)

    import src.core.components.base.adapter as base_adapter_module

    monkeypatch.setattr(
        base_adapter_module, "get_task_manager", lambda: runtime.tasks.manager
    )
    event_bus = EventBus()
    monkeypatch.setattr(inbound_module, "get_event_bus", lambda: event_bus)
    internal_entered, internal_returned = asyncio.Event(), asyncio.Event()
    close_entered, release_close = asyncio.Event(), asyncio.Event()
    internal_results: list[bool] = []

    async def stop_handler(name: str, params: dict[str, Any]) -> tuple[EventDecision, dict[str, Any]]:
        """Stop through the actual public Adapter API from the live listener callback."""
        internal_entered.set()
        internal_results.append(await adapter_api.stop_adapter(signature))
        internal_returned.set()
        return EventDecision.SUCCESS, params

    event_bus.subscribe(
        inbound_module.QQBOT_INTERACTION_CREATE_EVENT,
        stop_handler,
        timeout=0,
    )
    assert await adapter_api.start_adapter(signature) is True
    adapter = adapter_api.get_adapter(signature)
    assert adapter is not None and adapter._http_client is not None
    client = adapter._http_client
    original_close_resources = adapter._close_resources

    async def gated_close_resources() -> None:
        """Use explicit barriers to overlap external and dispatch-originated stop."""
        close_entered.set()
        await release_close.wait()
        await original_close_resources()

    monkeypatch.setattr(adapter, "_close_resources", gated_close_resources)
    external_stop = runtime.tasks.create_task(
        adapter_api.stop_adapter(signature), "external-manager-stop"
    )
    await asyncio.wait_for(close_entered.wait(), timeout=2)
    runtime.sockets[0].messages.put_nowait(json.dumps({
        "op": 0,
        "t": "INTERACTION_CREATE",
        "s": 3,
        "d": {
            "id": "double-stop-interaction",
            "type": 11,
            "scene": "c2c",
            "chat_type": 1,
            "user_openid": "offline-user",
            "data": {"resolved": {}},
        },
    }))
    await asyncio.wait_for(internal_entered.wait(), timeout=2)
    release_close.set()
    await asyncio.wait_for(internal_returned.wait(), timeout=2)
    assert external_stop.task is not None
    external_result = await asyncio.wait_for(external_stop.task, timeout=2)
    assert internal_results == [True]
    assert external_result is False
    assert manager.get_adapter(signature) is None
    assert client.is_closed
    assert state_writes == [
        (signature, manager_module.ComponentState.ACTIVE),
        (signature, manager_module.ComponentState.INACTIVE),
    ]
    owned = [
        info.task for info in runtime.tasks.manager.get_all_tasks()
        if info.task is not None and info.task is not asyncio.current_task()
    ]
    await asyncio.wait_for(asyncio.gather(*owned, return_exceptions=True), timeout=2)
    assert runtime.tasks.manager.get_active_tasks() == []
    runtime.tasks.manager.cleanup_tasks()
    assert runtime.tasks.manager.get_all_tasks() == []
