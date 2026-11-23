"""Adapter 启动回滚、取消清理与重复加载的离线生产回归。"""
from __future__ import annotations

import asyncio
import json
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest

from .test_coverage_plugin import (
    make_config,
    offline_runtime as offline_runtime,
    plugin_module as plugin_module,
)


def assert_released(adapter: Any, runtime: SimpleNamespace) -> None:
    """必须在调用方额外卸载之前完成资源回滚，而非只解绑 Service。"""
    assert adapter.plugin.adapter is None
    assert adapter.gateway is adapter.token_manager is adapter.send_handler is None
    assert adapter._http_client is adapter._gateway_task is adapter._message_handler is None
    assert all(client.is_closed for client in runtime.clients)
    assert all(socket.closed for socket in runtime.sockets)
    assert all(info.is_done() for info in runtime.tasks.infos)


@pytest.mark.parametrize("failure", ["token_http", "ready_timeout", "handler_init", "gateway_init"])
async def test_failed_startup_rolls_back_before_raising_and_can_retry(
    monkeypatch: pytest.MonkeyPatch, plugin_module: ModuleType,
    offline_runtime: SimpleNamespace, failure: str,
) -> None:
    """Token、组件构造或 READY 失败不能留存连接池、后台任务或半启动状态。"""
    runtime = offline_runtime
    plugin = plugin_module.QQBotAdapterPlugin(make_config())
    adapter = plugin_module.QQBotAdapter(SimpleNamespace(send=AsyncMock()), plugin)
    original = getattr(plugin_module, "SendHandler" if failure == "handler_init" else "GatewayConnection")

    def fail(*args: Any, **kwargs: Any) -> None:
        """注入组件构造失败，不替换被测的加载或清理方法。"""
        raise RuntimeError("synthetic component construction failure")

    if failure == "token_http":
        runtime.token_status = 503
    elif failure == "ready_timeout":
        runtime.ready = False
    else:
        monkeypatch.setattr(plugin_module, "SendHandler" if failure == "handler_init" else "GatewayConnection", fail)
    with pytest.raises(RuntimeError):
        await adapter.on_adapter_loaded()
    assert_released(adapter, runtime)
    runtime.token_status, runtime.ready = 200, True
    if failure in {"handler_init", "gateway_init"}:
        monkeypatch.setattr(plugin_module, "SendHandler" if failure == "handler_init" else "GatewayConnection", original)
    await adapter.on_adapter_loaded()
    assert plugin.adapter is adapter
    await adapter.on_adapter_unloaded()
    assert_released(adapter, runtime)


async def test_cancelled_startup_rolls_back_without_external_unload(
    plugin_module: ModuleType, offline_runtime: SimpleNamespace,
) -> None:
    """取消等待 READY 的加载必须先结束后台资源，再将取消交还调用方。"""
    runtime = offline_runtime
    runtime.connect_gate = asyncio.Event()
    plugin = plugin_module.QQBotAdapterPlugin(make_config())
    adapter = plugin_module.QQBotAdapter(SimpleNamespace(send=AsyncMock()), plugin)
    owner = runtime.tasks.create_task(adapter.on_adapter_loaded(), "startup-owner")
    assert owner.task is not None
    await asyncio.wait_for(runtime.connection_started.wait(), timeout=2)
    owner.cancel()
    with pytest.raises(asyncio.CancelledError):
        await owner.task
    assert_released(adapter, runtime)


async def test_repeated_load_does_not_replace_live_resources(
    plugin_module: ModuleType, offline_runtime: SimpleNamespace,
) -> None:
    """重复加载不得覆盖已拥有的客户端和任务句柄。"""
    runtime = offline_runtime
    plugin = plugin_module.QQBotAdapterPlugin(make_config())
    adapter = plugin_module.QQBotAdapter(SimpleNamespace(send=AsyncMock()), plugin)
    await adapter.on_adapter_loaded()
    client, gateway, token = adapter._http_client, adapter.gateway, adapter.token_manager
    with pytest.raises(RuntimeError, match="已启动"):
        await adapter.on_adapter_loaded()
    assert len(runtime.clients) == 1
    assert adapter._http_client is client and adapter.gateway is gateway and adapter.token_manager is token
    assert plugin.adapter is adapter and await adapter.health_check()
    await adapter.on_adapter_unloaded()
    assert_released(adapter, runtime)


async def test_unload_cancellation_waits_for_client_close_and_then_propagates(
    monkeypatch: pytest.MonkeyPatch, plugin_module: ModuleType, offline_runtime: SimpleNamespace,
) -> None:
    """卸载调用方取消不得打断资源释放，也不能吞掉调用方取消。"""
    runtime = offline_runtime
    plugin = plugin_module.QQBotAdapterPlugin(make_config())
    adapter = plugin_module.QQBotAdapter(SimpleNamespace(send=AsyncMock()), plugin)
    await adapter.on_adapter_loaded()
    client = adapter._http_client
    real_close = client.aclose
    closing, release = asyncio.Event(), asyncio.Event()

    async def delayed_close() -> None:
        """使 HTTP 关闭包含真正的异步清理屏障。"""
        closing.set()
        await release.wait()
        await real_close()

    monkeypatch.setattr(client, "aclose", delayed_close)
    owner = runtime.tasks.create_task(adapter.on_adapter_unloaded(), "unload-owner")
    assert owner.task is not None
    await asyncio.wait_for(closing.wait(), timeout=2)
    owner.cancel()
    await asyncio.sleep(0)
    waited = not owner.task.done()
    release.set()
    with pytest.raises(asyncio.CancelledError):
        await owner.task
    assert waited and client.is_closed
    assert_released(adapter, runtime)


async def test_unload_observes_finished_gateway_failure(
    plugin_module: ModuleType, offline_runtime: SimpleNamespace,
) -> None:
    """已失败的后台 Gateway 任务也必须被观察并释放，不遗留任务异常。"""
    runtime = offline_runtime
    plugin = plugin_module.QQBotAdapterPlugin(make_config())
    adapter = plugin_module.QQBotAdapter(SimpleNamespace(send=AsyncMock()), plugin)

    async def failed() -> None:
        """模拟已退出且尚未被读取的后台失败。"""
        raise RuntimeError("synthetic gateway failure")

    info = runtime.tasks.create_task(failed(), "finished-gateway")
    assert info.task is not None
    await asyncio.sleep(0)
    adapter._gateway_task = info
    await adapter.on_adapter_unloaded()
    assert not info.task._log_traceback
    assert_released(adapter, runtime)


async def test_repeated_offline_start_reconnect_send_and_stop_leave_no_resources(
    plugin_module: ModuleType, offline_runtime: SimpleNamespace,
) -> None:
    """合成协议压力循环检验资源归零，不冒充真实平台长时间运行验收。"""
    runtime = offline_runtime
    plugin = plugin_module.QQBotAdapterPlugin(make_config(http={"retry_max_attempts": 0}))
    received: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
    sink = SimpleNamespace(send=AsyncMock(side_effect=received.put_nowait))
    adapter = plugin_module.QQBotAdapter(sink, plugin)
    for index in range(20):
        await adapter.on_adapter_loaded()
        assert await adapter.health_check()
        if index % 5 == 0:
            await adapter.reconnect()
            assert await adapter.health_check()
        for event_type, target, author, identity_field in (
            ("C2C_MESSAGE_CREATE", {}, {"user_openid": "same-id"}, "qq_user_openid"),
            ("GROUP_AT_MESSAGE_CREATE", {"group_openid": "group"},
             {"member_openid": "same-id"}, "qq_member_openid"),
        ):
            message_id = f"{event_type}-{index}"
            runtime.sockets[-1].messages.put_nowait(json.dumps({
                "op": 0, "s": 2, "t": event_type,
                "d": {**target, "id": message_id, "author": author, "content": "synthetic loop"},
            }))
            envelope = await asyncio.wait_for(received.get(), timeout=1)
            assert envelope["metadata"]["qq_event_id"] == message_id
            assert envelope["metadata"][identity_field] == "same-id"
            assert envelope["metadata"].get("qq_group_openid") == target.get("group_openid")
        result = await adapter._send_platform_message({
            "message_info": {"user_info": {"user_id": "user"}},
            "message_segment": {"type": "text", "data": "synthetic loop"},
        })
        assert result.success
        await adapter.on_adapter_unloaded()
        assert_released(adapter, runtime)
    assert sum(request.url.path.endswith("/messages") for request in runtime.requests) == 20
    assert runtime.connect_calls == 24
    assert sink.send.await_count == 40
    assert received.empty()
