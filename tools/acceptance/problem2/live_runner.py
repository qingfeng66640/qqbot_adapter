"""通过注入 IO 和框架根目录运行的 Problem 2 便携式执行器。

导入此模块仅定义辅助函数。实时入口需要显式指定运行目录，
并在该目录中提供固定的凭据副本。
"""
from __future__ import annotations

import argparse
import asyncio
import contextlib
import ctypes
import importlib
import importlib.metadata
import json
import re
import ssl
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .adjudication import adjudicate_status, build_phase_evidence
from .bootstrap import (
    attempt_exists,
    claim_marker,
    consume_fixed_credential,
    require_directory,
    require_framework_root,
    require_plugin_root,
    validate_credential_argument,
)
from .fingerprint import fingerprints as _fingerprints
from .observer import Audit, Discard, observing_close, observing_forward, wait_discovery_window
from .policy import BudgetExceeded, discovery_authentication_proved, expected_refresh_delay, number, resource_trend

OUTPUT = sys.stdout


def fingerprints(plugin_root: Path, framework_root: Path) -> dict[str, str]:
    """为明确选定的插件候选项和框架源文件计算指纹。"""
    return _fingerprints(plugin_root, framework_root)


def memory_sample() -> dict[str, Any]:
    """通过标准库读取 Windows 内存和句柄计数。"""
    result: dict[str, Any] = {"python_threads": threading.active_count()}
    if sys.platform != "win32":
        result["memory_metrics_unavailable"] = True
        return result
    try:
        from ctypes import wintypes

        class Counters(ctypes.Structure):
            """字段大小与指针一致的 PROCESS_MEMORY_COUNTERS_EX。"""

            _fields_ = [("cb", wintypes.DWORD), ("PageFaultCount", wintypes.DWORD)] + [
                (name, ctypes.c_size_t)
                for name in (
                    "PeakWorkingSetSize",
                    "WorkingSetSize",
                    "QuotaPeakPagedPoolUsage",
                    "QuotaPagedPoolUsage",
                    "QuotaPeakNonPagedPoolUsage",
                    "QuotaNonPagedPoolUsage",
                    "PagefileUsage",
                    "PeakPagefileUsage",
                    "PrivateUsage",
                )
            ]

        kernel, psapi = ctypes.WinDLL("kernel32"), ctypes.WinDLL("psapi")
        kernel.GetCurrentProcess.restype = wintypes.HANDLE
        handle = kernel.GetCurrentProcess()
        psapi.GetProcessMemoryInfo.argtypes = [wintypes.HANDLE, ctypes.c_void_p, wintypes.DWORD]
        kernel.GetProcessHandleCount.argtypes = [wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD)]
        counters = Counters()
        counters.cb = ctypes.sizeof(counters)
        if psapi.GetProcessMemoryInfo(handle, ctypes.byref(counters), counters.cb):
            result.update(rss_bytes=counters.WorkingSetSize, private_bytes=counters.PrivateUsage)
        count = wintypes.DWORD()
        if kernel.GetProcessHandleCount(handle, ctypes.byref(count)):
            result["handles"] = count.value
    except Exception as error:
        result["memory_metric_error_type"] = type(error).__name__
    return result


async def _wait_for_refresh_proof(audit: Any, adapter: Any, report: dict[str, Any]) -> None:
    """自然刷新后调用一次生产环境的发现方法。"""
    manager = adapter.token_manager
    generation = audit.generations.get(manager)
    valid_before = manager.is_token_valid()
    if not valid_before:
        raise RuntimeError("Natural refresh did not leave a valid token")
    current = await manager.ensure_token()
    unchanged_generation = audit.generations.get(manager) == generation
    matches = current == manager.access_token
    del current
    await wait_discovery_window(audit)
    first = len(report["http"])
    await adapter.gateway._get_gateway_url()
    calls = [row for row in report["http"][first:] if row["kind"] == "discovery"]
    passed = discovery_authentication_proved(calls, generation, audit.generations.get(manager))
    report["refresh_proofs"].append(
        {
            "t": audit.now(),
            "refresh_generation": generation,
            "current_generation": audit.generations.get(manager),
            "valid_before_ensure": valid_before,
            "ensure_returned_current_generation": matches and unchanged_generation,
            "production_discovery_authenticated": bool(passed),
        }
    )
    if not passed or not matches or not unchanged_generation:
        raise RuntimeError("Refreshed generation authentication proof failed")


async def exercise(
    credentials: dict[str, str],
    report: dict[str, Any],
    options: argparse.Namespace,
    *,
    run_directory: Path,
    plugin_root: Path,
    framework_root: Path,
) -> None:
    """从资源获取到清理，全程管理所有资源和可回滚补丁。"""
    directory = require_directory(run_directory)
    plugin = require_plugin_root(plugin_root)
    framework = require_framework_root(framework_root)
    from src.kernel.concurrency import TaskManager

    owned: Any = None
    patches: list[tuple[Any, str, Any]] = []
    try:
        owned = TaskManager(process_workers=1)
        await _exercise_owned(
            credentials,
            report,
            options,
            owned,
            patches,
            run_directory=directory,
            plugin_root=plugin,
            framework_root=framework,
        )
    finally:
        try:
            if owned is not None:
                owned.cleanup_tasks()
        finally:
            try:
                if owned is not None:
                    owned.shutdown_process_pool(wait=True, cancel_futures=True)
            finally:
                try:
                    for obj, name, original in reversed(patches):
                        try:
                            setattr(obj, name, original)
                        except BaseException as error:
                            report.setdefault("patch_restore_error_types", []).append(type(error).__name__)
                            report["status"] = "failed"
                finally:
                    credentials.clear()


async def _exercise_owned(
    credentials: dict[str, str],
    report: dict[str, Any],
    options: argparse.Namespace,
    owned: Any,
    patches: list[tuple[Any, str, Any]],
    *,
    run_directory: Path,
    plugin_root: Path,
    framework_root: Path,
) -> None:
    """在已建立的回滚保护中运行生产类。"""
    import httpx

    audit = Audit(
        report,
        run_directory,
        {
            "token": options.token_budget,
            "discovery": options.discovery_budget,
            "wss": options.wss_budget,
        },
    )
    plugin_module = importlib.import_module("plugins.qqbot_adapter.plugin")
    gateway_module = importlib.import_module("plugins.qqbot_adapter.src.gateway")
    token_module = importlib.import_module("plugins.qqbot_adapter.src.token_manager")
    base_module = importlib.import_module("src.core.components.base.adapter")
    config_module = importlib.import_module("plugins.qqbot_adapter.config")
    original_client, original_connect = httpx.AsyncClient, gateway_module.websockets.connect
    original_fetch = token_module.TokenManager.fetch_token
    original_listener = gateway_module.GatewayConnection._listen_loop
    observed_socket_types: set[type[Any]] = set()

    def patch(obj: Any, name: str, value: Any) -> None:
        """安装可回滚的观察器或任务管理器路由。"""
        patches.append((obj, name, getattr(obj, name)))
        setattr(obj, name, value)

    for name, module in list(sys.modules.items()):
        if name == "plugins.qqbot_adapter" or name.startswith("plugins.qqbot_adapter."):
            if hasattr(module, "logger"):
                patch(module, "logger", audit)
            if hasattr(module, "get_task_manager"):
                patch(module, "get_task_manager", lambda: owned)
    patch(base_module, "get_task_manager", lambda: owned)

    async def observed_fetch(manager: Any) -> str:
        """等待未修改的生产环境获取操作完成，并仅观察安全元数据。"""
        if manager not in audit.manager_numbers:
            audit.manager_numbers[manager] = len(audit.manager_numbers) + 1
        info = manager._refresh_task
        natural = info is not None and info.task is asyncio.current_task()
        reason = "natural_refresh" if natural else ("startup" if not manager._running else "on_demand")
        before = manager.access_token
        due = audit.previous_due.get(manager)
        row: dict[str, Any] = {"manager": audit.manager_numbers[manager], "reason": reason, "t": audit.now()}
        if due is not None:
            row["expected_due_t"] = due
            row["start_minus_due_seconds"] = round(row["t"] - due, 6)
        context = audit.fetch_context.set(row)
        try:
            value = await original_fetch(manager)
            audit.next_generation += 1
            generation = audit.next_generation
            audit.generations[manager] = generation
            row.update(
                success=True,
                generation=generation,
                token_changed=bool(before) and before != value,
                had_prior_token=bool(before),
                valid=manager.is_token_valid(),
                completed_t=audit.now(),
            )
            remaining = manager._expires_at - time.time()
            row["effective_remaining_seconds"] = round(remaining, 6)
            delay = expected_refresh_delay(remaining)
            row["expected_delay_seconds"] = delay
            row["next_due_is_observation_estimate"] = True
            if delay is not None:
                audit.previous_due[manager] = audit.now() + delay
                row["next_expected_due_t"] = round(audit.previous_due[manager], 6)
            if natural:
                audit.refreshed.put_nowait(row)
            return value
        except BaseException as error:
            row.update(success=False, error_type=type(error).__name__, completed_t=audit.now())
            raise
        finally:
            audit.fetch_context.reset(context)
            report["token_fetches"].append(row)

    class OfficialTransport(httpx.AsyncBaseTransport):
        """仅转发获准的 HTTPS 令牌和网关请求。"""

        def __init__(self, config: dict[str, Any]) -> None:
            """保留生产环境的 HTTP/2、TLS、直连环境和重试设置。"""
            self.inner = httpx.AsyncHTTPTransport(
                http2=config.get("http2", False),
                trust_env=False,
                retries=0,
                limits=config["limits"],
                verify=True,
            )
            self.closed = False
            audit.transports.append(self)

        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            """观察并转发原始 HTTP 请求，不对其进行改写。"""
            allowed = {
                ("POST", "/app/getAppAccessToken"): "token",
                ("GET", "/gateway"): "discovery",
            }
            kind = allowed.get((request.method, request.url.path))
            if (
                request.url.scheme != "https"
                or request.url.host != "api.bot.qq.com"
                or request.url.port not in (None, 443)
                or request.url.query
                or request.url.userinfo
                or kind is None
            ):
                audit.stop_for("unapproved_http_request")
                raise BudgetExceeded("unapproved_http_request")
            audit.reserve(kind)
            manager = audit.adapter.token_manager if audit.adapter is not None else None
            row: dict[str, Any] = {"kind": kind, "t": audit.now(), "phase": report["phase"]}
            if kind == "token":
                body = json.loads(request.content)
                row["request_shape_valid"] = (
                    isinstance(body, dict)
                    and set(body) == {"appId", "clientSecret"}
                    and isinstance(body.get("appId"), str)
                    and bool(body.get("clientSecret"))
                    and "application/json" in request.headers.get("Content-Type", "")
                )
                audit.token_inflight += 1
                audit.max_token_inflight = max(audit.max_token_inflight, audit.token_inflight)
            else:
                row["request_shape_valid"] = (
                    not request.content
                    and manager is not None
                    and request.headers.get("Authorization") == "QQBot " + manager.access_token
                )
                row["token_generation"] = audit.generations.get(manager)
                audit.gateway_inflight += 1
                audit.max_gateway_inflight = max(audit.max_gateway_inflight, audit.gateway_inflight)
            report["http"].append(row)
            try:
                response = await self.inner.handle_async_request(request)
                row["status"] = response.status_code
                await response.aread()
                try:
                    data = response.json()
                except (ValueError, UnicodeError):
                    data = None
                if isinstance(data, dict):
                    code = data.get("code", data.get("err_code"))
                    row["business_code"] = number(code)
                    row["business_error"] = any(
                        data.get(field) not in (None, 0, "0", "")
                        for field in ("code", "err_code")
                    )
                    row["numeric_business_codes"] = [
                        number(data[field])
                        for field in ("code", "err_code")
                        if number(data.get(field)) is not None
                    ]
                    row["rate_limit_word_hint"] = bool(
                        re.search(
                            r"频率|频控|限流|too many|rate.limit",
                            str(data.get("message", "")),
                            re.I,
                        )
                    )
                    if kind == "token":
                        row["expires_in"] = number(data.get("expires_in"))
                        context = audit.fetch_context.get()
                        if context is not None:
                            context["platform_expires_in"] = row["expires_in"]
                    else:
                        row["gateway_url_present"] = isinstance(data.get("url"), str) and bool(data["url"].strip())
                row["retry_after_seconds"] = number(response.headers.get("Retry-After"))
                return response
            except BaseException as error:
                row["error_type"] = type(error).__name__
                raise
            finally:
                row["elapsed_seconds"] = round(audit.now() - row["t"], 6)
                if kind == "token":
                    audit.token_inflight -= 1
                    context = audit.fetch_context.get()
                    if context is not None:
                        context.update(
                            http_status=row.get("status"),
                            business_code=row.get("business_code"),
                            http_elapsed_seconds=row["elapsed_seconds"],
                        )
                else:
                    audit.gateway_inflight -= 1

        async def aclose(self) -> None:
            """关闭真实的 HTTP 连接池，并仅公开关闭标志。"""
            await self.inner.aclose()
            self.closed = True

    def client_factory(**config: Any) -> Any:
        """仅将转发传输层注入原始 HTTP 客户端。"""
        client = original_client(transport=OfficialTransport(config), **config)
        audit.clients.append(client)
        return client

    async def official_connect(uri: str, **options_: Any) -> Any:
        """保持真实 WSS、服务端帧和证书校验不变。"""
        parsed = httpx.URL(uri)
        if (
            parsed.scheme != "wss"
            or parsed.host not in {"api.bot.qq.com", "api.sgroup.qq.com", "sandbox.api.sgroup.qq.com"}
            or parsed.userinfo
            or parsed.port not in (None, 443)
        ):
            audit.stop_for("unapproved_wss_destination")
            raise BudgetExceeded("unapproved_wss_destination")
        context = options_.get("ssl")
        if context is not None and (
            not isinstance(context, ssl.SSLContext)
            or context.verify_mode != ssl.CERT_REQUIRED
            or not context.check_hostname
        ):
            audit.stop_for("unverified_wss_tls")
            raise BudgetExceeded("unverified_wss_tls")
        audit.reserve("wss")
        headers = options_.get("additional_headers", {})
        manager = audit.adapter.token_manager
        row = {
            "t": audit.now(),
            "phase": report["phase"],
            "token_generation": audit.generations.get(manager),
            "request_headers_valid": (
                headers.get("Authorization") == "QQBot " + manager.access_token
                and headers.get("X-Union-Appid") == str(manager._app_id)
            ),
            "wss_generation": len(report["wss_attempts"]) + 1,
        }
        report["wss_attempts"].append(row)
        try:
            connector = original_connect(uri, **options_)

            def validate_direct_route(destination: str) -> None:
                """拒绝自动使用第三方代理路由。"""
                if not hasattr(connector, "proxy") or connector.proxy is None:
                    return
                namespace = type(connector).create_connection.__globals__
                resolver, parser = namespace.get("get_proxy"), namespace.get("parse_uri")
                if (
                    connector.proxy is not True
                    or not callable(resolver)
                    or not callable(parser)
                    or resolver(parser(destination)) is not None
                ):
                    audit.stop_for("unapproved_or_unverifiable_wss_proxy_route")
                    raise BudgetExceeded("unapproved_or_unverifiable_wss_proxy_route")

            validate_direct_route(uri)
            if hasattr(connector, "process_redirect"):
                original_redirect = connector.process_redirect

                def guarded_redirect(error: Exception) -> Any:
                    """在发起下一次带鉴权的握手前验证每个实际重定向。"""
                    destination = original_redirect(error)
                    if isinstance(destination, str):
                        redirected = httpx.URL(destination)
                        if (
                            redirected.scheme != "wss"
                            or redirected.host not in {"api.bot.qq.com", "api.sgroup.qq.com", "sandbox.api.sgroup.qq.com"}
                            or redirected.userinfo
                            or redirected.port not in (None, 443)
                        ):
                            audit.stop_for("unapproved_wss_redirect")
                            raise BudgetExceeded("unapproved_wss_redirect")
                        validate_direct_route(destination)
                        audit.reserve("wss")
                        audit.event("official_wss_redirect")
                    return destination

                connector.process_redirect = guarded_redirect
            connection = await connector
            row["connected"] = True
            audit.sockets.append(connection)
            audit.socket_generations[id(connection)] = row["wss_generation"]
            connection_type = type(connection)
            if connection_type not in observed_socket_types:
                patch(connection_type, "send", observing_forward(connection_type.send, audit.observe_send))
                patch(connection_type, "close", observing_close(connection_type.close, audit.observe_close))
                observed_socket_types.add(connection_type)
            return connection
        except BaseException as error:
            row.update(connected=False, error_type=type(error).__name__)
            raise
        finally:
            row["elapsed_seconds"] = round(audit.now() - row["t"], 6)

    async def observed_listener(gateway: Any) -> Any:
        """在监听器清理期间保留真实套接字，并且仅观察 close_code。"""
        ws = gateway._ws
        try:
            return await original_listener(gateway)
        finally:
            audit.observe_close(ws, boundary="listener_exit", gateway=gateway)

    patch(
        gateway_module.GatewayConnection,
        "_handle_payload",
        observing_forward(gateway_module.GatewayConnection._handle_payload, audit.observe_payload),
    )
    patch(gateway_module.GatewayConnection, "_listen_loop", observed_listener)
    patch(token_module.TokenManager, "fetch_token", observed_fetch)
    patch(httpx, "AsyncClient", client_factory)
    patch(gateway_module.websockets, "connect", official_connect)

    class QuietSink:
        """丢弃接收的业务信封，绝不发送响应。"""

        async def send(self, envelope: Any) -> None:
            """不保留接收的业务事件，也不作响应。"""
            return None

    adapter: Any = None
    plugin: Any = None
    unhealthy_since: float | None = None

    def sample() -> None:
        """采集仅限本地的有界指标，不请求网络数据。"""
        nonlocal unhealthy_since
        now = audit.now()
        healthy = bool(
            adapter is not None
            and adapter.gateway is not None
            and adapter.gateway.is_connected
        )
        if not healthy and unhealthy_since is None:
            unhealthy_since = now
        if healthy:
            unhealthy_since = None
        pool_connections = 0
        for transport in audit.transports:
            pool_connections += sum(
                not connection.is_closed() for connection in transport.inner._pool.connections
            )
        row = {
            "t": now,
            "phase": report["phase"],
            "soak_seconds": round(now - audit.soak_start, 3) if audit.soak_start is not None else 0,
            "healthy": healthy,
            "health_monitor_alive": bool(
                adapter is not None
                and adapter._health_check_task_info is not None
                and adapter._health_check_task_info.task is not None
                and not adapter._health_check_task_info.task.done()
            ),
            "unhealthy_seconds": round(now - unhealthy_since, 3) if unhealthy_since is not None else 0,
            "active_tasks": owned.get_active_task_count(),
            "registered_tasks": len(owned.get_all_tasks()),
            "open_wss": sum(getattr(socket.state, "name", "") != "CLOSED" for socket in audit.sockets),
            "open_http_clients": sum(not client.is_closed for client in audit.clients),
            "pool_connections": pool_connections,
            "token_valid": bool(
                adapter is not None
                and adapter.token_manager is not None
                and adapter.token_manager.is_token_valid()
            ),
            "ack_count": audit.signal_counts["heartbeat_ack"],
            "ack_age_seconds": round(now - audit.last_ack, 3) if audit.last_ack is not None else None,
            **memory_sample(),
        }
        report["samples"].append(row)
        audit.checkpoint()
        if audit.soak_start is not None and row["unhealthy_seconds"] > 120:
            audit.stop_for("sustained_unhealthy_connection")

    async def stage(name: str, action: Any, seconds: float = 50) -> bool:
        """记录一次真实生命周期阶段，并将失败转换为安全布尔值。"""
        audit.set_phase(name)
        begin = audit.now()
        audit.event("stage_start", stage=name)
        try:
            async with asyncio.timeout(seconds):
                await action
            if audit.abort.is_set():
                raise BudgetExceeded("safety_budget_stop")
            report["stages"].append(
                {"name": name, "passed": True, "t": begin, "elapsed_seconds": round(audit.now() - begin, 6)}
            )
            audit.event("stage_end", stage=name, passed=True)
            return True
        except BaseException as error:
            report["stages"].append(
                {
                    "name": name,
                    "passed": False,
                    "t": begin,
                    "elapsed_seconds": round(audit.now() - begin, 6),
                    "error_type": type(error).__name__,
                }
            )
            audit.event("stage_end", stage=name, passed=False)
            return False
        finally:
            audit.checkpoint()

    async def stop_adapter() -> None:
        """调用真实 Adapter 的完整停止流程，并等待其健康检查任务取消。"""
        info = adapter._health_check_task_info
        await adapter.stop()
        if info is not None and info.task is not None:
            await asyncio.gather(info.task, return_exceptions=True)

    def stopped_snapshot(label: str) -> bool:
        """在重启前验证清理情况，而不只是在进程最终退出时验证。"""
        released = all(
            getattr(adapter, field) is None
            for field in (
                "_gateway",
                "_gateway_task",
                "_token_mgr",
                "_http_client",
                "_send_handler",
                "_message_handler",
                "_health_check_task_info",
            )
        )
        row = {
            "label": label,
            "t": audit.now(),
            "active_tasks": owned.get_active_task_count(),
            "http_closed": all(client.is_closed for client in audit.clients),
            "http_transports_closed": all(transport.closed for transport in audit.transports),
            "wss_closed": all(getattr(socket.state, "name", "") == "CLOSED" for socket in audit.sockets),
            "references_released": released,
            "plugin_unbound": plugin.adapter is None,
            "discovery_inflight": audit.gateway_inflight,
            "token_inflight": audit.token_inflight,
        }
        report["shutdowns"].append(row)
        return (
            row["active_tasks"] == 0
            and row["http_closed"]
            and row["http_transports_closed"]
            and row["wss_closed"]
            and released
            and row["plugin_unbound"]
            and not row["discovery_inflight"]
            and not row["token_inflight"]
        )

    try:
        config = config_module.QQBotAdapterConfig.model_validate(
            {
                "bot": {"app_id": credentials["app_id"], "app_secret": credentials["app_secret"]},
                "connection": {"env": "production"},
                "features": {
                    "enable_group_message": False,
                    "enable_c2c_message": False,
                    "debug_log_raw_payload": False,
                    "debug_log_outbound_payload": False,
                },
            }
        )
        credentials.clear()
        plugin = plugin_module.QQBotAdapterPlugin(config)
        adapter = plugin_module.QQBotAdapter(QuietSink(), plugin)
        audit.adapter = adapter
        for phase in ("initial_start", "quick_restart", "paced_restart"):
            if phase == "paced_restart":
                audit.set_phase("paced_restart_wait")
                await wait_discovery_window(audit)
            if not await stage(phase, adapter.start()):
                if phase == "initial_start" or audit.abort.is_set():
                    raise RuntimeError("Unable to start approved lifecycle stage")
            else:
                if not await adapter.health_check():
                    raise RuntimeError("Startup returned without healthy real Gateway")
                audit.event("adapter_healthy", stage=phase)
            if phase != "paced_restart":
                audit.expected_close = True
                if not await stage(phase + "_unload", stop_adapter(), 40):
                    raise RuntimeError("Pre-restart unload failed")
                audit.expected_close = False
                if not stopped_snapshot(phase):
                    raise RuntimeError("Prior lifecycle has not actually stopped")
        if not await adapter.health_check():
            raise RuntimeError("No healthy lifecycle for stability observation")
        audit.soak_start = audit.now()
        audit.set_phase("continuous_soak")
        audit.event("soak_start")
        sample()
        OUTPUT.write(
            json.dumps(
                {
                    "event": "SOAK_RUNNING_NO_BUSINESS_MESSAGES",
                    "minimum_hours": options.min_soak_seconds / 3600,
                    "maximum_hours": options.max_seconds / 3600,
                }
            )
            + "\n"
        )
        OUTPUT.flush()
        proved = 0
        next_sample = audit.now() + 60
        while audit.now() < options.max_seconds - 180:
            if audit.abort.is_set():
                raise BudgetExceeded("approved_network_budget_or_safety_stop")
            soak = audit.now() - audit.soak_start
            while not audit.refreshed.empty():
                refresh = audit.refreshed.get_nowait()
                if refresh["manager"] != audit.manager_numbers[adapter.token_manager]:
                    continue
                if not await stage(
                    "natural_refresh_authentication_proof",
                    _wait_for_refresh_proof(audit, adapter, report),
                    80,
                ):
                    raise RuntimeError("Natural refresh proof failed")
                proved += 1
            audit.set_phase("continuous_soak")
            if audit.now() >= next_sample:
                sample()
                next_sample = audit.now() + 60
            if soak >= options.min_soak_seconds and proved >= 2:
                break
            await asyncio.sleep(1)
        report["soak_seconds"] = round(audit.now() - audit.soak_start, 3)
        sample()
        report["resource_trend"] = resource_trend(report["samples"])
        report["natural_refresh_proof_count"] = proved
        report["A_natural_refresh"] = "passed" if proved >= 2 else "observation_target_not_reached"
        report["signals"] = dict(audit.signal_counts)
        report["B_stability"] = adjudicate_status(
            report,
            minimum_soak_seconds=options.min_soak_seconds,
            max_gateway_inflight=audit.max_gateway_inflight,
            before_forced=0,
        )["B_stability"]
        report["status"] = "passed" if report["B_stability"] == "passed_within_observed_window" and proved >= 2 else "incomplete"
    except BaseException as error:
        report["status"] = "failed"
        report["failure_type"] = type(error).__name__
        if audit.soak_start is not None:
            report["soak_seconds"] = round(audit.now() - audit.soak_start, 3)
        report.setdefault("A_natural_refresh", "incomplete")
        report.setdefault("B_stability", "incomplete")
    finally:
        audit.expected_close = True
        audit.set_phase("final_cleanup")
        if adapter is not None:
            try:
                async with asyncio.timeout(45):
                    await stop_adapter()
                report["real_adapter_unload_clean"] = stopped_snapshot("final")
            except BaseException as error:
                report["cleanup_error_type"] = type(error).__name__
        before_forced = owned.get_active_task_count()
        report["active_tasks_before_safety_drain"] = before_forced
        remaining = [
            task for task in owned.get_all_tasks()
            if task.task is not None and not task.task.done()
        ]
        for task in remaining:
            if not task.task.cancelling():
                task.cancel()
        if remaining:
            try:
                async with asyncio.timeout(20):
                    await asyncio.gather(*(task.task for task in remaining), return_exceptions=True)
            except BaseException as error:
                report["safety_drain_error_type"] = type(error).__name__
        for client in audit.clients:
            if not client.is_closed:
                try:
                    async with asyncio.timeout(10):
                        await client.aclose()
                except BaseException as error:
                    report.setdefault("http_safety_close_errors", []).append(type(error).__name__)
        for transport in audit.transports:
            if not transport.closed:
                report["transport_safety_close_needed"] = True
                try:
                    async with asyncio.timeout(10):
                        await transport.aclose()
                except BaseException as error:
                    report.setdefault("transport_safety_close_errors", []).append(type(error).__name__)
        report["active_tasks_after_cleanup"] = owned.get_active_task_count()
        report["all_http_clients_closed"] = all(client.is_closed for client in audit.clients)
        report["all_http_transports_closed"] = all(transport.closed for transport in audit.transports)
        report["all_wss_closed"] = all(
            getattr(socket.state, "name", "") == "CLOSED" for socket in audit.sockets
        )
        report["max_concurrent_discovery"] = audit.max_gateway_inflight
        report["max_concurrent_token_requests"] = audit.max_token_inflight
        report["network_safety_stop"] = audit.budget.reason
        report["source_sha256_after"] = fingerprints(plugin_root, framework_root)
        report["source_unchanged_during_run"] = (
            report.get("source_sha256_before") == report["source_sha256_after"]
        )
        report.update(
            adjudicate_status(
                report,
                minimum_soak_seconds=options.min_soak_seconds,
                max_gateway_inflight=audit.max_gateway_inflight,
                before_forced=before_forced,
            )
        )
        report["C_phase_evidence"] = build_phase_evidence(report)
        (audit.directory / "C-phase-evidence.json").write_text(
            json.dumps(
                {
                    "real_network": report.get("real_network", False),
                    "not_live_acceptance": not report.get("real_network", False),
                    "comparison": report["C_quick_restart_400"],
                    "phases": report["C_phase_evidence"],
                },
                ensure_ascii=False,
                indent=2,
            )
            + "\n",
            encoding="utf-8",
        )
        audit.checkpoint()
        audit.manager_numbers.clear()
        audit.generations.clear()
        audit.previous_due.clear()


def _build_parser() -> argparse.ArgumentParser:
    """构建要求显式指定路径的实时运行器参数解析器。"""
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-directory", required=True)
    parser.add_argument("--framework-root", required=True)
    parser.add_argument("--plugin-root", required=True)
    parser.add_argument("--credential-copy", default=None)
    parser.add_argument("--max-seconds", type=int, default=21600)
    parser.add_argument("--min-soak-seconds", type=int, default=14400)
    parser.add_argument("--wss-budget", type=int, default=32)
    parser.add_argument("--discovery-budget", type=int, default=40)
    parser.add_argument("--token-budget", type=int, default=24)
    return parser


def main() -> int:
    """仅在所有路径和限制检查通过后，读取一次固定的凭据副本。"""
    args = _build_parser().parse_args()
    raw_run_directory = Path(args.run_directory)
    try:
        credential = validate_credential_argument(args.credential_copy, raw_run_directory)
    except ValueError:
        raise SystemExit(2) from None
    run_directory = require_directory(raw_run_directory)
    plugin_root = require_plugin_root(Path(args.plugin_root))
    framework_root = require_framework_root(Path(args.framework_root))
    from .policy import followup_valid_limits

    if not followup_valid_limits(
        args.min_soak_seconds,
        args.max_seconds,
        args.wss_budget,
        args.discovery_budget,
        args.token_budget,
    ):
        OUTPUT.write('{"event":"REFUSED_UNAPPROVED_LIMITS"}\n')
        return 2
    if attempt_exists(run_directory):
        OUTPUT.write('{"event":"REFUSED_EXISTING_ATTEMPT_NO_AUTOMATIC_RERUN"}\n')
        return 2
    started = run_directory / "started.json"
    claim_marker(started, {"started_at": datetime.now(timezone.utc).isoformat()})
    report: dict[str, Any] = {
        "status": "not_started",
        "phase": "initialize",
        "started_at": datetime.now(timezone.utc).isoformat(),
        "real_network": True,
        "business_messages_sent": 0,
        "media_uploaded": 0,
        "events": [],
        "stages": [],
        "http": [],
        "wss_attempts": [],
        "protocol": [],
        "token_fetches": [],
        "refresh_proofs": [],
        "samples": [],
        "shutdowns": [],
        "authorized_limits": {
            "max_seconds": args.max_seconds,
            "minimum_soak_seconds": args.min_soak_seconds,
            "wss_attempts": args.wss_budget,
            "discovery_requests": args.discovery_budget,
            "token_requests": args.token_budget,
        },
    }
    consumed = False
    try:
        with contextlib.redirect_stdout(Discard()), contextlib.redirect_stderr(Discard()):
            if credential.is_symlink() or not credential.is_file() or credential.stat().st_nlink != 1:
                raise RuntimeError("Credential copy must be a standalone regular file")
            consumed = True
            credentials = consume_fixed_credential(credential, run_directory)
            report["credential_copy_deleted_before_network"] = not credential.exists()
            report["source_sha256_before"] = fingerprints(plugin_root, framework_root)
            report["dependencies"] = {
                package: importlib.metadata.version(package)
                for package in ("httpx", "websockets", "h2", "mofox-wire")
            }
            asyncio.run(
                exercise(
                    credentials,
                    report,
                    args,
                    run_directory=run_directory,
                    plugin_root=plugin_root,
                    framework_root=framework_root,
                )
            )
    except BaseException as error:
        report["status"] = "failed"
        report["harness_failure_type"] = type(error).__name__
    finally:
        if consumed:
            credential.unlink(missing_ok=True)
        report["credential_copy_absent"] = not credential.exists()
        report["finished_at"] = datetime.now(timezone.utc).isoformat()
        (run_directory / "result.json").write_text(
            json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
        )
    OUTPUT.write(
        json.dumps(
            {
                "event": "PROBLEM2_RUN_FINISHED",
                "status": report["status"],
                "A": report.get("A_natural_refresh"),
                "B": report.get("B_stability"),
                "natural_refresh_count": len(
                    [
                        row
                        for row in report["token_fetches"]
                        if row["reason"] == "natural_refresh" and row.get("success")
                    ]
                ),
                "soak_seconds": report.get("soak_seconds"),
                "http400_reproduced": report.get("C_quick_restart_400", {}).get("reproduced"),
                "active_tasks_after_cleanup": report.get("active_tasks_after_cleanup"),
                "credential_copy_absent": report["credential_copy_absent"],
            },
            ensure_ascii=False,
        )
        + "\n"
    )
    OUTPUT.flush()
    return 0 if report["status"] == "passed" else 1


__all__ = [
    "Audit",
    "Discard",
    "BudgetExceeded",
    "exercise",
    "fingerprints",
    "main",
    "memory_sample",
    "observing_close",
    "observing_forward",
    "wait_discovery_window",
]


if __name__ == "__main__":
    raise SystemExit(main())
