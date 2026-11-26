"""用于可移植问题 2 运行器的离线真实类夹具。"""
from __future__ import annotations

import asyncio
import contextlib
import importlib
import json
import logging
import os
import socket
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import patch
from uuid import uuid4

from . import live_runner, observer

CANARY = "secret-canary-protocol-never-persist"


def deny(*args: Any, **kwargs: Any) -> None:
    """阻止 DNS 和 TCP 操作离开离线夹具。"""
    raise RuntimeError("offline_probe_network_forbidden")


async def check(
    directory: Path,
    scenario: str,
    *,
    plugin_root: Path,
    framework_root: Path,
) -> dict[str, Any]:
    """使用真实的 Adapter/Gateway/Token 类，并通过合成传输边界进行隔离。"""
    import httpx

    gateway = importlib.import_module("plugins.qqbot_adapter.src.gateway")
    Path(directory).mkdir(parents=True, exist_ok=False)
    requests: list[str] = []
    sockets: list[Any] = []
    waits: list[float] = []
    offset = 0.0
    original_now = live_runner.Audit.now

    def fixture_now(audit: Any) -> float:
        """推进夹具观测时间，同时保持生产时钟真实运行。"""
        return original_now(audit) + offset

    class HarnessAsyncio:
        """仅缩短夹具显式等待，并保留真实的 asyncio 原语。"""

        def __getattr__(self, name: str) -> Any:
            """保持取消、超时、队列和任务所有权机制真实有效。"""
            return getattr(asyncio, name)

        async def sleep(self, seconds: float) -> None:
            """记录请求的等待时间，并让出控制权而不按该时长休眠。"""
            nonlocal offset
            waits.append(seconds)
            offset += seconds
            await asyncio.sleep(0)

    class FakeTransport(httpx.AsyncBaseTransport):
        """响应原始 HTTPX 请求，但不打开上游套接字。"""

        def __init__(self, **kwargs: Any) -> None:
            """断言生产环境的 TLS、直连路由和重试配置。"""
            assert kwargs["verify"] is True and kwargs["trust_env"] is False
            assert kwargs["retries"] == 0
            self._pool = SimpleNamespace(connections=[])

        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            """通过受保护的转发传输返回夹具响应。"""
            requests.append(request.url.path)
            if request.url.path == "/app/getAppAccessToken":
                return httpx.Response(
                    200,
                    json={"access_token": CANARY + str(len(requests)), "expires_in": 7200},
                )
            assert request.method == "GET" and request.url.path == "/gateway"
            if scenario == "http400_op9" and requests.count("/gateway") == 2:
                return httpx.Response(400, json={"code": 123, "message": CANARY})
            return httpx.Response(200, json={"url": "wss://api.bot.qq.com/websocket/"})

        async def aclose(self) -> None:
            """夹具未打开网络连接池。"""
            return None

    class FakeSocket:
        """合成对端，与真实 WSS 验收运行明确隔离。"""

        def __init__(self) -> None:
            """发送 HELLO，并将关闭状态与不安全的原因文本分开记录。"""
            self.state = SimpleNamespace(name="OPEN")
            self.close_code: int | None = None
            self.frames: asyncio.Queue[Any] = asyncio.Queue()
            self.frames.put_nowait(json.dumps({"op": 10, "d": {"heartbeat_interval": 45000}}))
            self.identifies = 0

        @property
        def close_reason(self) -> str:
            """若观察器检查不安全的关闭原因，则触发失败。"""
            raise AssertionError(CANARY)

        async def send(self, data: str) -> None:
            """向真实生产监听器返回合成控制帧。"""
            payload = json.loads(data)
            if payload["op"] == 2:
                self.identifies += 1
                self.frames.put_nowait(
                    json.dumps(
                        {
                            "op": 0,
                            "t": "READY",
                            "s": 123,
                            "d": {"session_id": CANARY, "user": {"id": CANARY}},
                        }
                    )
                )
                if scenario == "http400_op9" and len(sockets) == 2 and self.identifies == 1:
                    self.frames.put_nowait(json.dumps({"op": 9, "d": CANARY}))
            elif payload["op"] == 1:
                self.frames.put_nowait(json.dumps({"op": 11, "d": None}))

        async def close(self, *args: Any, **kwargs: Any) -> None:
            """以合法的数字状态码关闭一个合成传输连接。"""
            self.close_code = 1000
            self.state.name = "CLOSED"
            self.frames.put_nowait(None)

        def __aiter__(self) -> Any:
            """返回遍历夹具帧的异步迭代器。"""
            return self._iterate()

        async def _iterate(self) -> Any:
            """向真实生产监听器逐个生成夹具帧。"""
            while True:
                value = await self.frames.get()
                if value is None:
                    return
                yield value

    async def connect(uri: str, **kwargs: Any) -> FakeSocket:
        """返回 Gateway 所需的准确合成套接字对象。"""
        assert uri in {
            "wss://api.bot.qq.com/websocket/",
            "wss://api.sgroup.qq.com/websocket",
        }
        sock = FakeSocket()
        sockets.append(sock)
        return sock

    report: dict[str, Any] = {
        "status": "not_started",
        "phase": "initialize",
        "real_network": False,
        "not_live_A_B_C_acceptance": True,
        "test_only_shortened_harness_waits": True,
        "events": [],
        "stages": [],
        "http": [],
        "wss_attempts": [],
        "protocol": [],
        "token_fetches": [],
        "refresh_proofs": [],
        "samples": [],
        "shutdowns": [],
        "authorized_limits": {"max_seconds": 180},
        "source_sha256_before": live_runner.fingerprints(plugin_root, framework_root),
    }
    options = SimpleNamespace(
        token_budget=24,
        discovery_budget=40,
        wss_budget=32,
        max_seconds=180,
        min_soak_seconds=14400,
    )
    with contextlib.ExitStack() as patches:
        patches.enter_context(patch.object(live_runner, "OUTPUT", live_runner.Discard()))
        harness_asyncio = HarnessAsyncio()
        patches.enter_context(patch.object(live_runner, "asyncio", harness_asyncio))
        patches.enter_context(patch.object(observer, "asyncio", harness_asyncio))
        patches.enter_context(patch.object(live_runner.Audit, "now", fixture_now))
        patches.enter_context(patch.object(httpx, "AsyncHTTPTransport", FakeTransport))
        patches.enter_context(patch.object(gateway.websockets, "connect", connect))
        await live_runner.exercise(
            {"app_id": "offline-app", "app_secret": CANARY},
            report,
            options,
            run_directory=directory,
            plugin_root=plugin_root,
            framework_root=framework_root,
        )
    serialized = json.dumps(report, indent=2)
    assert CANARY not in serialized
    (Path(directory) / "offline-result.json").write_text(serialized + "\n", encoding="utf-8")
    assert report["status"] == "incomplete", report.get("failure_type")
    assert report["A_natural_refresh"] == "observation_target_not_reached"
    assert report["B_stability"] != "passed_within_observed_window"
    assert report["C_quick_restart_400"]["comparison_performed"] is (scenario == "success")
    assert report["C_quick_restart_400"]["reproduced"] is (scenario == "http400_op9")
    assert not report["C_quick_restart_400"]["http400_fixed_claimed"]
    assert report["C_quick_restart_400"]["rate_limit_not_inferred_from_op9_alone"]
    assert not report["controlled_recovery_executed"] and not report["manual_reconnect_executed"]
    assert report["active_tasks_before_safety_drain"] == report["active_tasks_after_cleanup"] == 0
    assert report["real_adapter_unload_clean"]
    assert report["all_http_clients_closed"] and report["all_http_transports_closed"] and report["all_wss_closed"]
    expected_starts = 3 if scenario == "success" else 2
    assert len(sockets) == requests.count("/gateway") == requests.count("/app/getAppAccessToken") == expected_starts
    assert all(row["reason"] == "startup" for row in report["token_fetches"])
    assert all(row["request_headers_valid"] for row in report["wss_attempts"])
    assert all(
        row["token_current"]
        for row in report["protocol"]
        if row.get("label") in {"IDENTIFY", "RESUME"}
    )
    assert any(row.get("close_code") == 1000 for row in report["protocol"])
    assert scenario != "http400_op9" or any(row["label"] == "OP9" for row in report["protocol"])
    if scenario == "success":
        assert len(waits) == 1 and 64 < waits[0] <= 65
    else:
        assert waits == []
        assert report["C_quick_restart_400"]["conclusion"] == "restart_lifecycle_failed_requires_review"
    return {
        "scenario": scenario,
        "status": "passed",
        "real_network": False,
        "not_live_A_B_C_acceptance": True,
        "credentials_read": False,
        "production_classes_and_real_adapter_start_stop": True,
        "synthetic_starts": expected_starts,
        "test_only_requested_paced_wait_seconds": waits,
        "production_timers_unmodified": True,
        "secret_canary_absent": True,
        "A_B_not_falsely_passed": True,
        "controlled_and_manual_not_executed": True,
        "protocol_rows": len(report["protocol"]),
        "all_http_wss_closed": True,
        "active_tasks": 0,
        "result_path": str(Path(directory) / "offline-result.json"),
    }


async def run_cases(
    directory: Path,
    *,
    plugin_root: Path,
    framework_root: Path,
) -> list[dict[str, Any]]:
    """依次运行成功场景和 HTTP400/OP9 合成场景。"""
    with contextlib.ExitStack() as patches:
        patches.enter_context(patch.object(socket.socket, "connect", deny))
        patches.enter_context(patch.object(socket.socket, "connect_ex", deny))
        patches.enter_context(patch.object(socket, "getaddrinfo", deny))
        return [
            await check(
                Path(directory) / scenario,
                scenario,
                plugin_root=plugin_root,
                framework_root=framework_root,
            )
            for scenario in ("success", "http400_op9")
        ]


def _build_parser() -> Any:
    """构建用于离线探测的显式路径解析器。"""
    import argparse

    parser = argparse.ArgumentParser()
    parser.add_argument("--run-directory", required=True)
    parser.add_argument("--plugin-root", required=True)
    parser.add_argument("--framework-root", required=True)
    return parser


def main() -> None:
    """仅在注入的运行目录下创建唯一的用例目录。"""
    args = _build_parser().parse_args()
    directory = Path(args.run_directory)
    if not directory.is_absolute() or not directory.is_dir():
        raise ValueError("run_directory must be an existing absolute directory")
    plugin_root = Path(args.plugin_root)
    framework_root = Path(args.framework_root)
    root = directory / ("offline-probe-" + uuid4().hex)
    root.mkdir()
    previous_cwd = Path.cwd()
    logging.disable(logging.CRITICAL)
    try:
        os.chdir(root)
        with contextlib.ExitStack() as patches:
            patches.enter_context(contextlib.redirect_stdout(live_runner.Discard()))
            patches.enter_context(contextlib.redirect_stderr(live_runner.Discard()))
            results = asyncio.run(
                run_cases(root, plugin_root=plugin_root, framework_root=framework_root)
            )
    finally:
        os.chdir(previous_cwd)
    summary = {
        "offline_harness_probe": "passed",
        "real_network": False,
        "not_live_A_B_C_acceptance": True,
        "cases": results,
    }
    (root / "summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({**summary, "evidence_directory": str(root)}))


__all__ = ["CANARY", "check", "deny", "main", "run_cases"]


if __name__ == "__main__":
    main()
