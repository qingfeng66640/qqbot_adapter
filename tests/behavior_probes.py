"""离线复现覆盖测试发现的旧行为疑点，不作为通过断言或默认 pytest 用例。

运行本文件会输出 observed/expected/defect_present 并在发现偏差时退出1。
只替换网络传输与速率等待边界：真实 Gateway/分片上传/StreamingController 逻辑保持。
全部 socket I/O 使用内存 MockTransport，输入文件置于工作区临时目录；不修改生产代码。
"""
from __future__ import annotations

import asyncio
import contextlib
import io
import json
import tempfile
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, patch

import httpx


def project_root() -> Path:
    """兼容任意调用目录，找到包含两个目标插件的工作区。"""
    for candidate in Path(__file__).resolve().parents:
        if (candidate / "src/app/plugin_system").is_dir() and (candidate / "pyproject.toml").is_file():
            return candidate
    raise RuntimeError("无法定位框架根目录")


async def probes() -> dict[str, Any]:
    """执行有界内存实验，只返回安全的计数和行为，不发送真实网络。"""
    from src.kernel.concurrency import TaskManager
    from ..src.gateway import GatewayConnection
    from ..src.messaging import chunked_upload as chunked_module
    from ..src.messaging import streaming as streaming_module
    from ..src.messaging.streaming import StreamingController

    results: dict[str, Any] = {}
    async with httpx.AsyncClient(transport=httpx.MockTransport(lambda req: httpx.Response(200, json={}))) as client:
        gateway = GatewayConnection("app", AsyncMock(return_value="token"), 0, client)
        ws = type("MemorySocket", (), {})()
        ws.close = AsyncMock()
        gateway._ws = ws
        await gateway._handle_invalid_session()
        await gateway.stop()
        results["auth_exhaustion_connection_cleanup"] = {
            "expected": "终止鉴权时活动连接至少关闭一次",
            "observed_close_calls": ws.close.await_count,
            "reference_cleared": gateway._ws is None,
            "defect_present": ws.close.await_count == 0,
        }

    manager = TaskManager()
    try:
        probe_root = Path(__file__).resolve().parents[1] / ".progress/production-readiness/probes"
        probe_root.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(prefix="fixtures-", dir=probe_root) as temp:
            path = Path(temp) / "input.bin"
            path.write_bytes(b"abc")
            for block, index in [(0, 0), (2, 9)]:
                calls: list[dict[str, Any]] = []

                def handler(request: httpx.Request) -> httpx.Response:
                    """接收真实算法发出的请求，但不把服务端接受等同真实平台成功。"""
                    calls.append({"method": request.method, "path": request.url.path,
                                  "body_bytes": len(request.content)})
                    if request.url.path.endswith("/upload_prepare"):
                        return httpx.Response(200, json={
                            "upload_id": "upload", "block_size": block,
                            "parts": [{"index": index, "presigned_url": "https://cos.test/part"}],
                        })
                    if request.method == "PUT":
                        return httpx.Response(200)
                    if request.url.path.endswith("/upload_part_finish"):
                        return httpx.Response(200, json={})
                    return httpx.Response(200, json={"file_info": "mock-result"})

                async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
                    try:
                        with patch.object(chunked_module, "get_task_manager", lambda: manager):
                            await chunked_module.chunked_upload(
                                "https://api.test", AsyncMock(return_value="token"),
                                "user", "user", str(path), 4, client,
                            )
                        error_type = None
                    except Exception as exc:
                        error_type = type(exc).__name__
                    puts = [call for call in calls if call["method"] == "PUT"]
                    results[f"invalid_prepare_block_{block}_index_{index}"] = {
                        "expected": "非法分片元数据应在任何PUT之前被拒绝",
                        "observed_put_body_bytes": [call["body_bytes"] for call in puts],
                        "control_request_count": len(calls), "error_type": error_type,
                        "defect_present": bool(puts),
                    }

        entered = asyncio.Event()
        calls: list[dict[str, Any]] = []

        async def stream_handler(request: httpx.Request) -> httpx.Response:
            """在第二次请求等待取消，后续请求正常返回。"""
            body = json.loads(request.content)
            calls.append(body)
            if len(calls) == 1:
                return httpx.Response(200, json={"id": "stream"})
            if len(calls) == 2:
                entered.set()
                await asyncio.Event().wait()
            return httpx.Response(200, json={})

        class NoWaitLimiter:
            """只替换进程级速率等待，不替换Controller状态机。"""

            async def acquire(self) -> None:
                """实验中无需真实等待平台额度。"""
                return None

        async with httpx.AsyncClient(transport=httpx.MockTransport(stream_handler)) as client:
            controller = StreamingController(
                token_provider=AsyncMock(return_value="token"), base_url="https://api.test",
                user_openid="user", event_id="", msg_id="msg", http_client=client,
                throttle_ms=1, rate_limiter=NoWaitLimiter(),
            )
            with patch.object(streaming_module, "get_task_manager", lambda: manager):
                assert await controller.start("a")
                # Controller 将节流下限约束为300ms；自然等待后才能进入即时flush。
                await asyncio.sleep(0.35)
                task = manager.create_task(controller.update("ab"), name="probe-cancel-update").task
                assert task is not None
                async with asyncio.timeout(1):
                    await entered.wait()
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
                before = len(calls)
                accepted = await controller.update("abc")
                await asyncio.sleep(0.02)
                stalled = len(calls) == before and controller._flush_pending and controller._delayed_flush_task is None
                results["cancel_then_update_recovery"] = {
                    "expected": "取消即时更新后，后续更新拥有可执行flush而不是永久排队",
                    "second_update_accepted": accepted,
                    "new_http_calls": len(calls) - before,
                    "flush_pending": controller._flush_pending,
                    "delayed_task_exists": controller._delayed_flush_task is not None,
                    "defect_present": bool(stalled),
                }
                await controller.end("abc")
    finally:
        for task_info in manager.get_active_tasks():
            task_info.cancel()
        try:
            async with asyncio.timeout(2):
                await manager.wait_all_tasks()
        finally:
            manager.shutdown_process_pool(wait=True)
    return results


def main() -> int:
    """输出复现证据，失败状态与正常覆盖测试的通过状态分离。"""
    import sys

    root = project_root()
    if str(root) not in sys.path:
        sys.path.insert(0, str(root))
    with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
        results = asyncio.run(probes())
    print(json.dumps(results, ensure_ascii=False, indent=2))
    return 1 if any(item["defect_present"] for item in results.values()) else 0


if __name__ == "__main__":
    # Direct script execution needs the same package context as python -m.
    # main() adds the framework root to sys.path before the relative imports.
    if not __package__:
        __package__ = "plugins.qqbot_adapter.tests"
    raise SystemExit(main())
