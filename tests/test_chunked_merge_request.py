"""分片合并与独立发信请求契约的离线回归测试。"""
from __future__ import annotations

import asyncio
import base64
import importlib
import json
from collections.abc import AsyncIterator
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import httpx
import pytest

from src.kernel.concurrency import TaskManager

from ..src.handlers import outbound
from ..src.handlers.outbound import SendHandler

chunked = importlib.import_module("plugins.qqbot_adapter.src.messaging.chunked_upload")
BASE = "https://api.test"


@pytest.fixture
async def manager(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[TaskManager]:
    """每项集成测试使用独立真实管理器，清理时不影响其他任务。"""
    instance = TaskManager(process_workers=1)
    monkeypatch.setattr(chunked, "get_task_manager", lambda: instance)
    try:
        yield instance
    finally:
        tasks = [info.task for info in instance.get_all_tasks() if info.task is not None]
        for task in tasks:
            if not task.done():
                task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        instance.cleanup_tasks()
        instance.shutdown_process_pool(wait=True, cancel_futures=True)


def prepare(data: bytes, *, one_based: bool = True, concurrency: int = 1) -> dict[str, Any]:
    """生成三字节块的完整合成响应，不涉及实际平台契约推断。"""
    return {
        "upload_id": "task-id", "block_size": "3",
        "parts": [
            {"index": i + int(one_based), "presigned_url": f"https://cos.test/{i}"}
            for i in range((len(data) + 2) // 3)
        ],
        "upload_config": {"concurrency": concurrency},
    }


def prefix(target_type: str) -> str:
    """返回当前测试目标的群聊或私聊路径。"""
    return f"/v2/{'groups' if target_type == 'group' else 'users'}/test-target"


@pytest.mark.parametrize("target_type", ["user", "group"])
@pytest.mark.parametrize("file_type", [1, 2, 3, 4])
@pytest.mark.parametrize("one_based", [False, True])
async def test_public_upload_merges_only_after_all_parts_without_sending(
    tmp_path: Path, manager: TaskManager, target_type: str, file_type: int, one_based: bool,
) -> None:
    """生产公共上传入口发送完整合并字段，并保留三片尾片及原始索引。"""
    content = b"abcdefgh"
    path = tmp_path / "合成-sample.bin"
    path.write_bytes(content)
    requests: list[httpx.Request] = []

    def respond(request: httpx.Request) -> httpx.Response:
        """只替换HTTP传输，不重写生产请求。"""
        requests.append(request)
        if request.url.path.endswith("upload_prepare"):
            return httpx.Response(200, json=prepare(content, one_based=one_based, concurrency=2))
        if request.url.path.endswith("/files"):
            return httpx.Response(200, json={"file_info": "ready", "ttl": 300})
        return httpx.Response(204)

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        result = await chunked.chunked_upload(
            BASE, AsyncMock(return_value="token"), target_type, "test-target",
            str(path), file_type, client,
        )
    assert result == {"file_info": "ready", "ttl": 300}
    merges = [request for request in requests if request.url.path.endswith("/files")]
    assert len(merges) == 1
    assert merges[0] is requests[-1]
    assert merges[0].url.path == prefix(target_type) + "/files"
    assert json.loads(merges[0].content) == {
        "upload_id": "task-id", "file_type": file_type,
        "file_name": path.name, "srv_send_msg": False,
    }
    assert len(merges[0].content) == int(merges[0].headers["Content-Length"])
    puts = {request.url.path: request.content for request in requests if request.method == "PUT"}
    assert puts == {"/0": b"abc", "/1": b"def", "/2": b"gh"}
    finishes = [json.loads(request.content) for request in requests if request.url.path.endswith("upload_part_finish")]
    assert sorted((item["part_index"], item["block_size"]) for item in finishes) == [
        (i + int(one_based), size) for i, size in enumerate([3, 3, 2])
    ]
    assert not any(request.url.path.endswith("/messages") for request in requests)
    assert path.read_bytes() == content  # 公共上传不会删除调用方文件


@pytest.mark.parametrize("target_type", ["user", "group"])
@pytest.mark.parametrize("outcome", ["recover", "http_error", "network_error", "cancel"])
async def test_merge_retry_and_cancellation_keep_no_send_contract(
    tmp_path: Path, manager: TaskManager, monkeypatch: pytest.MonkeyPatch,
    target_type: str, outcome: str,
) -> None:
    """成功重试、耗尽和取消使用同一合并身份，所有尝试均明确不发信。"""
    path = tmp_path / "synthetic.bin"
    path.write_bytes(b"abc")
    requests: list[httpx.Request] = []
    reached = asyncio.Event()
    sleep = AsyncMock()
    monkeypatch.setattr(chunked.asyncio, "sleep", sleep)

    async def respond(request: httpx.Request) -> httpx.Response:
        """合并异常精确注入到开放平台边界。"""
        requests.append(request)
        if request.url.path.endswith("upload_prepare"):
            return httpx.Response(200, json=prepare(b"abc"))
        if not request.url.path.endswith("/files"):
            return httpx.Response(204)
        count = sum(r.url.path.endswith("/files") for r in requests)
        reached.set()
        if outcome == "cancel":
            await asyncio.Event().wait()
        if outcome == "network_error":
            raise httpx.ReadError("synthetic interruption", request=request)
        if outcome == "http_error" or count == 1:
            return httpx.Response(503, json={"code": 50001, "message": "busy"})
        return httpx.Response(200, json={"file_info": "ready"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        coro = chunked.chunked_upload(BASE, AsyncMock(return_value="token"), target_type, "test-target", str(path), 1, client)
        info = manager.create_task(coro, name="merge-contract")
        assert info.task is not None
        try:
            if outcome == "cancel":
                await asyncio.wait_for(reached.wait(), timeout=2)
                info.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await info.task
            elif outcome == "recover":
                assert await info.task == {"file_info": "ready"}
            else:
                with pytest.raises(chunked.ApiError if outcome == "http_error" else httpx.ReadError):
                    await info.task
        finally:
            if not info.task.done():
                info.cancel()
                await asyncio.gather(info.task, return_exceptions=True)
    merges = [r for r in requests if r.url.path.endswith("/files")]
    assert len(merges) == {"recover": 2, "http_error": 3, "network_error": 3, "cancel": 1}[outcome]
    assert len({r.content for r in merges}) == 1
    assert json.loads(merges[0].content) == {
        "upload_id": "task-id", "file_type": 1,
        "file_name": path.name, "srv_send_msg": False,
    }
    assert not any(r.url.path.endswith("/messages") for r in requests)
    if outcome == "cancel":
        sleep.assert_not_awaited()


@pytest.mark.parametrize("target_type", ["user", "group"])
@pytest.mark.parametrize("outcome", ["ok", "merge_http_error", "missing_info", "message_http_error"])
async def test_real_send_handler_does_not_send_until_merge_succeeds(
    tmp_path: Path, manager: TaskManager, monkeypatch: pytest.MonkeyPatch,
    token_provider: Any, target_type: str, outcome: str,
) -> None:
    """真实 SendHandler 串联文件、上传和发信；不使用安全客户端改写请求。"""
    content = b"GIF89a-synthetic-only"
    payload = base64.b64encode(content).decode()
    requests: list[httpx.Request] = []
    real_mkstemp = outbound.tempfile.mkstemp
    monkeypatch.setattr(outbound.tempfile, "mkstemp", lambda **kw: real_mkstemp(dir=tmp_path, **kw))
    monkeypatch.setattr(chunked.asyncio, "sleep", AsyncMock())

    def respond(request: httpx.Request) -> httpx.Response:
        """只模拟 QQ/COS 的响应，所有业务方法均为生产实现。"""
        requests.append(request)
        if request.url.path.endswith("upload_prepare"):
            return httpx.Response(200, json=prepare(content, concurrency=2))
        if request.url.path.endswith("/files"):
            if outcome == "merge_http_error":
                return httpx.Response(503, json={"code": 50001, "message": "busy"})
            return httpx.Response(200, json={} if outcome == "missing_info" else {"file_info": "ready"})
        if request.url.path.endswith("/messages"):
            return httpx.Response(503 if outcome == "message_http_error" else 200, json={"id": "message"})
        return httpx.Response(204)

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        handler = SendHandler(token_provider, client, retry_max_attempts=0)
        timestamp = datetime.now(timezone.utc).isoformat()
        call = handler._send_media_message(
            {"Authorization": "QQBot token"}, target_type, "test-target", payload, 1,
            "incoming-id", timestamp, True,
        )
        if outcome == "message_http_error":
            with pytest.raises(httpx.HTTPStatusError):
                await call
        else:
            assert await call is (outcome == "ok")
        expected_remaining = 3 if outcome == "ok" else 4
        if target_type == "group":
            expected_remaining += 1
        assert handler._reply_limiter.check(target_type, "test-target", "incoming-id", 5 if target_type == "group" else 4)[1] == expected_remaining
    merges = [r for r in requests if r.url.path.endswith("/files")]
    assert all(json.loads(r.content)["srv_send_msg"] is False for r in merges)
    messages = [r for r in requests if r.url.path.endswith("/messages")]
    assert len(messages) == int(outcome in {"ok", "message_http_error"})
    if messages:
        assert requests[-1] is messages[0]
        assert messages[0].url.path == prefix(target_type) + "/messages"
        body = json.loads(messages[0].content)
        assert body["msg_type"] == 7 and body["media"] == {"file_info": "ready"}
        assert body["msg_id"] == "incoming-id" and body["msg_seq"] == 1
    assert list(tmp_path.iterdir()) == []
