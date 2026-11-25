"""生产合并请求契约、取消清理与上传到发送的离线集成回归。"""
from __future__ import annotations

import asyncio
import base64
import gc
import hashlib
import importlib
import json
from collections.abc import AsyncIterator
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, call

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


@pytest.mark.parametrize("response", [None, [], "invalid", 7])
async def test_non_object_prepare_response_stops_before_any_part_or_merge(
    tmp_path: Path, manager: TaskManager, response: Any,
) -> None:
    """平台返回非对象时在上传前失败，不能继续 PUT、合并或发信。"""
    path = tmp_path / "synthetic.bin"
    path.write_bytes(b"abc")
    requests: list[httpx.Request] = []

    def respond(request: httpx.Request) -> httpx.Response:
        """原样返回畸形 JSON，不修饰平台响应。"""
        requests.append(request)
        return httpx.Response(200, content=json.dumps(response).encode(), headers={"Content-Type": "application/json"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        with pytest.raises(RuntimeError, match="响应不是对象"):
            await chunked.chunked_upload(
                BASE, AsyncMock(return_value="token"), "user", "test-target",
                str(path), 1, client,
            )
    assert len(requests) == 1
    assert requests[0].url.path == prefix("user") + "/upload_prepare"
    assert path.read_bytes() == b"abc"
    assert manager.get_active_task_count() == 0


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


@pytest.mark.parametrize("stage", ["put", "finish"])
@pytest.mark.parametrize("cancel", [False, True])
async def test_part_failure_or_cancel_never_merges_or_leaks_later_coroutines(
    tmp_path: Path, manager: TaskManager, monkeypatch: pytest.MonkeyPatch,
    recwarn: pytest.WarningsRecorder, stage: str, cancel: bool,
) -> None:
    """首批失败或取消时后批尚未创建，不能合并或遗留未 await 协程。"""
    path = tmp_path / "synthetic.bin"
    path.write_bytes(b"abcdefgh")
    requests: list[httpx.Request] = []
    reached = asyncio.Event()
    monkeypatch.setattr(chunked.asyncio, "sleep", AsyncMock())

    async def respond(request: httpx.Request) -> httpx.Response:
        """在首片 PUT 或 finish 内使用事件屏障确定取消位置。"""
        requests.append(request)
        if request.url.path.endswith("upload_prepare"):
            return httpx.Response(200, json=prepare(b"abcdefgh", concurrency=1))
        failing = request.method == "PUT" if stage == "put" else request.url.path.endswith("upload_part_finish")
        if failing:
            reached.set()
            if cancel:
                await asyncio.Event().wait()
            return httpx.Response(503, json={"code": 50001, "message": "busy"})
        return httpx.Response(204)

    async def exercise(client: httpx.AsyncClient) -> None:
        """不保留失败 Task 的引用或 traceback，便于观察协程回收警告。"""
        info = manager.create_task(
            chunked.chunked_upload(BASE, AsyncMock(return_value="token"), "user", "test-target", str(path), 4, client),
            name="cancel-or-fail-first-part",
        )
        assert info.task is not None
        try:
            await asyncio.wait_for(reached.wait(), timeout=2)
            if cancel:
                info.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await info.task
            else:
                with pytest.raises(RuntimeError if stage == "put" else chunked.ApiError):
                    await info.task
        finally:
            if not info.task.done():
                info.cancel()
                await asyncio.gather(info.task, return_exceptions=True)

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        await exercise(client)
    assert not any(r.url.path.endswith(("/files", "/messages")) for r in requests)
    assert not any(r.method == "PUT" and r.url.path != "/0" for r in requests)
    assert manager.get_active_task_count() == 0
    manager.cleanup_tasks()
    gc.collect()
    assert not [w for w in recwarn if issubclass(w.category, RuntimeWarning) and "never awaited" in str(w.message)]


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


@pytest.mark.parametrize("target_type", ["user", "group"])
@pytest.mark.parametrize("stage", ["put", "finish", "merge", "message"])
async def test_send_handler_cancellation_cleans_inline_file_and_preserves_reply_budget(
    tmp_path: Path, manager: TaskManager, monkeypatch: pytest.MonkeyPatch,
    token_provider: Any, target_type: str, stage: str,
) -> None:
    """取消穿过真实上传和发送方法，不重试、不误计成功并清理临时媒体。"""
    content = b"GIF89a-synthetic-only"
    requests: list[httpx.Request] = []
    reached = asyncio.Event()
    real_mkstemp = outbound.tempfile.mkstemp
    monkeypatch.setattr(outbound.tempfile, "mkstemp", lambda **kw: real_mkstemp(dir=tmp_path, **kw))

    async def respond(request: httpx.Request) -> httpx.Response:
        """在指定传输阶段阻塞，由任务所有者发起取消。"""
        requests.append(request)
        if request.url.path.endswith("upload_prepare"):
            return httpx.Response(200, json=prepare(content, concurrency=1))
        current = (
            "put" if request.method == "PUT" else
            "finish" if request.url.path.endswith("upload_part_finish") else
            "merge" if request.url.path.endswith("/files") else "message"
        )
        if current == stage:
            reached.set()
            await asyncio.Event().wait()
        return httpx.Response(200, json={"file_info": "ready"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        handler = SendHandler(token_provider, client, retry_max_attempts=0)
        info = manager.create_task(
            handler._send_media_message(
                {"Authorization": "QQBot token"}, target_type, "test-target",
                base64.b64encode(content).decode(), 1, "incoming-id",
                datetime.now(timezone.utc).isoformat(), True,
            ),
            name="cancel-inline-upload-or-send",
        )
        assert info.task is not None
        try:
            await asyncio.wait_for(reached.wait(), timeout=2)
            info.cancel()
            with pytest.raises(asyncio.CancelledError):
                await info.task
        finally:
            if not info.task.done():
                info.cancel()
                await asyncio.gather(info.task, return_exceptions=True)
        limit = 5 if target_type == "group" else 4
        assert handler._reply_limiter.check(target_type, "test-target", "incoming-id", limit)[1] == limit
    merges = [r for r in requests if r.url.path.endswith("/files")]
    assert len(merges) == int(stage in {"merge", "message"})
    assert all(json.loads(r.content)["srv_send_msg"] is False for r in merges)
    assert sum(r.url.path.endswith("/messages") for r in requests) == int(stage == "message")
    assert manager.get_active_task_count() == 0
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize("fail_at", [1, 2])
@pytest.mark.parametrize("missing_task", [False, True])
async def test_batch_submission_failure_closes_coroutines_and_joins_admitted_tasks(
    tmp_path: Path, manager: TaskManager, monkeypatch: pytest.MonkeyPatch,
    recwarn: pytest.WarningsRecorder, fail_at: int, missing_task: bool,
) -> None:
    """首个或后续任务创建失败时，回收未提交协程并结束已提交的同批任务。"""
    path = tmp_path / "synthetic.bin"
    path.write_bytes(b"abcdefgh")
    submitted: list[Any] = []
    requests: list[httpx.Request] = []
    real_create_task = manager.create_task

    def create_task(coro: Any, **kwargs: Any) -> Any:
        """仅在指定提交次数注入失败，其余使用真实管理器。"""
        if not kwargs.get("name", "").startswith("qqbot_chunked_upload_part_"):
            return real_create_task(coro, **kwargs)
        submitted.append(coro)
        if len(submitted) == fail_at:
            if missing_task:
                return SimpleNamespace(task=None)
            raise RuntimeError("synthetic task admission failure")
        return real_create_task(coro, **kwargs)

    def respond(request: httpx.Request) -> httpx.Response:
        """任务提交阶段异常，不应走到分片请求。"""
        requests.append(request)
        return httpx.Response(200, json=prepare(b"abcdefgh", concurrency=2))

    monkeypatch.setattr(manager, "create_task", create_task)
    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        with pytest.raises(RuntimeError, match="任务未启动" if missing_task else "admission failure"):
            await chunked.chunked_upload(
                BASE, AsyncMock(return_value="token"), "user", "test-target",
                str(path), 4, client,
            )
    assert len(requests) == 1 and requests[0].url.path.endswith("upload_prepare")
    assert manager.get_active_task_count() == 0
    assert all(coro.cr_frame is None for coro in submitted)
    manager.cleanup_tasks()
    gc.collect()
    assert not [w for w in recwarn if issubclass(w.category, RuntimeWarning) and "never awaited" in str(w.message)]
    assert path.read_bytes() == b"abcdefgh"


@pytest.mark.parametrize("target_type", ["user", "group"])
@pytest.mark.parametrize("outcome", ["put_error", "finish_error", "part_cancel", "parent_cancel"])
async def test_same_batch_interruption_joins_sibling_before_inline_cleanup(
    tmp_path: Path, manager: TaskManager, monkeypatch: pytest.MonkeyPatch,
    token_provider: Any, target_type: str, outcome: str,
) -> None:
    """同批失败、单子任务或父任务取消必须先收束兄弟任务，不误取消无关任务。"""
    content = b"GIF89a-synthetic-only"
    requests: list[httpx.Request] = []
    peer_started = asyncio.Event()
    trigger = asyncio.Event()
    release_peer = asyncio.Event()
    peer_task: asyncio.Task[Any] | None = None
    first_task: asyncio.Task[Any] | None = None
    file_present_at_peer_exit = False
    real_mkstemp = outbound.tempfile.mkstemp
    monkeypatch.setattr(outbound.tempfile, "mkstemp", lambda **kw: real_mkstemp(dir=tmp_path, **kw))
    monkeypatch.setattr(chunked.asyncio, "sleep", AsyncMock())

    async def respond(request: httpx.Request) -> httpx.Response:
        """第二片保持阻塞，第一片在同批启动后失败或等待外部取消。"""
        nonlocal peer_task, first_task, file_present_at_peer_exit
        requests.append(request)
        if request.url.path.endswith("upload_prepare"):
            return httpx.Response(200, json=prepare(content, concurrency=2))
        if request.method == "PUT" and request.url.path == "/1":
            peer_task = asyncio.current_task()
            peer_started.set()
            try:
                await release_peer.wait()
            finally:
                file_present_at_peer_exit = bool(list(tmp_path.iterdir()))
        if request.method == "PUT" and request.url.path == "/0":
            await peer_started.wait()
            first_task = asyncio.current_task()
            if outcome in {"part_cancel", "parent_cancel"}:
                trigger.set()
                await asyncio.Event().wait()
            if outcome == "put_error":
                trigger.set()
                return httpx.Response(503, text="synthetic failure")
        if request.url.path.endswith("upload_part_finish") and json.loads(request.content)["part_index"] == 1:
            if outcome == "finish_error":
                trigger.set()
                return httpx.Response(503, json={"code": 50001, "message": "busy"})
        return httpx.Response(200, json={"file_info": "ready"})

    unrelated = manager.create_task(asyncio.Event().wait(), name="unrelated-transfer")
    assert unrelated.task is not None
    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        handler = SendHandler(token_provider, client, retry_max_attempts=0)
        owner = manager.create_task(
            handler._send_media_message(
                {"Authorization": "QQBot token"}, target_type, "test-target",
                base64.b64encode(content).decode(), 1, "incoming-id",
                datetime.now(timezone.utc).isoformat(), True,
            ), name="same-batch-owner",
        )
        assert owner.task is not None
        try:
            await asyncio.wait_for(trigger.wait(), timeout=2)
            if outcome == "part_cancel":
                assert first_task is not None
                first_task.cancel()
            if outcome == "parent_cancel":
                owner.cancel()
            if outcome in {"part_cancel", "parent_cancel"}:
                with pytest.raises(asyncio.CancelledError):
                    await asyncio.wait_for(asyncio.shield(owner.task), timeout=2)
            else:
                assert await asyncio.wait_for(asyncio.shield(owner.task), timeout=2) is False
            assert peer_task is not None
            peer_done_before_release = peer_task.done()
            active_after_owner = manager.get_active_task_count()
            unrelated_survived = not unrelated.task.done()
            release_peer.set()
            await asyncio.wait_for(asyncio.gather(peer_task, return_exceptions=True), timeout=2)
            limit = 5 if target_type == "group" else 4
            assert handler._reply_limiter.check(target_type, "test-target", "incoming-id", limit)[1] == limit
        finally:
            for info in (owner, unrelated):
                if not info.task.done():
                    info.cancel()
            release_peer.set()
            await asyncio.gather(owner.task, unrelated.task, return_exceptions=True)
    assert peer_done_before_release
    assert file_present_at_peer_exit  # 先收束任务，后删除临时文件
    assert active_after_owner == 1 and unrelated_survived
    assert not any(r.url.path.endswith(("/files", "/messages")) for r in requests)
    assert not any(r.method == "PUT" and r.url.path not in {"/0", "/1"} for r in requests)
    finishes = [json.loads(r.content)["part_index"] for r in requests if r.url.path.endswith("upload_part_finish")]
    assert 2 not in finishes
    assert manager.get_active_task_count() == 0
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize("target_type", ["user", "group"])
@pytest.mark.parametrize("cancel_parent", [False, True])
async def test_cancellation_waits_for_async_response_close_without_second_cancel(
    tmp_path: Path, manager: TaskManager, monkeypatch: pytest.MonkeyPatch,
    token_provider: Any, target_type: str, cancel_parent: bool,
) -> None:
    """真实 httpx 响应的异步关闭必须完成，父取消不可二次中断关闭协程。"""
    content = b"GIF89a-synthetic-only"
    requests: list[httpx.Request] = []
    peer_reading = asyncio.Event()
    first_waiting = asyncio.Event()
    close_started = asyncio.Event()
    close_release = asyncio.Event()
    close_completed = False
    first_task: asyncio.Task[Any] | None = None
    peer_task: asyncio.Task[Any] | None = None
    real_mkstemp = outbound.tempfile.mkstemp
    monkeypatch.setattr(outbound.tempfile, "mkstemp", lambda **kw: real_mkstemp(dir=tmp_path, **kw))

    class BlockingResponse(httpx.AsyncByteStream):
        """第二片响应读取受阻，取消后关闭流程也包含一个异步屏障。"""

        async def __aiter__(self) -> AsyncIterator[bytes]:
            """通知测试响应开始读取，直到取消才退出。"""
            peer_reading.set()
            await asyncio.Event().wait()
            yield b"unused"

        async def aclose(self) -> None:
            """等待关闭屏障，若被重复取消则无法写入完成标记。"""
            nonlocal close_completed
            close_started.set()
            await close_release.wait()
            close_completed = True

    async def respond(request: httpx.Request) -> httpx.Response:
        """仅用合成响应流重现真实 HTTP 客户端的响应清理链。"""
        nonlocal first_task, peer_task
        requests.append(request)
        if request.url.path.endswith("upload_prepare"):
            return httpx.Response(200, json=prepare(content, concurrency=2))
        if request.method == "PUT" and request.url.path == "/1":
            peer_task = asyncio.current_task()
            return httpx.Response(200, stream=BlockingResponse())
        if request.method == "PUT" and request.url.path == "/0":
            await peer_reading.wait()
            first_task = asyncio.current_task()
            first_waiting.set()
            await asyncio.Event().wait()
        return httpx.Response(200, json={"file_info": "ready"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        handler = SendHandler(token_provider, client, retry_max_attempts=0)
        owner = manager.create_task(
            handler._send_media_message(
                {"Authorization": "QQBot token"}, target_type, "test-target",
                base64.b64encode(content).decode(), 1, "incoming-id",
                datetime.now(timezone.utc).isoformat(), True,
            ), name="async-close-owner",
        )
        assert owner.task is not None
        owner_waited = False
        try:
            await asyncio.wait_for(first_waiting.wait(), timeout=2)
            assert first_task is not None and peer_task is not None
            (owner.task if cancel_parent else first_task).cancel()
            await asyncio.wait_for(close_started.wait(), timeout=2)
            try:
                await asyncio.wait_for(asyncio.shield(owner.task), timeout=0.05)
            except asyncio.TimeoutError:
                owner_waited = True
            except asyncio.CancelledError:
                owner_waited = False
            file_present_during_close = bool(list(tmp_path.iterdir()))
            cancellation_count = peer_task.cancelling()
        finally:
            close_release.set()
            await asyncio.gather(owner.task, return_exceptions=True)
        assert owner.task.cancelled()
    assert owner_waited and file_present_during_close
    assert cancellation_count == 1 and close_completed
    assert peer_task.done()
    assert not any(r.url.path.endswith(("upload_part_finish", "/files", "/messages")) for r in requests)
    assert manager.get_active_task_count() == 0
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize("cancel", [False, True])
async def test_progress_interruption_never_starts_later_batch_or_merges(
    tmp_path: Path, manager: TaskManager, recwarn: pytest.WarningsRecorder, cancel: bool,
) -> None:
    """进度回调中断也不会遗留尚未启动的协程，调用方文件始终保留。"""
    path = tmp_path / "synthetic.bin"
    content = b"abcdefgh"
    path.write_bytes(content)
    requests: list[httpx.Request] = []

    def respond(request: httpx.Request) -> httpx.Response:
        """首批正常返回，后续流程必须由回调异常截断。"""
        requests.append(request)
        if request.url.path.endswith("upload_prepare"):
            return httpx.Response(200, json=prepare(content, concurrency=1))
        return httpx.Response(204)

    async def progress(value: chunked.ChunkedUploadProgress) -> None:
        """首片完成后中断，不触发下一批或合并。"""
        assert value.completed_parts == 1
        if cancel:
            raise asyncio.CancelledError()
        raise RuntimeError("synthetic progress failure")

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        with pytest.raises(asyncio.CancelledError if cancel else RuntimeError):
            await chunked.chunked_upload(
                BASE, AsyncMock(return_value="token"), "user", "test-target",
                str(path), 4, client, on_progress=progress,
            )
    assert [r.url.path for r in requests] == [
        prefix("user") + "/upload_prepare", "/0", prefix("user") + "/upload_part_finish",
    ]
    assert manager.get_active_task_count() == 0
    manager.cleanup_tasks()
    gc.collect()
    assert not [w for w in recwarn if issubclass(w.category, RuntimeWarning) and "never awaited" in str(w.message)]
    assert path.read_bytes() == content


@pytest.mark.parametrize("operation", ["finish", "complete"])
@pytest.mark.parametrize("succeed", [False, True])
async def test_finish_and_complete_zero_retry_budget_still_attempt_once(
    monkeypatch: pytest.MonkeyPatch, operation: str, succeed: bool,
) -> None:
    """零重试预算仍发送首次请求，失败时保留结构化平台错误。"""
    constant = "PART_FINISH_MAX_RETRIES" if operation == "finish" else "COMPLETE_UPLOAD_MAX_RETRIES"
    monkeypatch.setattr(chunked, constant, 0)
    sleep = AsyncMock()
    monkeypatch.setattr(chunked.asyncio, "sleep", sleep)
    requests: list[httpx.Request] = []
    expected_path = (
        "/v2/groups/synthetic-group/upload_part_finish" if operation == "finish"
        else "/v2/groups/synthetic-group/files"
    )

    def respond(request: httpx.Request) -> httpx.Response:
        """提供可解码的合成成功或业务失败响应。"""
        requests.append(request)
        if succeed:
            return httpx.Response(200, json={"file_info": "synthetic-file-info"})
        return httpx.Response(503, json={"code": 50001, "message": "synthetic busy"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        if operation == "finish":
            pending = chunked._upload_part_finish(
                BASE, "synthetic-token", "group", "synthetic-group",
                "synthetic-upload", 0, 4, "synthetic-md5", client,
            )
        else:
            pending = chunked._complete_upload(
                BASE, "synthetic-token", "group", "synthetic-group",
                "synthetic-upload", 4, "synthetic.bin", client,
            )
        if succeed:
            result = await pending
            assert result == (None if operation == "finish" else {"file_info": "synthetic-file-info"})
        else:
            with pytest.raises(chunked.ApiError) as raised:
                await pending
            assert (raised.value.status, raised.value.path, raised.value.biz_code) == (503, expected_path, 50001)
            assert str(raised.value) == "synthetic busy"

    assert client.is_closed
    assert [(request.method, request.url.path) for request in requests] == [("POST", expected_path)]
    sleep.assert_not_awaited()


async def test_hashes_include_exact_ten_megabyte_prefix(tmp_path: Path) -> None:
    """真实文件跨越 md5_10m 截断点后，三个摘要各自符合协议范围。"""
    prefix = b"a" * chunked.MD5_10M_SIZE
    content = prefix + b"tail" * 5000
    path = tmp_path / "synthetic-large.bin"
    path.write_bytes(content)

    result = await chunked._run_file_io(lambda: chunked._compute_file_hashes(str(path), len(content)))

    assert result == {
        "md5": hashlib.md5(content).hexdigest(),
        "sha1": hashlib.sha1(content).hexdigest(),
        "md5_10m": hashlib.md5(prefix).hexdigest(),
    }
    assert result["md5"] != result["md5_10m"]


@pytest.mark.parametrize("network_error", [False, True])
@pytest.mark.parametrize("exhaust", [False, True])
async def test_presigned_put_retries_without_auth_and_preserves_last_failure(
    monkeypatch: pytest.MonkeyPatch, network_error: bool, exhaust: bool,
) -> None:
    """签名 PUT 对失败按 1/2 秒退避，保留末次错误且不添加 QQ 凭据头。"""
    sleep = AsyncMock()
    monkeypatch.setattr(chunked.asyncio, "sleep", sleep)
    requests: list[httpx.Request] = []
    failures = [httpx.ReadError(f"synthetic read failure {index}") for index in range(3)]

    def respond(request: httpx.Request) -> httpx.Response:
        """第三次才成功，或在三个尝试中持续返回合成失败。"""
        requests.append(request)
        if not exhaust and len(requests) == 3:
            return httpx.Response(200, headers={"ETag": "synthetic-etag"})
        if network_error:
            raise failures[len(requests) - 1]
        return httpx.Response(503, text="synthetic gateway failure")

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        if exhaust:
            error_type = httpx.ReadError if network_error else RuntimeError
            with pytest.raises(error_type) as raised:
                await chunked._put_to_presigned_url("https://cos.test/part", b"abc", 0, 1, client)
            if network_error:
                assert raised.value is failures[-1]
            else:
                assert str(raised.value).startswith("COS PUT failed: 503 - ")
        else:
            await chunked._put_to_presigned_url("https://cos.test/part", b"abc", 0, 1, client)

    assert client.is_closed
    assert len(requests) == 3
    assert all(request.content == b"abc" for request in requests)
    assert all(request.headers["Content-Length"] == "3" for request in requests)
    assert all("Authorization" not in request.headers for request in requests)
    assert sleep.await_args_list == [call(1.0), call(2.0)]


@pytest.mark.parametrize("case", ["missing", "empty", "oversized"])
async def test_local_file_validation_precedes_token_or_network(
    tmp_path: Path, case: str,
) -> None:
    """无效文件在读取 token 和触达传输边界前被拒绝。"""
    path = tmp_path / "synthetic-input.bin"
    if case == "empty":
        path.write_bytes(b"")
    elif case == "oversized":
        with path.open("wb") as handle:
            handle.truncate(chunked.MAX_UPLOAD_SIZE_IMAGE + 1)
    token = AsyncMock(return_value="synthetic-token")
    requests: list[httpx.Request] = []

    def respond(request: httpx.Request) -> httpx.Response:
        """记录任何越过本地校验的意外请求。"""
        requests.append(request)
        return httpx.Response(200, json={})

    expected = FileNotFoundError if case == "missing" else ValueError
    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        with pytest.raises(expected):
            await chunked.chunked_upload(BASE, token, "user", "test-target", str(path), 1, client)

    assert client.is_closed
    token.assert_not_awaited()
    assert requests == []


@pytest.mark.parametrize("code", [chunked.UPLOAD_PREPARE_FALLBACK_CODE, 40001])
async def test_prepare_error_classification_preserves_local_upload_facts(
    tmp_path: Path, code: int,
) -> None:
    """只有已定义的预上传额度码转换专用异常，其他业务码保持 ApiError。"""
    path = tmp_path / "synthetic.bin"
    path.write_bytes(b"payload")
    requests: list[httpx.Request] = []

    def respond(request: httpx.Request) -> httpx.Response:
        """仅提供一份合成上传申请失败响应。"""
        requests.append(request)
        return httpx.Response(400, json={"code": code, "message": "synthetic rejected"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        expected = (
            chunked.UploadDailyLimitExceededError
            if code == chunked.UPLOAD_PREPARE_FALLBACK_CODE else chunked.ApiError
        )
        with pytest.raises(expected) as raised:
            await chunked.chunked_upload(
                BASE, AsyncMock(return_value="synthetic-token"), "group", "test-target",
                str(path), 4, client,
            )

    assert client.is_closed
    assert str(raised.value) == "synthetic rejected"
    assert len(requests) == 1
    assert requests[0].url.path.endswith("/upload_prepare")
    if code == chunked.UPLOAD_PREPARE_FALLBACK_CODE:
        assert raised.value.file_path == str(path)
        assert raised.value.file_size == len(b"payload")
    else:
        assert raised.value.biz_code == code
        assert raised.value.path.endswith("/upload_prepare")


@pytest.mark.parametrize("one_based", [False, True])
@pytest.mark.parametrize("upload_config", [None, {"concurrency": 2}])
async def test_full_upload_refreshes_tokens_and_reports_exact_progress(
    tmp_path: Path, one_based: bool, upload_config: dict[str, int] | None,
) -> None:
    """完整上传验证阶段取票、实际分片摘要与逐步累计进度。"""
    content = b"abcdefg"
    path = tmp_path / "synthetic-sample.bin"
    path.write_bytes(content)
    first = int(one_based)
    requests: list[httpx.Request] = []
    tokens = AsyncMock(side_effect=["prepare-token", "part-a", "part-b", "complete-token"])
    progress = AsyncMock()

    def respond(request: httpx.Request) -> httpx.Response:
        """在本地 MockTransport 提供申请、PUT 与完成阶段的合成响应。"""
        requests.append(request)
        if request.url.path.endswith("upload_prepare"):
            return httpx.Response(200, json={
                "upload_id": "synthetic-upload", "block_size": 4,
                "upload_config": upload_config, "concurrency": 0,
                "parts": [
                    {"index": first, "presigned_url": "https://cos.test/a"},
                    {"index": first + 1, "presigned_url": "https://cos.test/b"},
                ],
            })
        if request.url.path.endswith("/files"):
            return httpx.Response(200, json={"file_info": "synthetic-ready", "ttl": 600})
        return httpx.Response(204)

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        result = await chunked.chunked_upload(
            BASE, tokens, "user", "test-target", str(path), 4, client, progress,
        )

    assert client.is_closed
    assert result == {"file_info": "synthetic-ready", "ttl": 600}
    prepare_request = requests[0]
    prepare_body = json.loads(prepare_request.content)
    assert prepare_body["file_name"] == path.name
    assert prepare_body["file_size"] == len(content)
    assert prepare_body["md5"] == hashlib.md5(content).hexdigest()
    assert prepare_body["md5_10m"] == prepare_body["md5"]
    assert prepare_body["sha1"] == hashlib.sha1(content).hexdigest()
    assert prepare_request.headers["Authorization"] == "QQBot prepare-token"

    puts = {request.url.path: request for request in requests if request.method == "PUT"}
    assert {key: request.content for key, request in puts.items()} == {"/a": b"abcd", "/b": b"efg"}
    assert all("Authorization" not in request.headers for request in puts.values())
    finishes = [json.loads(request.content) for request in requests if request.url.path.endswith("upload_part_finish")]
    assert sorted((body["part_index"], body["block_size"]) for body in finishes) == [(first, 4), (first + 1, 3)]
    assert {body["md5"] for body in finishes} == {
        hashlib.md5(b"abcd").hexdigest(), hashlib.md5(b"efg").hexdigest(),
    }
    assert tokens.await_count == 4
    assert requests[-1].headers["Authorization"] == "QQBot complete-token"
    progress_values = sorted(
        (item.args[0].completed_parts, item.args[0].uploaded_bytes)
        for item in progress.await_args_list
    )
    assert progress_values == [(1, 4), (2, 7)]
    assert all(
        item.args[0].total_parts == 2 and item.args[0].total_bytes == len(content)
        for item in progress.await_args_list
    )
