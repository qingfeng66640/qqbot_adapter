"""使用受控离线传输与真实文件句柄验证单次分片上传的收尾顺序。"""
from __future__ import annotations

import asyncio
import base64
import gc
import importlib
import inspect
import threading
from collections.abc import AsyncIterator, Coroutine, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any, BinaryIO
from unittest.mock import AsyncMock

import httpx
import pytest

from src.kernel.concurrency import TaskInfo, TaskManager

from ..src.handlers import outbound
from .conftest import FakeTokenProvider

chunked = importlib.import_module("..src.messaging.chunked_upload", __package__)
_CONTENT = b"GIF89a-synthetic"
_BASE = "https://api.test"


@pytest.fixture
def manager(monkeypatch: pytest.MonkeyPatch, local_task_manager: TaskManager) -> TaskManager:
    """仅替换当前测试的上传模块任务管理器。"""
    monkeypatch.setattr(chunked, "get_task_manager", lambda: local_task_manager)
    return local_task_manager


@pytest.fixture
def media_temp(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    """让生产内联上传在可观察的测试目录里创建临时文件。"""
    directory = tmp_path / "media"
    directory.mkdir()
    mkstemp = outbound.tempfile.mkstemp
    monkeypatch.setattr(outbound.tempfile, "mkstemp", lambda **kwargs: mkstemp(dir=directory, **kwargs))
    return directory


def _prepare(content: bytes, concurrency: int, *, cos_host: str = "cos.test") -> httpx.Response:
    """构造三字节分片、仅用于 MockTransport 的预上传响应。"""
    return httpx.Response(200, json={
        "upload_id": "fixture-upload", "block_size": "3",
        "parts": [
            {"index": index, "presigned_url": f"https://{cos_host}/{index}"}
            for index in range((len(content) + 2) // 3)
        ],
        "upload_config": {"concurrency": concurrency},
    })


async def _inline_upload(
    client: httpx.AsyncClient, token_provider: FakeTokenProvider,
) -> dict[str, Any] | None:
    """调用负责内联媒体临时文件的真实出站方法。"""
    handler = outbound.SendHandler(token_provider, client)
    return await handler._upload_inline_base64_chunked(
        "user", "fixture-user", base64.b64encode(_CONTENT).decode("ascii"), 1,
    )


@pytest.mark.parametrize("stage", ["hash", "part_read"])
async def test_cancel_waits_for_file_thread_before_unlink(
    stage: str, manager: TaskManager, media_temp: Path,
    monkeypatch: pytest.MonkeyPatch, token_provider: FakeTokenProvider,
) -> None:
    """重复取消也只在真实哈希或读取句柄关闭后清理，且不继续传输。"""
    loop = asyncio.get_running_loop()
    worker_open = asyncio.Event()
    worker_closed = asyncio.Event()
    release = threading.Event()
    target_open = 1 if stage == "hash" else 2
    open_count = 0
    requests: list[str] = []

    @contextmanager
    def gated_open(path: str, mode: str) -> Iterator[BinaryIO]:
        """在指定线程路径中真实持有文件句柄，等待测试放行。"""
        nonlocal open_count
        open_count += 1
        gated = open_count == target_open
        try:
            with open(path, mode) as handle:
                if gated:
                    loop.call_soon_threadsafe(worker_open.set)
                    if not release.wait(timeout=5):
                        raise TimeoutError("test did not release file worker")
                yield handle
        finally:
            if gated:
                loop.call_soon_threadsafe(worker_closed.set)

    def respond(request: httpx.Request) -> httpx.Response:
        """允许预上传，记录其它请求以便验证不会发生。"""
        requests.append(request.url.path)
        return _prepare(_CONTENT, 1)

    monkeypatch.setattr(chunked, "open", gated_open, raising=False)
    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        owner = manager.create_task(_inline_upload(client, token_provider), name="inline-owner").task
        assert owner is not None
        try:
            await asyncio.wait_for(worker_open.wait(), timeout=3)
            owner.cancel()
            assert not (await asyncio.wait({owner}, timeout=0.05))[0]
            owner.cancel()
            assert not (await asyncio.wait({owner}, timeout=0.05))[0]
            assert not worker_closed.is_set()
            assert len(list(media_temp.iterdir())) == 1
        finally:
            release.set()
            if worker_open.is_set():
                await asyncio.wait_for(worker_closed.wait(), timeout=3)
            await asyncio.wait_for(asyncio.gather(owner, return_exceptions=True), timeout=3)
        assert owner.cancelled()
        assert not client.is_closed
    assert requests == ([] if stage == "hash" else ["/v2/users/fixture-user/upload_prepare"])
    assert manager.get_active_task_count() == 0
    assert not list(media_temp.iterdir())


async def test_cancel_waits_for_thread_failure_before_cleanup(
    manager: TaskManager, media_temp: Path, monkeypatch: pytest.MonkeyPatch,
    token_provider: FakeTokenProvider,
) -> None:
    """哈希线程取消后仍发生 I/O 错误时，先关闭文件句柄再传播父取消。"""
    loop = asyncio.get_running_loop()
    worker_open = asyncio.Event()
    release = threading.Event()
    worker_closed = threading.Event()
    observed: list[Path] = []
    failure = OSError("synthetic file read failure")

    def fail_after_release(path: str, size: int) -> dict[str, str]:
        """在线程持有真实临时文件时等待，再触发合成读取异常。"""
        observed.append(Path(path))
        try:
            with open(path, "rb") as handle:
                assert handle.read(1)
                loop.call_soon_threadsafe(worker_open.set)
                if not release.wait(timeout=5):
                    raise TimeoutError("test did not release file reader")
                raise failure
        finally:
            worker_closed.set()

    monkeypatch.setattr(chunked, "_compute_file_hashes", fail_after_release)
    async with httpx.AsyncClient(transport=httpx.MockTransport(lambda _request: httpx.Response(200))) as client:
        owner = manager.create_task(_inline_upload(client, token_provider), name="inline-failing-reader").task
        assert owner is not None
        try:
            await asyncio.wait_for(worker_open.wait(), timeout=3)
            owner.cancel()
            assert not (await asyncio.wait({owner}, timeout=0.05))[0]
            assert len(observed) == 1 and observed[0].exists()
            release.set()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(owner, timeout=3)
        finally:
            release.set()
            await asyncio.gather(owner, return_exceptions=True)

    assert owner.cancelled()
    assert worker_closed.is_set()
    assert observed and not observed[0].exists()
    assert manager.get_active_task_count() == 0


@pytest.mark.parametrize("source", ["parent", "part", "part_error", "part_error_then_cancel"])
async def test_interruption_joins_current_batch_without_recancelling_peer(
    source: str, manager: TaskManager, media_temp: Path, token_provider: FakeTokenProvider,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """父取消、子取消、子失败都等待同批响应关闭，且隔离其它上传。"""
    peer_reading = asyncio.Event()
    first_waiting = asyncio.Event()
    release_first = asyncio.Event()
    close_started = asyncio.Event()
    release_close = asyncio.Event()
    close_completed = asyncio.Event()
    other_entered = asyncio.Event()
    release_other = asyncio.Event()
    first: asyncio.Task[Any] | None = None
    peer: asyncio.Task[Any] | None = None
    requests: list[str] = []

    class ClosingStream(httpx.AsyncByteStream):
        """模拟在取消后仍需异步释放的真实 HTTPX 响应。"""

        async def __aiter__(self) -> AsyncIterator[bytes]:
            """等待取消，正常情况下不产生响应体。"""
            peer_reading.set()
            await release_close.wait()
            yield b"fixture"

        async def aclose(self) -> None:
            """记录关闭开始与完成，暴露任何第二次中断。"""
            close_started.set()
            await release_close.wait()
            close_completed.set()

    async def respond(request: httpx.Request) -> httpx.Response:
        """仅当前批次可启动；另一笔上传有独立的传输屏障。"""
        nonlocal first, peer
        path = request.url.path
        if path == "/v2/users/other-user/upload_prepare":
            other_entered.set()
            await release_other.wait()
            return _prepare(b"abc", 1, cos_host="other-cos.test")
        if path.startswith("/v2/users/other-user/"):
            return httpx.Response(200, json={"file_info": "other-ready"})
        if request.url.host == "other-cos.test":
            return httpx.Response(204)
        requests.append(path)
        if path.endswith("upload_prepare"):
            return _prepare(_CONTENT, 2)
        if path == "/1":
            peer = asyncio.current_task()
            return httpx.Response(200, stream=ClosingStream())
        if path == "/0":
            first = asyncio.current_task()
            await peer_reading.wait()
            first_waiting.set()
            await release_first.wait()
            return httpx.Response(503, text="fixture failure")
        return httpx.Response(204)

    monkeypatch.setattr(chunked, "PART_UPLOAD_MAX_RETRIES", 0)
    other_file = media_temp.parent / "caller-owned.bin"
    other_file.write_bytes(b"abc")
    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        other = manager.create_task(chunked.chunked_upload(
            _BASE, token_provider.ensure_token, "user", "other-user", str(other_file), 1, client,
        ), name="other-upload").task
        owner = manager.create_task(_inline_upload(client, token_provider), name="inline-owner").task
        assert owner is not None and other is not None
        try:
            await asyncio.wait_for(other_entered.wait(), timeout=3)
            await asyncio.wait_for(first_waiting.wait(), timeout=3)
            assert first is not None and peer is not None
            if source.startswith("part_error"):
                release_first.set()
            else:
                (owner if source == "parent" else first).cancel()
            await asyncio.wait_for(close_started.wait(), timeout=3)
            assert not (await asyncio.wait({owner}, timeout=0.05))[0]
            if source in {"parent", "part_error_then_cancel"}:
                owner.cancel()
                assert not (await asyncio.wait({owner}, timeout=0.05))[0]
            assert peer.cancelling() == 1
            assert len(list(media_temp.iterdir())) == 1
            assert not other.done()
            release_close.set()
            if source == "part_error":
                assert await asyncio.wait_for(asyncio.shield(owner), timeout=3) is None
            else:
                with pytest.raises(asyncio.CancelledError):
                    await asyncio.wait_for(asyncio.shield(owner), timeout=3)
            assert peer.done() and close_completed.is_set()
            assert not list(media_temp.iterdir())
            release_other.set()
            assert await asyncio.wait_for(asyncio.shield(other), timeout=3) == {"file_info": "other-ready"}
            assert other_file.read_bytes() == b"abc"
            assert not client.is_closed
        finally:
            release_first.set()
            release_close.set()
            release_other.set()
            for task in (owner, other):
                if not task.done() and not task.cancelling():
                    task.cancel()
            await asyncio.wait_for(asyncio.gather(owner, other, return_exceptions=True), timeout=3)
    assert requests[:1] == ["/v2/users/fixture-user/upload_prepare"]
    assert sorted(requests[1:]) == ["/0", "/1"]
    assert manager.get_active_task_count() == 0


@pytest.mark.parametrize("missing_task", [False, True])
async def test_submission_failure_closes_unstarted_and_admitted_parts(
    missing_task: bool, manager: TaskManager, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """第二片无法提交时回收它和已提交的第一片，不生成后续分片。"""
    path = tmp_path / "caller-owned.bin"
    path.write_bytes(_CONTENT)
    submitted: list[Coroutine[Any, Any, Any]] = []
    real_create_task = manager.create_task
    requests: list[str] = []

    def create_task(coro: Coroutine[Any, Any, Any], **kwargs: Any) -> TaskInfo:
        """仅阻断第二个分片任务的提交。"""
        if coro.cr_code.co_name == "upload_part":
            submitted.append(coro)
            if len(submitted) == 2:
                if missing_task:
                    return TaskInfo(task_id="fixture", name="fixture", coro=coro)
                raise RuntimeError("fixture task admission failure")
        return real_create_task(coro, **kwargs)

    def respond(request: httpx.Request) -> httpx.Response:
        """记录请求，任务建立失败时只应访问预上传。"""
        requests.append(request.url.path)
        return _prepare(_CONTENT, 2)

    monkeypatch.setattr(manager, "create_task", create_task)
    try:
        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
            with pytest.raises(RuntimeError, match="admission failure|分片上传任务未启动"):
                await chunked.chunked_upload(
                    _BASE, AsyncMock(return_value="token"), "user", "fixture-user", str(path), 1, client,
                )
        assert requests == ["/v2/users/fixture-user/upload_prepare"]
        assert manager.get_active_task_count() == 0
        assert len(submitted) == 2
        assert all(inspect.getcoroutinestate(coro) == inspect.CORO_CLOSED for coro in submitted)
        assert path.read_bytes() == _CONTENT
    finally:
        for coro in submitted:
            if inspect.getcoroutinestate(coro) == inspect.CORO_CREATED:
                coro.close()


@pytest.mark.parametrize(
    ("request_cancel", "content"),
    [(False, _CONTENT), (True, _CONTENT), (True, b"abc")],
    ids=["raise-before-next-batch", "request-before-next-batch", "request-before-merge"],
)
async def test_cancel_in_progress_callback_leaves_no_later_coroutine(
    tmp_path: Path, manager: TaskManager, recwarn: pytest.WarningsRecorder,
    monkeypatch: pytest.MonkeyPatch, request_cancel: bool, content: bytes,
) -> None:
    """取消不能启动下一片读操作或合并，也不能残留未等待的协程。"""
    path = tmp_path / "caller-owned.bin"
    path.write_bytes(content)
    requests: list[str] = []
    offsets: list[int] = []
    read_chunk = chunked._read_file_chunk

    async def record_read(file_path: str, offset: int, length: int) -> bytes:
        """记录每片实际开始读取的时机，仍走真实文件读取。"""
        offsets.append(offset)
        return await read_chunk(file_path, offset, length)

    def respond(request: httpx.Request) -> httpx.Response:
        """首个分片成功，其余请求均记录用于核对。"""
        requests.append(request.url.path)
        return _prepare(content, 1) if request.url.path.endswith("upload_prepare") else httpx.Response(204)

    async def progress(value: chunked.ChunkedUploadProgress) -> None:
        """在第一批结束后直接抛取消，或只请求取消而不让出执行权。"""
        assert value.completed_parts == 1
        if request_cancel:
            owner = asyncio.current_task()
            assert owner is not None
            owner.cancel()
            return
        raise asyncio.CancelledError

    monkeypatch.setattr(chunked, "_read_file_chunk", record_read)
    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        info = manager.create_task(chunked.chunked_upload(
            _BASE, AsyncMock(return_value="token"), "user", "fixture-user", str(path), 1, client,
            on_progress=progress,
        ), name="progress-cancel-owner")
        assert info.task is not None
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(info.task, timeout=3)
    manager.cleanup_tasks()
    gc.collect()
    assert offsets == [0]
    assert requests == [
        "/v2/users/fixture-user/upload_prepare", "/0", "/v2/users/fixture-user/upload_part_finish",
    ]
    assert manager.get_active_task_count() == 0
    assert not [item for item in recwarn if "was never awaited" in str(item.message)]
    assert path.read_bytes() == content
