"""使用真实任务和离线 HTTP 验证流式终结的取消与前缀竞态。"""
from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from typing import Any
from unittest.mock import MagicMock

import httpx
import pytest

from src.kernel.concurrency import TaskManager

from ..src.messaging import streaming
from ..src.messaging.streaming import (
    STATE_DONE,
    STATE_FINALIZING,
    StreamingController,
)


@pytest.fixture
def task_manager(
    monkeypatch: pytest.MonkeyPatch, local_task_manager: TaskManager,
) -> TaskManager:
    """把生产延迟任务和测试并发任务限定在同一个独立管理器。"""
    def get_local_manager() -> TaskManager:
        """返回本测试独占的真实任务管理器。"""
        return local_task_manager

    monkeypatch.setattr(streaming, "get_task_manager", get_local_manager)
    return local_task_manager


async def _token() -> str:
    """提供合成令牌，不访问真实认证服务。"""
    return "synthetic-token"


def _controller(
    client: httpx.AsyncClient, *, debug_log_outbound_payload: bool = False,
) -> StreamingController:
    """保留真实会话、限流器和 HTTP 客户端，仅注入离线传输层。"""
    return StreamingController(
        token_provider=_token,
        base_url="https://api.test",
        user_openid="synthetic-user",
        event_id="",
        msg_id="synthetic-message",
        http_client=client,
        throttle_ms=300,
        debug_log_outbound_payload=debug_log_outbound_payload,
    )


async def _drain_owned_tasks(manager: TaskManager) -> None:
    """失败时也只回收本测试的任务，避免重复取消正在清理的任务。"""
    async with asyncio.timeout(3):
        while tasks := [
            info.task for info in manager.get_active_tasks() if info.task is not None
        ]:
            for task in tasks:
                if not task.cancelling():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)


def _assert_no_pending_tasks(manager: TaskManager) -> None:
    """在兜底清理前验证没有活跃任务及未取出的异常。"""
    assert manager.get_active_tasks() == []
    for info in manager.get_all_tasks():
        assert info.task is not None and info.task.done()
        if not info.task.cancelled():
            assert info.task.exception() is None
    manager.cleanup_tasks()
    assert manager.get_all_tasks() == []


class ClosingResponseStream(httpx.AsyncByteStream):
    """以事件屏障暂停响应读取及异步关闭，记录清理是否被二次取消。"""

    def __init__(self) -> None:
        """创建仅由当前测试拥有的读取和关闭事件。"""
        self.reading = asyncio.Event()
        self.release_read = asyncio.Event()
        self.closing = asyncio.Event()
        self.release_close = asyncio.Event()
        self.closed = asyncio.Event()
        self.interrupted = asyncio.Event()

    async def __aiter__(self) -> AsyncIterator[bytes]:
        """让真实 HTTPX 读取在被取消前保持在途。"""
        self.reading.set()
        await self.release_read.wait()
        yield b"{}"

    async def aclose(self) -> None:
        """模拟需要异步收尾的响应资源并记录完成或打断。"""
        self.closing.set()
        try:
            await self.release_close.wait()
        except asyncio.CancelledError:
            self.interrupted.set()
            raise
        self.closed.set()


@pytest.mark.parametrize("already_cancelling", [False, True])
@pytest.mark.parametrize("parent_cancellations", [0, 1, 2])
async def test_end_drains_child_cleanup_before_propagating_parent_cancellation(
    task_manager: TaskManager, already_cancelling: bool, parent_cancellations: int,
) -> None:
    """子任务只取消一次；父取消等待关闭完成后传播，不能继续发送 DONE。"""
    response_stream = ClosingResponseStream()
    bodies: list[dict[str, Any]] = []

    async def respond(request: httpx.Request) -> httpx.Response:
        """只让延迟更新响应保持打开，其他请求均返回离线成功响应。"""
        body = json.loads(request.content)
        bodies.append(body)
        if body["input_state"] == 1 and body["index"] == 1:
            return httpx.Response(200, stream=response_stream)
        return httpx.Response(200, json={"id": "synthetic-stream"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        controller = _controller(client)
        try:
            assert await controller.start("a") is True
            assert await controller.update("ab") is True
            delayed_info = controller._delayed_flush_task
            assert delayed_info is not None and delayed_info.task is not None
            delayed = delayed_info.task
            async with asyncio.timeout(2):
                await response_stream.reading.wait()
            if already_cancelling:
                assert delayed.cancel() is True
                async with asyncio.timeout(2):
                    await response_stream.closing.wait()

            ending = task_manager.create_task(
                controller.end("ab"), name="lifecycle_end_during_cleanup",
            ).task
            assert ending is not None
            await asyncio.sleep(0)
            async with asyncio.timeout(2):
                await response_stream.closing.wait()
            assert controller.state == STATE_FINALIZING
            for number in range(parent_cancellations):
                assert ending.cancel(f"parent cancellation {number + 1}") is True
                await asyncio.sleep(0)

            assert delayed.cancelling() == 1
            assert not response_stream.interrupted.is_set()
            assert not response_stream.closed.is_set()
            assert not ending.done()
            assert all(body["input_state"] == 1 for body in bodies)
            response_stream.release_close.set()
            async with asyncio.timeout(2):
                if parent_cancellations:
                    with pytest.raises(asyncio.CancelledError):
                        await ending
                else:
                    assert await ending is True

            assert response_stream.closed.is_set()
            assert not response_stream.interrupted.is_set()
            assert delayed.cancelled() and delayed.cancelling() == 1
            assert ending.cancelling() == parent_cancellations
            assert controller._delayed_flush_task is None
            assert controller._flush_pending is False
            if parent_cancellations:
                assert ending.cancelled()
                assert controller.is_done is False
                assert all(body["input_state"] == 1 for body in bodies)
                assert await controller.end("ab") is True
            assert controller.state == STATE_DONE
            assert await controller.end("ab") is True
            assert [(body["input_state"], body["index"]) for body in bodies] == [
                (1, 0), (1, 1), (10, 2),
            ]
            assert bodies[-1]["content_raw"] == "ab"
            _assert_no_pending_tasks(task_manager)
        finally:
            response_stream.release_close.set()
            response_stream.release_read.set()
            await _drain_owned_tasks(task_manager)


@pytest.mark.parametrize("stale_final_text", ["a", "ac"])
async def test_end_revalidates_inflight_update_prefix_before_freezing_final_text(
    task_manager: TaskManager, stale_final_text: str,
) -> None:
    """旧快照合法的终结正文不得发出或冻结，正确正文仍可重试。"""
    entered = asyncio.Event()
    release = asyncio.Event()
    bodies: list[dict[str, Any]] = []
    accepted_text = ""

    async def respond(request: httpx.Request) -> httpx.Response:
        """在更新在途时暂停，并模拟服务端的成功正文前缀约束。"""
        nonlocal accepted_text
        body = json.loads(request.content)
        bodies.append(body)
        if body["input_state"] == 1 and body["index"] == 1:
            entered.set()
            await release.wait()
        if not body["content_raw"].startswith(accepted_text):
            return httpx.Response(400, json={"code": 123, "message": "prefix rejected"})
        accepted_text = body["content_raw"]
        return httpx.Response(200, json={"id": "synthetic-stream"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        controller = _controller(client)
        try:
            assert await controller.start("a") is True
            controller._last_flush_time -= 1.0
            updating = task_manager.create_task(
                controller.update("ab"), name="lifecycle_inflight_update",
            ).task
            assert updating is not None
            async with asyncio.timeout(2):
                await entered.wait()
            ending = task_manager.create_task(
                controller.end(stale_final_text), name="lifecycle_stale_end",
            ).task
            assert ending is not None
            await asyncio.sleep(0)
            assert controller.state == STATE_FINALIZING
            release.set()
            async with asyncio.timeout(2):
                assert await updating is True
                assert await ending is False
            assert controller.last_error is not None
            error_code = controller.last_error["code"]
            frozen_text = controller._final_text
            corrected = await controller.end("ab")
            assert (error_code, frozen_text, corrected) == ("prefix_violation", None, True)
            assert controller.state == STATE_DONE
            assert accepted_text == "ab"
            assert await controller.end("ab") is True
            assert [
                (body["input_state"], body["index"], body["content_raw"])
                for body in bodies
            ] == [(1, 0, "a"), (1, 1, "ab"), (10, 2, "ab")]
            _assert_no_pending_tasks(task_manager)
        finally:
            release.set()
            await _drain_owned_tasks(task_manager)


async def test_end_uses_pending_text_without_rescheduling_inflight_update(
    task_manager: TaskManager,
) -> None:
    """推迟冻结不改变无参终结采用待发正文及阻止后续 flush 的语义。"""
    entered = asyncio.Event()
    release = asyncio.Event()
    bodies: list[dict[str, Any]] = []

    async def respond(request: httpx.Request) -> httpx.Response:
        """暂停即时更新，让更新中的新正文与无参终结按序到达。"""
        body = json.loads(request.content)
        bodies.append(body)
        if body["input_state"] == 1 and body["index"] == 1:
            entered.set()
            await release.wait()
        return httpx.Response(200, json={"id": "synthetic-stream"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        controller = _controller(client)
        try:
            assert await controller.start("a") is True
            controller._last_flush_time -= 1.0
            updating = task_manager.create_task(
                controller.update("ab"), name="lifecycle_update_with_pending",
            ).task
            assert updating is not None
            async with asyncio.timeout(2):
                await entered.wait()
            assert await controller.update("abc") is True
            ending = task_manager.create_task(
                controller.end(), name="lifecycle_end_pending",
            ).task
            assert ending is not None
            await asyncio.sleep(0)
            assert controller.state == STATE_FINALIZING
            release.set()
            async with asyncio.timeout(2):
                assert await updating is True
                assert await ending is True
            assert [body["content_raw"] for body in bodies] == ["a", "ab", "abc"]
            assert [body["input_state"] for body in bodies] == [1, 1, 10]
            assert controller._delayed_flush_task is None
            assert controller._flush_pending is False
            assert controller._pending_text is None
            assert len(task_manager.get_all_tasks()) == 2
            _assert_no_pending_tasks(task_manager)
        finally:
            release.set()
            await _drain_owned_tasks(task_manager)


@pytest.mark.parametrize("first_done_status", [200, 503])
async def test_concurrent_ends_preserve_confirmed_final_text_and_done_idempotency(
    task_manager: TaskManager, first_done_status: int,
) -> None:
    """并发终结在发送锁内确定正文；失败后不能换文，成功后不重复发送。"""
    entered = asyncio.Event()
    release = asyncio.Event()
    bodies: list[dict[str, Any]] = []
    done_attempts = 0

    async def respond(request: httpx.Request) -> httpx.Response:
        """让两个终结排在更新之后，并为首次 DONE 注入指定 HTTP 状态。"""
        nonlocal done_attempts
        body = json.loads(request.content)
        bodies.append(body)
        if body["input_state"] == 1 and body["index"] == 1:
            entered.set()
            await release.wait()
        if body["input_state"] == 10:
            done_attempts += 1
            if done_attempts == 1:
                return httpx.Response(first_done_status, json={})
        return httpx.Response(200, json={"id": "synthetic-stream"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        controller = _controller(client)
        try:
            assert await controller.start("a") is True
            controller._last_flush_time -= 1.0
            updating = task_manager.create_task(
                controller.update("ab"), name="lifecycle_update_before_ends",
            ).task
            assert updating is not None
            async with asyncio.timeout(2):
                await entered.wait()
            first = task_manager.create_task(
                controller.end("abc"), name="lifecycle_first_end",
            ).task
            second = task_manager.create_task(
                controller.end("abcd"), name="lifecycle_second_end",
            ).task
            assert first is not None and second is not None
            await asyncio.sleep(0)
            release.set()
            async with asyncio.timeout(2):
                assert await updating is True
                assert await first is (first_done_status == 200)
                assert await second is (first_done_status == 200)
            if first_done_status == 503:
                assert controller.state == STATE_FINALIZING
                assert controller._final_text == "abc"
                assert controller.last_error is not None
                assert controller.last_error["code"] == "final_content_locked"
                assert done_attempts == 1
                assert await controller.end("abcd") is False
                assert done_attempts == 1
                assert await controller.end() is True
            assert controller.state == STATE_DONE
            assert await controller.end("abcd") is True
            expected_attempts = 1 if first_done_status == 200 else 2
            done_bodies = [body for body in bodies if body["input_state"] == 10]
            assert len(done_bodies) == expected_attempts
            assert all(body["content_raw"] == "abc" for body in done_bodies)
            assert [body["index"] for body in done_bodies] == list(
                range(2, 2 + expected_attempts)
            )
            _assert_no_pending_tasks(task_manager)
        finally:
            release.set()
            await _drain_owned_tasks(task_manager)


@pytest.mark.parametrize("debug", [False, True])
async def test_debug_summary_omits_payload_values_without_changing_http_requests(
    monkeypatch: pytest.MonkeyPatch, task_manager: TaskManager, debug: bool,
) -> None:
    """调试开关只控制结构摘要，不记录正文/标识/凭据且不改变实际请求。"""
    logger = MagicMock()
    monkeypatch.setattr(streaming, "logger", logger)
    requests: list[httpx.Request] = []
    bodies: list[dict[str, Any]] = []
    private_text = "SYNTHETIC_PRIVATE_CONTENT"

    def respond(request: httpx.Request) -> httpx.Response:
        """捕获完整真实请求，验证脱敏仅作用于日志边界。"""
        requests.append(request)
        bodies.append(json.loads(request.content))
        return httpx.Response(200, json={"id": "synthetic-stream"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        controller = _controller(client, debug_log_outbound_payload=debug)
        assert await controller.send_input_notify() is None
        assert await controller.start(private_text) is True
        controller._last_flush_time -= 1.0
        assert await controller.update(private_text + " update") is True
        assert await controller.end(private_text + " update final") is True

    assert logger.debug.call_count == (4 if debug else 0)
    debug_log = str(logger.debug.call_args_list)
    for private_value in (
        private_text, "synthetic-user", "synthetic-token",
        "synthetic-message", "synthetic-stream", "https://api.test",
    ):
        assert private_value not in debug_log
    if debug:
        assert all("fields=" in call.args[0] for call in logger.debug.call_args_list)
        assert "content_raw" in debug_log
        assert "body=" not in debug_log
        assert "url=" not in debug_log
    assert [request.url.path for request in requests] == [
        "/v2/users/synthetic-user/messages",
        *["/v2/users/synthetic-user/stream_messages"] * 3,
    ]
    assert all(
        request.headers["Authorization"] == "QQBot synthetic-token"
        for request in requests
    )
    assert bodies[0] == {
        "msg_type": 6,
        "input_notify": {"input_type": 1, "input_second": 60},
        "msg_seq": 1,
        "msg_id": "synthetic-message",
    }
    assert [body["content_raw"] for body in bodies[1:]] == [
        private_text, private_text + " update", private_text + " update final",
    ]
    assert [body["index"] for body in bodies[1:]] == [0, 1, 2]
    assert all(body["msg_seq"] == 2 for body in bodies[1:])
    _assert_no_pending_tasks(task_manager)


async def test_end_ignores_cancellation_captured_before_entry_and_sends_done(
    task_manager: TaskManager,
) -> None:
    """入口前已捕获的取消不应伪装成本轮新父取消。"""
    async def respond(request: httpx.Request) -> httpx.Response:
        """返回纯离线成功响应。"""
        return httpx.Response(200, json={"id": "synthetic-stream"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        controller = _controller(client)
        assert await controller.start("a") is True
        current = asyncio.current_task()
        assert current is not None
        current.cancel("historical cancellation")
        with pytest.raises(asyncio.CancelledError):
            await asyncio.sleep(0)
        assert current.cancelling() == 1
        assert await controller.end("ab") is True
        assert controller.state == STATE_DONE
        _assert_no_pending_tasks(task_manager)


async def test_end_observes_finished_delayed_flush_exception_before_done(
    monkeypatch: pytest.MonkeyPatch, task_manager: TaskManager,
) -> None:
    """已失败的 delayed flush 必须被观察，不能阻断后续 DONE。"""
    logger = MagicMock()
    monkeypatch.setattr(streaming, "logger", logger)

    async def respond(request: httpx.Request) -> httpx.Response:
        """返回纯离线成功响应。"""
        return httpx.Response(200, json={"id": "synthetic-stream"})

    async def failed_flush() -> None:
        """制造已完成且可观察的子任务异常。"""
        raise RuntimeError("synthetic delayed failure")

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        controller = _controller(client)
        assert await controller.start("a") is True
        delayed = task_manager.create_task(
            failed_flush(), name="failed_delayed_flush",
        )
        assert delayed.task is not None
        await asyncio.sleep(0)
        controller._delayed_flush_task = delayed
        controller._flush_pending = True
        assert await controller.end("ab") is True
        assert controller.state == STATE_DONE
        assert logger.warning.called
        assert not delayed.task._log_traceback
        assert task_manager.get_active_tasks() == []
        task_manager.cleanup_tasks()
        assert task_manager.get_all_tasks() == []
