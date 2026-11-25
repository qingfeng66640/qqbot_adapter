"""流式会话状态、取消传播、HTTP 失败与并发边界测试。"""
from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest

from src.kernel.concurrency import TaskManager

from ..src.messaging import streaming
from ..src.messaging.streaming import (
    STATE_DONE,
    STATE_FINALIZING,
    STATE_NEW,
    STATE_STREAMING,
    StreamMessagesRateLimiter,
    StreamingController,
)
from .test_coverage_media_task_scope import task_manager_scope


@pytest.fixture(autouse=True)
async def task_manager(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[TaskManager]:
    """所有流式延迟任务及测试并发任务共用独立的真实管理器。"""
    async with task_manager_scope(monkeypatch, streaming) as manager:
        yield manager


@dataclass
class Clock:
    """替代外部单调时钟及限流等待，不替换实际限流器。"""

    value: float = 100.0
    delays: list[float] = field(default_factory=list)

    def now(self) -> float:
        """返回测试单调时钟。"""
        return self.value

    async def sleep(self, delay: float) -> None:
        """推进时钟，微量余量避免浮点加法不能前进。"""
        self.delays.append(delay)
        self.value += delay + 1e-9


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> Clock:
    """仅替换生产模块使用的时间源，不改变事件循环本身的时钟。"""
    value = Clock()
    monkeypatch.setattr(streaming, "time", SimpleNamespace(monotonic=value.now))
    return value


def _response(data: Any = None, status: int = 200) -> httpx.Response:
    """构建具有真实 HTTP 状态校验的离线响应。"""
    return httpx.Response(status, json=data, request=httpx.Request("POST", "https://api.test/stream_messages"))


def _controller(clock: Clock, **options: Any) -> tuple[StreamingController, AsyncMock]:
    """保留真实会话和限流器，只注入 HTTP 与时钟边界。"""
    client = AsyncMock(spec=httpx.AsyncClient)
    client.post.return_value = _response({"id": "stream"})
    controller = StreamingController(
        token_provider=AsyncMock(return_value="token"), base_url="https://api.test",
        user_openid="u", event_id="", msg_id="msg", http_client=client,
        rate_limiter=StreamMessagesRateLimiter(clock=clock.now, sleep=clock.sleep),
        **options,
    )
    return controller, client


async def test_rate_limiter_full_window_waits_and_evicts_old_grants() -> None:
    """连续许可填满窗口后等待，过期许可释放容量。"""
    clock = Clock(value=0.0)
    limiter = StreamMessagesRateLimiter(max_qps=2, clock=clock.now, sleep=clock.sleep)
    for _ in range(3):
        await limiter.acquire()
    assert clock.delays == pytest.approx([0.5, 0.5])
    assert list(limiter._grants) == pytest.approx([0.5, 1.0])
    clock.value = 3.0
    await limiter.acquire()
    assert list(limiter._grants) == [3.0]
    assert len(clock.delays) == 2


@pytest.mark.parametrize("data", [[], {"ext_info": []}, {"ext_info": {"ref_idx": 1}}, {"code": "0"}])
async def test_input_notify_optional_response_shapes(clock: Clock, data: Any) -> None:
    """输入状态可成功但无引用索引，非对象数据不被当作业务错误。"""
    controller, client = _controller(clock)
    client.post.return_value = _response(data)
    assert await controller.send_input_notify() is None
    assert controller.input_notify_sent is True
    assert controller.input_notify_ref_idx is None
    assert controller.input_notify_error is None
    assert controller.state == STATE_NEW


@pytest.mark.parametrize("data", [[], {}, {"id": " \t"}])
async def test_start_requires_nonempty_id_even_after_successful_http(clock: Clock, data: Any) -> None:
    """HTTP 成功不能掩盖缺少有效流式标识。"""
    controller, client = _controller(clock)
    client.post.return_value = _response(data)
    assert await controller.start("hello") is False
    assert controller.last_error is not None
    assert controller.last_error["code"] == "missing_stream_msg_id"
    assert controller.state == STATE_NEW and controller.sent_chunks == 0


async def test_empty_http_success_for_notify_and_done(clock: Clock) -> None:
    """无内容响应适用于输入通知/终结，但首片仍需要 id。"""
    controller, client = _controller(clock)
    client.post.return_value = _response(status=204)
    assert await controller.send_input_notify() is None
    assert controller.input_notify_sent is True
    assert await controller.start("a") is False
    client.post.return_value = _response({"id": "stream"})
    assert await controller.start("a") is True
    client.post.return_value = _response(status=204)
    assert await controller.end() is True
    assert controller.is_done is True


@pytest.mark.parametrize("code", [50001, "50002", 40001])
async def test_input_notify_business_error_is_structured_and_reset_on_success(clock: Clock, code: Any) -> None:
    """通知业务失败不会启动会话或泄露 API 原始错误信息。"""
    controller, client = _controller(clock)
    client.post.return_value = _response({"err_code": code, "message": "private internal trace"})
    assert await controller.send_input_notify() is None
    assert controller.input_notify_sent is False
    assert controller.input_notify_error == {
        "operation": "input_notify", "code": "business_error",
        "message": f"QQ 输入状态返回业务错误 {code}",
        "retryable": str(code) in {"50001", "50002"}, "status_code": 200,
    }
    client.post.return_value = _response({"ext_info": {"ref_idx": "ref"}})
    assert await controller.send_input_notify() == "ref"
    assert controller.input_notify_error is None
    assert controller.state == STATE_NEW


@pytest.mark.parametrize("operation", ["input_notify", "start", "update", "end"])
@pytest.mark.parametrize("status", [400, 429, 503])
async def test_http_status_error_classification(clock: Clock, operation: str, status: int) -> None:
    """各 HTTP 调用失败均区分可重试状态，且更新/终结保留索引占用。"""
    controller, client = _controller(clock)
    if operation in {"update", "end"}:
        assert await controller.start("a") is True
        clock.value += 1.0
    client.post.return_value = _response({}, status)
    if operation == "input_notify":
        assert await controller.send_input_notify() is None
        error = controller.input_notify_error
    elif operation == "start":
        assert await controller.start("a") is False
        error = controller.last_error
    elif operation == "update":
        assert await controller.update("ab") is False
        error = controller.last_error
        assert controller.state == STATE_STREAMING
        assert controller._stream_index == 2
        assert controller._flush_pending is False
    else:
        assert await controller.end("ab") is False
        error = controller.last_error
        assert controller.state == STATE_FINALIZING
        assert controller._stream_index == 2
    assert error == {
        "operation": operation, "code": "http_error", "message": f"QQ 流式请求返回 HTTP {status}",
        "retryable": status >= 500 or status == 429, "status_code": status,
    }


@pytest.mark.parametrize("operation", ["input_notify", "start", "update", "end"])
async def test_http_cancellation_propagates_without_becoming_network_error(clock: Clock, operation: str) -> None:
    """取消必须传播，已发请求的索引不得重新使用。"""
    controller, client = _controller(clock)
    if operation in {"update", "end"}:
        assert await controller.start("a") is True
        clock.value += 1.0
    client.post.side_effect = asyncio.CancelledError()
    with pytest.raises(asyncio.CancelledError):
        if operation == "input_notify":
            await controller.send_input_notify()
        elif operation == "start":
            await controller.start("a")
        elif operation == "update":
            await controller.update("ab")
        else:
            await controller.end("ab")
    assert controller.last_error is None
    assert controller.input_notify_error is None
    if operation in {"update", "end"}:
        assert controller._stream_index == 2
        client.post.side_effect = None
        assert await controller.end("ab") is True
        assert client.post.await_args.kwargs["json"]["index"] == 2
        assert controller.state == STATE_DONE
    else:
        assert controller.state == STATE_NEW


@pytest.mark.parametrize("debug", [False, True])
async def test_stream_request_logging_is_opt_in(monkeypatch: pytest.MonkeyPatch, clock: Clock, debug: bool) -> None:
    """调试开关只控制请求结构摘要，任何模式均不记录正文。"""
    logger = MagicMock()
    monkeypatch.setattr(streaming, "logger", logger)
    controller, client = _controller(clock, debug_log_outbound_payload=debug)
    assert await controller.send_input_notify() is None
    assert await controller.start("private-body") is True
    assert await controller.end() is True
    assert logger.debug.call_count == (3 if debug else 0)
    assert "private-body" not in str(logger.debug.call_args_list)
    if debug:
        assert "fields=" in str(logger.debug.call_args_list)
    assert all(item.kwargs["headers"]["Authorization"] == "QQBot token" for item in client.post.await_args_list)


async def test_start_is_idempotent_and_closed_states_reject_updates(clock: Clock) -> None:
    """NEW/FINALIZING/DONE 状态不会被 start/update 非法重开。"""
    controller, client = _controller(clock)
    assert await controller.update("a") is False
    assert controller.last_error is not None and controller.last_error["code"] == "closed"
    assert await controller._flush_update() is False
    assert await controller.start("a") is True
    assert await controller.start("ignored") is True
    assert await controller._flush_update() is True
    assert client.post.await_count == 1
    client.post.return_value = _response({}, 503)
    assert await controller.end("ab") is False
    assert await controller.start("a") is False
    assert await controller.update("abc") is False
    client.post.return_value = _response({})
    assert await controller.end("ab") is True
    assert await controller.start("ignored") is True
    assert await controller.update("abc") is False
    assert client.post.await_count == 3
    assert controller._last_full_text == "ab"


async def test_nonretryable_business_update_keeps_text_and_advances_next_index(clock: Clock) -> None:
    """非临时业务错误不泄露消息，失败更新的 index 在随后 DONE 中不重用。"""
    controller, client = _controller(clock)
    assert await controller.start("a") is True
    clock.value += 1.0
    client.post.return_value = _response({"code": 40001})
    assert await controller.update("ab") is False
    assert controller.last_error == {
        "operation": "update", "code": "business_error", "message": "QQ 流式接口返回业务错误 40001",
        "retryable": False, "status_code": 200,
    }
    assert controller._last_full_text == "a"
    client.post.return_value = _response({})
    assert await controller.end() is True
    assert [item.kwargs["json"]["index"] for item in client.post.await_args_list] == [0, 1, 2]
    assert client.post.await_args.kwargs["json"]["content_raw"] == "ab"


async def test_two_concurrent_ends_send_only_one_done(clock: Clock, task_manager: TaskManager) -> None:
    """两个终结操作等同一个发送锁，后到者观察 DONE 而不重复发送。"""
    controller, client = _controller(clock)
    assert await controller.start("a") is True
    entered = asyncio.Event()
    release = asyncio.Event()

    async def post(*args: Any, **kwargs: Any) -> httpx.Response:
        """在终结 HTTP 外部边界暂停，允许第二个 end 等待锁。"""
        entered.set()
        await release.wait()
        return _response({})

    client.post.side_effect = post
    manager = task_manager
    first = manager.create_task(controller.end("ab"), name="coverage_first_end")
    second = None
    assert first.task is not None
    try:
        await asyncio.wait_for(entered.wait(), timeout=2)
        second = manager.create_task(controller.end("ab"), name="coverage_second_end")
        assert second.task is not None
        await asyncio.sleep(0)
        release.set()
        assert await asyncio.wait_for(first.task, timeout=2) is True
        assert await asyncio.wait_for(second.task, timeout=2) is True
    finally:
        release.set()
        for info in (first, second):
            if info is not None and info.task is not None and not info.task.done():
                info.cancel()
                try:
                    await info.task
                except asyncio.CancelledError:
                    pass
    assert controller.state == STATE_DONE
    assert controller.sent_chunks == 2
    assert client.post.await_count == 2


async def test_queued_update_revalidates_prefix_after_inflight_send(
    monkeypatch: pytest.MonkeyPatch, clock: Clock, task_manager: TaskManager,
) -> None:
    """排队时合法的正文在前一片发送后可能失效，延迟 flush 必须复检。"""
    controller, client = _controller(clock)
    assert await controller.start("a") is True
    clock.value += 1.0
    entered = asyncio.Event()
    release_http = asyncio.Event()
    sleeping = asyncio.Event()
    release_sleep = asyncio.Event()

    async def sleep(delay: float) -> None:
        """可控的延迟 flush 定时边界。"""
        sleeping.set()
        await release_sleep.wait()
        clock.value += delay

    async def post(*args: Any, **kwargs: Any) -> httpx.Response:
        """暂停第一片更新，让另一正文在旧前缀下入队。"""
        entered.set()
        await release_http.wait()
        return _response({})

    monkeypatch.setattr(streaming.asyncio, "sleep", sleep)
    client.post.side_effect = post
    info = task_manager.create_task(controller.update("abc"), name="coverage_inflight_update")
    assert info.task is not None
    delayed = None
    try:
        await asyncio.wait_for(entered.wait(), timeout=2)
        assert await controller.update("abX") is True
        release_http.set()
        assert await asyncio.wait_for(info.task, timeout=2) is True
        await asyncio.wait_for(sleeping.wait(), timeout=2)
        delayed = controller._delayed_flush_task
        assert delayed is not None and delayed.task is not None
        release_sleep.set()
        await asyncio.wait_for(delayed.task, timeout=2)
        assert controller.last_error is not None
        assert controller.last_error["code"] == "prefix_violation"
        assert controller._last_full_text == "abc"
        assert controller._flush_pending is False
        assert controller._delayed_flush_task is None
        assert client.post.await_count == 2
        assert await controller.end("abcd") is True
    finally:
        release_http.set()
        release_sleep.set()
        for task_info in (info, delayed, controller._delayed_flush_task):
            if task_info is not None and task_info.task is not None and not task_info.task.done():
                task_info.cancel()
                try:
                    await task_info.task
                except asyncio.CancelledError:
                    pass


async def test_inflight_update_does_not_reschedule_after_end_starts(
    clock: Clock, task_manager: TaskManager,
) -> None:
    """即时更新返回前进入终结态时，收尾不能为排队正文再创建 flush。"""
    controller, client = _controller(clock)
    assert await controller.start("a") is True
    clock.value += 1.0
    update_entered = asyncio.Event()
    release_update = asyncio.Event()

    async def post(*args: Any, **kwargs: Any) -> httpx.Response:
        """仅挂起更新的 HTTP 边界，让 end 自然进入 FINALIZING。"""
        if kwargs["json"]["input_state"] == streaming.STREAM_INPUT_STATE_GENERATING:
            update_entered.set()
            await release_update.wait()
        return _response({})

    client.post.side_effect = post
    manager = task_manager
    existing_task_ids = {info.task_id for info in manager.get_all_tasks()}
    update_info = manager.create_task(controller.update("ab"), name="coverage_update_before_end")
    assert update_info.task is not None
    end_info = None
    try:
        await asyncio.wait_for(update_entered.wait(), timeout=2)
        assert await controller.update("abc") is True
        assert controller._pending_text == "abc"
        assert controller._delayed_flush_task is None
        end_info = manager.create_task(controller.end(), name="coverage_end_during_update")
        assert end_info.task is not None
        await asyncio.sleep(0)
        assert controller.state == STATE_FINALIZING
        assert controller._final_text is None  # 获得发送锁并复检成功前不冻结最终正文
        release_update.set()
        assert await asyncio.wait_for(update_info.task, timeout=2) is True
        assert await asyncio.wait_for(end_info.task, timeout=2) is True
        assert controller._final_text == "abc"
    finally:
        release_update.set()
        for info in (update_info, end_info, controller._delayed_flush_task):
            if info is not None and info.task is not None and not info.task.done():
                info.cancel()
                try:
                    await info.task
                except asyncio.CancelledError:
                    pass
    assert controller.state == STATE_DONE
    assert controller._last_full_text == "abc"
    assert controller._pending_text is None
    assert controller._flush_pending is False
    assert controller._delayed_flush_task is None
    assert controller.sent_chunks == 3
    bodies = [item.kwargs["json"] for item in client.post.await_args_list]
    assert [(body["input_state"], body["index"], body["content_raw"]) for body in bodies] == [
        (1, 0, "a"), (1, 1, "ab"), (10, 2, "abc"),
    ]
    added_tasks = [info for info in manager.get_all_tasks() if info.task_id not in existing_task_ids]
    assert {info.name for info in added_tasks} == {
        "coverage_update_before_end", "coverage_end_during_update",
    }
    assert len(added_tasks) == 2
