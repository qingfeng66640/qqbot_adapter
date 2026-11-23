from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest

from src.kernel.concurrency import TaskManager

from ..src.messaging import streaming as streaming_module
from ..src.messaging.streaming import (
    STATE_DONE,
    STATE_FINALIZING,
    STATE_NEW,
    STATE_STREAMING,
    StreamMessagesRateLimiter,
    StreamingController,
)


class NoWaitLimiter:
    def __init__(self) -> None:
        self.acquire = AsyncMock()


def make_response(data: dict | None = None, *, status_code: int = 200) -> MagicMock:
    response = MagicMock(status_code=status_code, content=b"{}")
    response.raise_for_status.return_value = None
    response.json.return_value = data or {}
    return response


def make_controller(
    *,
    event_id: str = "",
    msg_id: str = "msg",
    seq_provider=None,
    throttle_ms: int = 500,
    content_type: str = "markdown",
) -> StreamingController:
    return StreamingController(
        token_provider=AsyncMock(return_value="token"),
        base_url="https://api.test",
        user_openid="user",
        event_id=event_id,
        msg_id=msg_id,
        http_client=MagicMock(),
        seq_provider=seq_provider,
        throttle_ms=throttle_ms,
        content_type=content_type,
        rate_limiter=NoWaitLimiter(),
    )


def test_constructor_rejects_invalid_reference_and_content_type() -> None:
    with pytest.raises(ValueError, match="不能同时提供"):
        make_controller(event_id="event", msg_id="msg")
    with pytest.raises(ValueError, match="content_type"):
        make_controller(content_type="html")


@pytest.mark.parametrize(
    ("event_id", "msg_id", "expected"),
    [
        ("", "msg", {"msg_id": "msg"}),
        ("event", "", {"event_id": "event"}),
        ("", "", {}),
    ],
)
async def test_input_notify_uses_single_reference(
    event_id: str,
    msg_id: str,
    expected: dict[str, str],
) -> None:
    controller = make_controller(event_id=event_id, msg_id=msg_id)
    controller._http_client.post = AsyncMock(
        return_value=make_response({"ext_info": {"ref_idx": "ref"}})
    )

    assert await controller.send_input_notify() == "ref"
    body = controller._http_client.post.await_args.kwargs["json"]
    assert body == {
        "msg_type": 6,
        "input_notify": {"input_type": 1, "input_second": 60},
        "msg_seq": 1,
        **expected,
    }
    assert controller.input_notify_sent is True
    assert controller.input_notify_ref_idx == "ref"
    assert controller.input_notify_error is None
    controller._rate_limiter.acquire.assert_not_awaited()


async def test_input_notify_failure_is_non_fatal_and_observable() -> None:
    controller = make_controller()
    controller._http_client.post = AsyncMock(
        side_effect=httpx.ConnectError("down")
    )

    assert await controller.send_input_notify() is None
    assert controller.input_notify_sent is False
    assert controller.input_notify_ref_idx is None
    assert controller.input_notify_error == {
        "operation": "input_notify",
        "code": "network_error",
        "message": "QQ 流式请求发生网络错误",
        "retryable": True,
        "status_code": None,
    }


async def test_start_validates_content_and_response_id() -> None:
    controller = make_controller(seq_provider=lambda: 7)
    controller._http_client.post = AsyncMock()
    assert await controller.start("   ") is False
    assert controller.last_error["code"] == "invalid_content"
    controller._http_client.post.assert_not_awaited()

    for response_data in ({}, {"id": ""}, {"id": 123}):
        controller._http_client.post = AsyncMock(
            return_value=make_response(response_data)
        )
        assert await controller.start("hello") is False
        assert controller.state == STATE_NEW
        assert controller.last_error["code"] == "missing_stream_msg_id"
        assert controller.sent_chunks == 0


async def test_three_chunks_follow_official_protocol() -> None:
    controller = make_controller(seq_provider=lambda: 9, content_type="text")
    controller._http_client.post = AsyncMock(
        side_effect=[
            make_response({"id": "stream-id"}),
            make_response(),
            make_response(),
        ]
    )

    assert await controller.start("a") is True
    controller._last_flush_time = streaming_module.time.monotonic() - 1.0
    assert await controller.update("ab") is True
    assert await controller.end("abc") is True

    bodies = [call.kwargs["json"] for call in controller._http_client.post.await_args_list]
    assert bodies == [
        {
            "input_mode": "replace",
            "input_state": 1,
            "content_type": "text",
            "content_raw": "a",
            "msg_seq": 9,
            "index": 0,
            "msg_id": "msg",
        },
        {
            "input_mode": "replace",
            "input_state": 1,
            "content_type": "text",
            "content_raw": "ab",
            "msg_seq": 9,
            "index": 1,
            "stream_msg_id": "stream-id",
            "msg_id": "msg",
        },
        {
            "input_mode": "replace",
            "input_state": 10,
            "content_type": "text",
            "content_raw": "abc",
            "msg_seq": 9,
            "index": 2,
            "stream_msg_id": "stream-id",
            "msg_id": "msg",
        },
    ]
    assert controller.state == STATE_DONE
    assert controller.is_done is True
    assert controller.sent_chunks == 3
    assert controller._rate_limiter.acquire.await_count == 3


async def test_replace_rejects_shortening_or_rewriting_prefix() -> None:
    controller = make_controller()
    controller._http_client.post = AsyncMock(
        return_value=make_response({"id": "stream"})
    )
    assert await controller.start("hello") is True

    for invalid in ("hell", "Hello world"):
        assert await controller.update(invalid) is False
        assert controller.last_error["code"] == "prefix_violation"
    assert controller._http_client.post.await_count == 1

    assert await controller.end("changed") is False
    assert controller.state == STATE_STREAMING
    assert controller._http_client.post.await_count == 1


async def test_throttled_updates_keep_latest_text(
    monkeypatch: pytest.MonkeyPatch,
    fake_task_manager,
) -> None:
    controller = make_controller(throttle_ms=500)
    controller._state = STATE_STREAMING
    controller._last_full_text = "a"
    controller._last_flush_time = 100.0
    monkeypatch.setattr(streaming_module.time, "monotonic", lambda: 100.1)
    monkeypatch.setattr(streaming_module, "get_task_manager", lambda: fake_task_manager)

    assert await controller.update("ab") is True
    assert await controller.update("abc") is True
    assert len(fake_task_manager.created) == 1
    assert controller._pending_text == "abc"


async def test_concurrent_updates_do_not_bypass_session_throttle(
    monkeypatch: pytest.MonkeyPatch,
    fake_task_manager,
    local_task_manager: TaskManager,
) -> None:
    controller = make_controller(throttle_ms=300)
    controller._state = STATE_STREAMING
    controller._stream_msg_id = "stream"
    controller._last_full_text = "a"
    controller._last_flush_time = streaming_module.time.monotonic() - 1.0
    first_started = asyncio.Event()
    release_first = asyncio.Event()
    sent_texts: list[str] = []

    async def post_stream(body: dict, _operation: str) -> dict:
        sent_texts.append(body["content_raw"])
        first_started.set()
        await release_first.wait()
        return {}

    controller._post_stream = post_stream  # type: ignore[method-assign]
    monkeypatch.setattr(streaming_module, "get_task_manager", lambda: fake_task_manager)

    first_update = local_task_manager.create_task(
        controller.update("ab"), name="test_streaming_update"
    ).task
    assert first_update is not None
    await first_started.wait()
    assert await controller.update("abc") is True
    assert sent_texts == ["ab"]

    release_first.set()
    assert await first_update is True
    assert controller._pending_text == "abc"
    assert len(fake_task_manager.created) == 1
    assert controller._flush_pending is True


async def test_cancelled_immediate_flush_retries_unsent_text_before_end(
    monkeypatch: pytest.MonkeyPatch,
    local_task_manager: TaskManager,
) -> None:
    controller = make_controller(throttle_ms=300)
    controller._state = STATE_STREAMING
    controller._stream_msg_id = "stream"
    controller._stream_msg_seq = 1
    controller._last_full_text = "a"
    controller._last_flush_time = streaming_module.time.monotonic() - 1.0
    first_request_started = asyncio.Event()
    retry_started = asyncio.Event()
    bodies: list[dict] = []

    async def post(_url, headers, json, timeout):
        bodies.append(json.copy())
        if len(bodies) == 1:
            first_request_started.set()
            await asyncio.Event().wait()
        if len(bodies) == 2:
            retry_started.set()
        return make_response()

    controller._http_client.post = AsyncMock(side_effect=post)
    monkeypatch.setattr(streaming_module, "get_task_manager", lambda: local_task_manager)
    first_update = local_task_manager.create_task(
        controller.update("ab"), name="test_streaming_update"
    ).task
    assert first_update is not None
    try:
        await asyncio.wait_for(first_request_started.wait(), timeout=1)
        first_update.cancel()

        with pytest.raises(asyncio.CancelledError):
            await first_update

        retry_info = controller._delayed_flush_task
        assert retry_info is not None and retry_info.task is not None
        await asyncio.wait_for(retry_started.wait(), timeout=1)
        await retry_info.task
        assert controller._flush_pending is False
        assert await controller.end("ab") is True
        assert [body["content_raw"] for body in bodies] == ["ab", "ab", "ab"]
        assert [body["index"] for body in bodies] == [0, 1, 2]
        assert bodies[-1]["input_state"] == 10
    finally:
        if not first_update.done():
            first_update.cancel()
            await asyncio.gather(first_update, return_exceptions=True)


async def test_cancelled_flush_reschedules_concurrent_pending_update(
    monkeypatch: pytest.MonkeyPatch,
    local_task_manager: TaskManager,
) -> None:
    controller = make_controller(throttle_ms=300)
    controller._state = STATE_STREAMING
    controller._stream_msg_id = "stream"
    controller._stream_msg_seq = 1
    controller._last_full_text = "a"
    controller._last_flush_time = streaming_module.time.monotonic() - 1.0
    first_request_started = asyncio.Event()
    retry_started = asyncio.Event()
    bodies: list[dict] = []

    async def post(_url, headers, json, timeout):
        bodies.append(json.copy())
        if len(bodies) == 1:
            first_request_started.set()
            await asyncio.Event().wait()
        if len(bodies) == 2:
            retry_started.set()
        return make_response()

    controller._http_client.post = AsyncMock(side_effect=post)
    monkeypatch.setattr(streaming_module, "get_task_manager", lambda: local_task_manager)
    first_update = local_task_manager.create_task(
        controller.update("ab"), name="test_streaming_update"
    ).task
    assert first_update is not None
    try:
        await asyncio.wait_for(first_request_started.wait(), timeout=1)
        assert await controller.update("abc") is True
        first_update.cancel()

        with pytest.raises(asyncio.CancelledError):
            await first_update

        retry_info = controller._delayed_flush_task
        assert retry_info is not None and retry_info.task is not None
        await asyncio.wait_for(retry_started.wait(), timeout=1)
        await retry_info.task
        assert controller._pending_text is None
        assert controller._flush_pending is False
        assert await controller.end("abc") is True
        assert [body["content_raw"] for body in bodies] == ["ab", "abc", "abc"]
        assert [body["index"] for body in bodies] == [0, 1, 2]
        assert bodies[-1]["input_state"] == 10
    finally:
        if not first_update.done():
            first_update.cancel()
            await asyncio.gather(first_update, return_exceptions=True)


async def test_failed_immediate_flush_does_not_reschedule(
    monkeypatch: pytest.MonkeyPatch,
    fake_task_manager,
) -> None:
    controller = make_controller()
    controller._state = STATE_STREAMING
    controller._stream_msg_id = "stream"
    controller._stream_msg_seq = 1
    controller._last_full_text = "a"
    controller._last_flush_time = streaming_module.time.monotonic() - 1.0
    controller._http_client.post = AsyncMock(side_effect=httpx.ConnectError("down"))
    monkeypatch.setattr(streaming_module, "get_task_manager", lambda: fake_task_manager)

    assert await controller.update("ab") is False

    controller._http_client.post.assert_awaited_once()
    assert controller._pending_text == "ab"
    assert controller._flush_pending is False
    assert controller._delayed_flush_task is None
    assert fake_task_manager.created == []


async def test_flush_completion_reschedules_text_arriving_at_boundary(
    monkeypatch: pytest.MonkeyPatch,
    fake_task_manager,
) -> None:
    controller = make_controller(throttle_ms=300)
    controller._state = STATE_STREAMING
    controller._flush_pending = True
    controller._pending_text = "new text"
    controller._last_flush_time = streaming_module.time.monotonic()
    monkeypatch.setattr(streaming_module, "get_task_manager", lambda: fake_task_manager)

    await controller._finish_flush_cycle(True)

    assert len(fake_task_manager.created) == 1
    assert controller._flush_pending is True
    assert controller._delayed_flush_task is fake_task_manager.task_infos[0]


async def test_end_without_text_uses_pending_and_cancels_delayed_flush(
    monkeypatch: pytest.MonkeyPatch,
    local_task_manager: TaskManager,
) -> None:
    controller = make_controller(throttle_ms=300)
    controller._state = STATE_STREAMING
    controller._stream_msg_id = "stream"
    controller._stream_msg_seq = 1
    controller._last_full_text = "a"
    controller._last_flush_time = streaming_module.time.monotonic()
    controller._http_client.post = AsyncMock(return_value=make_response())
    monkeypatch.setattr(streaming_module, "get_task_manager", lambda: local_task_manager)

    assert await controller.update("ab") is True
    delayed_info = controller._delayed_flush_task
    assert delayed_info is not None and delayed_info.task is not None

    assert await controller.end() is True
    assert delayed_info.task.cancelled()
    assert controller._delayed_flush_task is None
    body = controller._http_client.post.await_args.kwargs["json"]
    assert body["input_state"] == 10
    assert body["content_raw"] == "ab"
    assert controller.state == STATE_DONE


async def test_end_does_not_reuse_index_of_in_flight_update(
    monkeypatch: pytest.MonkeyPatch,
    local_task_manager: TaskManager,
) -> None:
    """延迟 flush 已发出 update 时，end 必须使用更大的 index。

    QQ 要求 index 严格递增：若 update 请求已发出但其 index 尚未回填，
    end 复用该 index 会被服务端拒绝（请求参数index需要递增）。
    """
    controller = make_controller(throttle_ms=300)
    controller._state = STATE_STREAMING
    controller._stream_msg_id = "stream"
    controller._stream_msg_seq = 1
    controller._last_full_text = "a"
    controller._stream_index = 5
    controller._last_flush_time = streaming_module.time.monotonic()
    update_reached_server = asyncio.Event()
    finish_update = asyncio.Event()
    sent_indexes: list[int] = []

    async def post(url, headers, json, timeout):
        sent_indexes.append(json["index"])
        if json["input_state"] == 1:
            update_reached_server.set()
            await finish_update.wait()
        return make_response()

    controller._http_client.post = AsyncMock(side_effect=post)
    monkeypatch.setattr(streaming_module, "get_task_manager", lambda: local_task_manager)

    assert await controller.update("ab") is True
    await asyncio.wait_for(update_reached_server.wait(), timeout=1)

    end_task = local_task_manager.create_task(
        controller.end("ab"), name="test_streaming_end"
    ).task
    assert end_task is not None
    await asyncio.sleep(0)
    finish_update.set()
    assert await asyncio.wait_for(end_task, timeout=1) is True

    # update 与 end 的 index 必须不同，且 end 更大
    assert len(sent_indexes) == 2, sent_indexes
    assert sent_indexes[1] > sent_indexes[0], sent_indexes


async def test_end_before_start_fails_without_request() -> None:
    controller = make_controller()
    controller._http_client.post = AsyncMock()

    assert await controller.end("final") is False
    assert controller.state == STATE_NEW
    assert controller.last_error["code"] == "not_started"
    controller._http_client.post.assert_not_awaited()


async def test_done_failure_is_retryable_with_advanced_index() -> None:
    controller = make_controller()
    controller._state = STATE_STREAMING
    controller._stream_msg_id = "stream"
    controller._stream_msg_seq = 3
    controller._stream_index = 2
    controller._last_full_text = "a"
    controller._http_client.post = AsyncMock(
        side_effect=[httpx.ConnectError("down"), make_response()]
    )

    assert await controller.end("ab") is False
    assert controller.state == STATE_FINALIZING
    assert controller.is_done is False
    assert controller.last_error["operation"] == "end"
    first_body = controller._http_client.post.await_args_list[0].kwargs["json"]

    assert await controller.end("abc") is False
    assert controller.last_error["code"] == "final_content_locked"
    assert controller._http_client.post.await_count == 1

    assert await controller.end() is True
    second_body = controller._http_client.post.await_args_list[1].kwargs["json"]
    # 正文锁定不变，但 index 必须递增：失败请求可能已到达服务端
    assert second_body["content_raw"] == first_body["content_raw"]
    assert second_body["input_state"] == first_body["input_state"]
    assert second_body["index"] > first_body["index"]
    assert controller.state == STATE_DONE
    assert controller.last_error is None
    assert await controller.end() is True
    assert controller._http_client.post.await_count == 2


async def test_business_error_is_classified() -> None:
    controller = make_controller()
    controller._http_client.post = AsyncMock(
        return_value=make_response({"code": 50001, "message": "busy"})
    )

    assert await controller.start("hello") is False
    assert controller.last_error == {
        "operation": "start",
        "code": "business_error",
        "message": "QQ 流式接口返回业务错误 50001",
        "retryable": True,
        "status_code": 200,
    }


def test_sequence_provider_and_internal_wrap() -> None:
    controller = make_controller(seq_provider=lambda: 42)
    assert controller._get_next_seq() == 42
    internal = make_controller()
    internal._seq_counter = 65535
    assert internal._get_next_seq() == 0


async def test_rate_limiter_paces_shared_grants() -> None:
    now = 0.0
    delays: list[float] = []

    def clock() -> float:
        return now

    async def sleep(delay: float) -> None:
        nonlocal now
        delays.append(delay)
        now += delay

    limiter = StreamMessagesRateLimiter(max_qps=50, clock=clock, sleep=sleep)
    await limiter.acquire()
    await limiter.acquire()
    await limiter.acquire()

    assert delays == pytest.approx([0.02, 0.02])
    assert list(limiter._grants) == pytest.approx([0.0, 0.02, 0.04])


async def test_rate_limiter_wait_is_cancellable(local_task_manager: TaskManager) -> None:
    entered_sleep = asyncio.Event()

    async def sleep(_delay: float) -> None:
        entered_sleep.set()
        await asyncio.Event().wait()

    limiter = StreamMessagesRateLimiter(
        max_qps=50,
        clock=lambda: 0.0,
        sleep=sleep,
    )
    await limiter.acquire()
    task = local_task_manager.create_task(
        limiter.acquire(), name="test_rate_limiter_acquire"
    ).task
    assert task is not None
    await entered_sleep.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert len(limiter._grants) == 1
