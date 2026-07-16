from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest

from ..src.messaging import streaming as streaming_module
from ..src.messaging.streaming import StreamingController


def make_controller(*, seq_provider=None, throttle_ms: int = 500) -> StreamingController:
    return StreamingController(
        token_provider=AsyncMock(return_value="token"),
        base_url="https://api.test",
        user_openid="user",
        event_id="event",
        msg_id="msg",
        http_client=MagicMock(),
        seq_provider=seq_provider,
        throttle_ms=throttle_ms,
    )


async def test_input_notify_returns_ref_idx() -> None:
    controller = make_controller()
    response = MagicMock(content=b"{}")
    response.raise_for_status.return_value = None
    response.json.return_value = {"ext_info": {"ref_idx": "ref"}}
    controller._http_client.post = AsyncMock(return_value=response)

    assert await controller.send_input_notify() == "ref"
    body = controller._http_client.post.await_args.kwargs["json"]
    assert body["msg_type"] == 6
    assert body["msg_id"] == "msg"


async def test_start_rejects_blank_and_initializes_state(monkeypatch: pytest.MonkeyPatch) -> None:
    controller = make_controller(seq_provider=lambda: 7)
    controller._http_client.post = AsyncMock()
    assert await controller.start("   ") is False
    controller._http_client.post.assert_not_awaited()

    response = MagicMock(content=b"{}")
    response.raise_for_status.return_value = None
    response.json.return_value = {"id": "stream-id"}
    controller._http_client.post = AsyncMock(return_value=response)
    monkeypatch.setattr(streaming_module.time, "time", lambda: 100.0)

    assert await controller.start("hello") is True
    body = controller._http_client.post.await_args.kwargs["json"]
    assert body == {
        "input_mode": "replace",
        "input_state": 1,
        "content_type": "markdown",
        "content_raw": "hello",
        "event_id": "event",
        "msg_id": "msg",
        "msg_seq": 7,
        "index": 0,
    }
    assert controller._stream_msg_id == "stream-id"
    assert controller.sent_chunks == 1
    assert controller._stream_index == 1


async def test_update_and_end_reuse_sequence(monkeypatch: pytest.MonkeyPatch) -> None:
    controller = make_controller(seq_provider=lambda: 9)
    responses = []

    def response() -> MagicMock:
        result = MagicMock(content=b"{}")
        result.raise_for_status.return_value = None
        result.json.return_value = {"id": "stream-id"}
        responses.append(result)
        return result

    controller._http_client.post = AsyncMock(side_effect=[response(), response(), response()])
    times = iter([100.0, 101.0, 102.0])
    monkeypatch.setattr(streaming_module.time, "time", lambda: next(times))

    assert await controller.start("a") is True
    await controller.update("ab")
    await controller.end("abc")

    bodies = [call.kwargs["json"] for call in controller._http_client.post.await_args_list]
    assert [body["msg_seq"] for body in bodies] == [9, 9, 9]
    assert bodies[1]["content_raw"] == "ab"
    assert bodies[1]["index"] == 1
    assert bodies[2]["content_raw"] == "abc"
    assert bodies[2]["input_state"] == 10
    assert controller.is_done is True
    assert controller.sent_chunks == 3


async def test_throttled_updates_schedule_once(monkeypatch: pytest.MonkeyPatch, fake_task_manager) -> None:
    controller = make_controller(throttle_ms=500)
    controller._stream_msg_id = "stream"
    controller._last_flush_time = 100.0
    monkeypatch.setattr(streaming_module.time, "time", lambda: 100.1)
    monkeypatch.setattr(streaming_module, "get_task_manager", lambda: fake_task_manager)

    await controller.update("a")
    await controller.update("ab")
    assert len(fake_task_manager.created) == 1
    assert controller._pending_text == "ab"


async def test_end_without_started_stream_marks_done() -> None:
    controller = make_controller()
    await controller.end("final")
    assert controller.is_done is True
    controller._http_client.post.assert_not_called()


async def test_end_cancels_pending_delayed_flush(monkeypatch: pytest.MonkeyPatch) -> None:
    from .conftest import FakeTaskManager

    task_manager = FakeTaskManager(run_tasks=True)
    controller = make_controller(throttle_ms=300)
    controller._stream_msg_id = "stream"
    controller._stream_msg_seq = 1
    controller._last_flush_time = streaming_module.time.time()
    response = MagicMock(content=b"{}")
    response.raise_for_status.return_value = None
    controller._http_client.post = AsyncMock(return_value=response)
    monkeypatch.setattr(streaming_module, "get_task_manager", lambda: task_manager)

    await controller.update("pending")
    delayed_task = controller._delayed_flush_task.task
    assert delayed_task is not None and not delayed_task.done()

    await controller.end("final")
    assert delayed_task.cancelled()
    assert controller._delayed_flush_task is None
    assert controller.is_done is True
    assert controller._http_client.post.await_count == 1


async def test_final_failure_still_marks_done() -> None:
    controller = make_controller()
    controller._stream_msg_id = "stream"
    controller._stream_msg_seq = 1
    controller._pending_text = "final"
    controller._http_client.post = AsyncMock(side_effect=httpx.ConnectError("down"))

    await controller._flush(final=True)
    assert controller.is_done is True


def test_sequence_provider_and_internal_wrap() -> None:
    controller = make_controller(seq_provider=lambda: 42)
    assert controller._get_next_seq() == 42
    internal = make_controller()
    internal._seq_counter = 65535
    assert internal._get_next_seq() == 0
