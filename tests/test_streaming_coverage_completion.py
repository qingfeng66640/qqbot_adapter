"""Streaming flush ownership and scheduler-failure boundary completion tests."""
from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import AsyncIterator
from typing import Any
from unittest.mock import AsyncMock

import httpx
import pytest

from src.kernel.concurrency import TaskInfo

from ..src.messaging import streaming
from ..src.messaging.streaming import STATE_DONE, STATE_STREAMING, StreamingController
from .coverage_runtime_support import RuntimeTasks, wait_until_cancelled


@pytest.fixture
async def stream_tasks(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[RuntimeTasks]:
    """Use a real local TaskManager and suppress unrelated framework log tasks."""
    tasks = RuntimeTasks()
    monkeypatch.setattr(streaming, "get_task_manager", lambda: tasks)
    monkeypatch.setattr(streaming, "logger", logging.getLogger(__name__))
    try:
        yield tasks
    finally:
        await tasks.close()


def make_controller(client: httpx.AsyncClient) -> StreamingController:
    """Construct the real controller, including its real per-session rate limiter."""
    return StreamingController(
        AsyncMock(return_value="offline-token"), "https://api.test", "user",
        "event", "", client, throttle_ms=300,
    )


@pytest.mark.parametrize("failure_type", [RuntimeError, asyncio.CancelledError])
async def test_update_finalizer_observes_scheduler_lookup_failure(
    monkeypatch: pytest.MonkeyPatch, stream_tasks: RuntimeTasks,
    caplog: pytest.LogCaptureFixture, failure_type: type[BaseException],
) -> None:
    """A failing dependency lookup must preserve an accepted chunk and unsent text.

    The ordinary failure/cancellation is injected at the framework boundary, not
    by making a plugin method fail or by inventing a lock-acquisition interleaving.
    """
    entered = asyncio.Event()
    release = asyncio.Event()
    bodies: list[dict[str, Any]] = []
    failure = failure_type("scheduler lookup failed")

    async def respond(request: httpx.Request) -> httpx.Response:
        """Pause an actual HTTP update so a later accepted body can be queued."""
        bodies.append(json.loads(request.content))
        if len(bodies) == 2:
            entered.set()
            await release.wait()
        return httpx.Response(200, json={"id": "offline-stream"})

    def unavailable_manager() -> RuntimeTasks:
        """Fail before a delayed coroutine is allocated or transferred."""
        raise failure

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        controller = make_controller(client)
        assert await controller.start("a")
        controller._last_flush_time -= 1.0
        updating = stream_tasks.create_task(controller.update("ab"), "inflight-update")
        assert updating.task is not None
        try:
            async with asyncio.timeout(2):
                await entered.wait()
            assert await controller.update("abc")
            with monkeypatch.context() as boundary:
                boundary.setattr(streaming, "get_task_manager", unavailable_manager)
                release.set()
                async with asyncio.timeout(2):
                    if failure_type is asyncio.CancelledError:
                        with pytest.raises(asyncio.CancelledError):
                            await updating.task
                    else:
                        assert await updating.task
            assert updating.is_done()
            if failure_type is asyncio.CancelledError:
                assert updating.task.cancelled()
            else:
                assert updating.task.exception() is None
                assert "流式 flush 清理失败" in caplog.text
            assert controller.state == STATE_STREAMING
            assert controller.sent_chunks == 2
            assert controller._last_full_text == "ab"
            assert controller._pending_text == "abc"
            assert controller._delayed_flush_task is None
            assert controller.last_error is None
            assert not controller._send_lock.locked()
            assert not controller._state_lock.locked()
            assert await controller.end()
            assert controller.state == STATE_DONE
            assert controller._pending_text is None
            assert not controller._flush_pending
            assert [body["content_raw"] for body in bodies] == ["a", "ab", "abc"]
            assert [body["index"] for body in bodies] == [0, 1, 2]
            assert bodies[-1]["input_state"] == 10
        finally:
            release.set()
    assert client.is_closed
    assert all(info.is_done() for info in stream_tasks.infos)


async def test_end_detaches_scheduler_handle_without_attached_task(
    stream_tasks: RuntimeTasks,
) -> None:
    """Malformed scheduler metadata must not make DONE hang or retain flush ownership."""
    bodies: list[dict[str, Any]] = []

    def respond(request: httpx.Request) -> httpx.Response:
        """Capture the real final message request."""
        bodies.append(json.loads(request.content))
        return httpx.Response(200, json={"id": "offline-stream"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        controller = make_controller(client)
        assert await controller.start("a")
        controller._delayed_flush_task = TaskInfo(name="detached-flush")
        controller._flush_pending = True
        assert await controller.end("ab")
        assert controller.is_done
        assert controller.sent_chunks == 2
        assert controller._delayed_flush_task is None
        assert not controller._flush_pending
        assert bodies[-1]["content_raw"] == "ab"
        assert bodies[-1]["input_state"] == 10
        assert bodies[-1]["index"] == 1
        assert stream_tasks.infos == []
    assert client.is_closed


async def test_end_observes_pending_child_cleanup_failure_before_done(
    stream_tasks: RuntimeTasks, caplog: pytest.LogCaptureFixture,
) -> None:
    """A running task that fails while cancelled is joined, logged, and observed."""
    async with httpx.AsyncClient(transport=httpx.MockTransport(
        lambda request: httpx.Response(200, json={"id": "offline-stream"}),
    )) as client:
        controller = make_controller(client)
        assert await controller.start("a")
        started = asyncio.Event()
        delayed = stream_tasks.create_task(
            wait_until_cancelled(started, fail_on_cancel=True), "failing-delayed-cleanup",
        )
        assert delayed.task is not None
        await started.wait()
        controller._delayed_flush_task = delayed
        controller._flush_pending = True
        async with asyncio.timeout(2):
            assert await controller.end("ab")
        assert delayed.is_done()
        assert not delayed.task.cancelled()
        with pytest.raises(RuntimeError, match="task cleanup failed"):
            delayed.task.result()
        assert "流式 delayed flush 退出异常" in caplog.text
        assert "流式 delayed flush 任务失败" in caplog.text
        assert controller.is_done
        assert controller.sent_chunks == 2
        assert controller._delayed_flush_task is None
        assert not controller._flush_pending
        assert not controller._state_lock.locked()
        assert not controller._send_lock.locked()
    assert client.is_closed


async def test_locked_flush_release_preserves_replacement_owner(
    stream_tasks: RuntimeTasks,
) -> None:
    """Only the matching scheduler handle may release pending flush ownership."""
    async with httpx.AsyncClient(transport=httpx.MockTransport(
        lambda request: httpx.Response(200, json={"id": "offline-stream"}),
    )) as client:
        controller = make_controller(client)
        stale = TaskInfo(name="previous-flush")
        replacement = TaskInfo(name="replacement-flush")
        async with controller._state_lock:
            controller._delayed_flush_task = replacement
            controller._flush_pending = True
            controller._release_delayed_flush_locked(stale)
            assert controller._delayed_flush_task is replacement
            assert controller._flush_pending
            controller._release_delayed_flush_locked(replacement)
            assert controller._delayed_flush_task is None
            assert not controller._flush_pending
        assert not controller._state_lock.locked()
        assert stream_tasks.infos == []
    assert client.is_closed


async def test_end_accepts_flush_finalizer_releasing_its_handle_while_joined(
    stream_tasks: RuntimeTasks,
) -> None:
    """The real delayed-flush finalizer may clear ownership before end resumes."""
    bodies: list[dict[str, Any]] = []

    def respond(request: httpx.Request) -> httpx.Response:
        """Capture requests and leave all scheduling to the real controller."""
        bodies.append(json.loads(request.content))
        return httpx.Response(200, json={"id": "offline-stream"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        controller = make_controller(client)
        assert await controller.start("a")
        assert await controller.update("ab")
        delayed = controller._delayed_flush_task
        assert delayed is not None and delayed.task is not None
        await asyncio.sleep(0)  # The child must enter its try/finally before cancellation.
        assert await controller.end()
        assert delayed.task.cancelled()
        assert controller.is_done
        assert controller._delayed_flush_task is None
        assert not controller._flush_pending
        assert controller._pending_text is None
        assert [body["input_state"] for body in bodies] == [1, 10]
        assert bodies[-1]["content_raw"] == "ab"
        assert all(info.is_done() for info in stream_tasks.infos)
    assert client.is_closed
