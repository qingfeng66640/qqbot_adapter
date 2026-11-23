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
from ..src.messaging.streaming import StreamingController
from .coverage_runtime_support import RuntimeTasks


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
