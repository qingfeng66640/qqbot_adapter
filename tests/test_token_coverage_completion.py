"""Token clock corruption and scheduler rejection retain safe lifecycle state."""
from __future__ import annotations

import asyncio
import inspect
import logging
from collections.abc import AsyncIterator, Coroutine
from types import SimpleNamespace
from typing import Any

import httpx
import pytest

from src.kernel.concurrency import TaskInfo

from ..src import token_manager as token_module
from ..src.token_manager import TokenManager
from .coverage_runtime_support import RuntimeTasks


@pytest.fixture
async def token_tasks(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[RuntimeTasks]:
    """Own every background task without using the application's singleton."""
    tasks = RuntimeTasks()
    monkeypatch.setattr(token_module, "get_task_manager", lambda: tasks)
    monkeypatch.setattr(token_module, "logger", logging.getLogger(__name__))
    try:
        yield tasks
    finally:
        await tasks.close()


@pytest.mark.parametrize("invalid_now", [float("inf"), float("-inf"), float("nan")])
async def test_nonfinite_clock_rejects_expiry_without_overwriting_cached_token(
    monkeypatch: pytest.MonkeyPatch, token_tasks: RuntimeTasks, invalid_now: float,
) -> None:
    """A broken clock is an untrusted dependency, not a valid cached expiry."""
    requests: list[httpx.Request] = []

    def respond(request: httpx.Request) -> httpx.Response:
        """Return a valid response so only expiry calculation rejects the refresh."""
        requests.append(request)
        return httpx.Response(200, json={
            "access_token": f"offline-token-{len(requests)}", "expires_in": 120,
        })

    monkeypatch.setattr(token_module, "time", SimpleNamespace(time=lambda: 1000.0))
    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        manager = TokenManager("offline-app", "offline-secret", client)
        assert await manager.fetch_token() == "offline-token-1"
        monkeypatch.setattr(token_module, "time", SimpleNamespace(time=lambda: invalid_now))
        with pytest.raises(RuntimeError, match="请求或响应无效") as failure:
            await manager.fetch_token()
        assert failure.value.__cause__ is None
        assert manager.access_token == "offline-token-1"
        assert manager._expires_at == 1120.0
        assert len(requests) == 2
        assert token_tasks.infos == []
        await manager.stop()
        assert not manager._lifecycle_lock.locked()
        assert not client.is_closed
    assert client.is_closed


@pytest.mark.parametrize("failure_type", [RuntimeError, asyncio.CancelledError])
async def test_start_scheduler_rejection_closes_coroutine_and_allows_restart(
    monkeypatch: pytest.MonkeyPatch, token_tasks: RuntimeTasks,
    failure_type: type[BaseException],
) -> None:
    """Failure before task ownership transfers must roll back and close the coroutine."""
    rejected: list[Coroutine[Any, Any, Any]] = []
    failure = failure_type("scheduler rejected refresh")

    def reject(coro: Coroutine[Any, Any, Any], name: str = "") -> TaskInfo:
        """Reject at the scheduler API without consuming or closing caller resources."""
        assert name == "qqbot_token_refresh"
        rejected.append(coro)
        raise failure

    async with httpx.AsyncClient(transport=httpx.MockTransport(
        lambda request: httpx.Response(200, json={
            "access_token": "offline-token", "expires_in": 7200,
        }),
    )) as client:
        manager = TokenManager("offline-app", "offline-secret", client)
        with monkeypatch.context() as rejection:
            rejection.setattr(token_tasks, "create_task", reject)
            with pytest.raises(failure_type) as observed:
                await manager.start()
        assert observed.value is failure
        assert len(rejected) == 1
        assert inspect.getcoroutinestate(rejected[0]) == inspect.CORO_CLOSED
        assert not manager._running
        assert manager._refresh_task is None
        assert not manager._refresh_lock.locked()
        assert not manager._lifecycle_lock.locked()
        assert manager.access_token == "offline-token"
        assert token_tasks.infos == []

        await manager.start()
        refresh = manager._refresh_task
        assert refresh is not None and refresh.task is not None
        await asyncio.sleep(0)  # Let the real refresh loop enter its sleep before stop.
        await manager.stop()
        assert refresh.is_done()
        assert not refresh.task.cancelled()
        assert refresh.task.result() is None
        assert not manager._running
        assert manager._refresh_task is None
        assert not manager._refresh_lock.locked()
        assert not manager._lifecycle_lock.locked()
        assert not client.is_closed
    assert client.is_closed
