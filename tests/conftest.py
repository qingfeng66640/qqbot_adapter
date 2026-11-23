"""Isolated task, token and socket fixtures for QQBot Adapter tests."""
from __future__ import annotations

import asyncio
import sys
from collections.abc import AsyncIterator
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock

import pytest

if TYPE_CHECKING:
    from src.kernel.concurrency import TaskManager

PLUGIN_ROOT = Path(__file__).resolve().parents[1]
REPO_ROOT = PLUGIN_ROOT.parents[1]
for path in (REPO_ROOT, PLUGIN_ROOT.parent):
    if str(path) not in sys.path:
        sys.path.insert(0, str(path))

# Load the framework namespace before appending the plugin's own src tree.
import src as _framework_src  # noqa: E402,F401

if str(PLUGIN_ROOT) not in sys.path:
    sys.path.append(str(PLUGIN_ROOT))


class FakeTaskInfo:
    def __init__(self, task: asyncio.Task[Any] | None = None, *, done: bool = False) -> None:
        self.task = task
        self._done = done
        self.cancelled = False

    def is_done(self) -> bool:
        return self._done or (self.task is not None and self.task.done())

    def cancel(self) -> None:
        self.cancelled = True
        if self.task is not None:
            self.task.cancel()


async def close_task_manager(manager: TaskManager) -> None:
    """Drain only this manager, including tasks scheduled during cancellation."""
    drained: set[asyncio.Task[Any]] = set()
    try:
        while tasks := [
            info.task for info in manager.get_all_tasks()
            if info.task is not None and info.task not in drained
        ]:
            for task in tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            drained.update(tasks)
    finally:
        manager.shutdown_process_pool(wait=True, cancel_futures=True)


class FakeTaskManager:
    """Record inert tasks by default; optionally run them in an isolated manager."""

    def __init__(self, *, run_tasks: bool = False) -> None:
        """Avoid creating a task manager or process pool for inert fake tasks."""
        self.run_tasks = run_tasks
        self.created: list[tuple[Any, str]] = []
        self.task_infos: list[FakeTaskInfo] = []
        self._manager: TaskManager | None = None

    def create_task(self, coro: Any, name: str = "") -> FakeTaskInfo:
        """Record the coroutine without starting it unless explicitly requested."""
        self.created.append((coro, name))
        if self.run_tasks:
            if self._manager is None:
                from src.kernel.concurrency import TaskManager

                self._manager = TaskManager(process_workers=1)
            task = self._manager.create_task(coro, name=name or None).task
            assert task is not None
            info = FakeTaskInfo(task)
        else:
            coro.close()
            info = FakeTaskInfo(done=False)
        self.task_infos.append(info)
        return info

    async def close(self) -> None:
        """Cancel owned running tasks and always shut down their process pool."""
        if self._manager is not None:
            await close_task_manager(self._manager)


class FakeWebSocket:
    def __init__(self) -> None:
        self.sent: list[str] = []
        self.closed = False

    async def send(self, data: str) -> None:
        self.sent.append(data)

    async def close(self) -> None:
        self.closed = True


class FakeTokenProvider:
    def __init__(self, token: str = "token-1") -> None:
        self.access_token = token
        self.ensure_token = AsyncMock(return_value=token)
        self.fetch_token = AsyncMock(return_value=token)


@pytest.fixture
def features() -> SimpleNamespace:
    return SimpleNamespace(
        enable_group_message=True,
        enable_c2c_message=True,
        debug_log_raw_payload=False,
        group_list_type="blacklist",
        group_list=[],
        private_list_type="blacklist",
        private_list=[],
        ban_user_id=[],
        require_mention=True,
        ignore_other_mentions=False,
        user_alias_map=[],
        streaming=False,
        markdown_support=False,
    )


@pytest.fixture
def token_provider() -> FakeTokenProvider:
    return FakeTokenProvider()


@pytest.fixture
async def fake_task_manager() -> AsyncIterator[FakeTaskManager]:
    """Keep fake tasks inert and clean up any explicitly enabled running tasks."""
    manager = FakeTaskManager()
    try:
        yield manager
    finally:
        await manager.close()


@pytest.fixture
async def local_task_manager() -> AsyncIterator[TaskManager]:
    """Provide a per-test real manager without accessing the global singleton."""
    from src.kernel.concurrency import TaskManager

    manager = TaskManager(process_workers=1)
    try:
        yield manager
    finally:
        await close_task_manager(manager)


@pytest.fixture
def fake_ws() -> FakeWebSocket:
    return FakeWebSocket()
