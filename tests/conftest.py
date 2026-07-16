from __future__ import annotations

import asyncio
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest

PLUGIN_ROOT = Path(__file__).resolve().parents[1]
REPO_ROOT = PLUGIN_ROOT.parents[1]
for path in (REPO_ROOT, PLUGIN_ROOT.parent):
    if str(path) not in sys.path:
        sys.path.insert(0, str(path))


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


class FakeTaskManager:
    def __init__(self, *, run_tasks: bool = False) -> None:
        self.run_tasks = run_tasks
        self.created: list[tuple[Any, str]] = []
        self.task_infos: list[FakeTaskInfo] = []

    def create_task(self, coro: Any, name: str = "") -> FakeTaskInfo:
        self.created.append((coro, name))
        if self.run_tasks:
            task = asyncio.create_task(coro, name=name or None)
            info = FakeTaskInfo(task)
        else:
            coro.close()
            info = FakeTaskInfo(done=False)
        self.task_infos.append(info)
        return info

    async def close(self) -> None:
        tasks = [info.task for info in self.task_infos if info.task is not None]
        for task in tasks:
            if not task.done():
                task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)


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
def fake_task_manager() -> FakeTaskManager:
    return FakeTaskManager()


@pytest.fixture
def fake_ws() -> FakeWebSocket:
    return FakeWebSocket()
