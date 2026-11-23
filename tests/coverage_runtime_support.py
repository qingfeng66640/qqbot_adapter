"""Isolated storage, task and socket boundaries for Adapter runtime tests."""
from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Coroutine
from copy import deepcopy
from types import ModuleType, SimpleNamespace
from typing import Any

import pytest

from src.kernel.concurrency import TaskInfo, TaskManager

from ..src import known_users


class MemoryStore:
    """Model JSON persistence without reading or writing the user's data."""

    def __init__(self, data: Any = None) -> None:
        """Keep independent snapshots, matching JSON load/save semantics."""
        self.data = {} if data is None else deepcopy(data)
        self.loads = 0
        self.saves: list[Any] = []
        self.load_error: Exception | None = None
        self.save_error: Exception | None = None

    async def load_json(self, store: str, key: str) -> Any:
        """Read a copy and optionally simulate a storage read failure."""
        assert (store, key) == ("qqbot_adapter", "known_users")
        self.loads += 1
        if self.load_error is not None:
            raise self.load_error
        return deepcopy(self.data)

    async def save_json(self, store: str, key: str, data: Any) -> None:
        """Persist a copy and optionally simulate a storage write failure."""
        assert (store, key) == ("qqbot_adapter", "known_users")
        if self.save_error is not None:
            raise self.save_error
        self.data = deepcopy(data)
        self.saves.append(deepcopy(data))

    def install(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Replace only the framework's persistence boundary."""
        monkeypatch.setattr(known_users.storage_api, "load_json", self.load_json)
        monkeypatch.setattr(known_users.storage_api, "save_json", self.save_json)


class RuntimeTasks:
    """Use an isolated real TaskManager and drain every task after each test."""

    def __init__(self) -> None:
        """Create a manager independent of the application's singleton."""
        self.manager = TaskManager(process_workers=1)
        self.infos: list[TaskInfo] = []

    def create_task(
        self, coro: Coroutine[Any, Any, Any], name: str = ""
    ) -> TaskInfo:
        """Record and schedule a task through the framework API."""
        info = self.manager.create_task(coro, name=name)
        self.infos.append(info)
        return info

    async def close(self) -> None:
        """Cancel and await all owned tasks, then dispose of the idle pool."""
        tasks = [info.task for info in self.infos if info.task is not None]
        for task in tasks:
            if not task.done():
                task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self.manager.shutdown_process_pool(wait=True, cancel_futures=True)


class SocketBoundary:
    """In-memory WebSocket supporting queued messages, errors and close."""

    def __init__(self, messages: list[str | BaseException] | None = None) -> None:
        """Queue a finite script while leaving the connection open afterward."""
        self.messages: asyncio.Queue[str | BaseException | None] = asyncio.Queue()
        for message in messages or []:
            self.messages.put_nowait(message)
        self.sent: list[str] = []
        self.closed = False
        self.send_error: BaseException | None = None
        self.close_error: Exception | None = None

    async def send(self, data: str) -> None:
        """Capture serialized frames or simulate a failed write."""
        if self.send_error is not None:
            raise self.send_error
        self.sent.append(data)

    async def close(self) -> None:
        """End iteration, including when the transport reports close failure."""
        self.closed = True
        self.messages.put_nowait(None)
        if self.close_error is not None:
            raise self.close_error

    async def __aiter__(self) -> AsyncIterator[str]:
        """Yield wire messages and propagate scripted transport failures."""
        while True:
            message = await self.messages.get()
            if message is None:
                return
            if isinstance(message, BaseException):
                raise message
            yield message


def patch_asyncio(
    monkeypatch: pytest.MonkeyPatch, module: ModuleType, **overrides: Any
) -> None:
    """Change a module's timing boundary without mutating global asyncio."""
    namespace = dict(vars(asyncio))
    namespace.update(overrides)
    monkeypatch.setattr(module, "asyncio", SimpleNamespace(**namespace))


async def wait_until_cancelled(
    started: asyncio.Event, *, fail_on_cancel: bool = False
) -> None:
    """Represent an external task with normal or failing cancellation cleanup."""
    started.set()
    try:
        await asyncio.Event().wait()
    except asyncio.CancelledError:
        if fail_on_cancel:
            raise RuntimeError("task cleanup failed") from None
        raise
