"""覆盖测试使用的独立真实 TaskManager 生命周期边界。"""
from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from types import ModuleType

import pytest

from src.kernel.concurrency import TaskManager


@asynccontextmanager
async def task_manager_scope(
    monkeypatch: pytest.MonkeyPatch, *modules: ModuleType,
) -> AsyncIterator[TaskManager]:
    """替换指定模块的单例入口，只回收本作用域创建的任务和进程池。"""
    manager = TaskManager(process_workers=1)
    with monkeypatch.context() as patch:
        try:
            for module in modules:
                patch.setattr(module, "get_task_manager", lambda: manager)
            yield manager
        finally:
            tasks = [info.task for info in manager.get_all_tasks() if info.task is not None]
            for task in tasks:
                if not task.done():
                    task.cancel()
            try:
                if tasks:
                    # 所有输入均为真实 TaskManager 已创建的 Task，不在此另建任务。
                    await asyncio.gather(*tasks, return_exceptions=True)
            finally:
                manager.cleanup_tasks()
                manager.shutdown_process_pool(wait=True, cancel_futures=True)
            assert manager.get_all_tasks() == []
            assert manager.get_stats()["process_pool_running"] is False
