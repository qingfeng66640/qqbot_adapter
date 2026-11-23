"""Offline private media diagnostics regression tests."""
from __future__ import annotations

import asyncio
import importlib
import logging
from collections.abc import AsyncIterator
from unittest.mock import AsyncMock

import httpx
import pytest
from hpack import Encoder

from src.kernel.concurrency import TaskManager

from ..src.handlers import inbound

chunked = importlib.import_module("..src.messaging.chunked_upload", __package__)


@pytest.fixture
async def owned_tasks(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[TaskManager]:
    """只管理当前测试任务，退出后不影响全局 TaskManager。"""
    manager = TaskManager(process_workers=1)
    monkeypatch.setattr(chunked, "get_task_manager", lambda: manager)
    try:
        yield manager
    finally:
        tasks = [info.task for info in manager.get_all_tasks() if info.task is not None]
        for task in tasks:
            if not task.done() and not task.cancelling():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        manager.cleanup_tasks()
        manager.shutdown_process_pool(wait=True, cancel_futures=True)


@pytest.mark.parametrize("operation", ["download", "blocked", "unknown", "cos_put"])
async def test_private_media_urls_never_reach_adapter_or_http_logs(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, owned_tasks: TaskManager,
    operation: str,
) -> None:
    """Keep useful diagnostics without leaking media URLs or silencing unrelated calls."""
    media_url = "https://media.test/a?sign=SYNTHETIC-SIGNATURE"
    requests: list[tuple[str, str]] = []
    started = asyncio.Event()
    release = asyncio.Event()
    media_operations = {"download": "GET", "cos_put": "PUT"}
    monkeypatch.setattr(inbound, "logger", logging.getLogger("qqbot_safe_inbound"))
    monkeypatch.setattr(chunked, "logger", logging.getLogger("qqbot_safe_upload"))
    monkeypatch.setattr(inbound, "is_private_url", AsyncMock(return_value=operation == "blocked"))

    async def respond(request: httpx.Request) -> httpx.Response:
        """Emit a synthetic HTTP core trace and pause the media request for a concurrent GET."""
        requests.append((request.method, str(request.url)))
        if request.url.host == "media.test":
            logging.getLogger("httpcore.http11").debug("upstream location %s", request.url)
            encoder = Encoder()
            encoder.encode([(b":path", request.url.raw_path)])
            encoder.header_table_size = 0
            started.set()
            await release.wait()
            return httpx.Response(503 if operation == "download" else 200)
        return httpx.Response(200)

    async def handle(client: httpx.AsyncClient) -> None:
        """Use the actual downloader or signed PUT, or convert an unknown attachment."""
        handler = inbound.MessageHandler(client)
        if operation == "cos_put":
            await chunked._put_to_presigned_url(media_url, b"data", 0, 1, client)
        elif operation == "unknown":
            segments = await handler._build_segments("body", [{
                "content_type": "custom/x", "url": media_url, "filename": "SYNTHETIC-FILENAME",
            }])
            assert segments[-1]["data"]["url"] == media_url
        else:
            assert await handler._download_as_base64(media_url) is None

    with caplog.at_level(logging.DEBUG):
        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
            if operation in media_operations:
                task = owned_tasks.create_task(handle(client)).task
                assert task is not None
                await asyncio.wait_for(started.wait(), timeout=1)
            await client.get("https://api.test/ordinary")
            if operation in media_operations:
                release.set()
                await asyncio.wait_for(task, timeout=1)
            else:
                await handle(client)
            await client.get("https://api.test/after")
    assert requests == (
        [(media_operations[operation], media_url)] if operation in media_operations else []
    ) + [("GET", "https://api.test/ordinary"), ("GET", "https://api.test/after")]
    assert "https://api.test/ordinary" in caplog.text and "https://api.test/after" in caplog.text
    assert "SYNTHETIC-SIGNATURE" not in caplog.text and "SYNTHETIC-FILENAME" not in caplog.text
