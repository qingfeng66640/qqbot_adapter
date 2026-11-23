from __future__ import annotations

import asyncio
import time
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest

from src.kernel.concurrency import TaskManager

from ..src import token_manager as token_module
from ..src.token_manager import TokenManager


class ResponseStub:
    def __init__(self, data: dict, status_code: int = 200) -> None:
        self._data = data
        self.status_code = status_code
        self.request = httpx.Request("POST", token_module.TOKEN_URL)

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            response = httpx.Response(self.status_code, request=self.request)
            raise httpx.HTTPStatusError("failed", request=self.request, response=response)

    def json(self) -> dict:
        return self._data


def test_token_endpoint_uses_unified_api_domain() -> None:
    assert token_module.TOKEN_URL == "https://api.bot.qq.com/app/getAppAccessToken"


async def test_fetch_token_posts_credentials_and_sets_expiry(monkeypatch: pytest.MonkeyPatch) -> None:
    client = MagicMock()
    client.post = AsyncMock(return_value=ResponseStub({"access_token": "new", "expires_in": "120"}))
    manager = TokenManager("app", "secret", client)
    monkeypatch.setattr(token_module.time, "time", lambda: 1000.0)

    assert await manager.fetch_token() == "new"
    client.post.assert_awaited_once_with(
        token_module.TOKEN_URL,
        json={"appId": "app", "clientSecret": "secret"},
    )
    assert manager.access_token == "new"
    assert manager._expires_at == 1120.0


@pytest.mark.parametrize("expires_in", [None, "bad"])
async def test_fetch_token_rejects_invalid_expiry(expires_in: object, monkeypatch: pytest.MonkeyPatch) -> None:
    """An invalid expiry must not manufacture a two-hour token lifetime."""
    client = MagicMock()
    client.post = AsyncMock(return_value=ResponseStub({"access_token": "new", "expires_in": expires_in}))
    manager = TokenManager("app", "secret", client)
    monkeypatch.setattr(token_module.time, "time", lambda: 1000.0)

    with pytest.raises(RuntimeError):
        await manager.fetch_token()
    assert manager.access_token == ""
    assert manager._expires_at == 0


async def test_fetch_token_missing_token_raises_without_secret() -> None:
    client = MagicMock()
    client.post = AsyncMock(return_value=ResponseStub({"expires_in": 1}))
    manager = TokenManager("app", "super-secret", client)

    with pytest.raises(RuntimeError) as exc_info:
        await manager.fetch_token()
    assert "access_token" in str(exc_info.value)
    assert "super-secret" not in str(exc_info.value)


async def test_fetch_token_http_error_is_sanitized() -> None:
    client = MagicMock()
    client.post = AsyncMock(return_value=ResponseStub({}, status_code=401))
    manager = TokenManager("app", "secret", client)

    with pytest.raises(RuntimeError, match="status=401"):
        await manager.fetch_token()


async def test_ensure_token_reuses_valid_cache() -> None:
    manager = TokenManager("app", "secret", MagicMock())
    manager._access_token = "cached"
    manager._expires_at = time.time() + 60
    manager.fetch_token = AsyncMock(return_value="new")

    assert await manager.ensure_token() == "cached"
    manager.fetch_token.assert_not_awaited()


async def test_concurrent_ensure_token_refreshes_once() -> None:
    manager = TokenManager("app", "secret", MagicMock())
    calls = 0

    async def fetch() -> str:
        nonlocal calls
        calls += 1
        await asyncio.sleep(0)
        manager._access_token = "new"
        manager._expires_at = time.time() + 60
        return "new"

    manager.fetch_token = fetch  # type: ignore[method-assign]
    assert await asyncio.gather(*(manager.ensure_token() for _ in range(5))) == ["new"] * 5
    assert calls == 1


async def test_start_creates_refresh_task(monkeypatch: pytest.MonkeyPatch, fake_task_manager) -> None:
    manager = TokenManager("app", "secret", MagicMock())
    manager.fetch_token = AsyncMock(return_value="new")
    monkeypatch.setattr(token_module, "get_task_manager", lambda: fake_task_manager)

    await manager.start()
    manager.fetch_token.assert_awaited_once()
    assert manager._running is True
    assert fake_task_manager.created[0][1] == "qqbot_token_refresh"


async def test_stop_cancels_and_waits_refresh_task() -> None:
    """Stop owns task cancellation, not the shared TaskManager or HTTP client."""
    manager = TokenManager("app", "secret", MagicMock())
    tasks = TaskManager(process_workers=1)

    async def forever() -> None:
        """Keep a real managed task pending until stop cancels it."""
        await asyncio.Event().wait()

    info = tasks.create_task(forever(), name="token-stop-test")
    task = info.task
    assert task is not None
    manager._refresh_task = info
    manager._running = True

    try:
        await manager.stop()
        assert info.is_cancelled()
        assert task.cancelled()
        assert manager._refresh_task is None
        assert manager._running is False
    finally:
        if not task.done():
            info.cancel()
        await asyncio.gather(task, return_exceptions=True)
        tasks.shutdown_process_pool(wait=True, cancel_futures=True)
