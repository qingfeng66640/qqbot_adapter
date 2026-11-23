"""Offline regression tests for ambiguous Adapter POST outcomes."""
from __future__ import annotations

from typing import Any
from unittest.mock import AsyncMock

import httpx
import pytest

from ..src.handlers import outbound


@pytest.mark.parametrize("failure_type", [httpx.ReadTimeout, httpx.WriteError, httpx.RemoteProtocolError])
@pytest.mark.parametrize("refresh_first", [False, True])
async def test_message_post_with_unknown_outcome_is_not_replayed(
    monkeypatch: pytest.MonkeyPatch, token_provider: Any,
    failure_type: type[httpx.RequestError], refresh_first: bool,
) -> None:
    """A transport failure after possible submission cannot authorize another POST."""
    sleep = AsyncMock()
    monkeypatch.setattr(outbound.asyncio, "sleep", sleep)
    attempts: list[httpx.Request] = []
    failure = failure_type("synthetic ambiguous outcome")

    def respond(request: httpx.Request) -> httpx.Response:
        """Reject the old token if requested, then simulate lost write/response status."""
        attempts.append(request)
        if refresh_first and len(attempts) == 1:
            return httpx.Response(401)
        raise failure

    token_provider.access_token = "fresh"
    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        handler = outbound.SendHandler(token_provider, client, retry_max_attempts=2)
        headers = {"Authorization": "QQBot old"}
        with pytest.raises(failure_type) as raised:
            await handler.post_api("https://api.test/v2/users/user/messages", headers, {"msg_type": 0})
        assert raised.value is failure
    assert [r.headers["Authorization"] for r in attempts] == (
        ["QQBot old", "QQBot fresh"] if refresh_first else ["QQBot old"]
    )
    assert token_provider.fetch_token.await_count == int(refresh_first)
    assert headers == {"Authorization": "QQBot old"}
    sleep.assert_not_awaited()


async def test_failed_token_refresh_does_not_repeat_rejected_message_post(
    monkeypatch: pytest.MonkeyPatch, token_provider: Any,
) -> None:
    """The retry budget for sending may not intercept a token request failure."""
    sleep = AsyncMock()
    monkeypatch.setattr(outbound.asyncio, "sleep", sleep)
    attempts: list[httpx.Request] = []
    failure = httpx.ConnectError("synthetic token network failure")
    token_provider.fetch_token.side_effect = failure

    def reject(request: httpx.Request) -> httpx.Response:
        """Count attempts at the message endpoint and reject the obsolete token."""
        attempts.append(request)
        return httpx.Response(401)

    async with httpx.AsyncClient(transport=httpx.MockTransport(reject)) as client:
        handler = outbound.SendHandler(token_provider, client, retry_max_attempts=2)
        with pytest.raises(httpx.ConnectError) as raised:
            await handler.post_api("https://api.test/v2/groups/group/messages", {}, {"msg_type": 0})
        assert raised.value is failure
    assert len(attempts) == 1
    token_provider.fetch_token.assert_awaited_once()
    sleep.assert_not_awaited()
