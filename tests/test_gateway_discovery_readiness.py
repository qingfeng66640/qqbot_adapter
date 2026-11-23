"""Offline gateway discovery regressions for error handling and safe diagnostics."""
from __future__ import annotations

import asyncio
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest

from ..src import gateway as gateway_module
from ..src.gateway import GatewayConnection


TOKEN_CANARY = "offline-discovery-token-canary"
BODY_CANARY = "offline-discovery-body-canary"
HEADER_CANARY = "offline-discovery-header-canary"
URL_CANARY = "offline-discovery-url-canary"
DISCOVERED_URL = (
    f"wss://gateway.invalid/ws?ticket={URL_CANARY}"
    "&path=%2Fws%2F&part=1&part=2"
)


@pytest.fixture
def discovery_log(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    """Capture every logger argument without writing synthetic secrets to logs."""
    log = MagicMock()
    monkeypatch.setattr(gateway_module, "logger", log)
    return log


def assert_safe_log(log: MagicMock) -> None:
    """Reject raw URLs, credentials, response content, and attached exceptions."""
    rendered = repr(log.mock_calls)
    for marker in (
        TOKEN_CANARY, BODY_CANARY, HEADER_CANARY, URL_CANARY,
        "wss://", "https://", "Authorization",
    ):
        if marker in rendered:
            pytest.fail("discovery diagnostics exposed a sensitive marker or raw URL")
    for call in log.mock_calls:
        assert not call.kwargs.get("exc_info")
        assert not call.kwargs.get("stack_info")


async def discover_response(response: httpx.Response, *, env: str = "sandbox") -> str:
    """Exercise the real HTTPX response path with one in-process request only."""
    requests: list[httpx.Request] = []
    token_provider = AsyncMock(return_value=TOKEN_CANARY)

    def respond(request: httpx.Request) -> httpx.Response:
        """Record the existing discovery request without opening a socket."""
        requests.append(request)
        return response

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        gateway = GatewayConnection("app", token_provider, 1 << 25, client, env=env)
        result = await gateway._get_gateway_url()
        assert not gateway.is_connected
        assert not gateway._ready_event.is_set()
        assert gateway._listen_task is None
        assert gateway._heartbeat_task is None

    token_provider.assert_awaited_once_with()
    assert len(requests) == 1
    request = requests[0]
    endpoint = (
        gateway_module.GATEWAY_URL_PRODUCTION
        if env == "production" else gateway_module.GATEWAY_URL_SANDBOX
    )
    assert str(request.url) == endpoint
    assert request.headers["Authorization"] == f"QQBot {TOKEN_CANARY}"
    assert set(request.extensions["timeout"].values()) == {gateway_module.GATEWAY_FETCH_TIMEOUT}
    return result


@pytest.mark.parametrize("env", ["sandbox", "production"])
@pytest.mark.parametrize("status", [101, 301, 400, 401, 403, 404, 429, 500, 502, 503, 504])
async def test_non_2xx_falls_back_once_without_response_or_url_logs(
    env: str, status: int, discovery_log: MagicMock,
) -> None:
    """HTTP failures cannot authorize a supplied URL or introduce discovery retries."""
    response = httpx.Response(
        status,
        json={"url": DISCOVERED_URL, "message": BODY_CANARY},
        headers={"X-Diagnostic": HEADER_CANARY, "Retry-After": "120"},
    )
    expected = (
        gateway_module.FALLBACK_WSS_PRODUCTION
        if env == "production" else gateway_module.FALLBACK_WSS_SANDBOX
    )

    assert await discover_response(response, env=env) == expected
    discovery_log.info.assert_not_called()
    discovery_log.warning.assert_called_once()
    assert_safe_log(discovery_log)
    assert f"status={status}" in repr(discovery_log.mock_calls)


@pytest.mark.parametrize("status", [200, 201])
@pytest.mark.parametrize("field", ["code", "err_code"])
@pytest.mark.parametrize("code", [1, -1, 401, 429, "500", 503.0])
async def test_nonzero_business_code_rejects_even_a_valid_url(
    status: int, field: str, code: int | float | str, discovery_log: MagicMock,
) -> None:
    """An explicit numeric business failure wins over a plausible discovery URL."""
    payload = {
        "code": 0, "err_code": 0, field: code,
        "url": DISCOVERED_URL, "message": BODY_CANARY,
        "headers": {"Authorization": f"QQBot {TOKEN_CANARY}"},
    }

    assert await discover_response(httpx.Response(status, json=payload)) == (
        gateway_module.FALLBACK_WSS_SANDBOX
    )
    discovery_log.info.assert_not_called()
    discovery_log.warning.assert_called_once()
    assert_safe_log(discovery_log)
    assert "business_code=" in repr(discovery_log.mock_calls)


@pytest.mark.parametrize(
    "metadata",
    [
        {}, {"code": 0}, {"err_code": 0}, {"code": 0, "err_code": 0},
        {"code": "0", "err_code": "0"},
        {"code": None, "err_code": "unconfirmed-field-value"},
    ],
    ids=["absent", "code-zero", "err-code-zero", "both-zero", "string-zero", "opaque"],
)
async def test_success_preserves_exact_wss_url_without_logging_it(
    metadata: dict[str, Any], discovery_log: MagicMock,
) -> None:
    """Preserve signed/query URL bytes and do not invent a schema for opaque fields."""
    response = httpx.Response(
        200, json={"url": DISCOVERED_URL, "message": BODY_CANARY, **metadata},
        headers={"X-Diagnostic": HEADER_CANARY},
    )

    assert await discover_response(response) == DISCOVERED_URL
    discovery_log.info.assert_called_once()
    discovery_log.warning.assert_not_called()
    assert_safe_log(discovery_log)


@pytest.mark.parametrize(
    "payload",
    [
        None, [], [BODY_CANARY], BODY_CANARY, 42, True,
        {}, {"message": BODY_CANARY}, {"url": None}, {"url": ""},
        {"url": " \t\r\n"}, {"url": 123}, {"url": True},
        {"url": [DISCOVERED_URL]}, {"url": {"value": DISCOVERED_URL}},
    ],
    ids=[
        "null", "list", "nonempty-list", "string", "number", "bool",
        "empty-object", "missing-url", "null-url", "empty-url", "blank-url",
        "numeric-url", "boolean-url", "list-url", "object-url",
    ],
)
async def test_malformed_payload_uses_existing_fallback(
    payload: Any, discovery_log: MagicMock,
) -> None:
    """Missing, blank, and non-string URL values must not reach websocket connect."""
    response = httpx.Response(200, content=b"null") if payload is None else (
        httpx.Response(200, json=payload)
    )

    assert await discover_response(response) == gateway_module.FALLBACK_WSS_SANDBOX
    discovery_log.info.assert_not_called()
    discovery_log.warning.assert_called_once()
    assert_safe_log(discovery_log)


@pytest.mark.parametrize("status", [200, 204])
async def test_invalid_json_falls_back_without_logging_response(
    status: int, discovery_log: MagicMock,
) -> None:
    """A JSON parse failure retains fallback without printing the response document."""
    response = httpx.Response(status, content=f"not-json {BODY_CANARY}".encode())

    assert await discover_response(response) == gateway_module.FALLBACK_WSS_SANDBOX
    assert_safe_log(discovery_log)
    assert "JSONDecodeError" in repr(discovery_log.mock_calls)


@pytest.mark.parametrize("stage", ["token", "http"])
@pytest.mark.parametrize("error_type", [RuntimeError, httpx.ConnectError, httpx.ReadTimeout])
async def test_sensitive_exception_keeps_only_safe_diagnostics(
    stage: str, error_type: type[Exception], discovery_log: MagicMock,
) -> None:
    """Transport and token errors may embed credentials, request URLs, and bodies."""
    error = error_type(
        f"Authorization: QQBot {TOKEN_CANARY}; {DISCOVERED_URL}; "
        f"body={BODY_CANARY}; header={HEADER_CANARY}"
    )
    token_provider = AsyncMock(return_value=TOKEN_CANARY)
    client = MagicMock()
    client.get = AsyncMock(side_effect=error)
    if stage == "token":
        token_provider.side_effect = error
    gateway = GatewayConnection("app", token_provider, 1 << 25, client)

    assert await gateway._get_gateway_url() == gateway_module.FALLBACK_WSS_SANDBOX
    token_provider.assert_awaited_once_with()
    assert client.get.await_count == (stage == "http")
    discovery_log.warning.assert_called_once()
    assert_safe_log(discovery_log)
    assert error_type.__name__ in repr(discovery_log.mock_calls)


@pytest.mark.parametrize("stage", ["token", "http", "json"])
async def test_discovery_cancellation_propagates_without_fallback_or_logging(
    stage: str, discovery_log: MagicMock,
) -> None:
    """Cancellation is control flow, not a recoverable discovery failure."""
    cancelled = asyncio.CancelledError(TOKEN_CANARY)
    token_provider = AsyncMock(return_value=TOKEN_CANARY)
    response = MagicMock()
    response.raise_for_status.return_value = None
    response.json.side_effect = cancelled
    client = MagicMock()
    client.get = AsyncMock(return_value=response)
    if stage == "token":
        token_provider.side_effect = cancelled
    elif stage == "http":
        client.get.side_effect = cancelled
    gateway = GatewayConnection("app", token_provider, 1 << 25, client)

    with pytest.raises(asyncio.CancelledError) as raised:
        await gateway._get_gateway_url()

    assert raised.value is cancelled
    token_provider.assert_awaited_once_with()
    assert client.get.await_count == (stage != "token")
    assert discovery_log.mock_calls == []
    assert not gateway.is_connected
