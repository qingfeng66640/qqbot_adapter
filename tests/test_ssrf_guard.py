from __future__ import annotations

import socket
from unittest.mock import MagicMock

import pytest

from ..src import ssrf_guard


@pytest.mark.parametrize(
    "url",
    [
        "",
        "not-a-url",
        "file:///etc/passwd",
        "http://127.0.0.1/a",
        "http://10.0.0.1/a",
        "http://172.16.0.1/a",
        "http://192.168.1.1/a",
        "http://169.254.169.254/latest/meta-data",
        "http://100.64.0.1/a",
        "http://224.0.0.1/a",
        "http://[::1]/a",
        "http://[fe80::1]/a",
        "http://[fc00::1]/a",
        "http://[::ffff:10.0.0.1]/a",
        "http://255.255.255.255/a",
        "http://[::]/a",
        "http://[ff00::1]/a",
    ],
)
async def test_private_or_invalid_urls_are_blocked(url: str) -> None:
    assert await ssrf_guard.is_private_url(url) is True


@pytest.mark.parametrize("url", ["http://8.8.8.8/a", "https://1.1.1.1/a", "http://[2606:4700:4700::1111]/a"])
async def test_public_literal_ips_are_allowed(url: str) -> None:
    assert await ssrf_guard.is_private_url(url) is False


async def test_dns_all_public_is_allowed(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(ssrf_guard, "_resolve_hostname", lambda _host: ["8.8.8.8", "1.1.1.1"])
    assert await ssrf_guard.is_private_url("https://example.test/image.png") is False


async def test_dns_mixed_public_and_private_is_blocked(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(ssrf_guard, "_resolve_hostname", lambda _host: ["8.8.8.8", "127.0.0.1"])
    assert await ssrf_guard.is_private_url("https://example.test/image.png") is True


@pytest.mark.parametrize("error", [socket.gaierror(), RuntimeError("resolver failed")])
async def test_dns_failure_is_blocked(monkeypatch: pytest.MonkeyPatch, error: Exception) -> None:
    """Reject unresolved media without logging the request's host or query."""
    def fail(_host: str) -> list[str]:
        """Simulate DNS failure without making a lookup."""
        raise error

    logger = MagicMock()
    monkeypatch.setattr(ssrf_guard, "logger", logger)
    monkeypatch.setattr(ssrf_guard, "_resolve_hostname", fail)
    assert await ssrf_guard.is_private_url("https://example.test/image.png?key=synthetic-key") is True
    logger.warning.assert_called_once()
    assert "example.test" not in str(logger.mock_calls)
    assert "synthetic-key" not in str(logger.mock_calls)
