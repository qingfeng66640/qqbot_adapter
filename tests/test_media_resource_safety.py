"""媒体哈希取消时的文件所有权与签名 URL 日志脱敏回归。"""
from __future__ import annotations

import json
import logging
from typing import Any

import httpx
import pytest

from ..src import ssrf_guard
from ..src.handlers import outbound
from ..src.handlers.outbound import SendHandler


@pytest.mark.parametrize("target_type", ["user", "group"])
@pytest.mark.parametrize("fallback_fails", [False, True])
@pytest.mark.parametrize("debug", [False, True])
async def test_media_url_and_upstream_body_never_appear_in_logs(
    token_provider: Any, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch,
    target_type: str, fallback_fails: bool, debug: bool,
) -> None:
    """失败与链接兜底保持业务请求不变，默认及调试日志都不含签名。"""
    monkeypatch.setattr(outbound, "logger", logging.getLogger("qqbot_resource_safety"))
    marker = "SYNTHETIC-URL-SECRET"
    source = f"https://8.8.8.8/a?sig={marker}"
    requests: list[httpx.Request] = []

    def respond(request: httpx.Request) -> httpx.Response:
        """仅模拟HTTP响应，错误正文故意回显签名以防日志二次泄露。"""
        requests.append(request)
        fail = request.url.path.endswith("/files") or fallback_fails
        return httpx.Response(503 if fail else 200, json={"message": source, "id": "sent"})

    with caplog.at_level(logging.DEBUG):
        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
            handler = SendHandler(token_provider, client, retry_max_attempts=0, debug_log_outbound_payload=debug)
            assert await handler._send_media_message(
                {}, target_type, "synthetic-target", source, 1, "", "", False,
            ) is False
    assert len(requests) == 2
    assert json.loads(requests[0].content)["url"] == source
    assert source in json.loads(requests[1].content)["content"]
    assert any(record.name == "qqbot_resource_safety" for record in caplog.records)
    assert marker not in caplog.text and source not in caplog.text


@pytest.mark.parametrize("proactive", [False, True])
@pytest.mark.parametrize("source", [
    "https://127.0.0.1/a?sig=SYNTHETIC-SECRET",
    "https://user:SYNTHETIC-SECRET@private.test/a?sig=SYNTHETIC-SECRET",
    "https://[broken/SYNTHETIC-SECRET",
])
async def test_ssrf_rejection_does_not_log_url_or_credentials(
    token_provider: Any, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
    proactive: bool, source: str,
) -> None:
    """真实 guard 的IP、DNS及解析失败分支只记安全分类，且不发生HTTP。"""
    monkeypatch.setattr(ssrf_guard, "logger", logging.getLogger("qqbot_ssrf_safety"))
    monkeypatch.setattr(outbound, "logger", logging.getLogger("qqbot_resource_safety"))
    monkeypatch.setattr(ssrf_guard, "_resolve_hostname", lambda hostname: ["10.0.0.1"])
    requests: list[httpx.Request] = []

    def respond(request: httpx.Request) -> httpx.Response:
        """拒绝后HTTP不应调用，保留记录用于明确失败定位。"""
        requests.append(request)
        return httpx.Response(200, json={})

    with caplog.at_level(logging.DEBUG):
        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
            handler = SendHandler(token_provider, client, retry_max_attempts=0)
            if proactive:
                assert not (await handler.send_proactive_image("user", "synthetic-target", source))["success"]
            else:
                assert await handler._send_media_message(
                    {}, "user", "synthetic-target", source, 1, "", "", False,
                ) is False
    assert requests == []
    assert any(record.name in {"qqbot_ssrf_safety", "qqbot_resource_safety"} for record in caplog.records)
    assert "SYNTHETIC-SECRET" not in caplog.text and source not in caplog.text


async def test_ssrf_guard_parse_failure_is_sanitized(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
) -> None:
    """直接使用guard的调用方遇到解析失败也不记录原URL。"""
    monkeypatch.setattr(ssrf_guard, "logger", logging.getLogger("qqbot_ssrf_safety"))
    with caplog.at_level(logging.WARNING):
        assert await ssrf_guard.is_private_url("https://[broken/SYNTHETIC-SECRET")
    assert caplog.records
    assert "SYNTHETIC-SECRET" not in caplog.text
