from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import json
import logging
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock, call

import httpx
import pytest

from ..src.handlers import outbound as outbound_module
from ..src.handlers.outbound import SendHandler, _ReplyLimiter


def make_handler(token_provider, **kwargs) -> SendHandler:
    return SendHandler(
        token_provider=token_provider,
        http_client=MagicMock(),
        retry_max_attempts=kwargs.pop("retry_max_attempts", 2),
        retry_backoff_base=0.1,
        retry_backoff_max=1.0,
        retry_jitter=0.0,
        **kwargs,
    )


def test_reply_limiter_limit_and_expiry(monkeypatch: pytest.MonkeyPatch) -> None:
    limiter = _ReplyLimiter()
    monkeypatch.setattr(outbound_module.time, "time", lambda: 100.0)
    for remaining in (4, 3, 2, 1):
        allowed, current, _ = limiter.check("user", "u", "c2c", 4)
        assert allowed is True
        assert current == remaining
        limiter.record("user", "u", "c2c")
    assert limiter.check("user", "u", "c2c", 4)[:2] == (False, 0)

    for remaining in (5, 4, 3, 2, 1):
        allowed, current, _ = limiter.check("group", "g", "group", 5)
        assert allowed is True
        assert current == remaining
        limiter.record("group", "g", "group")
    assert limiter.check("group", "g", "group", 5)[:2] == (False, 0)

    monkeypatch.setattr(outbound_module.time, "time", lambda: 4000.0)
    assert limiter.check("user", "u", "c2c", 4)[0] is True


@pytest.mark.parametrize("check_before_record", [False, True])
def test_reply_limiter_ttl_equality_and_expired_record_restart(
    monkeypatch: pytest.MonkeyPatch, check_before_record: bool,
) -> None:
    """TTL 等号仍累计旧记录，超过 TTL 后 check 或 record 都可重建额度。"""
    now = [1000.0]
    monkeypatch.setattr(outbound_module, "time", SimpleNamespace(time=lambda: now[0]))
    limiter = _ReplyLimiter()
    limiter.record("user", "u", "synthetic-message")

    now[0] += outbound_module.MESSAGE_REPLY_TTL
    assert limiter.check("user", "u", "synthetic-message", 2) == (True, 1, None)
    limiter.record("user", "u", "synthetic-message")
    assert limiter.check("user", "u", "synthetic-message", 2) == (False, 0, "limit_exceeded")

    now[0] += 0.001
    if check_before_record:
        assert limiter.check("user", "u", "synthetic-message", 2) == (True, 2, None)
    limiter.record("user", "u", "synthetic-message")
    assert limiter.check("user", "u", "synthetic-message", 2) == (True, 1, None)


def test_text_body_and_sequence_wrap(token_provider) -> None:
    handler = make_handler(token_provider)
    assert handler._build_text_body("hello") == {"content": "hello", "msg_type": 0, "msg_seq": 1}
    handler._markdown_support = True
    assert handler._build_text_body("hello") == {"msg_type": 2, "markdown": {"content": "hello"}, "msg_seq": 2}
    handler._msg_seq_counter = 65535
    assert handler._get_next_msg_seq() == 0


def test_render_group_mentions_preserves_nested_segment_order(token_provider) -> None:
    handler = make_handler(token_provider)
    segments = [
        {"type": "text", "data": "A"},
        {"type": "at", "data": "OPENID-1"},
        {
            "type": "seglist",
            "data": [
                {"type": "text", "data": "B"},
                {"type": "at", "data": "OPENID-2"},
            ],
        },
        {"type": "text", "data": "C"},
    ]

    assert handler._render_text_segments(segments, render_mentions=True) == (
        'A<qqbot-at-user id="OPENID-1" />B'
        '<qqbot-at-user id="OPENID-2" />C'
    )


def test_render_mentions_escapes_openid_and_ignores_c2c(token_provider) -> None:
    handler = make_handler(token_provider)
    segments = [
        {"type": "text", "data": "before"},
        {"type": "at", "data": 'A&B<\"\'>'},
        {"type": "text", "data": "after"},
    ]

    assert handler._render_text_segments(segments, render_mentions=True) == (
        'before<qqbot-at-user id="A&amp;B&lt;&quot;&#x27;&gt;" />after'
    )
    assert handler._render_text_segments(segments, render_mentions=False) == "beforeafter"


@pytest.mark.parametrize("markdown_support", [False, True])
async def test_group_at_segment_is_encoded_in_text_body(
    token_provider,
    markdown_support: bool,
) -> None:
    handler = make_handler(token_provider, markdown_support=markdown_support)
    handler._post_api = AsyncMock(return_value={})  # type: ignore[method-assign]
    envelope = {
        "message_info": {
            "group_info": {"group_id": "group"},
            "user_info": {"user_id": "member"},
        },
        "message_segment": [
            {"type": "at", "data": "OPENID"},
            {"type": "text", "data": " 你好"},
        ],
        "metadata": {"qq_group_openid": "group-openid"},
    }

    await handler._send_message(envelope)

    url, _headers, body = handler._post_api.await_args.args
    assert url.endswith("/v2/groups/group-openid/messages")
    expected = '<qqbot-at-user id="OPENID" /> 你好'
    if markdown_support:
        assert body["msg_type"] == 2
        assert body["markdown"]["content"] == expected
    else:
        assert body["msg_type"] == 0
        assert body["content"] == expected


async def test_c2c_at_segment_does_not_expose_openid(token_provider) -> None:
    handler = make_handler(token_provider)
    handler._post_api = AsyncMock(return_value={})  # type: ignore[method-assign]
    envelope = {
        "message_info": {"user_info": {"user_id": "user-openid"}},
        "message_segment": [
            {"type": "text", "data": "before"},
            {"type": "at", "data": "MENTIONED-OPENID"},
            {"type": "text", "data": "after"},
        ],
        "metadata": {},
    }

    await handler._send_message(envelope)

    body = handler._post_api.await_args.args[2]
    assert body["content"] == "beforeafter"
    assert "MENTIONED-OPENID" not in body["content"]


def test_passive_reply_window_and_probability(monkeypatch: pytest.MonkeyPatch, token_provider) -> None:
    handler = make_handler(token_provider)
    now = datetime.now(timezone.utc)
    c2c_recent = (now - timedelta(seconds=3599)).isoformat()
    c2c_old = (now - timedelta(seconds=3601)).isoformat()
    group_recent = (now - timedelta(seconds=299)).isoformat()
    group_old = (now - timedelta(seconds=301)).isoformat()
    assert handler._can_passive_reply("user", "msg", c2c_recent) is True
    assert handler._can_passive_reply("user", "msg", c2c_old) is False
    assert handler._can_passive_reply("group", "msg", group_recent) is True
    assert handler._can_passive_reply("group", "msg", group_old) is False
    assert handler._can_passive_reply("user", "", c2c_recent) is False

    handler._enable_passive_reply_probability = True
    handler._passive_reply_rate = 0.5
    monkeypatch.setattr(outbound_module.random, "random", lambda: 0.4)
    assert handler._should_use_passive_reply("msg", True) is True
    monkeypatch.setattr(outbound_module.random, "random", lambda: 0.6)
    assert handler._should_use_passive_reply("msg", True) is False


async def test_post_api_success_204_and_401_retry(token_provider) -> None:
    handler = make_handler(token_provider)
    headers = {"Authorization": "QQBot old", "Content-Type": "application/json"}

    success = MagicMock(status_code=200, content=b"{}")
    success.raise_for_status.return_value = None
    success.json.return_value = {"id": "m"}
    handler._http_client.post = AsyncMock(return_value=success)
    assert await handler._post_api("https://api.test", headers, {"x": 1}) == {"id": "m"}

    empty = MagicMock(status_code=204, content=b"")
    empty.raise_for_status.return_value = None
    handler._http_client.post = AsyncMock(return_value=empty)
    assert await handler._post_api("https://api.test", headers, {}) == {}

    unauthorized = MagicMock(status_code=401, content=b"")
    unauthorized.raise_for_status.side_effect = AssertionError("first response should be retried")
    retry = MagicMock(status_code=200, content=b"{}")
    retry.raise_for_status.return_value = None
    retry.json.return_value = {"id": "new"}
    token_provider.access_token = "new-token"
    handler._http_client.post = AsyncMock(side_effect=[unauthorized, retry])
    assert await handler._post_api("https://api.test", headers, {}) == {"id": "new"}
    assert headers["Authorization"] == "QQBot old"
    assert handler._http_client.post.await_args_list[1].kwargs["headers"]["Authorization"] == "QQBot new-token"


async def test_post_api_network_retries_but_http_errors_do_not(monkeypatch: pytest.MonkeyPatch, token_provider) -> None:
    handler = make_handler(token_provider, retry_max_attempts=2)
    monkeypatch.setattr(outbound_module.asyncio, "sleep", AsyncMock())
    request = httpx.Request("POST", "https://api.test")
    success = httpx.Response(200, request=request, json={"ok": True})
    handler._http_client.post = AsyncMock(side_effect=[httpx.ConnectError("down", request=request), success])
    assert await handler._post_api("https://api.test", {}, {}) == {"ok": True}
    assert handler._http_client.post.await_count == 2

    error = httpx.Response(500, request=request, text="server")
    handler._http_client.post = AsyncMock(return_value=error)
    with pytest.raises(httpx.HTTPStatusError):
        await handler._post_api("https://api.test", {}, {})
    assert handler._http_client.post.await_count == 1


@pytest.mark.parametrize(("retries", "succeed"), [(-3, False), (0, True), (2, True)])
async def test_post_retry_budget_clamps_negative_and_accepts_last_success(
    monkeypatch: pytest.MonkeyPatch, token_provider: Any, retries: int, succeed: bool,
) -> None:
    """负重试预算仍发送一次，正常预算允许最后一次请求成功。"""
    sleep = AsyncMock()
    monkeypatch.setattr(outbound_module.asyncio, "sleep", sleep)
    budget = max(0, retries)
    requests: list[httpx.Request] = []
    failure = httpx.ConnectError("synthetic transport failure")

    def respond(request: httpx.Request) -> httpx.Response:
        """通过真实 HTTPX transport 在指定尝试恢复。"""
        requests.append(request)
        if succeed and len(requests) == budget + 1:
            return httpx.Response(200, json={"id": "synthetic-sent"})
        raise failure

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        handler = SendHandler(
            token_provider, client, retry_max_attempts=retries,
            retry_backoff_base=1.0, retry_jitter=0.0,
        )
        assert handler._retry_max_attempts == budget
        pending = handler.post_api("https://api.test/messages", {}, {"content": "synthetic"})
        if succeed:
            assert await pending == {"id": "synthetic-sent"}
        else:
            with pytest.raises(httpx.ConnectError) as raised:
                await pending
            assert raised.value is failure

    assert client.is_closed
    assert len(requests) == budget + 1
    assert all(request.method == "POST" for request in requests)
    assert len({request.content for request in requests}) == 1
    assert sleep.await_args_list == ([] if budget == 0 else [call(1.0), call(2.0)])
    token_provider.fetch_token.assert_not_awaited()


async def test_send_text_passive_and_proactive(token_provider) -> None:
    handler = make_handler(token_provider)
    handler._post_api = AsyncMock(return_value={})  # type: ignore[method-assign]
    handler._reply_limiter.record = MagicMock()
    headers = {"Authorization": "QQBot token"}

    await handler._send_text_message(headers, "user", "u", "hello", "msg", "", True)
    body = handler._post_api.await_args.args[2]
    assert body["msg_id"] == "msg"
    handler._reply_limiter.record.assert_called_once_with("user", "u", "msg")

    await handler._send_text_message(headers, "group", "g", "hello", "msg", "", False)
    assert "msg_id" not in handler._post_api.await_args.args[2]


async def test_media_ssrf_and_url_fallback(monkeypatch: pytest.MonkeyPatch, token_provider) -> None:
    handler = make_handler(token_provider)
    handler._post_api = AsyncMock(side_effect=RuntimeError("upload failed"))  # type: ignore[method-assign]
    handler._send_fallback_link = AsyncMock()  # type: ignore[method-assign]
    monkeypatch.setattr(outbound_module, "is_private_url", AsyncMock(return_value=False))

    await handler._send_media_message(
        {}, "user", "u", "https://example.test/a.png", 1, "msg", "", True
    )
    handler._send_fallback_link.assert_awaited_once()

    outbound_module.is_private_url = AsyncMock(return_value=True)
    handler._post_api.reset_mock()
    await handler._send_media_message(
        {}, "user", "u", "http://127.0.0.1/a", 1, "msg", "", True
    )
    handler._post_api.assert_not_awaited()


@pytest.mark.parametrize("fallback_fails", [False, True])
@pytest.mark.parametrize("debug", [False, True])
async def test_media_failure_logs_omit_url_and_response_values(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
    token_provider: Any, fallback_fails: bool, debug: bool,
) -> None:
    """Keep the media request and fallback intact without logging their values."""
    monkeypatch.setattr(outbound_module, "is_private_url", AsyncMock(return_value=False))
    monkeypatch.setattr(outbound_module, "logger", logging.getLogger("qqbot.test.media"))
    source = "https://media.test/a.png?sig=synthetic-media-marker"
    requests: list[httpx.Request] = []

    def respond(request: httpx.Request) -> httpx.Response:
        """Simulate an upstream error that echoes the original URL."""
        requests.append(request)
        failed = request.url.path.endswith("/files") or fallback_fails
        return httpx.Response(503 if failed else 200, json={"message": source})

    with caplog.at_level(logging.DEBUG):
        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
            handler = SendHandler(token_provider, client, debug_log_outbound_payload=debug)
            assert await handler._send_media_message({}, "user", "u", source, 1, "", "", False) is False

    assert [request.url.path.rsplit("/", 1)[-1] for request in requests] == ["files", "messages"]
    assert json.loads(requests[0].content)["url"] == source
    assert source in json.loads(requests[1].content)["content"]
    assert any(record.name == "qqbot.test.media" for record in caplog.records)
    assert "synthetic-media-marker" not in caplog.text


@pytest.mark.parametrize(
    ("prefix", "payload"),
    [
        ("", "R0lGODlhAQABAIAAAAAAAP///ywAAAAAAQABAAACAUwAOw=="),
        ("base64|", "R0lGODlhAQABAIAAAAAAAP///ywAAAAAAQABAAACAUwAOw=="),
        ("data:image/gif;base64,", "R0lGODlhAQABAIAAAAAAAP///ywAAAAAAQABAAACAUwAOw=="),
    ],
)
async def test_image_upload_normalizes_base64_prefixes(
    token_provider,
    prefix: str,
    payload: str,
) -> None:
    handler = make_handler(token_provider, media_upload_mode="legacy")
    handler._post_api = AsyncMock(
        side_effect=[{"file_info": "info"}, {"id": "message"}]
    )  # type: ignore[method-assign]

    await handler._send_media_message({}, "group", "g", prefix + payload, 1, "", "", False)

    assert handler._post_api.await_args_list[0].args[2]["file_data"] == payload
    assert handler._post_api.await_args_list[1].args[2] == {
        "msg_type": 7,
        "media": {"file_info": "info"},
        "msg_seq": 1,
        "content": "",
    }


async def test_voice_upload_strips_internal_base64_prefix(token_provider) -> None:
    handler = make_handler(token_provider, media_upload_mode="legacy")
    handler._post_api = AsyncMock(
        side_effect=[{"file_info": "voice-info"}, {"id": "voice-message"}]
    )  # type: ignore[method-assign]

    success = await handler._send_media_message(
        {}, "user", "u", "base64|UklGRiQJAQBXQVZF", 3, "", "", False
    )

    assert success is True
    upload_body = handler._post_api.await_args_list[0].args[2]
    assert upload_body["file_type"] == 3
    assert upload_body["file_data"] == "UklGRiQJAQBXQVZF"


GIF_PAYLOAD = "R0lGODlhAQABAIAAAAAAAP///ywAAAAAAQABAAACAUwAOw=="


async def test_chunked_mode_uploads_inline_base64_via_chunked_upload(
    monkeypatch: pytest.MonkeyPatch,
    token_provider,
) -> None:
    """chunked 模式下内联 Base64 走分片上传，不调用 file_data 直传。"""
    handler = make_handler(token_provider, media_upload_mode="chunked")
    upload = AsyncMock(return_value={"file_uuid": "uuid", "file_info": "fi", "ttl": 300})
    monkeypatch.setattr(outbound_module, "chunked_upload", upload)
    handler._post_api = AsyncMock(return_value={"id": "message"})  # type: ignore[method-assign]

    success = await handler._send_media_message({}, "group", "g", GIF_PAYLOAD, 1, "", "", False)

    assert success is True
    assert upload.await_args.kwargs["target_type"] == "group"
    assert upload.await_args.kwargs["file_type"] == 1
    # 只发一次最终消息，没有 file_data 直传
    assert handler._post_api.await_count == 1
    send_body = handler._post_api.await_args.args[2]
    assert send_body["media"] == {"file_info": "fi"}


async def test_chunked_mode_returns_false_when_chunked_upload_fails(
    monkeypatch: pytest.MonkeyPatch,
    token_provider,
) -> None:
    handler = make_handler(token_provider, media_upload_mode="chunked")
    monkeypatch.setattr(
        outbound_module,
        "chunked_upload",
        AsyncMock(side_effect=RuntimeError("chunked down")),
    )
    handler._post_api = AsyncMock()  # type: ignore[method-assign]

    success = await handler._send_media_message({}, "user", "u", GIF_PAYLOAD, 1, "", "", False)

    assert success is False
    handler._post_api.assert_not_awaited()


async def test_chunked_mode_swallows_daily_limit_exceeded(
    monkeypatch: pytest.MonkeyPatch,
    token_provider,
) -> None:
    """UploadDailyLimitExceededError 被吞掉转为失败，不向上抛。"""
    handler = make_handler(token_provider, media_upload_mode="chunked")
    monkeypatch.setattr(
        outbound_module,
        "chunked_upload",
        AsyncMock(
            side_effect=outbound_module.UploadDailyLimitExceededError(
                "tmp", 1024, "daily limit"
            )
        ),
    )
    handler._post_api = AsyncMock()  # type: ignore[method-assign]

    success = await handler._send_media_message({}, "user", "u", GIF_PAYLOAD, 1, "", "", False)

    assert success is False
    handler._post_api.assert_not_awaited()


@pytest.mark.parametrize("mode", ["chunked", "url", "legacy"])
async def test_url_media_direct_upload_in_all_modes(
    monkeypatch: pytest.MonkeyPatch,
    token_provider,
    mode: str,
) -> None:
    """URL 媒体在三种模式下都走官方 url 直传。"""
    handler = make_handler(token_provider, media_upload_mode=mode)
    upload = AsyncMock(return_value={"file_info": "fi"})
    monkeypatch.setattr(outbound_module, "chunked_upload", upload)
    monkeypatch.setattr(outbound_module, "is_private_url", AsyncMock(return_value=False))
    handler._post_api = AsyncMock(
        side_effect=[{"file_info": "info"}, {"id": "message"}]
    )  # type: ignore[method-assign]

    success = await handler._send_media_message(
        {}, "user", "u", "https://example.test/a.png", 1, "", "", False
    )

    assert success is True
    upload.assert_not_awaited()
    upload_body = handler._post_api.await_args_list[0].args[2]
    assert upload_body["url"] == "https://example.test/a.png"
    assert "file_data" not in upload_body


async def test_proactive_image_chunked_mode_uses_chunked_upload(
    monkeypatch: pytest.MonkeyPatch,
    token_provider,
) -> None:
    """主动图片发送在 chunked 模式下同样走分片上传。"""
    handler = make_handler(token_provider, media_upload_mode="chunked")
    upload = AsyncMock(return_value={"file_uuid": "uuid", "file_info": "fi", "ttl": 300})
    monkeypatch.setattr(outbound_module, "chunked_upload", upload)
    handler._post_api = AsyncMock(return_value={"id": "message"})  # type: ignore[method-assign]

    result = await handler.send_proactive_image("group", "g", GIF_PAYLOAD)

    assert result["success"] is True
    assert result["message_id"] == "message"
    upload.assert_awaited_once()
    assert handler._post_api.await_args.args[2]["media"] == {"file_info": "fi"}


async def test_proactive_image_chunked_failure_returns_error(
    monkeypatch: pytest.MonkeyPatch,
    token_provider,
) -> None:
    handler = make_handler(token_provider, media_upload_mode="chunked")
    monkeypatch.setattr(
        outbound_module,
        "chunked_upload",
        AsyncMock(side_effect=RuntimeError("chunked down")),
    )
    handler._post_api = AsyncMock()  # type: ignore[method-assign]

    result = await handler.send_proactive_image("user", "u", GIF_PAYLOAD)

    assert result["success"] is False
    handler._post_api.assert_not_awaited()


async def test_legacy_mode_keeps_file_data_direct_upload(
    monkeypatch: pytest.MonkeyPatch,
    token_provider,
) -> None:
    """legacy 模式下内联 Base64 保持 file_data 直传行为。"""
    handler = make_handler(token_provider, media_upload_mode="legacy")
    upload = AsyncMock(return_value={"file_info": "fi"})
    monkeypatch.setattr(outbound_module, "chunked_upload", upload)
    handler._post_api = AsyncMock(
        side_effect=[{"file_info": "info"}, {"id": "message"}]
    )  # type: ignore[method-assign]

    success = await handler._send_media_message({}, "user", "u", GIF_PAYLOAD, 1, "", "", False)

    assert success is True
    upload.assert_not_awaited()
    assert handler._post_api.await_args_list[0].args[2]["file_data"] == GIF_PAYLOAD


async def test_envelope_fails_when_voice_upload_fails(token_provider) -> None:
    handler = make_handler(token_provider, media_upload_mode="legacy")
    handler._post_api = AsyncMock(
        side_effect=[{}, RuntimeError("voice upload failed")]
    )  # type: ignore[method-assign]
    envelope = {
        "message_info": {"user_info": {"user_id": "u"}},
        "message_segment": [
            {"type": "text", "data": "hello"},
            {"type": "voice", "data": "base64|UklGRiQJAQBXQVZF"},
        ],
        "metadata": {},
    }

    assert await handler.send(envelope) is False


async def test_text_failure_does_not_skip_media_and_overall_result_stays_failed(
    token_provider: Any,
) -> None:
    """文本失败后仍尝试媒体上传与发送，但整条信封结果不被媒体成功覆盖。"""
    requests: list[httpx.Request] = []
    message_posts = 0

    def respond(request: httpx.Request) -> httpx.Response:
        """只让首个文本 POST 失败，媒体上传及其消息沿真实路径成功。"""
        nonlocal message_posts
        requests.append(request)
        if request.url.path.endswith("/files"):
            return httpx.Response(200, json={"file_info": "synthetic-file"})
        message_posts += 1
        if message_posts == 1:
            return httpx.Response(500, json={"message": "synthetic text failure"})
        return httpx.Response(200, json={"id": "synthetic-media-message"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        handler = SendHandler(token_provider, client, retry_max_attempts=0, media_upload_mode="legacy")
        envelope = {
            "message_info": {"user_info": {"user_id": "synthetic-user"}},
            "message_segment": [
                {"type": "text", "data": "synthetic text"},
                {"type": "voice", "data": "base64|UklGRiQJAQBXQVZF"},
            ],
            "metadata": {},
        }
        assert await handler.send(envelope) is False

    assert [request.url.path for request in requests] == [
        "/v2/users/synthetic-user/messages",
        "/v2/users/synthetic-user/files",
        "/v2/users/synthetic-user/messages",
    ]
    assert json.loads(requests[-1].content)["media"]["file_info"] == "synthetic-file"


async def test_emoji_segment_sends_as_image(token_provider) -> None:
    handler = make_handler(token_provider, media_upload_mode="legacy")
    handler._post_api = AsyncMock(
        side_effect=[{"file_info": "info"}, {"id": "message"}]
    )  # type: ignore[method-assign]
    envelope = {
        "message_info": {"user_info": {"user_id": "u"}},
        "message_segment": [
            {"type": "emoji", "data": "R0lGODlhAQABAIAAAAAAAP///ywAAAAAAQABAAACAUwAOw=="}
        ],
        "metadata": {},
    }

    await handler._send_message(envelope)

    assert handler._post_api.await_args_list[0].args[2]["file_type"] == 1
    assert handler._post_api.await_args_list[1].args[2]["media"] == {"file_info": "info"}


@pytest.mark.parametrize(
    "image_data",
    [
        "",
        "base64|invalid",
        "data:image/webp;base64,UklGRg==",
        "data:image/png;base64,R0lGODlhAQABAIAAAAAAAP///ywAAAAAAQABAAACAUwAOw==",
        "data:text/plain;base64,aGVsbG8=",
    ],
)
async def test_image_upload_rejects_invalid_inline_data(token_provider, image_data: str) -> None:
    handler = make_handler(token_provider)
    handler._post_api = AsyncMock()  # type: ignore[method-assign]

    await handler._send_media_message({}, "user", "u", image_data, 1, "", "", False)

    handler._post_api.assert_not_awaited()


@pytest.mark.parametrize("file_info", ["", "   ", None, 1])
async def test_media_does_not_send_when_upload_lacks_valid_file_info(
    token_provider,
    file_info: object,
) -> None:
    handler = make_handler(token_provider, media_upload_mode="legacy")
    handler._post_api = AsyncMock(return_value={"file_info": file_info})  # type: ignore[method-assign]

    await handler._send_media_message(
        {},
        "user",
        "u",
        "R0lGODlhAQABAIAAAAAAAP///ywAAAAAAQABAAACAUwAOw==",
        1,
        "",
        "",
        False,
    )

    assert handler._post_api.await_count == 1


async def test_media_rechecks_passive_reply_after_upload(token_provider) -> None:
    handler = make_handler(token_provider, media_upload_mode="legacy")
    handler._post_api = AsyncMock(
        side_effect=[{"file_uuid": "uuid", "file_info": "info"}, {}]
    )  # type: ignore[method-assign]
    handler._can_passive_reply = MagicMock(return_value=False)  # type: ignore[method-assign]
    handler._reply_limiter.record = MagicMock()

    await handler._send_media_message(
        {},
        "user",
        "u",
        "R0lGODlhAQABAIAAAAAAAP///ywAAAAAAQABAAACAUwAOw==",
        1,
        "msg",
        "timestamp",
        True,
    )

    upload_body = handler._post_api.await_args_list[0].args[2]
    send_body = handler._post_api.await_args_list[1].args[2]
    assert "msg_id" not in upload_body
    assert "msg_id" not in send_body
    handler._can_passive_reply.assert_called_once_with("user", "msg", "timestamp")
    handler._reply_limiter.record.assert_not_called()


async def test_group_fifth_reply_is_passive_and_sixth_is_proactive(token_provider) -> None:
    handler = make_handler(token_provider)
    handler._post_api = AsyncMock(return_value={})  # type: ignore[method-assign]
    headers = {"Authorization": "QQBot token"}

    bodies = []
    for _ in range(6):
        await handler._send_text_message(
            headers, "group", "g", "hello", "msg", "", True
        )
        bodies.append(handler._post_api.await_args.args[2])

    assert all(body.get("msg_id") == "msg" for body in bodies[:5])
    assert "msg_id" not in bodies[5]


async def test_c2c_fifth_reply_is_proactive(token_provider) -> None:
    handler = make_handler(token_provider)
    handler._post_api = AsyncMock(return_value={})  # type: ignore[method-assign]
    headers = {"Authorization": "QQBot token"}

    bodies = []
    for _ in range(5):
        await handler._send_text_message(
            headers, "user", "u", "hello", "msg", "", True
        )
        bodies.append(handler._post_api.await_args.args[2])

    assert all(body.get("msg_id") == "msg" for body in bodies[:4])
    assert "msg_id" not in bodies[4]


async def test_passive_reply_quota_isolated_by_scene_and_target(token_provider) -> None:
    handler = make_handler(token_provider)
    handler._post_api = AsyncMock(return_value={})  # type: ignore[method-assign]
    headers = {"Authorization": "QQBot token"}

    for _ in range(5):
        await handler._send_text_message(
            headers, "group", "g", "hello", "same-msg", "", True
        )

    await handler._send_text_message(
        headers, "user", "u", "hello", "same-msg", "", True
    )
    assert handler._post_api.await_args.args[2]["msg_id"] == "same-msg"


async def test_concurrent_passive_replies_do_not_exceed_quota(token_provider) -> None:
    handler = make_handler(token_provider)
    handler._post_api = AsyncMock(return_value={})  # type: ignore[method-assign]
    headers = {"Authorization": "QQBot token"}

    for _ in range(4):
        await handler._send_text_message(
            headers, "group", "g", "hello", "msg", "", True
        )

    await asyncio.gather(
        handler._send_text_message(headers, "group", "g", "one", "msg", "", True),
        handler._send_text_message(headers, "group", "g", "two", "msg", "", True),
    )
    bodies = [call.args[2] for call in handler._post_api.await_args_list[-2:]]
    assert sum(body.get("msg_id") == "msg" for body in bodies) == 1


async def test_proactive_text_and_image(token_provider, monkeypatch: pytest.MonkeyPatch) -> None:
    handler = make_handler(token_provider, markdown_support=True)
    handler._post_api = AsyncMock(
        side_effect=[
            {"id": "text-id", "ext_info": {"ref_idx": "text-ref"}},
            {"file_info": "file"},
            {"id": "image-id", "ext_info": {"ref_idx": "image-ref"}},
        ]
    )  # type: ignore[method-assign]
    monkeypatch.setattr(outbound_module, "is_private_url", AsyncMock(return_value=False))

    assert await handler.send_proactive_text("user", "u", "hello") == {
        "success": True,
        "message_id": "text-id",
        "ref_idx": "text-ref",
    }
    assert handler._post_api.await_args_list[0].args[2]["msg_type"] == 2

    assert await handler.send_proactive_image("group", "g", "https://example.test/a.png") == {
        "success": True,
        "message_id": "image-id",
        "ref_idx": "image-ref",
    }
    image_body = handler._post_api.await_args_list[2].args[2]
    assert image_body["msg_type"] == 7
    assert image_body["content"] == ""


@pytest.mark.parametrize("response", [{"id": "message-id"}, {"id": "message-id", "ext_info": None}, {"id": "message-id", "ext_info": {"ref_idx": 1}}])
def test_extract_sent_message_identifiers_tolerates_missing_or_malformed_ref_idx(response: object) -> None:
    assert outbound_module._extract_sent_message_identifiers(response) == ("message-id", "")


def test_sandbox_and_production_share_rest_endpoint(token_provider) -> None:
    assert make_handler(token_provider, env="production").base_url == "https://api.bot.qq.com"
    assert make_handler(token_provider, env="sandbox").base_url == "https://api.bot.qq.com"


async def test_send_stream_paths(monkeypatch: pytest.MonkeyPatch, token_provider) -> None:
    handler = make_handler(
        token_provider,
        markdown_support=False,
        streaming_content_type="text",
    )
    controller = MagicMock(last_error=None)
    controller.send_input_notify = AsyncMock(return_value=None)
    controller.start = AsyncMock(return_value=True)
    controller_cls = MagicMock(return_value=controller)
    monkeypatch.setattr(outbound_module, "StreamingController", controller_cls)

    result = await handler.send_stream("hello", "u", "", "msg")
    assert result == {"success": True, "controller": controller, "error": None}
    controller.send_input_notify.assert_awaited_once()
    controller.start.assert_awaited_once_with("hello")
    assert controller_cls.call_args.kwargs["content_type"] == "text"
    assert controller_cls.call_args.kwargs["rate_limiter"] is handler._stream_rate_limiter
    assert controller_cls.call_args.kwargs["seq_provider"].__self__ is handler

    controller.start = AsyncMock(return_value=False)
    controller.last_error = {"code": "missing_stream_msg_id"}
    result = await handler.send_stream("hello", "u", "event", "")
    assert result == {
        "success": False,
        "controller": None,
        "error": {"code": "missing_stream_msg_id"},
    }


async def test_send_stream_rejects_double_reference(token_provider) -> None:
    handler = make_handler(token_provider)
    result = await handler.send_stream("hello", "u", "event", "msg")
    assert result == {
        "success": False,
        "controller": None,
        "error": "event_id 和 msg_id 不能同时提供",
    }


async def test_chunked_upload_delegation(monkeypatch: pytest.MonkeyPatch, token_provider) -> None:
    handler = make_handler(token_provider)
    upload = AsyncMock(return_value={"file_info": "x"})
    monkeypatch.setattr(outbound_module, "chunked_upload", upload)

    assert await handler.upload_media_chunked("user", "u", "a.bin", 4) == {"file_info": "x"}
    assert upload.await_args.kwargs["target_type"] == "user"
    assert upload.await_args.kwargs["http_client"] is handler._http_client
