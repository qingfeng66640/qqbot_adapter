"""入站元数据、日志边界故障和出站媒体 URL 校验的补充行为测试。"""
from __future__ import annotations

from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, Mock, call

import httpx
import pytest
from mofox_wire.builder import MessageBuilder

from ..src.handlers import inbound, outbound


@pytest.mark.parametrize(
    "event",
    ["C2C_MESSAGE_CREATE", "GROUP_AT_MESSAGE_CREATE", "GROUP_MESSAGE_CREATE"],
)
async def test_conversion_preserves_metadata_from_wire_builder(
    monkeypatch: pytest.MonkeyPatch, features: SimpleNamespace, event: str,
) -> None:
    """用真实 builder 的公开 metadata 接口模拟 wire 层附带追踪信息。"""
    metadata: dict[str, Any] = {
        "trace_id": "synthetic-trace",
        "qq_event_id": "stale-event",
    }
    builders: list[MessageBuilder] = []

    def traced_builder() -> MessageBuilder:
        """仅在构造边界预置元数据，build 和所有链式方法保持真实。"""
        builder = MessageBuilder().metadata(metadata)
        builders.append(builder)
        return builder

    record = AsyncMock()
    monkeypatch.setattr(inbound, "MessageBuilder", traced_builder)
    monkeypatch.setattr(inbound, "record_known_user", record)
    features.require_mention = False
    is_private = event == "C2C_MESSAGE_CREATE"
    author_key = "user_openid" if is_private else "member_openid"
    timestamp = "2026-01-01T00:00:00Z"
    payload = {
        "id": "new-event",
        "author": {author_key: "synthetic-user", "username": "Synthetic"},
        "group_openid": "synthetic-group",
        "content": "hello",
        "timestamp": timestamp,
        "message_scene": {"ext": ["msg_idx=synthetic-ref"]},
    }

    envelope = await inbound.MessageHandler().convert(
        event, payload, "qq", features, "synthetic-account",
    )

    assert envelope is not None
    assert len(builders) == 1
    assert envelope["message_segment"] == {"type": "text", "data": "hello"}
    assert envelope["message_info"]["extra"]["qq_ref_idx"] == "synthetic-ref"
    expected_metadata = {
        "trace_id": "synthetic-trace",
        "qq_event_id": "new-event",
        "qq_event_type": event,
        "qq_timestamp": timestamp,
    }
    if is_private:
        expected_metadata["qq_user_openid"] = "synthetic-user"
        record.assert_awaited_once_with(
            "synthetic-account", "c2c", "synthetic-user", "Synthetic",
        )
    else:
        expected_metadata.update(
            qq_group_openid="synthetic-group", qq_member_openid="synthetic-user",
        )
        record.assert_awaited_once_with(
            "synthetic-account", "group", "synthetic-user", "Synthetic",
            "synthetic-group",
        )
    assert envelope["metadata"] == expected_metadata


@pytest.mark.parametrize(
    ("attachment", "segment_type", "download_url", "fallback_log"),
    [
        (
            {"content_type": "image/png", "url": "https://media.test/image.png"},
            "image", "https://media.test/image.png", "下载图片失败，使用 URL 代替",
        ),
        (
            {
                "content_type": "audio/silk",
                "url": "https://media.test/voice.silk",
                "voice_wav_url": "https://media.test/voice.wav",
            },
            "voice", "https://media.test/voice.wav", "下载语音失败，使用 URL 代替",
        ),
        (
            {
                "content_type": "file",
                "url": "https://media.test/attachment",
                "filename": "synthetic.PNG",
            },
            "image", "https://media.test/attachment", "下载文件图片失败，使用 URL 代替",
        ),
    ],
)
async def test_attachment_url_survives_download_error_and_logging_sink_failure(
    monkeypatch: pytest.MonkeyPatch, attachment: dict[str, str],
    segment_type: str, download_url: str, fallback_log: str,
) -> None:
    """下载器吞掉 HTTP 错误后，日志 sink 的独立故障仍由真实附件层兜住。"""
    logger = Mock()
    logger.debug.side_effect = [OSError("synthetic logging sink failure"), None]
    private_check = AsyncMock(return_value=False)
    monkeypatch.setattr(inbound, "logger", logger)
    monkeypatch.setattr(inbound, "is_private_url", private_check)
    requests: list[httpx.Request] = []

    def respond(request: httpx.Request) -> httpx.Response:
        """只注入外部 HTTP 失败，不替换下载器或消息段构造逻辑。"""
        requests.append(request)
        return httpx.Response(503, text="synthetic service unavailable")

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        segments = await inbound.MessageHandler(client)._build_segments(
            "before attachment", [attachment],
        )
        assert not client.is_closed

    assert client.is_closed
    assert segments == [
        {"type": "text", "data": "before attachment"},
        {"type": segment_type, "data": download_url},
    ]
    private_check.assert_awaited_once_with(download_url)
    assert [(request.method, str(request.url)) for request in requests] == [
        ("GET", download_url),
    ]
    assert logger.debug.call_args_list == [
        call("下载附件资源失败"), call(fallback_log),
    ]


@pytest.mark.parametrize(
    "source",
    ["http://", "https:///image.png", "https://:443/image.png", "https://media.test:0/image.png"],
)
def test_media_url_requires_a_hostname_and_positive_port(source: str) -> None:
    """HTTP(S) 协议存在也不能接受空主机或 urllib 允许解析的零端口。"""
    assert outbound._normalize_media_source(source, outbound.FILE_TYPE_IMAGE) == (
        None, False, "媒体 URL 格式无效",
    )


@pytest.mark.parametrize(("retries", "succeed"), [(-3, False), (0, True), (2, True)])
async def test_post_retry_budget_clamps_negative_and_accepts_last_success(
    monkeypatch: pytest.MonkeyPatch, token_provider: Any,
    retries: int, succeed: bool,
) -> None:
    """负预算仍发起一次请求，正常预算的最后一次成功不会被遗漏。"""
    sleep = AsyncMock()
    monkeypatch.setattr(outbound.asyncio, "sleep", sleep)
    requests: list[httpx.Request] = []
    budget = max(0, retries)
    failure = httpx.ConnectError("synthetic transport failure")

    def respond(request: httpx.Request) -> httpx.Response:
        """通过 HTTP 边界在最后一次允许的请求恢复，不替换重试方法。"""
        requests.append(request)
        assert len(requests) <= budget + 1
        if succeed and len(requests) == budget + 1:
            return httpx.Response(200, json={"id": "synthetic-sent"})
        raise failure

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        handler = outbound.SendHandler(
            token_provider, client, retry_max_attempts=retries,
            retry_backoff_base=1.0, retry_jitter=0.0,
        )
        assert handler._retry_max_attempts == budget
        pending = handler.post_api(
            "https://api.test/messages", {}, {"content": "synthetic message"},
        )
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


@pytest.mark.parametrize("check_before_record", [False, True])
def test_reply_limiter_ttl_equality_and_expired_record_restart(
    monkeypatch: pytest.MonkeyPatch, check_before_record: bool,
) -> None:
    """TTL 等号仍累计原记录；超过 TTL 后，check 或 record 均可触发重置。"""
    first_at = now = 1000.0
    monkeypatch.setattr(outbound, "time", SimpleNamespace(time=lambda: now))
    limiter = outbound._ReplyLimiter()
    key = ("user", "synthetic-user", "synthetic-message")
    limiter.record(*key)
    assert limiter._records == {key: (1, first_at)}

    now = first_at + outbound.MESSAGE_REPLY_TTL
    assert limiter.check(*key, limit=2) == (True, 1, None)
    limiter.record(*key)
    assert limiter._records == {key: (2, first_at)}
    assert limiter.check(*key, limit=2) == (False, 0, "limit_exceeded")

    now += 0.001
    if check_before_record:
        assert limiter.check(*key, limit=2) == (True, 2, None)
        assert limiter._records == {}
    limiter.record(*key)
    assert limiter._records == {key: (1, now)}
    assert limiter.check(*key, limit=2) == (True, 1, None)
