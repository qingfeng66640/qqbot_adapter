from __future__ import annotations

import base64
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from ..src.handlers import inbound as inbound_module
from ..src.handlers.inbound import MessageHandler


async def test_c2c_conversion_records_user_and_metadata(monkeypatch: pytest.MonkeyPatch, features) -> None:
    record = AsyncMock()
    monkeypatch.setattr(inbound_module, "record_known_user", record)
    monkeypatch.setattr(inbound_module, "get_user_nickname", AsyncMock(return_value="learned"))
    handler = MessageHandler()

    envelope = await handler.convert(
        "C2C_MESSAGE_CREATE",
        {
            "id": "msg-1",
            "author": {"user_openid": "user-12345678"},
            "content": "hello",
            "timestamp": "2026-01-01T00:00:00Z",
        },
        "qq",
        features,
    )

    record.assert_awaited_once_with("default", "c2c", "user-12345678", "")
    assert envelope is not None
    assert envelope["message_info"]["user_info"]["user_id"] == "user-12345678"
    assert envelope["message_info"]["user_info"]["user_nickname"] == "learned"
    assert envelope["message_segment"] == {"type": "text", "data": "hello"}
    assert envelope["metadata"]["qq_event_id"] == "msg-1"
    assert envelope["metadata"]["qq_user_openid"] == "user-12345678"


async def test_c2c_alias_and_filters(monkeypatch: pytest.MonkeyPatch, features) -> None:
    monkeypatch.setattr(inbound_module, "record_known_user", AsyncMock())
    learned = AsyncMock(return_value="Alias:WithColon")
    monkeypatch.setattr(inbound_module, "get_user_nickname", learned)
    features.user_alias_map = ["user-1:Alias:WithColon"]
    handler = MessageHandler()
    payload = {"id": "m", "author": {"user_openid": "user-1"}, "content": "hello"}

    envelope = await handler.convert("C2C_MESSAGE_CREATE", payload, "qq", features)
    assert envelope["message_info"]["user_info"]["user_nickname"] == "Alias:WithColon"

    features.ban_user_id = ["user-1"]
    assert await handler.convert("C2C_MESSAGE_CREATE", payload, "qq", features) is None

    features.ban_user_id = []
    features.private_list_type = "whitelist"
    features.private_list = ["other"]
    assert await handler.convert("C2C_MESSAGE_CREATE", payload, "qq", features) is None


async def test_group_gate_and_metadata(monkeypatch: pytest.MonkeyPatch, features) -> None:
    monkeypatch.setattr(inbound_module, "record_known_user", AsyncMock())
    handler = MessageHandler()
    payload = {
        "id": "gmsg",
        "author": {"member_openid": "member", "username": "name"},
        "group_openid": "group",
        "content": "hello",
        "mentions": [],
    }

    assert await handler.convert("GROUP_MESSAGE_CREATE", payload, "qq", features) is None
    features.require_mention = False
    envelope = await handler.convert("GROUP_MESSAGE_CREATE", payload, "qq", features)
    assert envelope is not None
    assert envelope["message_info"]["group_info"]["group_id"] == "group"
    assert envelope["metadata"]["qq_group_openid"] == "group"
    assert envelope["metadata"]["qq_member_openid"] == "member"

    features.require_mention = True
    envelope = await handler.convert("GROUP_AT_MESSAGE_CREATE", payload, "qq", features)
    assert envelope is not None


async def test_content_cleanup_and_quote(features) -> None:
    handler = MessageHandler()
    ext = base64.b64encode(b'{"text":"[wave]"}').decode()
    content = handler._sanitize_content(f'<faceType=1,faceId="0",ext="{ext}"> <#123>')
    assert content == "[wave] [频道:123]"
    assert handler._replace_mentions("hi <@ABC>", [{"id": "ABC", "username": "Alice"}]) == "hi @<Alice：ABC>"
    assert handler._prepend_quote_content("reply", [{"author": {"username": "Bob"}, "content": "old"}]) == "「引用Bob的消息：old」\nreply"


async def test_attachment_segments_and_ssrf(monkeypatch: pytest.MonkeyPatch) -> None:
    response = MagicMock()
    response.content = b"image"
    response.raise_for_status.return_value = None
    client = MagicMock()
    client.get = AsyncMock(return_value=response)
    handler = MessageHandler(http_client=client)
    monkeypatch.setattr(inbound_module, "is_private_url", AsyncMock(return_value=False))

    segments = await handler._build_segments(
        "",
        [
            {"content_type": "image/png", "url": "https://example.test/a.png"},
            {"content_type": "video/mp4", "url": "https://example.test/a.mp4", "filename": "a.mp4", "size": 1024},
            {"content_type": "file", "url": "https://example.test/a.txt", "filename": "a.txt", "size": 10},
            {"content_type": "custom/x", "url": "https://example.test/x"},
        ],
    )
    assert segments[0] == {"type": "image", "data": base64.b64encode(b"image").decode()}
    assert [segment["type"] for segment in segments] == ["image", "video", "file", "unknown"]

    inbound_module.is_private_url = AsyncMock(return_value=True)
    assert await handler._download_as_base64("http://127.0.0.1/a") is None


async def test_empty_message_gets_placeholder() -> None:
    handler = MessageHandler()
    assert await handler._build_segments("", []) == [{"type": "text", "data": "[不支持的消息类型]"}]


async def test_interaction_ack_uses_production_endpoint(features) -> None:
    response = SimpleNamespace(status_code=204)
    client = MagicMock()
    client.put = AsyncMock(return_value=response)
    token_provider = AsyncMock(return_value="token")
    handler = MessageHandler(token_provider=token_provider, http_client=client)

    assert await handler.convert("INTERACTION_CREATE", {"id": "i-1", "data": {}}, "qq", features) is None
    client.put.assert_awaited_once_with(
        "https://api.sgroup.qq.com/interactions/i-1",
        headers={"Authorization": "QQBot token", "Content-Type": "application/json"},
        json={"code": 0},
        timeout=10.0,
    )


async def test_disabled_and_unknown_events_return_none(features) -> None:
    handler = MessageHandler()
    features.enable_c2c_message = False
    assert await handler.convert("C2C_MESSAGE_CREATE", {"author": {}}, "qq", features) is None
    assert await handler.convert("UNKNOWN", {}, "qq", features) is None
