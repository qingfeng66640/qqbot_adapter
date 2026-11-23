from __future__ import annotations

import base64
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

from src.core.transport.message_receive.converter import MessageConverter
from src.kernel.event import EventDecision, get_event_bus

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
    assert envelope["message_info"]["extra"]["qq_ref_idx"] == ""


async def test_c2c_ref_idx_is_separate_from_event_id(monkeypatch: pytest.MonkeyPatch, features) -> None:
    monkeypatch.setattr(inbound_module, "record_known_user", AsyncMock())
    handler = MessageHandler()
    envelope = await handler.convert(
        "C2C_MESSAGE_CREATE",
        {
            "id": "event-id",
            "author": {"user_openid": "user"},
            "content": "hello",
            "message_scene": {"ext": ["ref_msg_idx=wrong", "msg_idx=ref-1", "msg_idx=ref-2"]},
        },
        "qq",
        features,
    )

    assert envelope is not None
    assert envelope["metadata"]["qq_event_id"] == "event-id"
    assert envelope["message_info"]["extra"]["qq_ref_idx"] == "ref-1"


@pytest.mark.parametrize("message_scene", [None, {}, {"ext": "msg_idx=bad"}, {"ext": [None, "auth_token=x"]}])
async def test_ref_idx_invalid_scene_extensions_become_empty(
    monkeypatch: pytest.MonkeyPatch, features, message_scene: object
) -> None:
    monkeypatch.setattr(inbound_module, "record_known_user", AsyncMock())
    payload = {
        "id": "event-id",
        "author": {"user_openid": "user"},
        "content": "hello",
        "message_scene": message_scene,
    }
    envelope = await MessageHandler().convert("C2C_MESSAGE_CREATE", payload, "qq", features)
    assert envelope is not None
    assert envelope["message_info"]["extra"]["qq_ref_idx"] == ""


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


async def test_group_gate_and_mention_signal(monkeypatch: pytest.MonkeyPatch, features) -> None:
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
    assert envelope["message_info"]["extra"]["bot_was_mentioned"] is False
    assert envelope["metadata"]["qq_event_type"] == "GROUP_MESSAGE_CREATE"
    assert envelope["metadata"]["qq_group_openid"] == "group"
    assert envelope["metadata"]["qq_member_openid"] == "member"

    message = await MessageConverter().envelope_to_message(envelope)
    assert message.extra["bot_was_mentioned"] is False

    features.require_mention = True
    envelope = await handler.convert("GROUP_AT_MESSAGE_CREATE", payload, "qq", features)
    assert envelope is not None
    assert envelope["message_info"]["extra"]["bot_was_mentioned"] is True
    assert envelope["metadata"]["qq_event_type"] == "GROUP_AT_MESSAGE_CREATE"


@pytest.mark.parametrize(
    "mentions",
    [
        [{"id": "other", "username": "Other"}],
        [{"id": "bot", "username": "Bot", "is_you": True}],
    ],
)
async def test_group_mention_signal_handles_platform_variants(
    monkeypatch: pytest.MonkeyPatch,
    features,
    mentions: list[dict],
) -> None:
    monkeypatch.setattr(inbound_module, "record_known_user", AsyncMock())
    handler = MessageHandler()
    payload = {
        "id": "gmsg",
        "author": {"member_openid": "member", "username": "name"},
        "group_openid": "group",
        "content": "hello",
        "mentions": mentions,
    }
    event_type = (
        "GROUP_MESSAGE_CREATE"
        if any(mention.get("is_you") for mention in mentions)
        else "GROUP_AT_MESSAGE_CREATE"
    )

    envelope = await handler.convert(event_type, payload, "qq", features)

    assert envelope is not None
    assert envelope["message_info"]["extra"]["bot_was_mentioned"] is True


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


@pytest.mark.parametrize(
    ("payload", "expected"),
    [
        (
            {
                "id": "c2c-id",
                "type": 11,
                "scene": "c2c",
                "chat_type": 2,
                "user_openid": "user",
                "data": {
                    "resolved": {
                        "button_id": "confirm",
                        "button_data": "todo:confirm:1",
                    }
                },
            },
            {"target_type": "user", "target_id": "user", "operator_openid": "user"},
        ),
        (
            {
                "id": "group-id",
                "type": 12,
                "scene": "group",
                "chat_type": 1,
                "group_openid": "group",
                "group_member_openid": "member",
                "data": {"resolved": {}},
            },
            {"target_type": "group", "target_id": "group", "operator_openid": "member"},
        ),
        (
            {
                "id": "guild-id",
                "type": 18,
                "scene": "guild",
                "chat_type": 0,
                "guild_id": "guild",
                "channel_id": "channel",
                "data": {"resolved": {"user_id": "guild-user"}},
            },
            {"target_type": "guild", "target_id": "guild", "operator_openid": ""},
        ),
    ],
)
async def test_interaction_publishes_standard_event(
    monkeypatch: pytest.MonkeyPatch,
    features,
    payload: dict,
    expected: dict[str, str],
) -> None:
    bus = MagicMock()
    bus.publish = AsyncMock()
    bus.get_subscribers.return_value = [object()]
    monkeypatch.setattr(inbound_module, "get_event_bus", lambda: bus)
    handler = MessageHandler(http_client=MagicMock())

    original_nested = payload["data"]["resolved"].copy()
    assert await handler.convert(
        "INTERACTION_CREATE", payload, "qq", features,
        event_id="INTERACTION_CREATE:offline-event",
    ) is None

    bus.publish.assert_awaited_once()
    event_name, params = bus.publish.await_args.args
    assert event_name == inbound_module.QQBOT_INTERACTION_CREATE_EVENT
    assert set(params) == {
        "event_id",
        "interaction_id",
        "interaction_type",
        "scene",
        "chat_type",
        "target_type",
        "target_id",
        "operator_openid",
        "button_id",
        "button_data",
        "raw_event",
    }
    assert params["event_id"] == "INTERACTION_CREATE:offline-event"
    assert params["interaction_id"] == payload["id"]
    assert params["interaction_type"] == payload["type"]
    assert {key: params[key] for key in expected} == expected
    assert params["raw_event"] == payload
    assert params["raw_event"] is not payload
    assert params["raw_event"]["data"] is not payload["data"]

    payload["data"]["resolved"]["changed"] = True
    assert params["raw_event"]["data"]["resolved"] == original_nested
    handler._http_client.put.assert_not_called()


@pytest.mark.parametrize(
    ("scene", "chat_type", "expected_type"),
    [
        ("c2c", 1, "user"),
        ("group", 2, "group"),
        ("guild", 1, "guild"),
        ("", 2, "user"),
        ("unknown", 1, "group"),
    ],
)
async def test_interaction_scene_is_authoritative_with_chat_type_fallback(
    monkeypatch: pytest.MonkeyPatch,
    features,
    scene: str,
    chat_type: int,
    expected_type: str,
) -> None:
    bus = MagicMock()
    bus.publish = AsyncMock()
    bus.get_subscribers.return_value = [object()]
    monkeypatch.setattr(inbound_module, "get_event_bus", lambda: bus)

    payload = {
        "id": "scene-event",
        "type": 11,
        "scene": scene,
        "chat_type": chat_type,
        "user_openid": "user",
        "group_openid": "group",
        "group_member_openid": "member",
        "guild_id": "guild",
        "data": {"resolved": {"user_id": "guild-user"}},
    }
    assert await MessageHandler().convert(
        "INTERACTION_CREATE", payload, "qq", features
    ) is None
    params = bus.publish.await_args.args[1]
    assert params["target_type"] == expected_type
    if expected_type == "guild":
        assert params["operator_openid"] == ""
        assert params["raw_event"]["data"]["resolved"]["user_id"] == "guild-user"


async def test_interaction_invalid_fields_and_missing_id(
    monkeypatch: pytest.MonkeyPatch,
    features,
) -> None:
    bus = MagicMock()
    bus.publish = AsyncMock()
    bus.get_subscribers.return_value = [object()]
    monkeypatch.setattr(inbound_module, "get_event_bus", lambda: bus)
    handler = MessageHandler()

    for payload in ({}, {"id": " "}, {"id": 123}):
        assert await handler.convert("INTERACTION_CREATE", payload, "qq", features) is None
    bus.publish.assert_not_awaited()

    payload = {
        "id": "event",
        "type": True,
        "scene": 1,
        "chat_type": "2",
        "data": {"resolved": "invalid"},
    }
    assert await handler.convert("INTERACTION_CREATE", payload, "qq", features) is None
    params = bus.publish.await_args.args[1]
    assert params["interaction_type"] is None
    assert params["scene"] == ""
    assert params["chat_type"] is None
    assert params["target_type"] == ""
    assert params["button_id"] == ""
    assert params["button_data"] == ""


async def test_interaction_reaches_real_event_bus_subscriber(features) -> None:
    bus = get_event_bus()
    received: dict = {}

    async def subscriber(event_name: str, params: dict) -> tuple[EventDecision, dict]:
        received["event_name"] = event_name
        received["params"] = params
        return EventDecision.SUCCESS, params

    unsubscribe = bus.subscribe(inbound_module.QQBOT_INTERACTION_CREATE_EVENT, subscriber)
    try:
        payload = {
            "id": "real-bus-event",
            "type": 11,
            "scene": "c2c",
            "chat_type": 2,
            "user_openid": "user",
            "data": {"resolved": {"button_data": "confirm"}},
        }
        assert await MessageHandler().convert(
            "INTERACTION_CREATE", payload, "qq", features
        ) is None
        payload["data"]["resolved"]["button_data"] = "changed"

        assert received["event_name"] == inbound_module.QQBOT_INTERACTION_CREATE_EVENT
        assert received["params"]["button_data"] == "confirm"
        assert received["params"]["raw_event"]["data"]["resolved"]["button_data"] == "confirm"
    finally:
        unsubscribe()




async def test_group_join_request_publishes_standard_event(
    monkeypatch: pytest.MonkeyPatch,
    features,
) -> None:
    bus = MagicMock()
    bus.publish = AsyncMock()
    bus.get_subscribers.return_value = [object()]
    monkeypatch.setattr(inbound_module, "get_event_bus", lambda: bus)
    handler = MessageHandler(http_client=MagicMock())
    payload = {
        "group_openid": " group ",
        "join_request_id": " request ",
        "risk_tips": "安全提示",
        "union_openid": "union",
        "member_openid": " member ",
        "username": "申请人",
        "apply_at": "2026-08-05T16:21:40+08:00",
        "apply_source": "self_apply",
        "invited_by": "inviter",
        "bot": False,
        "verify_info": {
            "method": "admin_review_qa",
            "verify_message": "附言",
            "review_qa_list": [
                {"question": "问题", "answer": "回答"},
                "invalid",
            ],
        },
        "auto_approved": {"strategy_id": "strategy"},
    }

    assert await handler.convert("GROUP_JOIN_REQUEST", payload, "qq", features) is None

    bus.publish.assert_awaited_once()
    event_name, params = bus.publish.await_args.args
    assert event_name == inbound_module.QQBOT_GROUP_JOIN_REQUEST_EVENT
    assert set(params) == {
        "event_id",
        "group_openid",
        "join_request_id",
        "member_openid",
        "username",
        "risk_tips",
        "union_openid",
        "apply_at",
        "apply_source",
        "invited_by",
        "bot",
        "verify_info",
        "auto_approved",
        "raw_event",
    }
    assert params["event_id"] == "request"
    assert params["group_openid"] == "group"
    assert params["member_openid"] == "member"
    assert params["verify_info"]["review_qa_list"] == [
        {"question": "问题", "answer": "回答"}
    ]
    assert params["auto_approved"] == {"strategy_id": "strategy"}
    assert params["raw_event"] == payload
    assert params["raw_event"] is not payload

    payload["verify_info"]["review_qa_list"][0]["answer"] = "changed"
    assert params["raw_event"]["verify_info"]["review_qa_list"][0]["answer"] == "回答"
    handler._http_client.post.assert_not_called()
    handler._http_client.put.assert_not_called()


@pytest.mark.parametrize(
    "payload",
    [
        {},
        {"group_openid": " ", "join_request_id": "request", "member_openid": "member"},
        {"group_openid": "group", "join_request_id": 1, "member_openid": "member"},
        {"group_openid": "group", "join_request_id": "request", "member_openid": None},
    ],
)
async def test_group_join_request_rejects_invalid_required_ids(
    monkeypatch: pytest.MonkeyPatch,
    features,
    payload: dict,
) -> None:
    bus = MagicMock()
    bus.publish = AsyncMock()
    bus.get_subscribers.return_value = [object()]
    monkeypatch.setattr(inbound_module, "get_event_bus", lambda: bus)

    assert await MessageHandler().convert(
        "GROUP_JOIN_REQUEST", payload, "qq", features
    ) is None
    bus.publish.assert_not_awaited()


async def test_group_join_request_optional_fields_and_no_subscriber(
    features,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    warnings: list[str] = []
    monkeypatch.setattr(inbound_module.logger, "warning", warnings.append)
    payload = {
        "group_openid": "group",
        "join_request_id": "request",
        "member_openid": "member",
        "verify_info": "invalid",
        "auto_approved": "invalid",
    }

    assert await MessageHandler().convert(
        "GROUP_JOIN_REQUEST", payload, "qq", features
    ) is None
    assert any("没有事件消费者，不会自动审批" in item for item in warnings)


@pytest.mark.parametrize(
    ("event_type", "event_name"),
    [
        ("GROUP_MEMBER_ADD", inbound_module.QQBOT_GROUP_MEMBER_ADD_EVENT),
        ("GROUP_MEMBER_REMOVE", inbound_module.QQBOT_GROUP_MEMBER_REMOVE_EVENT),
    ],
)
async def test_group_member_event_publishes_standard_event(
    monkeypatch: pytest.MonkeyPatch,
    features,
    event_type: str,
    event_name: str,
) -> None:
    bus = MagicMock()
    bus.publish = AsyncMock()
    bus.get_subscribers.return_value = [object()]
    monkeypatch.setattr(inbound_module, "get_event_bus", lambda: bus)
    payload = {
        "timestamp": 123,
        "group_openid": " group ",
        "member_openid": " member ",
        "user_openid": " user ",
        "nested": {"value": "original"},
    }

    assert await MessageHandler().convert(event_type, payload, "qq", features) is None

    bus.publish.assert_awaited_once()
    published_name, params = bus.publish.await_args.args
    assert published_name == event_name
    assert params == {
        "event_type": event_type,
        "timestamp": 123,
        "group_openid": "group",
        "member_openid": "member",
        "user_openid": "user",
        "raw_event": payload,
    }
    assert params["raw_event"] is not payload
    payload["nested"]["value"] = "changed"
    assert params["raw_event"]["nested"]["value"] == "original"


@pytest.mark.parametrize(
    "payload",
    [
        {},
        {"group_openid": " ", "member_openid": "member"},
        {"group_openid": "group", "member_openid": None},
    ],
)
async def test_group_member_event_rejects_invalid_required_ids(
    monkeypatch: pytest.MonkeyPatch,
    features,
    payload: dict,
) -> None:
    bus = MagicMock()
    bus.publish = AsyncMock()
    bus.get_subscribers.return_value = [object()]
    monkeypatch.setattr(inbound_module, "get_event_bus", lambda: bus)

    assert await MessageHandler().convert(
        "GROUP_MEMBER_ADD", payload, "qq", features
    ) is None
    bus.publish.assert_not_awaited()


@pytest.mark.parametrize("timestamp", [True, "123", None])
async def test_group_member_event_normalizes_optional_fields_and_no_subscriber(
    monkeypatch: pytest.MonkeyPatch,
    features,
    timestamp: object,
) -> None:
    bus = MagicMock()
    bus.publish = AsyncMock()
    bus.get_subscribers.return_value = []
    warnings: list[str] = []
    monkeypatch.setattr(inbound_module, "get_event_bus", lambda: bus)
    monkeypatch.setattr(inbound_module.logger, "warning", warnings.append)

    assert await MessageHandler().convert(
        "GROUP_MEMBER_REMOVE",
        {
            "timestamp": timestamp,
            "group_openid": "group",
            "member_openid": "member",
            "user_openid": 1,
        },
        "qq",
        features,
    ) is None
    params = bus.publish.await_args.args[1]
    assert params["timestamp"] == 0
    assert params["user_openid"] == ""
    assert any("不会自动执行业务动作" in item for item in warnings)


async def test_interaction_without_subscribers_is_safe(
    features, monkeypatch: pytest.MonkeyPatch
) -> None:
    warnings: list[str] = []
    monkeypatch.setattr(inbound_module.logger, "warning", warnings.append)
    handler = MessageHandler()
    assert await handler.convert(
        "INTERACTION_CREATE",
        {"id": "event", "type": 13, "data": {}},
        "qq",
        features,
    ) is None
    assert any("没有事件消费者，不会自动 ACK" in item for item in warnings)


async def test_disabled_and_unknown_events_return_none(features) -> None:
    handler = MessageHandler()
    features.enable_c2c_message = False
    assert await handler.convert("C2C_MESSAGE_CREATE", {"author": {}}, "qq", features) is None
    assert await handler.convert("UNKNOWN", {}, "qq", features) is None


@pytest.mark.parametrize("event_id", [None, "", " \t", 42, {"id": "spoofed"}])
def test_interaction_ack_id_is_not_a_reply_fallback(event_id: object) -> None:
    """Absent or malformed outer IDs must not fall back to the inner ACK ID."""
    payload = {"id": "inner-ack", "event_id": "body-is-not-the-envelope"}
    params = MessageHandler._normalize_interaction_create(payload, event_id)
    assert params is not None
    assert params["event_id"] == ""
    assert params["interaction_id"] == "inner-ack"


@pytest.mark.parametrize("mentions", ["bad", [{"is_you": "false"}], [{"is_you": 1}], [None]])
async def test_invalid_mention_does_not_confirm_bot_mention(
    monkeypatch: pytest.MonkeyPatch, features: SimpleNamespace, mentions: Any,
) -> None:
    """Only the verified dispatch type or a boolean true may open the mention gate."""
    monkeypatch.setattr(inbound_module, "record_known_user", AsyncMock())
    handler = MessageHandler()
    payload = {
        "id": "message", "author": {"member_openid": "member"},
        "group_openid": "group", "content": "hello", "mentions": mentions,
    }
    assert await handler.convert("GROUP_MESSAGE_CREATE", payload, "qq", features) is None
    for event_type, require_mention, expected_signal in (
        ("GROUP_MESSAGE_CREATE", False, False),
        ("GROUP_AT_MESSAGE_CREATE", True, True),
    ):
        features.require_mention = require_mention
        envelope = await handler.convert(event_type, payload, "qq", features)
        assert envelope is not None
        assert envelope["message_info"]["extra"]["bot_was_mentioned"] is expected_signal
        assert envelope["message_segment"]["data"] == "hello"


@pytest.mark.parametrize("event_type", ["C2C_MESSAGE_CREATE", "GROUP_AT_MESSAGE_CREATE"])
@pytest.mark.parametrize(
    ("elements", "expected"),
    [
        ("bad", "reply"),
        ([None, {"author": None, "content": "older"}], "「引用未知用户的消息：older」\nreply"),
        ([{"author": {"username": "Bob"}, "content": {"not": "text"}}],
         "「引用Bob的消息：[非文本消息]」\nreply"),
    ],
)
async def test_optional_quote_fields_do_not_drop_reply_or_replace_current_reference(
    monkeypatch: pytest.MonkeyPatch, features: SimpleNamespace, event_type: str,
    elements: Any, expected: str,
) -> None:
    """Format only valid quote text without losing the current message and reference."""
    monkeypatch.setattr(inbound_module, "record_known_user", AsyncMock())
    envelope = await MessageHandler().convert(event_type, {
        "id": "message", "author": {"user_openid": "user", "member_openid": "member", "username": "sender"},
        "group_openid": "group", "content": "reply", "msg_elements": elements,
        "message_scene": {"ext": ["ref_msg_idx=quoted", "msg_idx=current"]},
    }, "qq", features)
    assert envelope is not None
    assert envelope["message_segment"]["data"] == expected
    assert envelope["message_info"]["extra"]["qq_ref_idx"] == "current"
    assert envelope["metadata"]["qq_event_id"] == "message"
