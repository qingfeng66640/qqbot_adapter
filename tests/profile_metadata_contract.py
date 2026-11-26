"""Deferred contracts for QQ profile and group identity fields.

This module is intentionally not named ``test_*.py``: the contracts describe
behavior that is not implemented by the current Adapter HEAD. Run it only
when the corresponding production contract is enabled.
"""
from __future__ import annotations

from copy import deepcopy
from types import SimpleNamespace
from typing import Any

import httpx
import pytest

from src.core.transport.message_receive.converter import MessageConverter
from src.kernel.event import EventDecision, get_event_bus

from ..src import known_users
from ..src.handlers.inbound import MessageHandler
from .coverage_runtime_support import MemoryStore


@pytest.fixture
def profile_store(monkeypatch: pytest.MonkeyPatch) -> MemoryStore:
    """Replace only persistent storage, never profile conversion or lookup."""
    store = MemoryStore()
    store.install(monkeypatch)
    return store


async def test_c2c_profile_survives_converter_without_downloading_avatar(
    features: SimpleNamespace, profile_store: MemoryStore,
) -> None:
    """Keep platform routing IDs, Unicode profile and union metadata separate."""
    def reject_network(request: httpx.Request) -> httpx.Response:
        """Any avatar fetch is a contract violation."""
        pytest.fail(f"Unexpected avatar request: {request.method}")

    async with httpx.AsyncClient(transport=httpx.MockTransport(reject_network)) as client:
        envelope = await MessageHandler(client).convert("C2C_MESSAGE_CREATE", {
            "id": "message", "content": "hello",
            "author": {"user_openid": "route-user", "id": "not-a-route",
                       "username": "笑😊心❤️", "avatar": "https://avatar.test/a?key=synthetic",
                       "union_openid": "union-user"},
        }, "qq", features, "account-a")
    assert envelope is not None
    info = envelope["message_info"]
    assert info["user_info"]["user_nickname"] == "笑😊心❤️"
    assert info["user_info"]["user_avatar"] == "https://avatar.test/a?key=synthetic"
    assert info["user_info"]["user_id"] == "route-user"
    message = await MessageConverter().envelope_to_message(envelope, recognize_media=False)
    assert message.sender_id == "route-user"
    assert message.sender_name == "笑😊心❤️"
    assert message.extra["qq_user"] == {
        "user_openid": "route-user", "username": "笑😊心❤️",
        "avatar": "https://avatar.test/a?key=synthetic", "union_openid": "union-user",
    }
    assert "union-user" not in message.stream_id
    assert "union_openid" not in profile_store.data["account-a:c2c:route-user"]


@pytest.mark.parametrize("event", ["GROUP_AT_MESSAGE_CREATE", "GROUP_MESSAGE_CREATE"])
async def test_group_nickname_stays_scoped_instead_of_global_cardname(
    event: str, features: SimpleNamespace, profile_store: MemoryStore,
) -> None:
    """A per-group nickname must not reach the framework's global person cache."""
    features.require_mention = False
    handler = MessageHandler()
    for group, cardname in [("group-a", "A群小明😊"), ("group-b", "B群小明")]:
        envelope = await handler.convert(event, {
            "id": "message-" + group, "content": "hello", "group_openid": group,
            "union_group_openid": "union-" + group,
            "author": {"member_openid": "member-route", "username": "全局用户名",
                       "member_nickname": cardname, "avatar": "https://avatar.test/member",
                       "union_openid": "union-user"},
        }, "qq", features)
        assert envelope is not None
        info = envelope["message_info"]
        assert info["user_info"]["user_nickname"] == "全局用户名"
        assert "user_cardname" not in info["user_info"]
        message = await MessageConverter().envelope_to_message(envelope, recognize_media=False)
        assert message.sender_cardname is None
        assert message.extra["qq_user"]["member_nickname"] == cardname
        assert message.extra["qq_user"]["member_openid"] == "member-route"
        assert message.extra["qq_group"] == {
            "group_openid": group, "union_group_openid": "union-" + group,
        }
        assert message.extra["group_id"] == group
        assert message.sender_id == "member-route"
        assert "union-" not in message.stream_id
    assert profile_store.data["default:group:member-route"]["nickname"] == "全局用户名"


async def test_local_alias_wins_but_platform_name_remains_metadata(
    features: SimpleNamespace, profile_store: MemoryStore,
) -> None:
    """The documented local alias preference coexists with an official username."""
    features.user_alias_map = ["u:本地:别名"]
    envelope = await MessageHandler().convert("C2C_MESSAGE_CREATE", {
        "content": "hello", "author": {"user_openid": "u", "username": "官方名"},
    }, "qq", features)
    assert envelope is not None
    assert envelope["message_info"]["user_info"]["user_nickname"] == "本地:别名"
    assert envelope["message_info"]["extra"]["qq_user"]["username"] == "官方名"
    assert profile_store.data["default:c2c:u"]["nickname"] == "官方名"


@pytest.mark.parametrize("value", [None, "", " \t", 0, False, [], {}])
async def test_invalid_optional_profile_fields_never_replace_valid_cache(
    value: Any, features: SimpleNamespace, profile_store: MemoryStore,
) -> None:
    """Missing or wrong-typed fields remain absent, not stringified or persisted."""
    await known_users.record_known_user("default", "c2c", "u", "旧昵称")
    envelope = await MessageHandler().convert("C2C_MESSAGE_CREATE", {
        "content": "hello", "author": {"user_openid": "u", "username": value,
                                      "avatar": value, "union_openid": value},
    }, "qq", features)
    assert envelope is not None
    assert envelope["message_info"]["user_info"]["user_nickname"] == "旧昵称"
    assert "user_avatar" not in envelope["message_info"]["user_info"]
    assert envelope["message_info"]["extra"]["qq_user"] == {"user_openid": "u"}
    assert profile_store.data["default:c2c:u"]["nickname"] == "旧昵称"


async def test_equal_member_and_user_ids_do_not_implicitly_link_identities(
    features: SimpleNamespace, profile_store: MemoryStore,
) -> None:
    """An equal string in two ID namespaces does not prove the same identity."""
    await known_users.record_known_user("default", "group", "same", "群学到的名字", "g")
    envelope = await MessageHandler().convert("C2C_MESSAGE_CREATE", {
        "content": "hello", "author": {"user_openid": "same"},
    }, "qq", features)
    assert envelope is not None
    assert envelope["message_info"]["user_info"]["user_nickname"] == "QQ用户_same"


@pytest.mark.parametrize("event", ["C2C_MESSAGE_CREATE", "GROUP_AT_MESSAGE_CREATE", "GROUP_MESSAGE_CREATE"])
@pytest.mark.parametrize("author", [None, [], "bad", {}, {"user_openid": 3, "member_openid": []},
                                    {"union_openid": "not-a-route"}])
async def test_malformed_author_never_becomes_union_route(
    event: str, author: Any, features: SimpleNamespace, profile_store: MemoryStore,
) -> None:
    """Reject missing platform IDs without writing invalid known-user records."""
    assert await MessageHandler().convert(event, {
        "content": "hello", "author": author, "group_openid": "group",
    }, "qq", features) is None
    assert profile_store.saves == []


@pytest.mark.parametrize("event,suffix,actor", [
    ("GROUP_ADD_ROBOT", "group_add_robot", "op_member_openid"),
    ("GROUP_DEL_ROBOT", "group_del_robot", "op_member_openid"),
    ("GROUP_MEMBER_ADD", "group_member_add", "member_openid"),
    ("GROUP_MEMBER_REMOVE", "group_member_remove", "member_openid"),
])
async def test_non_message_group_identity_has_real_public_event_exit(
    event: str, suffix: str, actor: str, features: SimpleNamespace,
) -> None:
    """Deliver normalized union fields via the real EventBus, independently copied."""
    received: list[dict[str, Any]] = []

    async def consume(name: str, params: dict[str, Any]) -> tuple[EventDecision, dict[str, Any]]:
        """Capture the public delivery without replacing publish or normalization."""
        assert name == "qqbot_adapter." + suffix
        received.append(params)
        return EventDecision.SUCCESS, params

    unsubscribe = get_event_bus().subscribe("qqbot_adapter." + suffix, consume)
    payload = {"group_openid": "group-route", actor: "member-route", "timestamp": 123,
               "union_group_openid": "union-group"}
    original = deepcopy(payload)
    try:
        assert await MessageHandler().convert(event, payload, "qq", features) is None
    finally:
        unsubscribe()
    assert len(received) == 1
    assert received[0]["group_openid"] == "group-route"
    assert received[0][actor] == "member-route"
    assert received[0]["union_group_openid"] == "union-group"
    assert received[0]["raw_event"] == original
    payload["union_group_openid"] = "changed"
    assert received[0]["raw_event"] == original


@pytest.mark.parametrize("group_openid", [None, "", " ", [], 1])
async def test_group_message_requires_real_group_route(
    group_openid: Any, features: SimpleNamespace, profile_store: MemoryStore,
) -> None:
    """A union ID cannot fill a missing or malformed route group ID."""
    assert await MessageHandler().convert("GROUP_AT_MESSAGE_CREATE", {
        "content": "hello", "author": {"member_openid": "member"},
        "group_openid": group_openid, "union_group_openid": "union",
    }, "qq", features) is None
    assert profile_store.saves == []


async def test_disabled_c2c_stays_disabled_with_valid_new_profile(
    features: SimpleNamespace, profile_store: MemoryStore,
) -> None:
    """Profile support must not bypass the existing message enable switch."""
    features.enable_c2c_message = False
    assert await MessageHandler().convert("C2C_MESSAGE_CREATE", {
        "content": "hello", "author": {"user_openid": "u", "username": "name"},
    }, "qq", features) is None


@pytest.mark.parametrize("event,suffix", [
    ("GROUP_ADD_ROBOT", "group_add_robot"), ("GROUP_DEL_ROBOT", "group_del_robot"),
])
@pytest.mark.parametrize("timestamp", [None, True, "123", 0])
async def test_robot_event_normalizes_missing_and_invalid_optional_fields(
    event: str, suffix: str, timestamp: Any, features: SimpleNamespace,
) -> None:
    """Optional association values remain empty instead of changing routing."""
    received: list[dict[str, Any]] = []

    async def consume(name: str, params: dict[str, Any]) -> tuple[EventDecision, dict[str, Any]]:
        """Observe real bus delivery."""
        received.append(params)
        return EventDecision.SUCCESS, params

    unsubscribe = get_event_bus().subscribe("qqbot_adapter." + suffix, consume)
    try:
        await MessageHandler().convert(event, {"group_openid": "group", "timestamp": timestamp,
                                             "union_group_openid": [], "op_member_openid": None},
                                       "qq", features)
    finally:
        unsubscribe()
    assert len(received) == 1
    assert received[0]["timestamp"] == 0
    assert received[0]["union_group_openid"] == ""
    assert received[0]["op_member_openid"] == ""


def test_group_mentions_prefer_scoped_nickname_and_member_routing_id() -> None:
    """A mention's display name does not replace its routing identifier."""
    assert MessageHandler()._replace_mentions("hi <@ABC>", [{
        "member_openid": "ABC", "id": "DIFFERENT", "username": "username",
        "member_nickname": "群内😊",
    }]) == "hi @<群内😊：ABC>"


@pytest.mark.parametrize("event", ["C2C_MESSAGE_CREATE", "FUTURE_EVENT"])
async def test_profile_diagnostics_never_log_auth_or_sensitive_avatar_url(
    event: str, features: SimpleNamespace, profile_store: MemoryStore,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Even explicit debug mode logs structure, not platform secrets or profiles."""
    from unittest.mock import MagicMock

    from ..src.handlers import inbound

    logger = MagicMock()
    monkeypatch.setattr(inbound, "logger", logger)
    features.debug_log_raw_payload = True
    await MessageHandler().convert(event, {
        "content": "hello", "author": {"user_openid": "u", "username": "name",
                                      "avatar": "https://avatar.test/a?key=secret-avatar"},
        "message_scene": {"ext": ["auth_token=secret-auth"]},
    }, "qq", features)
    diagnostics = str(logger.mock_calls)
    assert "payload_fields=" in diagnostics
    assert "secret-auth" not in diagnostics
    assert "secret-avatar" not in diagnostics
