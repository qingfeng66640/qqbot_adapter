from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from ..services import qqbot_service as service_module
from ..services.qqbot_service import QQBotService


def make_service(*, adapter=None, streaming: bool = False) -> QQBotService:
    plugin = SimpleNamespace(
        adapter=adapter,
        config=SimpleNamespace(features=SimpleNamespace(streaming=streaming)),
    )
    return QQBotService(plugin)


async def test_known_user_validation_and_delegation(monkeypatch: pytest.MonkeyPatch) -> None:
    list_users = AsyncMock(return_value=[{"openid": "u"}])
    get_user = AsyncMock(return_value={"openid": "u"})
    stats = AsyncMock(return_value={"total": 1, "c2c": 1, "group": 0})
    remove = AsyncMock(return_value=True)
    monkeypatch.setattr(service_module, "list_known_users", list_users)
    monkeypatch.setattr(service_module, "get_known_user", get_user)
    monkeypatch.setattr(service_module, "get_known_users_stats", stats)
    monkeypatch.setattr(service_module, "remove_known_user", remove)
    service = make_service()

    assert await service.list_known_users("c2c", 5) == [{"openid": "u"}]
    list_users.assert_awaited_once_with(account_id="default", user_type="c2c", sort_by_last_seen=True, limit=5)
    assert await service.get_known_user("c2c", "u") == {"openid": "u"}
    get_user.assert_awaited_once_with("default", "c2c", "u")
    assert await service.get_known_users_stats() == {"total": 1, "c2c": 1, "group": 0}
    assert await service.remove_known_user("group", "u") is True

    for invalid in ("bad", "", 1):
        with pytest.raises(ValueError):
            await service.list_known_users(invalid)  # type: ignore[arg-type]
    for invalid_limit in (-1, True, 1.5):
        with pytest.raises(ValueError):
            await service.list_known_users(limit=invalid_limit)  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        await service.get_known_user("c2c", "   ")


async def test_proactive_validation_and_missing_handler() -> None:
    service = make_service(adapter=None)
    assert await service.send_proactive_text("bad", "u", "text") == {
        "success": False,
        "error": "target_type 必须为 'user' 或 'group'",
    }
    assert (await service.send_proactive_text("user", " ", "text"))["success"] is False
    assert (await service.send_proactive_image("user", "u", " "))["success"] is False
    assert await service.send_proactive_text("user", "u", "text") == {
        "success": False,
        "error": "SendHandler 未初始化",
    }


async def test_proactive_delegates_to_handler() -> None:
    handler = SimpleNamespace(
        send_proactive_text=AsyncMock(return_value={"success": True, "message_id": "m"}),
        send_proactive_image=AsyncMock(return_value={"success": True, "message_id": "i"}),
    )
    service = make_service(adapter=SimpleNamespace(send_handler=handler))

    assert await service.send_proactive_text("group", "g", "hello") == {"success": True, "message_id": "m"}
    handler.send_proactive_text.assert_awaited_once_with("group", "g", "hello")
    assert await service.send_proactive_image("user", "u", "base64") == {"success": True, "message_id": "i"}


async def test_streaming_validation_and_source_contract() -> None:
    service = make_service(streaming=False)
    assert (await service.start_streaming("", "text"))["error"] == "user_openid 不能为空"
    assert (await service.start_streaming("u", " "))["error"] == "initial_text 不能为空"
    assert (await service.start_streaming("u", "text", event_id=1))["error"] == "event_id 必须为字符串"  # type: ignore[arg-type]
    assert (await service.start_streaming("u", "text", msg_id=1))["error"] == "msg_id 必须为字符串"  # type: ignore[arg-type]
    assert (
        await service.start_streaming("u", "text", event_id="event", msg_id="msg")
    )["error"] == "event_id 和 msg_id 不能同时提供"
    assert (await service.start_streaming("u", "text"))["error"] == "流式消息功能未启用"

    controller = object()
    handler = SimpleNamespace(
        send_stream=AsyncMock(
            return_value={"success": True, "controller": controller, "error": None}
        )
    )
    service = make_service(adapter=SimpleNamespace(send_handler=handler), streaming=True)

    for kwargs, expected in (
        ({"msg_id": " msg "}, {"event_id": "", "msg_id": "msg"}),
        ({"event_id": " event "}, {"event_id": "event", "msg_id": ""}),
        ({}, {"event_id": "", "msg_id": ""}),
    ):
        result = await service.start_streaming(" user ", " text ", **kwargs)
        assert result == {"success": True, "controller": controller, "error": None}
        handler.send_stream.assert_awaited_with(
            text=" text ",
            user_openid="user",
            **expected,
        )


async def test_streaming_failure_preserves_structured_error() -> None:
    structured_error = {
        "operation": "start",
        "code": "missing_stream_msg_id",
        "message": "QQ 流式首片响应缺少有效 id",
        "retryable": True,
        "status_code": None,
    }
    handler = SimpleNamespace(
        send_stream=AsyncMock(
            return_value={
                "success": False,
                "controller": None,
                "error": structured_error,
            }
        )
    )
    service = make_service(adapter=SimpleNamespace(send_handler=handler), streaming=True)
    result = await service.start_streaming("u", "text", msg_id="msg")
    assert result == {
        "success": False,
        "controller": None,
        "error": structured_error,
    }

    handler.send_stream = AsyncMock(side_effect=RuntimeError("failed"))
    assert (await service.start_streaming("u", "text"))["error"] == "流式会话启动失败"


async def test_status_paths() -> None:
    service = make_service()
    assert await service.get_status() == {"connected": False, "error": "适配器未初始化"}

    adapter = SimpleNamespace(platform="qq", send_handler=SimpleNamespace(env="sandbox"), gateway=None)
    service = make_service(adapter=adapter)
    assert await service.get_status() == {
        "connected": False,
        "bot_id": "",
        "bot_name": "",
        "platform": "qq",
        "env": "sandbox",
    }

    gateway = SimpleNamespace(is_connected=True, bot_user={"id": "bot", "username": "name"})
    adapter.gateway = gateway
    assert await service.get_status() == {
        "connected": True,
        "bot_id": "bot",
        "bot_name": "name",
        "platform": "qq",
        "env": "sandbox",
    }
