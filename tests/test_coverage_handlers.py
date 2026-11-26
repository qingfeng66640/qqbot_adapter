"""QQ 入站门控、出站协议及被动回复边界的离线覆盖测试。"""
from __future__ import annotations

import asyncio
import base64
from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock, call

import httpx
import pytest

from ..src.handlers import inbound, outbound
from ..src.handlers.inbound import MessageHandler
from ..src.handlers.outbound import SendHandler
from .test_coverage_media_task_scope import task_manager_scope


@pytest.fixture
def isolated_users(monkeypatch: pytest.MonkeyPatch) -> tuple[AsyncMock, AsyncMock]:
    """仅隔离已知用户持久化边界，不接触运行目录的用户数据。"""
    record = AsyncMock()
    nickname = AsyncMock(return_value="")
    monkeypatch.setattr(inbound, "record_known_user", record)
    monkeypatch.setattr(inbound, "get_user_nickname", nickname)
    return record, nickname


def _response(status: int = 200, data: Any = None) -> httpx.Response:
    """构建带请求上下文的真实 httpx 响应。"""
    return httpx.Response(status, json=data, request=httpx.Request("POST", "https://api.test/messages"))


def _sender(token_provider: Any, **options: Any) -> tuple[SendHandler, AsyncMock]:
    """只替换 HTTP 客户端，保留全部发送实现。"""
    client = AsyncMock(spec=httpx.AsyncClient)
    client.post.return_value = _response(200, {"id": "sent"})
    handler = SendHandler(token_provider, client, **options)
    return handler, client


@pytest.mark.parametrize(
    ("face_id", "extension", "expected"),
    [
        ("1", "%%%", "[QQ表情2#1]"),
        ("0", "", "[QQ表情]"),
        ("", "", "[QQ表情]"),
        ("7", base64.b64encode(b'{"text":"  "}').decode(), "[QQ表情2#7]"),
        ("0", base64.b64encode(b"[]").decode(), "[QQ表情]"),
    ],
)
def test_face_markers_fall_back_without_losing_surrounding_text(
    face_id: str, extension: str, expected: str,
) -> None:
    """非法扩展、空描述与缺省表情仍保留可读占位。"""
    text = f'before <faceType=2,faceId="{face_id}",ext="{extension}"> after'
    assert MessageHandler._sanitize_content(text) == f"before {expected} after"


def test_mentions_quotes_aliases_and_reference_edge_values(features: SimpleNamespace) -> None:
    """过滤坏昵称映射、空引用索引，并保留无法识别的提及。"""
    handler = MessageHandler()
    assert handler._replace_mentions("<@ABC> <@DEF>", [{}, {"member_openid": "ABC"}]) == "@<ABC：ABC> <@DEF>"
    assert handler._prepend_quote_content("", [{"author": {"username": ""}}]) == "「引用未知用户的消息：[非文本消息]」"
    features.user_alias_map = [None, 1, "bad", " :name", "openid: ", " A : B:C "]
    assert handler._parse_alias_map(features) == {"A": "B:C"}
    assert inbound._extract_message_ref_idx({"message_scene": {"ext": ["msg_idx= ", "msg_idx= ref "]}}) == "ref"


@pytest.mark.parametrize("event", ["FRIEND_ADD", "GROUP_ADD_ROBOT", "FUTURE_EVENT"])
@pytest.mark.parametrize("debug", [False, True])
async def test_non_message_dispatch_log_levels(
    monkeypatch: pytest.MonkeyPatch, features: SimpleNamespace, event: str, debug: bool,
) -> None:
    """未知事件仅在显式开启原始日志时提升到 info。"""
    logger = MagicMock()
    monkeypatch.setattr(inbound, "logger", logger)
    features.debug_log_raw_payload = debug
    assert await MessageHandler().convert(event, {"trace": "test"}, "qq", features) is None
    if event == "FUTURE_EVENT" and not debug:
        logger.debug.assert_called_once()
        logger.info.assert_not_called()
    else:
        logger.info.assert_called_once()
        logger.debug.assert_not_called()


@pytest.mark.parametrize(
    ("option", "value"),
    [
        ("enable_group_message", False),
        ("ban_user_id", ["member"]),
        ("group_list", ["group"]),
        ("ignore_other_mentions", True),
    ],
)
async def test_group_dispatch_rejections_do_not_build_envelope(
    features: SimpleNamespace, isolated_users: tuple[AsyncMock, AsyncMock], option: str, value: Any,
) -> None:
    """真实转换链中禁用、封禁、群黑名单与他人提及均拒绝消息。"""
    features.require_mention = False
    setattr(features, option, value)
    payload = {
        "id": "m", "group_openid": "group", "author": {"member_openid": "member"},
        "content": "hello", "mentions": [{"id": "other"}],
    }
    assert await MessageHandler().convert("GROUP_MESSAGE_CREATE", payload, "qq", features) is None
    isolated_users[0].assert_awaited_once_with("default", "group", "member", "", "group")


async def test_disabled_group_without_member_does_not_record_user(
    features: SimpleNamespace, isolated_users: tuple[AsyncMock, AsyncMock],
) -> None:
    """没有成员标识时不写用户记录，关闭群功能后立即返回。"""
    features.enable_group_message = False
    assert await MessageHandler().convert("GROUP_MESSAGE_CREATE", {}, "qq", features) is None
    isolated_users[0].assert_not_awaited()


async def test_c2c_fallback_nickname_and_debug_payload(
    monkeypatch: pytest.MonkeyPatch, features: SimpleNamespace,
    isolated_users: tuple[AsyncMock, AsyncMock],
) -> None:
    """查不到昵称时按 openid 前缀回退，调试日志由配置显式控制。"""
    logger = MagicMock()
    monkeypatch.setattr(inbound, "logger", logger)
    features.debug_log_raw_payload = True
    envelope = await MessageHandler().convert(
        "C2C_MESSAGE_CREATE", {"id": "m", "author": {"user_openid": "1234567890"}, "content": "hi"},
        "qq", features, "account",
    )
    assert envelope is not None
    assert envelope["message_info"]["user_info"]["user_nickname"] == "QQ用户_12345678"
    isolated_users[1].assert_awaited_once_with("account", "1234567890", {})
    assert any("payload_fields=" in args.args[0] for args in logger.info.call_args_list)
    assert all("1234567890" not in args.args[0] for args in logger.info.call_args_list)


@pytest.mark.parametrize("event", ["GROUP_JOIN_REQUEST", "INTERACTION_CREATE"])
@pytest.mark.parametrize("payload", [None, [], "invalid"])
async def test_non_object_events_are_rejected_without_publishing(
    monkeypatch: pytest.MonkeyPatch, features: SimpleNamespace, event: str, payload: Any,
) -> None:
    """官方事件体不是对象时不得产生业务事件。"""
    bus = MagicMock(publish=AsyncMock())
    monkeypatch.setattr(inbound, "get_event_bus", lambda: bus)
    assert await MessageHandler().convert(event, payload, "qq", features) is None
    bus.publish.assert_not_awaited()


async def test_interaction_invalid_target_and_join_optional_fields(
    monkeypatch: pytest.MonkeyPatch, features: SimpleNamespace,
) -> None:
    """场景存在但用户类型错误时不虚构目标；可选问答字段按类型归一化。"""
    bus = MagicMock(publish=AsyncMock())
    bus.get_subscribers.return_value = [object()]
    monkeypatch.setattr(inbound, "get_event_bus", lambda: bus)
    handler = MessageHandler()
    await handler.convert("INTERACTION_CREATE", {"id": "e", "scene": "c2c", "user_openid": 123}, "qq", features)
    params = bus.publish.await_args.args[1]
    assert params["target_type"] == "user"
    assert params["target_id"] == params["operator_openid"] == ""
    await handler.convert("GROUP_JOIN_REQUEST", {
        "group_openid": "g", "member_openid": "m", "join_request_id": "j",
        "verify_info": {"review_qa_list": [{"question": 1, "answer": None}]},
        "auto_approved": {"strategy_id": 1},
    }, "qq", features)
    params = bus.publish.await_args.args[1]
    assert params["verify_info"]["review_qa_list"] == [{"question": "", "answer": ""}]
    assert params["auto_approved"] == {"strategy_id": ""}


@pytest.mark.parametrize("message_info", [{}, {"group_info": {"group_name": "no id"}}, {"user_info": {"nickname": "no id"}}])
async def test_send_rejects_missing_target_before_token_lookup(token_provider: Any, message_info: dict[str, Any]) -> None:
    """缺少有效目标不触发网络或凭据请求。"""
    handler, client = _sender(token_provider)
    assert await handler.send({"message_info": message_info, "message_segment": {"type": "text", "data": "hello"}}) is False
    token_provider.ensure_token.assert_not_awaited()
    client.post.assert_not_awaited()


async def test_send_catches_token_failure_and_skips_unsupported_group_files(token_provider: Any) -> None:
    """外部 token 失败成为整体失败，群文件限制不调用上传。"""
    handler, client = _sender(token_provider)
    envelope = {"message_info": {"user_info": {"user_id": "u"}}, "message_segment": {"type": "text", "data": "hello"}}
    token_provider.ensure_token.side_effect = RuntimeError("token unavailable")
    assert await handler.send(envelope) is False
    client.post.assert_not_awaited()
    token_provider.ensure_token.side_effect = None
    assert await handler.send({
        "message_info": {"group_info": {"group_id": "g"}},
        "message_segment": [{"type": "file", "data": "base64|YQ=="}, {"type": "unknown"}],
        "metadata": None,
    }) is True
    client.post.assert_not_awaited()
    assert await handler._send_text_message({}, "user", "u", "", "m", "", True) is True
    client.post.assert_not_awaited()


@pytest.mark.parametrize("debug", [False, True])
async def test_post_401_logs_optionally_refreshes_and_preserves_headers(
    monkeypatch: pytest.MonkeyPatch, token_provider: Any, debug: bool,
) -> None:
    """401 的独立重试不污染调用方 headers，只有开启日志才记录请求体。"""
    logger = MagicMock()
    monkeypatch.setattr(outbound, "logger", logger)
    handler, client = _sender(token_provider, debug_log_outbound_payload=debug)
    token_provider.access_token = "fresh"
    client.post.side_effect = [_response(401, {}), _response(200, {"id": "ok"})]
    headers = {"Authorization": "QQBot old", "X-Test": "kept"}
    assert await handler.post_api("https://api.test/messages", headers, {"content": "test"}) == {"id": "ok"}
    assert headers == {"Authorization": "QQBot old", "X-Test": "kept"}
    assert client.post.await_args.kwargs["headers"] == {"Authorization": "QQBot fresh", "X-Test": "kept"}
    token_provider.fetch_token.assert_awaited_once()
    assert logger.debug.call_count == (2 if debug else 0)


@pytest.mark.parametrize("status", [401, 429, 503])
async def test_post_http_errors_do_not_use_network_retry_budget(
    monkeypatch: pytest.MonkeyPatch, token_provider: Any, status: int,
) -> None:
    """重复 401 只刷新一次；429 不记录敏感响应体且所有状态错误不退避。"""
    logger = MagicMock()
    sleep = AsyncMock()
    monkeypatch.setattr(outbound, "logger", logger)
    monkeypatch.setattr(outbound.asyncio, "sleep", sleep)
    handler, client = _sender(token_provider)
    client.post.return_value = _response(status, {"message": "secret-trace"})
    with pytest.raises(httpx.HTTPStatusError) as raised:
        await handler.post_api("https://api.test/messages", {}, {})
    assert raised.value.response.status_code == status
    assert client.post.await_count == (2 if status == 401 else 1)
    sleep.assert_not_awaited()
    if status == 429:
        logger.error.assert_not_called()
        assert "secret-trace" not in str(logger.warning.call_args_list)


async def test_post_unread_error_body_preserves_http_error(token_provider: Any) -> None:
    """HTTP 边界返回未消费的错误流时，日志读取失败不掩盖状态异常。"""
    handler, client = _sender(token_provider)
    response = httpx.Response(500, stream=httpx.ByteStream(b"unread"), request=httpx.Request("POST", "https://api.test"))
    client.post.return_value = response
    with pytest.raises(httpx.HTTPStatusError) as raised:
        await handler.post_api("https://api.test", {}, {})
    assert raised.value.response is response
    assert client.post.await_count == 1
    response.close()


@pytest.mark.parametrize("retries", [0, 2])
async def test_post_network_retry_exhaustion_uses_backoff_and_last_exception(
    monkeypatch: pytest.MonkeyPatch, token_provider: Any, retries: int,
) -> None:
    """网络失败耗尽不返回空成功，抖动与最大退避按配置应用。"""
    sleep = AsyncMock()
    monkeypatch.setattr(outbound.asyncio, "sleep", sleep)
    monkeypatch.setattr(outbound.random, "random", lambda: 1.0)
    handler, client = _sender(token_provider, retry_max_attempts=retries, retry_backoff_base=1.0, retry_backoff_max=1.5, retry_jitter=0.5)
    errors = [httpx.ConnectError(f"network-{index}") for index in range(retries + 1)]
    client.post.side_effect = errors
    with pytest.raises(httpx.ConnectError) as raised:
        await handler.post_api("https://api.test", {}, {})
    assert raised.value is errors[-1]
    assert client.post.await_count == retries + 1
    assert sleep.await_args_list == ([] if retries == 0 else [call(1.5), call(2.25)])


def test_retry_delay_floor_and_passive_policy_edges(monkeypatch: pytest.MonkeyPatch, token_provider: Any) -> None:
    """配置值经边界限制，未知场景或未选择被动回复不携带 msg_id。"""
    monkeypatch.setattr(outbound.random, "random", lambda: 0.0)
    handler, _client = _sender(token_provider, retry_backoff_base=0.001, retry_jitter=0.5)
    assert handler._compute_retry_delay(0) == 0.1
    assert handler._should_use_passive_reply("msg", True) is True
    assert handler._can_passive_reply("guild", "msg", "") is False
    assert handler._should_attach_msg_id("user", "u", "", "", True) is False
    assert handler._should_attach_msg_id("user", "u", "msg", "", False) is False
    assert handler._can_passive_reply("user", "msg", "not-a-date") is True
    naive_now = datetime.now(timezone.utc).replace(tzinfo=None).isoformat()
    assert handler._can_passive_reply("user", "msg", naive_now) is True


def test_reply_limiter_evicts_oldest_capacity_and_expired_records(monkeypatch: pytest.MonkeyPatch) -> None:
    """容量超限删除最旧的 20%，过期后首次回复获得完整额度。"""
    now = 1000.0
    monkeypatch.setattr(outbound.time, "time", lambda: now)
    limiter = outbound._ReplyLimiter()
    limit = outbound.REPLY_LIMITER_MAX_RECORDS
    limiter._records = {("user", "u", str(index)): (1, float(index) / 100) for index in range(limit + 1)}
    assert limiter.check("user", "u", "new", 4) == (True, 4, None)
    removed = (limit + 1) // 5
    assert len(limiter._records) == limit + 1 - removed
    assert ("user", "u", str(removed - 1)) not in limiter._records
    assert ("user", "u", str(removed)) in limiter._records
    now = 10000.0
    limiter.record("user", "u", "new")
    assert limiter._records == {("user", "u", "new"): (1, now)}


async def test_passive_lock_with_real_send_keeps_quota_and_failure_does_not_consume(
    token_provider: Any, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """首个 HTTP 被阻塞时，其余发送必须等待真实锁，失败请求不占额度。"""
    handler, client = _sender(token_provider, retry_max_attempts=0)
    assert handler._passive_reply_lock("user", "u", "msg") is handler._passive_reply_lock("user", "u", "msg")
    client.post.side_effect = httpx.ConnectError("offline")
    with pytest.raises(httpx.ConnectError):
        await handler._send_text_message({}, "user", "u", "fail", "msg", "", True)
    assert handler._reply_limiter.check("user", "u", "msg", 4) == (True, 4, None)
    client.post.reset_mock()
    start_sends = asyncio.Event()
    all_started = asyncio.Event()
    first_request = asyncio.Event()
    release_first = asyncio.Event()
    entered_senders: set[int] = set()
    bodies: list[dict[str, Any]] = []

    async def post(*args: Any, **kwargs: Any) -> httpx.Response:
        """在首个实际 HTTP 边界挂起，后续请求只记录真实到达情况。"""
        bodies.append(dict(kwargs["json"]))
        if len(bodies) == 1:
            first_request.set()
            await release_first.wait()
        return _response(200, {})

    async def send(index: int) -> bool:
        """六个发送在同一屏障放行，并标记已进入发送流程。"""
        await start_sends.wait()
        entered_senders.add(index)
        if len(entered_senders) == 6:
            all_started.set()
        return await handler._send_text_message(
            {}, "user", "u", f"text-{index}", "msg", "", True,
        )

    client.post.side_effect = post
    async with task_manager_scope(monkeypatch) as manager:
        infos = [manager.create_task(send(index), name=f"coverage_passive_{index}") for index in range(6)]
        tasks = [info.task for info in infos if info.task is not None]
        assert len(tasks) == 6
        try:
            start_sends.set()
            await asyncio.wait_for(all_started.wait(), timeout=2)
            await asyncio.wait_for(first_request.wait(), timeout=2)
            assert entered_senders == set(range(6))
            assert client.post.await_count == 1
            assert len(bodies) == 1 and bodies[0]["msg_id"] == "msg"
            assert all(not task.done() for task in tasks)
            assert handler._reply_limiter.check("user", "u", "msg", 4) == (True, 4, None)
            release_first.set()
            results = await asyncio.wait_for(asyncio.gather(*tasks), timeout=2)
        finally:
            release_first.set()
        assert results == [True] * 6
        assert len(bodies) == 6
        assert sum(body.get("msg_id") == "msg" for body in bodies) == 4
        assert sum("msg_id" not in body for body in bodies) == 2
        assert len({body["msg_seq"] for body in bodies}) == 6
        assert handler._reply_limiter.check("user", "u", "msg", 4) == (False, 0, "limit_exceeded")


@pytest.mark.parametrize(
    ("message", "expected"),
    [("token=secret", "token 获取失败"), ("429 trace", "QQ API 限频"), ("timed out", "请求超时"), ("DNS secret", "网络错误"), ("unknown sensitive details", "发送失败")],
)
async def test_proactive_error_is_sanitized_at_public_boundary(token_provider: Any, message: str, expected: str) -> None:
    """底层错误的凭据、内部目标等文本不能作为服务公开错误返回。"""
    handler, client = _sender(token_provider)
    token_provider.ensure_token.side_effect = RuntimeError(message)
    assert await handler.send_proactive_text("group", "g", "hello") == {"success": False, "error": expected}
    client.post.assert_not_awaited()


async def test_public_accessors_and_group_proactive_text(token_provider: Any) -> None:
    """公共访问器与群主动发送复用真实 token/POST 路径。"""
    handler, client = _sender(token_provider, env="production", bot_name="CoverageBot")
    assert handler.env == "production"
    assert handler.bot_name == "CoverageBot"
    assert await handler.get_token() == "token-1"
    client.post.return_value = _response(200, ["not an object"])
    assert await handler.send_proactive_text("group", "g", "hello") == {"success": True, "message_id": "", "ref_idx": ""}
    assert client.post.await_args.args[0].endswith("/v2/groups/g/messages")
    assert "msg_id" not in client.post.await_args.kwargs["json"]
