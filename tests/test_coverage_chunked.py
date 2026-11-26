"""分片上传的真实协议、文件边界与 HTTP 失败回归测试。"""
from __future__ import annotations

import importlib
from typing import Any
from unittest.mock import AsyncMock, call

import httpx
import pytest

chunked = importlib.import_module("plugins.qqbot_adapter.src.messaging.chunked_upload")
BASE_URL = "https://api.test"


@pytest.mark.parametrize(
    ("size", "expected"),
    [(0, "0 B"), (1024, "1.0 KB"), (1024**2, "1.0 MB"), (1024**3, "1.0 GB")],
)
def test_human_file_size_boundaries(size: int, expected: str) -> None:
    """单位切换处保留正确数值。"""
    assert chunked._format_file_size(size) == expected


@pytest.mark.parametrize(
    ("file_type", "expected"),
    [(1, 30), (2, 100), (3, 30), (4, 50), (99, 50)],
)
def test_upload_size_policy(file_type: int, expected: int) -> None:
    """未知文件类型沿用普通文件上限。"""
    assert chunked._get_max_upload_size(file_type) == expected * 1024**2


@pytest.mark.parametrize("method", ["POST", "GET", "PATCH"])
@pytest.mark.parametrize("empty", [False, True])
async def test_api_request_routes_method_and_decodes_body(method: str, empty: bool) -> None:
    """三个 HTTP 分派分支均通过 httpx transport，不替换协议方法。"""
    requests: list[httpx.Request] = []

    def respond(request: httpx.Request) -> httpx.Response:
        """记录真实编码后的请求并返回 JSON 或无内容响应。"""
        requests.append(request)
        return httpx.Response(204) if empty else httpx.Response(200, json={"ok": True})

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        result = await chunked._api_request(
            BASE_URL, "secret", method, "/resource", client, {"part": 3}, timeout=7.0,
        )
    assert result == ({} if empty else {"ok": True})
    assert len(requests) == 1
    request = requests[0]
    assert request.method == method
    assert request.url.path == "/resource"
    assert request.headers["Authorization"] == "QQBot secret"
    assert request.extensions["timeout"]["read"] == 7.0
    assert request.content == (b"" if method == "GET" else b'{"part":3}')


@pytest.mark.parametrize(
    ("status", "data", "biz_code", "message"),
    [
        (400, {"code": 123, "message": "bad part"}, 123, "bad part"),
        (429, {"err_code": 456, "message": "limited"}, 456, "limited"),
        (503, None, None, "upstream unavailable"),
    ],
)
async def test_api_error_retains_status_path_and_business_code(
    status: int, data: dict[str, Any] | None, biz_code: int | None, message: str,
) -> None:
    """JSON 业务错误与非 JSON 网关错误都保留可诊断字段。"""
    def respond(request: httpx.Request) -> httpx.Response:
        """提供 HTTP 错误边界。"""
        return httpx.Response(status, json=data) if data else httpx.Response(status, text=message)

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        with pytest.raises(chunked.ApiError) as raised:
            await chunked._api_request(BASE_URL, "token", "POST", "/part", client)
    assert raised.value.status == status
    assert raised.value.path == "/part"
    assert raised.value.biz_code == biz_code
    assert str(raised.value) == message


async def test_api_unauthorized_does_not_masquerade_as_business_error() -> None:
    """分片底层明确向调用方报告 token 过期。"""
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda request: httpx.Response(401)),
    ) as client:
        with pytest.raises(RuntimeError, match="Token 已过期"):
            await chunked._api_request(BASE_URL, "old", "GET", "/part", client)


@pytest.mark.parametrize("operation", ["finish", "complete"])
@pytest.mark.parametrize("exhaust", [False, True])
async def test_finish_and_complete_retry_status_errors(
    monkeypatch: pytest.MonkeyPatch, operation: str, exhaust: bool,
) -> None:
    """通知与完成请求重试保留相同上传身份且应用各自退避。"""
    sleep = AsyncMock()
    monkeypatch.setattr(chunked.asyncio, "sleep", sleep)
    requests: list[httpx.Request] = []

    def respond(request: httpx.Request) -> httpx.Response:
        """记录失败与恢复的请求。"""
        requests.append(request)
        if exhaust or len(requests) < 3:
            return httpx.Response(503, json={"code": 50001, "message": "busy"})
        return httpx.Response(200, json={"file_info": "complete-info"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        if operation == "finish":
            coro = chunked._upload_part_finish(
                BASE_URL, "token", "group", "g", "upload", 2, 3, "md5", client,
            )
        else:
            coro = chunked._complete_upload(
                BASE_URL, "token", "user", "u", "upload", 1, "synthetic.png", client,
            )
        if exhaust:
            with pytest.raises(chunked.ApiError) as raised:
                await coro
            assert raised.value.status == 503
            assert raised.value.biz_code == 50001
        else:
            result = await coro
            assert result == (None if operation == "finish" else {"file_info": "complete-info"})
    assert len(requests) == 3
    assert len({request.content for request in requests}) == 1
    expected_path = "/v2/groups/g/upload_part_finish" if operation == "finish" else "/v2/users/u/files"
    assert all(request.url.path == expected_path for request in requests)
    base = 1.0 if operation == "finish" else 2.0
    assert sleep.await_args_list == [call(base), call(base * 2)]


async def test_complete_retries_network_but_part_finish_propagates_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """两类重试策略不同：分片通知仅重试 ApiError。"""
    sleep = AsyncMock()
    monkeypatch.setattr(chunked.asyncio, "sleep", sleep)
    client = AsyncMock(spec=httpx.AsyncClient)
    error = httpx.ConnectError("offline")
    client.post.side_effect = error
    with pytest.raises(httpx.ConnectError) as raised:
        await chunked._upload_part_finish(BASE_URL, "t", "user", "u", "id", 0, 2, "md5", client)
    assert raised.value is error
    assert client.post.await_count == 1
    sleep.assert_not_awaited()
    client.post.reset_mock()
    with pytest.raises(httpx.ConnectError) as raised:
        await chunked._complete_upload(
            BASE_URL, "t", "group", "g", "id", 4, "synthetic.bin", client,
        )
    assert raised.value is error
    assert client.post.await_count == 3
    assert sleep.await_args_list == [call(2.0), call(4.0)]
