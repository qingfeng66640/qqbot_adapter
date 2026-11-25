"""附件下载、媒体上传与 SSRF 外部边界的离线回归测试。"""
from __future__ import annotations

import base64
import importlib
import json
import socket
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest

from src.kernel.concurrency import TaskManager

from ..src import ssrf_guard
from ..src.handlers import inbound, outbound
from ..src.handlers.inbound import MessageHandler
from ..src.handlers.outbound import SendHandler
from .test_coverage_media_task_scope import task_manager_scope

GIF = b"GIF89a-test"
GIF_BASE64 = base64.b64encode(GIF).decode()
PUBLIC_URL = "https://8.8.8.8/media"


@pytest.fixture(autouse=True)
async def media_tasks(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[TaskManager]:
    """在实际内联上传模块的依赖入口安装独立管理器。"""
    chunked = importlib.import_module(outbound.chunked_upload.__module__)
    async with task_manager_scope(monkeypatch, chunked) as manager:
        yield manager


@pytest.mark.parametrize(
    ("attachment", "segment_type"),
    [
        ({"content_type": "image/png"}, "image"),
        ({"content_type": "audio/silk"}, "voice"),
        ({"content_type": "application/octet-stream", "voice_wav_url": "https://8.8.8.8/voice.wav"}, "voice"),
        ({"content_type": "file", "filename": "PHOTO.PNG"}, "image"),
        ({"content_type": "file/image", "filename": "photo.jpg"}, "image"),
    ],
)
@pytest.mark.parametrize("outcome", ["success", "empty", "http_error", "network_error"])
async def test_attachment_download_and_url_fallback(
    attachment: dict[str, Any], segment_type: str, outcome: str,
) -> None:
    """各下载型附件在真实下载方法失败或无内容时保留原始 URL。"""
    requests: list[httpx.Request] = []

    def respond(request: httpx.Request) -> httpx.Response:
        """所有下载限定在离线 transport。"""
        requests.append(request)
        if outcome == "network_error":
            raise httpx.ReadError("interrupted", request=request)
        return httpx.Response(503 if outcome == "http_error" else 200, content=b"bytes" if outcome == "success" else b"")

    url = attachment.get("voice_wav_url", PUBLIC_URL)
    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        segments = await MessageHandler(client)._build_segments("", [{**attachment, "url": PUBLIC_URL}])
    expected = base64.b64encode(b"bytes").decode() if outcome == "success" else url
    assert segments == [{"type": segment_type, "data": expected}]
    assert len(requests) == 1
    assert str(requests[0].url) == url


async def test_attachment_metadata_and_missing_url_are_preserved() -> None:
    """无 URL 附件被跳过，视频和普通文件不被下载并保留大小。"""
    client = AsyncMock(spec=httpx.AsyncClient)
    segments = await MessageHandler(client)._build_segments("caption", [
        {"content_type": "image/png"},
        {"content_type": "video/mp4", "url": PUBLIC_URL, "size": 1572864},
        {"content_type": "file", "url": PUBLIC_URL, "size": 42},
    ])
    assert segments == [
        {"type": "text", "data": "caption"},
        {"type": "video", "data": {"url": PUBLIC_URL, "filename": "video.mp4", "size_mb": 1.5}},
        {"type": "file", "data": {"url": PUBLIC_URL, "filename": "unknown", "size": 42}},
    ]
    client.get.assert_not_awaited()


async def test_download_without_shared_client_uses_bounded_local_client(monkeypatch: pytest.MonkeyPatch) -> None:
    """独立客户端回退仍使用禁用环境代理的配置，并在退出时关闭。"""
    real_client = httpx.AsyncClient
    clients: list[httpx.AsyncClient] = []
    options: list[dict[str, Any]] = []

    def factory(**kwargs: Any) -> httpx.AsyncClient:
        """在 HTTP 构造边界安装 transport，不替换下载逻辑。"""
        options.append(kwargs)
        client = real_client(transport=httpx.MockTransport(lambda request: httpx.Response(200, content=b"local")), **kwargs)
        clients.append(client)
        return client

    monkeypatch.setattr(inbound.httpx, "AsyncClient", factory)
    assert await MessageHandler()._download_as_base64(PUBLIC_URL) == base64.b64encode(b"local").decode()
    assert options == [{"timeout": 30.0, "trust_env": False}]
    assert len(clients) == 1 and clients[0].is_closed


@pytest.mark.parametrize(
    ("addresses", "blocked"),
    [
        ([(socket.AF_INET, "8.8.8.8"), (socket.AF_INET6, "2606:4700:4700::1111")], False),
        ([(socket.AF_INET, "invalid-address"), (socket.AF_INET, "127.0.0.1")], True),
    ],
)
async def test_ssrf_real_resolver_adapter_checks_all_os_results(
    monkeypatch: pytest.MonkeyPatch, addresses: list[tuple[int, str]], blocked: bool,
) -> None:
    """仅替换 OS DNS 边界，覆盖真实线程包装、地址提取和坏地址处理。"""
    resolver = MagicMock(return_value=[(family, socket.SOCK_STREAM, 6, "", (address, 0)) for family, address in addresses])
    monkeypatch.setattr(ssrf_guard.socket, "getaddrinfo", resolver)
    assert await ssrf_guard.is_private_url("https://media.test/image") is blocked
    resolver.assert_called_once_with("media.test", None, socket.AF_UNSPEC)


@pytest.mark.parametrize("url", ["http://[broken", "https://[::1", "https://8.8.8.8:secret@127.0.0.1/image", "https://user:pass@[::ffff:10.0.0.1]/image"])
async def test_invalid_or_credential_disguised_private_url_never_reaches_http(url: str, token_provider: Any) -> None:
    """SSRF 判断依据真实 hostname，不能被凭据中的公网字样绕过。"""
    assert await ssrf_guard.is_private_url(url) is True
    client = AsyncMock(spec=httpx.AsyncClient)
    assert await MessageHandler(client)._download_as_base64(url) is None
    client.get.assert_not_awaited()
    handler = SendHandler(token_provider, client)
    result = await handler.send_proactive_image("user", "u", url)
    assert result["success"] is False
    client.post.assert_not_awaited()
    token_provider.ensure_token.assert_not_awaited()


@pytest.mark.parametrize(
    ("value", "file_type", "expected_error"),
    [
        ([], 1, "媒体数据格式不支持"),
        ({"url": 5}, 1, "媒体数据为空"),
        ({"data": " "}, 3, "媒体数据为空"),
        ("base64|", 3, "媒体 base64 数据为空"),
        ("ftp://server/file", 4, "媒体地址协议不支持"),
        ("data:image/png,no-base64", 1, "图片 data URI 必须使用 base64 编码"),
        ("data:image/png;base64", 1, "图片 data URI 必须使用 base64 编码"),
        ("base64|", 1, "图片数据为空"),
        ("aGVsbG8=", 1, "仅支持 GIF、JPEG、PNG 图片"),
        ("data:image/png;base64," + GIF_BASE64, 1, "图片 MIME 类型与实际内容不一致"),
    ],
)
def test_media_source_validation_reports_specific_error(value: Any, file_type: int, expected_error: str) -> None:
    """格式错误和协议错误区分反馈，不产生上传数据。"""
    assert outbound._normalize_media_source(value, file_type) == (None, False, expected_error)


@pytest.mark.parametrize("signature", [b"\x89PNG\r\n\x1a\n", b"\xff\xd8\xff", b"GIF"])
def test_supported_inline_image_signatures_and_dictionary_source(signature: bytes) -> None:
    """格式探测遍历 GIF/JPEG/PNG，字典 data 输入按同样规则解析。"""
    payload = base64.b64encode(signature + b"payload").decode()
    assert outbound._normalize_media_source({"url": "", "data": payload}, 1) == (payload, False, None)
    assert outbound._normalize_media_source("YWJj", 3) == ("YWJj", False, None)


def test_inline_image_size_limit_uses_decoded_size() -> None:
    """真实编码的数据超出上限时在任何上传前拒绝。"""
    payload = base64.b64encode(b"GIF" + b"x" * (outbound.MAX_INLINE_IMAGE_BYTES - 2)).decode()
    assert outbound._normalize_inline_image(payload) == (None, "图片数据超过大小限制")


@pytest.mark.parametrize("response_data", [[], {"file_info": None}, {"file_info": " "}])
@pytest.mark.parametrize("proactive", [False, True])
async def test_legacy_bad_upload_response_never_sends_media(token_provider: Any, response_data: Any, proactive: bool) -> None:
    """非法 JSON 对象或无效 file_info 必须阻止后续媒体发送。"""
    client = AsyncMock(spec=httpx.AsyncClient)
    client.post.return_value = httpx.Response(200, json=response_data, request=httpx.Request("POST", "https://api.test"))
    handler = SendHandler(token_provider, client, media_upload_mode="legacy")
    if proactive:
        assert await handler.send_proactive_image("user", "u", GIF_BASE64) == {"success": False, "error": "媒体上传失败"}
    else:
        assert await handler._send_media_message({}, "user", "u", GIF_BASE64, 1, "", "", False) is False
    assert client.post.await_count == 1
    assert client.post.await_args.args[0].endswith("/files")


@pytest.mark.parametrize("fallback_fails", [False, True])
async def test_failed_url_upload_attempts_real_text_fallback(token_provider: Any, fallback_fails: bool) -> None:
    """链接兜底成功也不能将媒体上传失败伪报为整体成功。"""
    client = AsyncMock(spec=httpx.AsyncClient)
    request = httpx.Request("POST", "https://api.test")
    client.post.side_effect = [
        httpx.Response(503, request=request),
        httpx.Response(503 if fallback_fails else 200, request=request, json={}),
    ]
    handler = SendHandler(token_provider, client, retry_max_attempts=0)
    assert await handler._send_media_message({}, "group", "g", PUBLIC_URL, 1, "reply", "", True) is False
    assert client.post.await_count == 2
    fallback = client.post.await_args.kwargs["json"]
    assert fallback["content"] == f"📎 {PUBLIC_URL}"
    assert fallback["msg_id"] == "reply"
    remaining = 5 if fallback_fails else 4
    assert handler._reply_limiter.check("group", "g", "reply", 5) == (True, remaining, None)


@pytest.mark.parametrize("expired", [False, True])
async def test_media_reply_records_quota_only_for_fresh_reference(token_provider: Any, expired: bool) -> None:
    """上传后的最终媒体请求重新检查时效，成功被动回复才记次数。"""
    client = AsyncMock(spec=httpx.AsyncClient)
    request = httpx.Request("POST", "https://api.test")
    client.post.side_effect = [httpx.Response(200, request=request, json={"file_info": "ready"}), httpx.Response(200, request=request, json={})]
    handler = SendHandler(token_provider, client, media_upload_mode="legacy")
    assert await handler._send_media_message({}, "group", "g", GIF_BASE64, 1, "msg", "2000-01-01T00:00:00Z" if expired else "", True) is True
    body = client.post.await_args.kwargs["json"]
    assert body["media"] == {"file_info": "ready"}
    assert body["content"] == ""
    assert ("msg_id" in body) is not expired
    assert handler._reply_limiter.check("group", "g", "msg", 5) == (True, 5 if expired else 4, None)


@pytest.mark.parametrize("proactive", [False, True])
@pytest.mark.parametrize("outcome", ["success", "missing_info", "daily_limit", "prepare_error"])
async def test_inline_chunked_runs_full_upload_and_cleans_temporary_file(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, token_provider: Any, proactive: bool, outcome: str,
) -> None:
    """内联媒体真实落盘/分片/完成后发送；所有失败也清理本地文件。"""
    monkeypatch.setattr(outbound.tempfile, "tempdir", str(tmp_path))
    requests: list[httpx.Request] = []
    observed_files: list[Path] = []

    def respond(request: httpx.Request) -> httpx.Response:
        """在远端边界观察实际临时内容，并返回协议成功或错误。"""
        requests.append(request)
        if request.url.path.endswith("upload_prepare"):
            files = list(tmp_path.glob("qqbot_media_*"))
            assert len(files) == 1 and files[0].read_bytes() == GIF
            observed_files.extend(files)
            if outcome in {"daily_limit", "prepare_error"}:
                return httpx.Response(400, json={"code": 40093002 if outcome == "daily_limit" else 40001, "message": "rejected"})
            return httpx.Response(200, json={"upload_id": "id", "block_size": len(GIF), "parts": [{"index": 0, "presigned_url": "https://cos.test/part"}]})
        if request.method == "PUT":
            assert request.content == GIF
            assert "Authorization" not in request.headers
        if request.url.path.endswith("/files"):
            return httpx.Response(200, json={"file_info": " " if outcome == "missing_info" else "ready"})
        return httpx.Response(200, json={"id": " sent ", "ext_info": {"ref_idx": " ref "}})

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        handler = SendHandler(token_provider, client)
        if proactive:
            result = await handler.send_proactive_image("user", "u", GIF_BASE64)
            assert result == ({"success": True, "message_id": "sent", "ref_idx": "ref"} if outcome == "success" else {"success": False, "error": "媒体上传失败"})
        else:
            assert await handler._send_media_message({}, "user", "u", GIF_BASE64, 1, "", "", False) is (outcome == "success")
    assert len(observed_files) == 1
    assert not observed_files[0].exists()
    sends = [request for request in requests if request.url.path.endswith("/messages")]
    assert len(sends) == (1 if outcome == "success" else 0)
    if sends:
        body = json.loads(sends[0].content)
        assert body["media"] == {"file_info": "ready"}
        assert "content" not in body


async def test_inline_cleanup_permission_error_keeps_original_upload_result(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, token_provider: Any,
) -> None:
    """临时文件清理权限错误仅告警，不覆盖上传失败结果。"""
    monkeypatch.setattr(outbound.tempfile, "tempdir", str(tmp_path))
    remove = MagicMock(side_effect=PermissionError("locked"))
    logger = MagicMock()
    monkeypatch.setattr(outbound.os, "remove", remove)
    monkeypatch.setattr(outbound, "logger", logger)
    client = AsyncMock(spec=httpx.AsyncClient)
    client.post.side_effect = httpx.ConnectError("prepare unavailable")
    handler = SendHandler(token_provider, client)
    assert await handler._upload_inline_base64_chunked("user", "u", GIF_BASE64, 1) is None
    remove.assert_called_once()
    retained = Path(remove.call_args.args[0])
    assert retained.parent == tmp_path and retained.read_bytes() == GIF
    assert any("临时媒体文件清理失败" in item.args[0] for item in logger.warning.call_args_list)


async def test_inline_invalid_base64_fails_before_tempfile_creation(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, token_provider: Any) -> None:
    """非图片媒体的非法 base64 到达落盘边界时安全失败，无残留文件。"""
    monkeypatch.setattr(outbound.tempfile, "tempdir", str(tmp_path))
    client = AsyncMock(spec=httpx.AsyncClient)
    handler = SendHandler(token_provider, client)
    assert await handler._send_media_message({}, "user", "u", "base64|a", 3, "", "", False) is False
    assert list(tmp_path.iterdir()) == []
    client.post.assert_not_awaited()


async def test_proactive_legacy_image_success_and_invalid_input(token_provider: Any) -> None:
    """主动 C2C 内联图片使用 file_data，无效输入和网络异常返回结构化失败。"""
    client = AsyncMock(spec=httpx.AsyncClient)
    request = httpx.Request("POST", "https://api.test")
    client.post.side_effect = [httpx.Response(200, request=request, json={"file_info": "ready"}), httpx.Response(200, request=request, json={"id": "m"})]
    handler = SendHandler(token_provider, client, media_upload_mode="legacy", retry_max_attempts=0)
    assert await handler.send_proactive_image("user", "u", GIF_BASE64) == {"success": True, "message_id": "m", "ref_idx": ""}
    assert client.post.await_args_list[0].kwargs["json"]["file_data"] == GIF_BASE64
    assert "content" not in client.post.await_args.kwargs["json"]
    assert await handler.send_proactive_image("user", "u", "not-base64") == {"success": False, "error": "图片数据无效"}
    assert client.post.await_count == 2
    client.post.side_effect = httpx.ConnectError("network contains private details")
    assert await handler.send_proactive_image("user", "u", GIF_BASE64) == {"success": False, "error": "网络错误"}
