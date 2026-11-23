"""分片准备响应的副作用前校验与合法布局回归。"""
from __future__ import annotations

import asyncio
import importlib
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import httpx
import pytest

from src.kernel.concurrency import TaskManager

chunked = importlib.import_module("plugins.qqbot_adapter.src.messaging.chunked_upload")


@pytest.fixture
async def scoped_tasks(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[TaskManager]:
    """只清理本用例创建的上传任务及进程池。"""
    manager = TaskManager(process_workers=1)
    monkeypatch.setattr(chunked, "get_task_manager", lambda: manager)
    try:
        yield manager
    finally:
        tasks = [info.task for info in manager.get_all_tasks() if info.task is not None]
        for task in tasks:
            if not task.done():
                task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        manager.cleanup_tasks()
        manager.shutdown_process_pool(wait=True, cancel_futures=True)


def prepare_response() -> dict[str, Any]:
    """给出五字节合成文件的两片准备响应。"""
    return {
        "upload_id": "upload",
        "block_size": "4",
        "parts": [
            {"index": 0, "presigned_url": "https://cos.test/zero?sign=DO-NOT-LOG"},
            {"index": 1, "presigned_url": "https://cos.test/one?sign=DO-NOT-LOG"},
        ],
    }


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("block_size", 0), ("block_size", -1), ("block_size", None),
        ("block_size", "invalid"), ("block_size", 1.5), ("block_size", True),
        ("upload_id", None), ("upload_id", 123), ("upload_id", "   "),
        ("parts", None), ("parts", {}), ("parts", "invalid"), ("parts", []),
        ("parts", [None]), ("parts", [[]]),
        ("index", None), ("index", True), ("index", 0.5), ("index", -1),
        ("index", "bad"), ("index", 9),
        ("presigned_url", None), ("presigned_url", 123),
        ("presigned_url", ""), ("presigned_url", "   "),
        ("presigned_url", "https://cos.test:BAD/one?sign=DO-NOT-LOG"),
        ("presigned_url", "https://cos.test:70000/one?sign=DO-NOT-LOG"),
        ("presigned_url", "https://cos.test:0/one?sign=DO-NOT-LOG"),
        ("presigned_url", "https://?sign=DO-NOT-LOG"),
        ("presigned_url", "/relative?sign=DO-NOT-LOG"),
        ("presigned_url", "ftp://cos.test/one?sign=DO-NOT-LOG"),
        ("duplicate", 0), ("missing_index", None),
    ],
)
async def test_invalid_prepare_has_no_upload_side_effects(
    tmp_path: Path, scoped_tasks: TaskManager, field: str, value: Any,
) -> None:
    """所有分片先校验，异常响应不能发 PUT、finish 或 merge。"""
    path = tmp_path / "synthetic.bin"
    path.write_bytes(b"abcde")
    response = prepare_response()
    if field == "duplicate":
        response["parts"][1]["index"] = value
    elif field == "missing_index":
        response["parts"][0].pop("index")
    elif field in {"index", "presigned_url"}:
        response["parts"][1][field] = value
    else:
        response[field] = value
    requests: list[httpx.Request] = []

    def respond(request: httpx.Request) -> httpx.Response:
        """离线传输层保留调用证据，不调用 QQ 或 COS。"""
        requests.append(request)
        if request.url.path.endswith("/upload_prepare"):
            return httpx.Response(200, json=response)
        return httpx.Response(200, json={"file_info": "ok"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        with pytest.raises(RuntimeError, match="upload_prepare") as raised:
            await chunked.chunked_upload(
                "https://api.test", AsyncMock(return_value="token"),
                "user", "test-user", str(path), 4, client,
            )
    assert "DO-NOT-LOG" not in str(raised.value)
    assert [(request.method, request.url.path) for request in requests] == [
        ("POST", "/v2/users/test-user/upload_prepare"),
    ]


@pytest.mark.parametrize(
    "url",
    [
        "https://cos.test/one?sign=a%2Bb%2Fc%3D&x=1",
        "http://cos.test:8080/one?sign=a%2Bb%2Fc%3D&x=1",
        "https://cos.test:65535/one?sign=a%2Bb%2Fc%3D&x=1",
    ],
)
def test_valid_signed_url_is_not_rewritten(url: str) -> None:
    """格式检查不重写有效 URL，保留签名查询参数的原始表示。"""
    response = prepare_response()
    response["parts"][1]["presigned_url"] = url

    _, _, parts, _ = chunked._validate_upload_prepare(response, 5)

    assert parts is response["parts"]
    assert parts[1]["presigned_url"] == url


@pytest.mark.parametrize("one_based", [False, True])
@pytest.mark.parametrize("reverse", [False, True])
async def test_valid_layout_keeps_exact_bytes_and_original_indices(
    tmp_path: Path, scoped_tasks: TaskManager, one_based: bool, reverse: bool,
) -> None:
    """兼容两种索引基数与无序列表，尾片只发送剩余字节。"""
    path = tmp_path / "synthetic.bin"
    path.write_bytes(b"abcde")
    response = prepare_response()
    for part in response["parts"]:
        part["index"] += int(one_based)
    if reverse:
        response["parts"].reverse()
    puts: dict[str, bytes] = {}

    def respond(request: httpx.Request) -> httpx.Response:
        """用合成响应串联真实上传实现。"""
        if request.url.path.endswith("/upload_prepare"):
            return httpx.Response(200, json=response)
        if request.method == "PUT":
            puts[request.url.path] = request.content
        return httpx.Response(200, json={"file_info": "ok"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        result = await chunked.chunked_upload(
            "https://api.test", AsyncMock(return_value="token"),
            "user", "test-user", str(path), 4, client,
        )
    assert result["file_info"] == "ok"
    assert puts == {"/zero": b"abcd", "/one": b"e"}


@pytest.mark.parametrize("indices", [[0], [1], [0, 2], [1, 3]])
async def test_incomplete_prepare_never_uploads_or_merges_partial_file(
    tmp_path: Path, scoped_tasks: TaskManager, indices: list[int],
) -> None:
    """Require all three chunks for both supported index bases before any PUT."""
    path = tmp_path / "synthetic.bin"
    path.write_bytes(b"abcdefghij")
    response = prepare_response()
    response["parts"] = [
        {"index": index, "presigned_url": f"https://cos.test/part-{index}"} for index in indices
    ]
    requests: list[tuple[str, str]] = []

    def respond(request: httpx.Request) -> httpx.Response:
        """Let any accidental partial upload appear successful to catch missing validation."""
        requests.append((request.method, request.url.path))
        if request.url.path.endswith("/upload_prepare"):
            return httpx.Response(200, json=response)
        return httpx.Response(200, json={"file_info": "synthetic"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        with pytest.raises(RuntimeError, match="upload_prepare.*分片.*不完整"):
            await chunked.chunked_upload(
                "https://api.test", AsyncMock(return_value="token"),
                "group", "test-group", str(path), 2, client,
            )
    assert requests == [("POST", "/v2/groups/test-group/upload_prepare")]
