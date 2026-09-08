"""chunked_upload 并发配置与分片 index 基数测试。"""
from __future__ import annotations

import importlib
import sys
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

PLUGIN_ROOT = Path(__file__).resolve().parents[1]
REPO_ROOT = PLUGIN_ROOT.parents[1]
for path in (REPO_ROOT, PLUGIN_ROOT.parent):
    if str(path) not in sys.path:
        sys.path.insert(0, str(path))

chunked_upload_module = importlib.import_module(
    "plugins.qqbot_adapter.src.messaging.chunked_upload"
)
chunked_upload = chunked_upload_module.chunked_upload


BLOCK_SIZE = 4


def _write_file(tmp_path: Path, total_size: int) -> Path:
    file_path = tmp_path / "video.mp4"
    file_path.write_bytes(bytes(range(256)) * ((total_size // 256) + 1))
    file_path.write_bytes(file_path.read_bytes()[:total_size])
    return file_path


def _make_parts(total_size: int, *, one_based: bool) -> list[dict[str, Any]]:
    parts: list[dict[str, Any]] = []
    index = 0
    offset = 0
    while offset < total_size:
        parts.append(
            {
                "index": index + (1 if one_based else 0),
                "presigned_url": f"https://cos.example.com/part{index}",
                "block_size": str(BLOCK_SIZE),
            }
        )
        index += 1
        offset += BLOCK_SIZE
    return parts


def _prepare_response(
    parts: list[dict[str, Any]],
    *,
    concurrency: int,
    nested: bool,
) -> dict[str, Any]:
    resp: dict[str, Any] = {
        "upload_id": "upload_test",
        "block_size": str(BLOCK_SIZE),
        "parts": parts,
    }
    if nested:
        resp["upload_config"] = {"concurrency": concurrency}
    else:
        resp["concurrency"] = concurrency
    return resp


class FakeApiRecorder:
    """记录 _api_request 调用并按调用序返回响应。"""

    def __init__(self, responses: list[dict[str, Any]]) -> None:
        self.responses = list(responses)
        self.calls: list[tuple[str, str, dict[str, Any] | None]] = []

    async def __call__(
        self,
        base_url: str,
        token: str,
        method: str,
        path: str,
        http_client: Any,
        body: dict[str, Any] | None = None,
        timeout: float = 30.0,
    ) -> dict[str, Any]:
        self.calls.append((method, path, body))
        return self.responses.pop(0)


@pytest.fixture
def api_recorder(monkeypatch: pytest.MonkeyPatch):
    def _install(responses: list[dict[str, Any]]) -> FakeApiRecorder:
        recorder = FakeApiRecorder(responses)
        monkeypatch.setattr(chunked_upload_module, "_api_request", recorder)
        return recorder

    return _install


@pytest.fixture
def http_client() -> MagicMock:
    client = MagicMock()
    put = AsyncMock()
    put.return_value = MagicMock(
        is_success=True, headers={"ETag": "etag"}, status_code=200
    )
    client.put = put
    return client


@pytest.mark.parametrize("one_based", [False, True], ids=["zero_based", "one_based"])
async def test_part_index_base_detection(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    api_recorder,
    http_client,
    one_based: bool,
) -> None:
    """首分片 index 决定偏移计算基数，part_finish 原样回传 index。"""
    total_size = BLOCK_SIZE * 3
    file_path = _write_file(tmp_path, total_size)
    parts = _make_parts(total_size, one_based=one_based)
    # 1 个 upload_prepare 响应 + 3 个 upload_part_finish 响应 + 1 个完成上传响应
    recorder = api_recorder(
        [_prepare_response(parts, concurrency=1, nested=True)]
        + [{}] * (len(parts) + 1)
    )

    result = await chunked_upload(
        base_url="https://api.bot.qq.com",
        token_provider=AsyncMock(return_value="token"),
        target_type="group",
        target_id="group_openid",
        file_path=str(file_path),
        file_type=2,
        http_client=http_client,
    )

    assert result == {}  # 完成上传响应为空 dict，上传流程无异常即通过

    # PUT 数据必须与文件偏移一致：无论服务端用哪种基数，内容都不能错位
    put_calls = http_client.put.await_args_list
    assert len(put_calls) == 3
    raw = file_path.read_bytes()
    for call, expected_offset in zip(put_calls, range(0, total_size, BLOCK_SIZE)):
        assert call.kwargs["content"] == raw[expected_offset : expected_offset + BLOCK_SIZE]

    # upload_part_finish 回传的 part_index 与服务端下发的一致
    finish_calls = [c for c in recorder.calls if c[1].endswith("/upload_part_finish")]
    assert [c[2]["part_index"] for c in finish_calls] == [p["index"] for p in parts]


async def test_concurrency_from_upload_config(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    api_recorder,
    http_client,
) -> None:
    """并发数优先读嵌套 upload_config.concurrency。"""
    total_size = BLOCK_SIZE * 8
    file_path = _write_file(tmp_path, total_size)
    parts = _make_parts(total_size, one_based=False)
    api_recorder(
        [_prepare_response(parts, concurrency=4, nested=True)] + [{}] * (len(parts) + 1)
    )

    await chunked_upload(
        base_url="https://api.bot.qq.com",
        token_provider=AsyncMock(return_value="token"),
        target_type="user",
        target_id="user_openid",
        file_path=str(file_path),
        file_type=2,
        http_client=http_client,
    )

    assert http_client.put.await_count == 8


async def test_concurrency_falls_back_to_top_level(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    api_recorder,
    http_client,
) -> None:
    """无 upload_config 时回退读顶层 concurrency。"""
    total_size = BLOCK_SIZE * 4
    file_path = _write_file(tmp_path, total_size)
    parts = _make_parts(total_size, one_based=False)
    api_recorder(
        [_prepare_response(parts, concurrency=2, nested=False)] + [{}] * (len(parts) + 1)
    )

    await chunked_upload(
        base_url="https://api.bot.qq.com",
        token_provider=AsyncMock(return_value="token"),
        target_type="user",
        target_id="user_openid",
        file_path=str(file_path),
        file_type=2,
        http_client=http_client,
    )

    assert http_client.put.await_count == 4


async def test_concurrency_defaults_when_missing(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    api_recorder,
    http_client,
) -> None:
    """响应中无任何并发配置时使用默认值 1。"""
    total_size = BLOCK_SIZE * 3
    file_path = _write_file(tmp_path, total_size)
    parts = _make_parts(total_size, one_based=False)
    resp = _prepare_response(parts, concurrency=1, nested=False)
    resp.pop("concurrency")
    api_recorder([resp] + [{}] * (len(parts) + 1))

    await chunked_upload(
        base_url="https://api.bot.qq.com",
        token_provider=AsyncMock(return_value="token"),
        target_type="user",
        target_id="user_openid",
        file_path=str(file_path),
        file_type=2,
        http_client=http_client,
    )

    assert http_client.put.await_count == 3
