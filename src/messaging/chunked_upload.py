"""大文件分片上传模块。

流程（对照 QQ Bot API 分片上传协议）：
1. 申请上传 (upload_prepare) → 获取 upload_id + block_size + 分片预签名链接
2. 并行上传所有分片：
    对于每个分片 i（并行执行，但分片内部串行）：
      a. 读取文件的第 i 块数据
      b. PUT 到预签名 URL (COS)
      c. 调用 upload_part_finish 通知开放平台分片 i 已完成
3. 所有分片完成后，调用完成文件上传接口 → 获取 file_info

注意：分片之间并行上传，每个分片的"上传 + 完成"是串行的。
分片 index 基数（0-based / 1-based）根据 upload_prepare 响应是否包含
index 0 运行时判断，part_index 原样回传给 upload_part_finish。
"""
from __future__ import annotations

import asyncio
import hashlib
import os
from collections.abc import Awaitable, Callable, Coroutine
from functools import partial
from typing import Any, TypeVar

import httpx

from src.app.plugin_system.api.log_api import get_logger
from src.kernel.concurrency import get_task_manager

from ..media_diagnostics import private_media_diagnostics

logger = get_logger("qqbot_adapter.chunked_upload")

_FileResult = TypeVar("_FileResult")

# 分片上传默认并发数
DEFAULT_CONCURRENT_PARTS = 1
MAX_CONCURRENT_PARTS = 10

# 单个分片上传超时（秒）
PART_UPLOAD_TIMEOUT = 300
# 单个分片上传最大重试次数
PART_UPLOAD_MAX_RETRIES = 2

# 完成上传最大重试次数
COMPLETE_UPLOAD_MAX_RETRIES = 2
COMPLETE_UPLOAD_BASE_DELAY = 2.0

# part_finish 普通错误最大重试次数
PART_FINISH_MAX_RETRIES = 2
PART_FINISH_BASE_DELAY = 1.0

# 文件前 N 字节用于计算 md5_10m（与协议定义一致）
MD5_10M_SIZE = 10002432

# 最大上传大小（字节）
MAX_UPLOAD_SIZE_IMAGE = 30 * 1024 * 1024  # 图片 30MB
MAX_UPLOAD_SIZE_VIDEO = 100 * 1024 * 1024  # 视频 100MB
MAX_UPLOAD_SIZE_VOICE = 30 * 1024 * 1024  # 语音 30MB
MAX_UPLOAD_SIZE_FILE = 50 * 1024 * 1024  # 文件 50MB

# upload_prepare 命中此错误码时抛出 UploadDailyLimitExceededError
UPLOAD_PREPARE_FALLBACK_CODE = 40093002


class UploadDailyLimitExceededError(Exception):
    """文件超过每日累积上传限制"""

    def __init__(self, file_path: str, file_size: int, message: str) -> None:
        super().__init__(message)
        self.file_path = file_path
        self.file_size = file_size


class ChunkedUploadProgress:
    """分片上传进度"""

    def __init__(
        self,
        completed_parts: int,
        total_parts: int,
        uploaded_bytes: int,
        total_bytes: int,
    ) -> None:
        self.completed_parts = completed_parts
        self.total_parts = total_parts
        self.uploaded_bytes = uploaded_bytes
        self.total_bytes = total_bytes


def _get_max_upload_size(file_type: int) -> int:
    """获取各文件类型的最大上传大小。"""
    sizes = {
        1: MAX_UPLOAD_SIZE_IMAGE,
        2: MAX_UPLOAD_SIZE_VIDEO,
        3: MAX_UPLOAD_SIZE_VOICE,
        4: MAX_UPLOAD_SIZE_FILE,
    }
    return sizes.get(file_type, MAX_UPLOAD_SIZE_FILE)


def _format_file_size(size: int) -> str:
    """格式化文件大小为人类可读形式。"""
    if size < 1024:
        return f"{size} B"
    elif size < 1024 * 1024:
        return f"{size / 1024:.1f} KB"
    elif size < 1024 * 1024 * 1024:
        return f"{size / (1024 * 1024):.1f} MB"
    return f"{size / (1024 * 1024 * 1024):.1f} GB"


def _compute_file_hashes(file_path: str, file_size: int) -> dict[str, str]:
    """流式计算文件的 MD5、SHA1、md5_10m。

    Args:
        file_path: 本地文件路径
        file_size: 文件大小（字节）

    Returns:
        dict with md5, sha1, md5_10m keys
    """
    md5_hash = hashlib.md5()
    sha1_hash = hashlib.sha1()
    md5_10m_hash = hashlib.md5()

    need_10m = file_size > MD5_10M_SIZE
    bytes_read = 0

    with open(file_path, "rb") as f:
        while True:
            chunk = f.read(8192)
            if not chunk:
                break
            md5_hash.update(chunk)
            sha1_hash.update(chunk)

            if need_10m:
                remaining = MD5_10M_SIZE - bytes_read
                if remaining > 0:
                    data = chunk[:remaining] if remaining < len(chunk) else chunk
                    md5_10m_hash.update(data)

            bytes_read += len(chunk)

    md5 = md5_hash.hexdigest()
    sha1 = sha1_hash.hexdigest()
    md5_10m = md5_10m_hash.hexdigest() if need_10m else md5

    return {"md5": md5, "sha1": sha1, "md5_10m": md5_10m}


def _upload_response_integer(value: Any, field: str) -> int:
    """读取整数响应字段，不将布尔值或小数截断为合法整数。"""
    if isinstance(value, bool) or not isinstance(value, (int, str)):
        raise RuntimeError(f"upload_prepare 响应异常: {field} 不是整数")
    try:
        return int(value)
    except ValueError:
        raise RuntimeError(f"upload_prepare 响应异常: {field} 不是整数") from None


def _validate_upload_prepare(
    response: Any, file_size: int,
) -> tuple[str, int, list[dict[str, Any]], int]:
    """在任何 PUT 前校验整份响应，不在异常中输出上传标识或签名 URL。"""
    if not isinstance(response, dict):
        raise RuntimeError("upload_prepare 响应异常: 响应不是对象")
    upload_id = response.get("upload_id")
    if not isinstance(upload_id, str) or not upload_id.strip():
        raise RuntimeError("upload_prepare 响应异常: upload_id 无效")
    block_size = _upload_response_integer(response.get("block_size"), "block_size")
    if block_size <= 0:
        raise RuntimeError("upload_prepare 响应异常: block_size 必须为正数")
    parts = response.get("parts")
    if not isinstance(parts, list) or not parts:
        raise RuntimeError("upload_prepare 响应异常: parts 必须为非空列表")

    indices: list[int] = []
    for part in parts:
        if not isinstance(part, dict):
            raise RuntimeError("upload_prepare 响应异常: 分片不是对象")
        index = _upload_response_integer(part.get("index"), "分片 index")
        if index < 0:
            raise RuntimeError("upload_prepare 响应异常: 分片 index 不能为负数")
        presigned_url = part.get("presigned_url")
        if not isinstance(presigned_url, str) or not presigned_url.strip():
            raise RuntimeError("upload_prepare 响应异常: 分片缺少预签名地址")
        try:
            parsed_url = httpx.URL(presigned_url)
        except httpx.InvalidURL:
            raise RuntimeError("upload_prepare 响应异常: 分片预签名地址格式无效") from None
        if (
            parsed_url.scheme not in {"http", "https"}
            or not parsed_url.host
            or (parsed_url.port is not None and not 1 <= parsed_url.port <= 65535)
        ):
            raise RuntimeError("upload_prepare 响应异常: 分片预签名地址格式无效")
        indices.append(index)
    if len(set(indices)) != len(indices):
        raise RuntimeError("upload_prepare 响应异常: 分片 index 重复")

    # 不依赖列表顺序，仍兼容官方 0-based 与历史 1-based 响应。
    index_base = 0 if 0 in indices else 1
    if any((index - index_base) * block_size >= file_size for index in indices):
        raise RuntimeError("upload_prepare 响应异常: 分片偏移超出文件范围")
    # 索引已去重并限制在文件范围内，数量相等才覆盖整个文件。
    expected_parts = (file_size + block_size - 1) // block_size
    if len(indices) != expected_parts:
        raise RuntimeError("upload_prepare 响应异常: 分片列表不完整")
    return upload_id, block_size, parts, index_base


async def _drain_futures(*futures: asyncio.Future[Any]) -> bool:
    """等待本次上传的对象结束，记录清理期间追加的父任务取消。"""
    cancelled = False
    while pending := [future for future in futures if not future.done()]:
        try:
            # wait 被取消时不会把取消转发给仍在收尾的 Future。
            await asyncio.wait(pending)
        except asyncio.CancelledError:
            cancelled = True
    for future in futures:
        if not future.cancelled():
            future.exception()
    return cancelled


async def _run_file_io(operation: Callable[[], _FileResult]) -> _FileResult:
    """在线程池执行文件操作，取消时等文件句柄实际关闭后再退出。"""
    future = asyncio.get_running_loop().run_in_executor(None, operation)
    try:
        return await asyncio.shield(future)
    except asyncio.CancelledError:
        await _drain_futures(future)
        raise


async def _upload_batch(
    parts: list[dict[str, Any]],
    upload_part: Callable[[dict[str, Any]], Coroutine[Any, Any, tuple[int, int]]],
) -> list[tuple[int, int]]:
    """只提交当前批；异常或取消时先收尾本批，再结束上传。"""
    manager = get_task_manager()
    tasks: list[asyncio.Task[tuple[int, int]]] = []
    results: asyncio.Future[list[tuple[int, int]]] | None = None
    try:
        for part in parts:
            coroutine = upload_part(part)
            try:
                info = manager.create_task(coroutine, name=f"qqbot_chunked_upload_part_{part['index']}")
            except BaseException:
                coroutine.close()
                raise
            if info.task is None:
                coroutine.close()
                raise RuntimeError("分片上传任务未启动")
            tasks.append(info.task)

        # 由本批显式取消子任务，避免 gather 转发父任务的重复取消。
        results = asyncio.gather(*tasks)
        return await asyncio.shield(results)
    except BaseException:
        for task in tasks:
            if not task.done() and not task.cancelling():
                task.cancel()
        # 等全部分片退出，同时取回 gather 可能持有的异常。
        futures: list[asyncio.Future[Any]] = list(tasks)
        if results is not None:
            futures.append(results)
        if await _drain_futures(*futures):
            raise asyncio.CancelledError from None
        raise


async def _read_file_chunk(
    file_path: str, offset: int, length: int
) -> bytes:
    """读取文件的指定区间（分片）。

    Args:
        file_path: 本地文件路径
        offset: 起始偏移
        length: 读取长度

    Returns:
        分片数据
    """
    def _read() -> bytes:
        """在线程中打开、读取并关闭当前文件句柄。"""
        with open(file_path, "rb") as f:
            f.seek(offset)
            return f.read(length)

    return await _run_file_io(_read)


async def _put_to_presigned_url(
    presigned_url: str,
    data: bytes,
    part_index: int,
    total_parts: int,
    http_client: httpx.AsyncClient,
) -> None:
    """PUT 分片数据到预签名 URL（带重试）。

    Args:
        presigned_url: COS 预签名上传 URL
        data: 分片数据
        part_index: 分片索引（从 1 开始）
        total_parts: 总分片数
        http_client: 共享的 httpx.AsyncClient
    """
    last_error: Exception | None = None

    for attempt in range(PART_UPLOAD_MAX_RETRIES + 1):
        try:
            with private_media_diagnostics():
                response = await http_client.put(
                    presigned_url,
                    content=data,
                    headers={"Content-Length": str(len(data))},
                    timeout=PART_UPLOAD_TIMEOUT,
                )
            if not response.is_success:
                body = response.text[:500]
                raise RuntimeError(
                    f"COS PUT failed: {response.status_code} - {body}"
                )
            logger.debug(
                f"Part {part_index}/{total_parts}: PUT OK "
                f"(ETag={response.headers.get('ETag', '-')})"
            )
            return
        except Exception as e:
            last_error = e
            if attempt < PART_UPLOAD_MAX_RETRIES:
                delay = 1.0 * (2 ** attempt)
                logger.warning(
                    f"Part {part_index}/{total_parts}: attempt {attempt + 1} "
                    f"failed ({e}), retrying in {delay:.0f}s..."
                )
                await asyncio.sleep(delay)

    raise last_error  # type: ignore[misc]


async def _api_request(
    base_url: str,
    token: str,
    method: str,
    path: str,
    http_client: httpx.AsyncClient,
    body: dict[str, Any] | None = None,
    timeout: float = 30.0,
) -> dict[str, Any]:
    """封装 QQ Bot API 请求。

    Args:
        base_url: API 基础 URL
        token: access_token
        method: HTTP 方法
        path: API 路径
        http_client: 共享的 httpx.AsyncClient
        body: 请求体
        timeout: 超时时间

    Returns:
        响应 JSON
    """
    headers = {
        "Authorization": f"QQBot {token}",
        "Content-Type": "application/json",
    }

    if method == "POST":
        resp = await http_client.post(
            f"{base_url}{path}", headers=headers, json=body, timeout=timeout,
        )
    elif method == "GET":
        resp = await http_client.get(
            f"{base_url}{path}", headers=headers, timeout=timeout,
        )
    else:
        resp = await http_client.request(
            method, f"{base_url}{path}", headers=headers, json=body, timeout=timeout,
        )

    if resp.status_code == 401:
        raise RuntimeError("Token 已过期")

    if not resp.is_success:
        try:
            error_body = resp.json()
        except Exception:
            error_body = {}
        biz_code = error_body.get("code") or error_body.get("err_code")
        raise ApiError(
            resp.status_code, path, biz_code, error_body.get("message", resp.text)
        )

    return resp.json() if resp.content else {}


class ApiError(Exception):
    """API 请求错误。"""

    def __init__(
        self,
        status: int,
        path: str,
        biz_code: int | None = None,
        message: str = "",
    ) -> None:
        super().__init__(message)
        self.status = status
        self.path = path
        self.biz_code = biz_code


async def _upload_prepare(
    base_url: str,
    token: str,
    target_type: str,
    target_id: str,
    file_type: int,
    file_name: str,
    file_size: int,
    hashes: dict[str, str],
    http_client: httpx.AsyncClient,
) -> dict[str, Any]:
    """申请上传 (upload_prepare)。

    Args:
        base_url: API 基础 URL
        token: access_token
        target_type: "user" 或 "group"
        target_id: user_openid 或 group_openid
        file_type: 1=图片, 2=视频, 3=语音, 4=文件
        file_name: 文件名
        file_size: 文件大小
        hashes: dict with md5, sha1, md5_10m
        http_client: 共享的 httpx.AsyncClient

    Returns:
        API 响应（包含 upload_id, block_size, parts）
    """
    if target_type == "group":
        path = f"/v2/groups/{target_id}/upload_prepare"
    else:
        path = f"/v2/users/{target_id}/upload_prepare"

    body = {
        "file_type": file_type,
        "file_name": file_name,
        "file_size": file_size,
        "md5": hashes["md5"],
        "sha1": hashes["sha1"],
        "md5_10m": hashes["md5_10m"],
    }

    logger.info(f"upload_prepare: {path} (type={file_type}, size={_format_file_size(file_size)})")
    return await _api_request(base_url, token, "POST", path, http_client, body)


async def _upload_part_finish(
    base_url: str,
    token: str,
    target_type: str,
    target_id: str,
    upload_id: str,
    part_index: int,
    block_size: int,
    md5: str,
    http_client: httpx.AsyncClient,
) -> None:
    """完成分片上传通知 (upload_part_finish)。

    Args:
        base_url: API 基础 URL
        token: access_token
        target_type: "user" 或 "group"
        target_id: user_openid 或 group_openid
        upload_id: 上传任务 ID
        part_index: 分片索引，对应 UploadPart.index（基数由服务端响应决定，原样回传）
        block_size: 分片大小
        md5: 分片数据的 MD5
        http_client: 共享的 httpx.AsyncClient
    """
    if target_type == "group":
        path = f"/v2/groups/{target_id}/upload_part_finish"
    else:
        path = f"/v2/users/{target_id}/upload_part_finish"

    body = {
        "upload_id": upload_id,
        "part_index": part_index,
        "block_size": block_size,
        "md5": md5,
    }

    for attempt in range(PART_FINISH_MAX_RETRIES + 1):
        try:
            await _api_request(base_url, token, "POST", path, http_client, body)
            return
        except ApiError as e:
            if attempt < PART_FINISH_MAX_RETRIES:
                delay = PART_FINISH_BASE_DELAY * (2 ** attempt)
                logger.warning(
                    f"upload_part_finish part {part_index}: attempt {attempt + 1} "
                    f"failed ({e}), retrying in {delay:.0f}s..."
                )
                await asyncio.sleep(delay)
            else:
                raise


async def _complete_upload(
    base_url: str,
    token: str,
    target_type: str,
    target_id: str,
    upload_id: str,
    file_type: int,
    file_name: str,
    http_client: httpx.AsyncClient,
) -> dict[str, Any]:
    """合并已完成的分片，只获取上传凭据，不自动发信。

    Args:
        base_url: API 基础 URL
        token: access_token
        target_type: "user" 或 "group"
        target_id: user_openid 或 group_openid
        upload_id: 上传任务 ID
        file_type: 预上传时使用的媒体类型
        file_name: 预上传时使用的文件名，不含本地目录
        http_client: 共享的 httpx.AsyncClient

    Returns:
        API 响应（包含 file_uuid, file_info, ttl）
    """
    if target_type == "group":
        path = f"/v2/groups/{target_id}/files"
    else:
        path = f"/v2/users/{target_id}/files"

    body = {
        "upload_id": upload_id,
        "file_type": file_type,
        "file_name": file_name,
        "srv_send_msg": False,
    }

    for attempt in range(COMPLETE_UPLOAD_MAX_RETRIES + 1):
        try:
            return await _api_request(base_url, token, "POST", path, http_client, body)
        except Exception as e:
            if attempt < COMPLETE_UPLOAD_MAX_RETRIES:
                delay = COMPLETE_UPLOAD_BASE_DELAY * (2 ** attempt)
                logger.warning(
                    f"complete_upload: attempt {attempt + 1} failed ({e}), "
                    f"retrying in {delay:.0f}s..."
                )
                await asyncio.sleep(delay)
            else:
                raise


async def chunked_upload(
    base_url: str,
    token_provider: Callable[[], Awaitable[str]],
    target_type: str,
    target_id: str,
    file_path: str,
    file_type: int,
    http_client: httpx.AsyncClient,
    on_progress: Callable[[ChunkedUploadProgress], Awaitable[None]] | None = None,
) -> dict[str, Any]:
    """大文件分片上传（C2C/Group 通用）。

    Args:
        base_url: API 基础 URL
        token_provider: async callable 返回有效的 access_token
        target_type: "user" 或 "group"
        target_id: user_openid 或 group_openid
        file_path: 本地文件路径
        file_type: 1=图片, 2=视频, 3=语音, 4=文件
        http_client: 共享的 httpx.AsyncClient（由调用方注入，本函数不负责关闭）
        on_progress: 进度回调

    Returns:
        dict with file_uuid, file_info, ttl

    Raises:
        UploadDailyLimitExceededError: 文件超过每日累积上传限制
        asyncio.CancelledError: 等本地文件操作和当前分片任务结束后传播；不撤销已发请求。
    """
    # 1. 检查文件
    if not os.path.isfile(file_path):
        raise FileNotFoundError(f"文件不存在: {file_path}")

    file_size = os.path.getsize(file_path)
    if file_size == 0:
        raise ValueError(f"文件为空: {file_path}")

    max_size = _get_max_upload_size(file_type)
    if file_size > max_size:
        type_names = {1: "图片", 2: "视频", 3: "语音", 4: "文件"}
        raise ValueError(
            f"{type_names.get(file_type, '文件')}过大（{_format_file_size(file_size)}），"
            f"超过了{max_size // (1024 * 1024)}MB 限制"
        )

    file_name = os.path.basename(file_path)

    logger.info(
        f"开始分片上传: file={file_name}, size={_format_file_size(file_size)}, "
        f"type={file_type}, target={target_type}:{target_id}"
    )

    # 2. 计算文件哈希（取消时同样要等实际文件读操作退出）
    logger.info("计算文件哈希...")
    hashes = await _run_file_io(partial(_compute_file_hashes, file_path, file_size))
    logger.debug(
        f"文件哈希: md5={hashes['md5'][:16]}..., "
        f"sha1={hashes['sha1'][:16]}..., "
        f"md5_10m={hashes['md5_10m'][:16]}..."
    )

    # 3. 申请上传
    token = await token_provider()
    try:
        prepare_resp = await _upload_prepare(
            base_url, token, target_type, target_id,
            file_type, file_name, file_size, hashes, http_client,
        )
    except ApiError as e:
        if e.biz_code == UPLOAD_PREPARE_FALLBACK_CODE:
            raise UploadDailyLimitExceededError(file_path, file_size, str(e))
        raise

    upload_id, block_size, parts, index_base = _validate_upload_prepare(
        prepare_resp, file_size,
    )
    # 官方文档将并发数放在嵌套对象 upload_config.concurrency，
    # 顶层 concurrency 仅作兼容旧响应结构
    upload_config = prepare_resp.get("upload_config", {})
    config_concurrency = 0
    if isinstance(upload_config, dict):
        config_concurrency = int(upload_config.get("concurrency", 0) or 0)
    raw_concurrency = config_concurrency or int(
        prepare_resp.get("concurrency", DEFAULT_CONCURRENT_PARTS) or DEFAULT_CONCURRENT_PARTS
    )
    concurrency = max(1, min(raw_concurrency, MAX_CONCURRENT_PARTS))

    total_parts = len(parts)
    logger.info(
        f"上传准备完成: upload_id={upload_id}, block_size={_format_file_size(block_size)}, "
        f"parts={total_parts}, concurrency={concurrency}, index_base={index_base}"
    )

    # 4. 并行上传所有分片（批次并发）
    completed_parts = 0
    uploaded_bytes = 0

    async def upload_part(part: dict[str, Any]) -> tuple[int, int]:
        """上传单个分片，返回 (本分片计数, 本分片字节数) 供上层聚合。

        使用返回值而非 nonlocal 累加，避免并发批次中的数据竞跑。
        """
        part_index = int(part["index"])  # 0-based 或 1-based，由 index_base 决定
        presigned_url = part["presigned_url"]

        # 计算本分片在文件中的偏移和长度（0-based index 直接做乘法，1-based 需减一）
        offset = (part_index - index_base) * block_size
        length = min(block_size, file_size - offset)

        # 读取分片数据
        part_data = await _read_file_chunk(file_path, offset, length)

        # 计算分片 MD5
        part_md5 = hashlib.md5(part_data).hexdigest()
        logger.debug(
            f"Part {part_index}/{total_parts}: "
            f"uploading {_format_file_size(length)} (md5={part_md5[:16]}...)"
        )

        # a. PUT 到预签名 URL
        await _put_to_presigned_url(presigned_url, part_data, part_index, total_parts, http_client)

        # b. 通知开放平台分片上传完成（刷新 token）
        token = await token_provider()
        await _upload_part_finish(
            base_url, token, target_type, target_id,
            upload_id, part_index, length, part_md5, http_client,
        )

        logger.info(f"Part {part_index}/{total_parts}: uploaded")

        return 1, length

    # 逐批创建并收束任务；失败或取消时，未执行的批次不会产生协程。
    for i in range(0, len(parts), concurrency):
        results = await _upload_batch(parts[i : i + concurrency], upload_part)
        for count, size in results:
            completed_parts += count
            uploaded_bytes += size
            # 批次结束后统一回调进度，避免并发触发 on_progress 时的竞跑
            if on_progress:
                await on_progress(ChunkedUploadProgress(
                    completed_parts, total_parts, uploaded_bytes, file_size,
                ))
                # 回调可能只请求取消就返回；先交付取消，再进入下一批或合并。
                await asyncio.sleep(0)

    logger.info(f"所有 {total_parts} 个分片上传完成，正在完成上传...")

    # 5. 完成文件上传
    token = await token_provider()
    result = await _complete_upload(
        base_url, token, target_type, target_id,
        upload_id, file_type, file_name, http_client,
    )

    logger.info(
        f"上传完成: file_uuid={result.get('file_uuid', '')}, "
        f"ttl={result.get('ttl', 0)}s"
    )

    return result