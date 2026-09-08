"""QQ Bot 出站消息处理器：将 MessageEnvelope 转换为 QQ REST API 调用"""
from __future__ import annotations

import asyncio
import base64
import binascii
import html
import os
import random
import tempfile
import time
from datetime import datetime, timezone
from typing import Any
from urllib.parse import urlparse

import httpx

from mofox_wire import MessageEnvelope

from src.app.plugin_system.api.log_api import get_logger

from ..messaging.chunked_upload import (
    UploadDailyLimitExceededError,
    chunked_upload,
)
from ..messaging.streaming import StreamMessagesRateLimiter, StreamingController
from ..ssrf_guard import is_private_url

logger = get_logger("qqbot_adapter.send_handler")

# REST API 基础 URL
API_BASE_SANDBOX = "https://api.bot.qq.com"
API_BASE_PRODUCTION = "https://api.bot.qq.com"

# 被动回复规则：按目标场景区分有效期与次数
C2C_PASSIVE_REPLY_WINDOW = 3600
C2C_MESSAGE_REPLY_LIMIT = 4
GROUP_PASSIVE_REPLY_WINDOW = 300
GROUP_MESSAGE_REPLY_LIMIT = 5
MESSAGE_REPLY_TTL = 3600  # 限流记录保留 1 小时
# 限流记录最大容量，防止攻击者用大量不同 msg_id 撑爆内存
REPLY_LIMITER_MAX_RECORDS = 10000

# QQ 消息类型
MSG_TYPE_TEXT = 0
MSG_TYPE_MARKDOWN = 2
MSG_TYPE_MEDIA = 7
MSG_SEQ_MAX = 65536

# 富媒体上传 file_type 枚举
FILE_TYPE_IMAGE = 1  # 图片：png, jpg
FILE_TYPE_VIDEO = 2  # 视频：mp4
FILE_TYPE_VOICE = 3  # 语音：silk, wav, mp3, flac
FILE_TYPE_FILE = 4  # 文件（群聊暂不开放）

# segment type → file_type 映射
_SEGMENT_FILE_TYPE_MAP: dict[str, int] = {
    "image": FILE_TYPE_IMAGE,
    "emoji": FILE_TYPE_IMAGE,
    "video": FILE_TYPE_VIDEO,
    "voice": FILE_TYPE_VOICE,
    "file": FILE_TYPE_FILE,
}

_IMAGE_DATA_URI_MIME_TYPES = {
    "image/gif": "gif",
    "image/jpeg": "jpeg",
    "image/png": "png",
}
_IMAGE_SIGNATURES: dict[str, bytes] = {
    "gif": b"GIF",
    "jpeg": b"\xff\xd8\xff",
    "png": b"\x89PNG\r\n\x1a\n",
}
MAX_INLINE_IMAGE_BYTES = 20 * 1024 * 1024


def _image_format(data: bytes) -> str | None:
    """根据文件签名识别受支持的内联图片格式。"""
    for image_type, signature in _IMAGE_SIGNATURES.items():
        if data.startswith(signature):
            return image_type
    return None


def _normalize_inline_image(value: str) -> tuple[str | None, str | None]:
    """验证图片 base64，并返回去除传输前缀的纯 payload。"""
    payload = value.strip()
    expected_format: str | None = None
    if payload.startswith("base64|"):
        payload = payload.removeprefix("base64|")
    elif payload.startswith("data:"):
        header, separator, payload = payload.partition(",")
        if not separator or not header.endswith(";base64"):
            return None, "图片 data URI 必须使用 base64 编码"
        mime_type = header[5:-7].lower()
        expected_format = _IMAGE_DATA_URI_MIME_TYPES.get(mime_type)
        if expected_format is None:
            return None, "不支持的图片 data URI 类型"

    if not payload:
        return None, "图片数据为空"
    try:
        decoded = base64.b64decode(payload, validate=True)
    except (binascii.Error, ValueError):
        return None, "图片 base64 编码无效"
    if not decoded:
        return None, "图片数据为空"
    if len(decoded) > MAX_INLINE_IMAGE_BYTES:
        return None, "图片数据超过大小限制"

    actual_format = _image_format(decoded)
    if actual_format is None:
        return None, "仅支持 GIF、JPEG、PNG 图片"
    if expected_format is not None and actual_format != expected_format:
        return None, "图片 MIME 类型与实际内容不一致"
    return payload, None


def _normalize_media_source(
    media_data: Any,
    file_type: int,
) -> tuple[str | None, bool, str | None]:
    """将媒体数据标准化为 QQ 上传 API 的 URL 或纯 base64 数据。"""
    if isinstance(media_data, dict):
        source = media_data.get("url", "") or media_data.get("data", "")
    elif isinstance(media_data, str):
        source = media_data
    else:
        return None, False, "媒体数据格式不支持"
    if not isinstance(source, str) or not source.strip():
        return None, False, "媒体数据为空"

    source = source.strip()
    parsed = urlparse(source)
    if parsed.scheme.lower() in {"http", "https"}:
        return source, True, None
    if file_type == FILE_TYPE_IMAGE:
        payload, error = _normalize_inline_image(source)
        return payload, False, error
    if source.startswith("base64|"):
        payload = source.removeprefix("base64|").strip()
        if not payload:
            return None, False, "媒体 base64 数据为空"
        return payload, False, None
    if parsed.scheme:
        return None, False, "媒体地址协议不支持"
    return source, False, None


def _extract_sent_message_identifiers(response: Any) -> tuple[str, str]:
    """提取外发响应中的撤回 ID 与引用索引。"""
    if not isinstance(response, dict):
        return "", ""
    message_id = response.get("id")
    normalized_message_id = message_id.strip() if isinstance(message_id, str) else ""
    ext_info = response.get("ext_info")
    if not isinstance(ext_info, dict):
        return normalized_message_id, ""
    ref_idx = ext_info.get("ref_idx")
    normalized_ref_idx = ref_idx.strip() if isinstance(ref_idx, str) else ""
    return normalized_message_id, normalized_ref_idx


def _sanitize_proactive_error(e: Exception) -> str:
    """对外错误信息白名单过滤。

    主动消息发送失败时，str(e) 可能包含 URL、target_id、QQ API 内部错误等
    敏感信息。返回粗粒度分类，详细错误只进日志。
    """
    msg = str(e).lower()
    if "token" in msg or "401" in msg or "unauthorized" in msg:
        return "token 获取失败"
    if "429" in msg or "rate" in msg or "limit" in msg:
        return "QQ API 限频"
    if "timeout" in msg or "timed out" in msg:
        return "请求超时"
    if "connection" in msg or "network" in msg or "dns" in msg:
        return "网络错误"
    return "发送失败"


class _ReplyLimiter:
    """消息回复限流器。

    同一 msg_id 的被动回复次数上限由消息场景决定。
    超时自动降级为主动消息。

    内存保护：_records 容量上限 REPLY_LIMITER_MAX_RECORDS，
    超限时清空最早记录，避免攻击者用大量不同 msg_id 撑爆内存。
    """

    def __init__(self) -> None:
        self._records: dict[tuple[str, str, str], tuple[int, float]] = {}

    @staticmethod
    def _key(target_type: str, target_id: str, msg_id: str) -> tuple[str, str, str]:
        """构建按场景、目标和消息隔离的限流键。"""
        return target_type, target_id, msg_id

    def _evict_expired(self, now: float) -> None:
        """清理过期记录。"""
        expired = [
            mid for mid, (_, first_at) in self._records.items()
            if now - first_at > MESSAGE_REPLY_TTL
        ]
        for mid in expired:
            del self._records[mid]

    def _evict_if_too_large(self) -> None:
        """容量超限时清空最早记录。

        简化策略：直接按 first_at 升序删除最早 20% 记录。
        在高并发攻击场景下足够防止内存膨胀。
        """
        if len(self._records) <= REPLY_LIMITER_MAX_RECORDS:
            return
        # 按 first_at 升序排序，删除最早的 20%
        sorted_items = sorted(self._records.items(), key=lambda kv: kv[1][1])
        evict_count = max(1, len(sorted_items) // 5)
        for mid, _ in sorted_items[:evict_count]:
            del self._records[mid]

    def check(
        self,
        target_type: str,
        target_id: str,
        msg_id: str,
        limit: int,
    ) -> tuple[bool, int, str | None]:
        """检查是否可以被动回复。

        Args:
            target_type: 目标类型 "group" 或 "user"
            target_id: 目标 openid
            msg_id: 原始消息 ID
            limit: 当前消息场景允许的最大回复次数

        Returns:
            (allowed, remaining, fallback_reason)
        """
        now = time.time()
        self._evict_expired(now)
        self._evict_if_too_large()
        key = self._key(target_type, target_id, msg_id)

        if key not in self._records:
            return True, limit, None

        count, first_at = self._records[key]

        # 检查是否超过 1 小时
        if now - first_at > MESSAGE_REPLY_TTL:
            return False, 0, "expired"

        # 检查是否超过次数限制
        if count >= limit:
            return False, 0, "limit_exceeded"

        return True, limit - count, None

    def record(self, target_type: str, target_id: str, msg_id: str) -> None:
        """记录一次回复。

        Args:
            target_type: 目标类型 "group" 或 "user"
            target_id: 目标 openid
            msg_id: 原始消息 ID
        """
        now = time.time()
        self._evict_expired(now)
        key = self._key(target_type, target_id, msg_id)
        if key not in self._records:
            self._records[key] = (1, now)
        elif now - self._records[key][1] > MESSAGE_REPLY_TTL:
            self._records[key] = (1, now)
        else:
            count, first_at = self._records[key]
            self._records[key] = (count + 1, first_at)
        self._evict_if_too_large()


class SendHandler:
    """QQ Bot 出站消息处理器。

    将 Neo-MoFox 的 MessageEnvelope 转换为 QQ 官方 REST API 调用。
    优先使用被动回复（在收到消息 5 分钟内），超时降级为主动消息。
    支持文本、图片、视频、语音、文件消息的发送。
    """

    def __init__(
        self,
        token_provider: Any,  # TokenManager
        http_client: httpx.AsyncClient,
        env: str = "sandbox",
        bot_name: str = "QQBot",
        retry_max_attempts: int = 3,
        retry_backoff_base: float = 1.0,
        retry_backoff_max: float = 10.0,
        retry_jitter: float = 0.3,
        markdown_support: bool = False,
        media_upload_mode: str = "chunked",
        enable_passive_reply_probability: bool = False,
        passive_reply_rate: float = 1.0,
        debug_log_outbound_payload: bool = False,
        streaming_update_interval_ms: int = 500,
        streaming_content_type: str = "markdown",
    ) -> None:
        self._token_provider = token_provider
        self._http_client = http_client
        self._env = env
        self._bot_name = bot_name
        self._base_url = API_BASE_PRODUCTION if env == "production" else API_BASE_SANDBOX
        self._reply_limiter = _ReplyLimiter()
        self._passive_reply_locks = [asyncio.Lock() for _ in range(64)]
        # 网络错误重试配置（仅对 httpx.RequestError 重试，HTTP 状态码错误不重试）
        self._retry_max_attempts = max(0, retry_max_attempts)
        self._retry_backoff_base = retry_backoff_base
        self._retry_backoff_max = retry_backoff_max
        self._retry_jitter = retry_jitter
        self._markdown_support = markdown_support
        self._media_upload_mode = media_upload_mode
        self._enable_passive_reply_probability = enable_passive_reply_probability
        self._passive_reply_rate = max(0.0, min(1.0, passive_reply_rate))
        self._debug_log_outbound_payload = debug_log_outbound_payload
        self._streaming_update_interval_ms = max(300, min(3000, streaming_update_interval_ms))
        self._streaming_content_type = streaming_content_type
        self._stream_rate_limiter = StreamMessagesRateLimiter()
        self._msg_seq_counter = 0

    def _get_next_msg_seq(self) -> int:
        """获取下一个普通消息发送序号 (0~65535)。"""
        self._msg_seq_counter = (self._msg_seq_counter + 1) % MSG_SEQ_MAX
        return self._msg_seq_counter

    def _should_use_passive_reply(self, msg_id: str, can_passive_reply: bool) -> bool:
        """按配置决定是否实际使用 msg_id 被动回复。"""
        if not can_passive_reply or not msg_id:
            return False

        if not self._enable_passive_reply_probability:
            return True

        if random.random() < self._passive_reply_rate:
            logger.info(f"消息 {msg_id} 命中被动回复概率 rate={self._passive_reply_rate:.2f}")
            return True

        logger.info(f"消息 {msg_id} 未命中被动回复概率 rate={self._passive_reply_rate:.2f}，降级为主动消息")
        return False

    def _build_text_body(self, content: str) -> dict[str, Any]:
        """根据 Markdown 开关构建普通文本发送体。"""
        if self._markdown_support:
            return {
                "msg_type": MSG_TYPE_MARKDOWN,
                "markdown": {"content": content},
                "msg_seq": self._get_next_msg_seq(),
            }

        return {
            "content": content,
            "msg_type": MSG_TYPE_TEXT,
            "msg_seq": self._get_next_msg_seq(),
        }

    def _compute_retry_delay(self, attempt: int) -> float:
        """计算第 attempt 次重试的等待时间（attempt 从 0 开始）。

        指数退避：base * 2^attempt，上限 max，叠加 jitter 抖动。

        Args:
            attempt: 重试次序（0 表示首次失败后的第一次重试）

        Returns:
            等待秒数（至少 0.1s）
        """
        delay = self._retry_backoff_base * (2 ** attempt)
        delay = min(delay, self._retry_backoff_max)
        # 抖动：在 [1-jitter, 1+jitter] 范围内随机
        if self._retry_jitter > 0:
            factor = 1.0 + (random.random() * 2 - 1) * self._retry_jitter
            delay = max(0.1, delay * factor)
        return delay

    async def send(self, envelope: MessageEnvelope) -> bool:
        """发送 MessageEnvelope 到 QQ 平台并返回整体结果。

        Args:
            envelope: 要发送的消息信封

        Returns:
            bool: Envelope 中所有实际发送动作是否成功
        """
        try:
            return await self._send_message(envelope)
        except Exception:
            logger.error("发送 QQ 消息失败", exc_info=True)
            return False

    async def send_stream(
        self,
        text: str,
        user_openid: str,
        event_id: str,
        msg_id: str,
    ) -> dict[str, Any]:
        """对 C2C 私聊启用流式发送。

        先尽力发送“正在输入”通知，再创建流式会话并发送首片。调用方通过
        ``StreamingController.update()`` 更新完整正文，最后调用 ``end()`` 终结。

        Args:
            text: 初始文本内容
            user_openid: 用户 openid
            event_id: 事件 ID，仅用于事件被动回复
            msg_id: 原始消息 ID，仅用于用户消息被动回复

        Returns:
            包含 success、controller 和结构化 error 的字典。
        """
        try:
            sc = StreamingController(
                token_provider=self._token_provider.ensure_token,
                base_url=self._base_url,
                user_openid=user_openid,
                event_id=event_id,
                msg_id=msg_id,
                http_client=self._http_client,
                seq_provider=self._get_next_msg_seq,
                debug_log_outbound_payload=self._debug_log_outbound_payload,
                throttle_ms=self._streaming_update_interval_ms,
                content_type=self._streaming_content_type,
                rate_limiter=self._stream_rate_limiter,
            )
        except ValueError as exc:
            return {"success": False, "controller": None, "error": str(exc)}

        await sc.send_input_notify()

        if not await sc.start(text):
            logger.warning("流式会话启动失败，由调用方决定是否降级为普通发送")
            return {
                "success": False,
                "controller": None,
                "error": sc.last_error,
            }

        return {"success": True, "controller": sc, "error": None}

    async def _send_message(self, envelope: MessageEnvelope) -> bool:
        """核心发送逻辑并聚合文本与媒体发送结果。"""
        message_segment = envelope.get("message_segment", [])
        message_info = envelope.get("message_info", {})
        metadata: dict[str, Any] = envelope.get("metadata", {}) or {}

        segments = message_segment if isinstance(message_segment, list) else [message_segment]
        group_info = message_info.get("group_info")
        user_info = message_info.get("user_info")

        if group_info:
            target_type = "group"
            target_id = metadata.get("qq_group_openid", "") or group_info.get("group_id", "")
            if not target_id:
                logger.error("群聊消息缺少 group_openid")
                return False
        elif user_info:
            target_type = "user"
            target_id = metadata.get("qq_user_openid", "") or user_info.get("user_id", "")
            if not target_id:
                logger.error("单聊消息缺少 user_openid")
                return False
        else:
            logger.error("消息缺少目标信息（group_info 或 user_info），无法发送")
            return False

        text_content = self._render_text_segments(
            segments,
            render_mentions=target_type == "group",
        )
        msg_id = metadata.get("qq_event_id", "")
        qq_timestamp = metadata.get("qq_timestamp", "")
        passive_reply_selected = self._should_use_passive_reply(msg_id, bool(msg_id))

        token = await self._token_provider.ensure_token()
        headers = {
            "Authorization": f"QQBot {token}",
            "Content-Type": "application/json",
        }
        success = True

        if text_content:
            try:
                success = await self._send_text_message(
                    headers, target_type, target_id, text_content, msg_id,
                    qq_timestamp, passive_reply_selected,
                ) and success
            except Exception:
                logger.error("发送文本消息失败", exc_info=True)
                success = False

        for seg in segments:
            seg_type = seg.get("type", "")
            if seg_type not in _SEGMENT_FILE_TYPE_MAP:
                continue

            file_type = _SEGMENT_FILE_TYPE_MAP[seg_type]
            media_data = seg.get("data", "")
            if file_type == FILE_TYPE_FILE and target_type == "group":
                logger.warning("群聊暂不支持发送文件（QQ 官方限制）")
                continue

            try:
                media_success = await self._send_media_message(
                    headers, target_type, target_id, media_data, file_type,
                    msg_id, qq_timestamp, passive_reply_selected,
                )
            except Exception:
                logger.error(f"发送富媒体失败 (file_type={file_type})", exc_info=True)
                media_success = False
            success = media_success and success

        return success

    async def _send_text_message(
        self,
        headers: dict[str, str],
        target_type: str,
        target_id: str,
        content: str,
        msg_id: str,
        qq_timestamp: str,
        passive_reply_selected: bool,
    ) -> bool:
        """发送文本消息到 QQ 并返回发送结果。"""
        if not content:
            return True

        if target_type == "group":
            url = f"{self._base_url}/v2/groups/{target_id}/messages"
        else:
            url = f"{self._base_url}/v2/users/{target_id}/messages"

        body = self._build_text_body(content)
        msg_type = body.get("msg_type", MSG_TYPE_TEXT)
        msg_seq = body.get("msg_seq", "")
        mode = "Markdown" if msg_type == MSG_TYPE_MARKDOWN else "文本"
        target_label = "群聊" if target_type == "group" else "单聊"

        if not passive_reply_selected or not msg_id:
            logger.info(
                f"使用主动消息发送{target_label}{mode}消息到 {target_id} "
                f"msg_type={msg_type} msg_seq={msg_seq} length={len(content)}"
            )
            await self._post_api(url, headers, body)
            return True
        async with self._passive_reply_lock(target_type, target_id, msg_id):
            if self._should_attach_msg_id(
                target_type,
                target_id,
                msg_id,
                qq_timestamp,
                passive_reply_selected,
            ):
                body["msg_id"] = msg_id
                logger.info(
                    f"使用被动回复发送{target_label}{mode}消息到 {target_id} "
                    f"msg_type={msg_type} msg_seq={msg_seq} length={len(content)}"
                )
                await self._post_api(url, headers, body)
                self._reply_limiter.record(target_type, target_id, msg_id)
                return True

            logger.info(
                f"使用主动消息发送{target_label}{mode}消息到 {target_id} "
                f"msg_type={msg_type} msg_seq={msg_seq} length={len(content)}"
            )
            await self._post_api(url, headers, body)
            return True

    # 分片上传临时文件扩展名：按 file_type 提供合理默认，
    # QQ 平台以内容嗅探为主，扩展名用于 file_name 字段兜底
    _CHUNKED_TEMP_SUFFIX: dict[int, str] = {
        FILE_TYPE_IMAGE: ".png",
        FILE_TYPE_VIDEO: ".mp4",
        FILE_TYPE_VOICE: ".wav",
        FILE_TYPE_FILE: ".bin",
    }

    async def _upload_inline_base64_chunked(
        self,
        target_type: str,
        target_id: str,
        base64_payload: str,
        file_type: int,
    ) -> dict[str, Any] | None:
        """将内联 Base64 媒体落盘为临时文件后走分片上传。

        官方 /files 接口只文档化了 url 与 upload_id 两种上传方式，
        file_data 直传属未文档化行为；此方法把 Core 传来的 Base64 数据
        转换为官方推荐的分片上传路径。

        Args:
            target_type: "group" 或 "user"
            target_id: group_openid 或 user_openid
            base64_payload: 已经过 _normalize_media_source 校验的纯 Base64
            file_type: 1=图片, 2=视频, 3=语音, 4=文件

        Returns:
            上传响应 dict（含 file_info）；失败返回 None
        """
        suffix = self._CHUNKED_TEMP_SUFFIX.get(file_type, ".bin")
        tmp_path: str | None = None
        try:
            data = base64.b64decode(base64_payload)
            fd, tmp_path = tempfile.mkstemp(prefix="qqbot_media_", suffix=suffix)
            with os.fdopen(fd, "wb") as f:
                f.write(data)

            logger.info(
                f"内联媒体走分片上传 file_type={file_type} "
                f"size={len(data)} target={target_type}:{target_id}"
            )
            return await chunked_upload(
                base_url=self._base_url,
                token_provider=self._token_provider.ensure_token,
                target_type=target_type,
                target_id=target_id,
                file_path=tmp_path,
                file_type=file_type,
                http_client=self._http_client,
            )
        except UploadDailyLimitExceededError as e:
            logger.error(f"分片上传失败：超过每日文件容量上限 (size={e.file_size})")
            return None
        except Exception:
            logger.error("分片上传失败", exc_info=True)
            return None
        finally:
            if tmp_path:
                try:
                    os.remove(tmp_path)
                except OSError:
                    logger.warning(f"临时媒体文件清理失败: {tmp_path}")

    def _use_chunked_for_inline(self) -> bool:
        """内联 Base64 媒体是否走分片上传（legacy 之外的 mode 均走）。"""
        return self._media_upload_mode != "legacy"

    async def _send_media_message(
        self,
        headers: dict[str, str],
        target_type: str,
        target_id: str,
        media_data: Any,
        file_type: int,
        msg_id: str,
        qq_timestamp: str,
        passive_reply_selected: bool,
    ) -> bool:
        """发送富媒体消息并返回发送结果。"""
        media_source, is_url, source_error = _normalize_media_source(media_data, file_type)
        if source_error or media_source is None:
            logger.error(f"媒体数据无效: {source_error or '未知错误'}")
            return False

        # 步骤 1：上传媒体
        if target_type == "group":
            upload_url = f"{self._base_url}/v2/groups/{target_id}/files"
        else:
            upload_url = f"{self._base_url}/v2/users/{target_id}/files"

        target_label = "群聊" if target_type == "group" else "单聊"
        media_source_type = "url" if is_url else "base64"
        logger.info(
            f"准备上传{target_label}富媒体 file_type={file_type} source={media_source_type}"
        )

        # 外部 URL 需要 SSRF 检查（DNS 解析已异步化）
        if is_url and await is_private_url(media_source):
            logger.warning(f"SSRF 检查阻止上传: {media_source[:100]}")
            return False

        # 内联 Base64 非 legacy 模式走分片上传（官方文档化路径）
        if not is_url and self._use_chunked_for_inline():
            chunked_resp = await self._upload_inline_base64_chunked(
                target_type,
                target_id,
                media_source,
                file_type,
            )
            if not isinstance(chunked_resp, dict):
                return False
            file_info = chunked_resp.get("file_info", "")
            if not isinstance(file_info, str) or not file_info.strip():
                logger.error("分片上传响应中没有有效 file_info")
                return False
            return await self._send_media_after_upload(
                headers,
                target_type,
                target_id,
                file_info,
                file_type,
                msg_id,
                qq_timestamp,
                passive_reply_selected,
            )

        upload_body: dict[str, Any] = {
            "file_type": file_type,
            "srv_send_msg": False,  # 推荐模式：仅上传不发送
        }

        if is_url:
            upload_body["url"] = media_source
        else:
            upload_body["file_data"] = media_source

        try:
            upload_resp = await self._post_api(upload_url, headers, upload_body)
        except Exception:
            logger.error(f"上传媒体失败 (file_type={file_type})", exc_info=True)
            # fallback: 发送文本链接
            if is_url:
                await self._send_fallback_link(
                    headers,
                    target_type,
                    target_id,
                    media_source,
                    msg_id,
                    qq_timestamp,
                    passive_reply_selected,
                )
            return False

        file_info = upload_resp.get("file_info", "") if isinstance(upload_resp, dict) else ""

        if not isinstance(file_info, str) or not file_info.strip():
            code_val = upload_resp.get("code", "") if isinstance(upload_resp, dict) else ""
            msg_val = str(upload_resp.get("message", ""))[:120] if isinstance(upload_resp, dict) else ""
            logger.error(f"上传媒体失败，响应中没有有效 file_info: code={code_val} message={msg_val}")
            return False

        return await self._send_media_after_upload(
            headers,
            target_type,
            target_id,
            file_info,
            file_type,
            msg_id,
            qq_timestamp,
            passive_reply_selected,
        )

    async def _send_media_after_upload(
        self,
        headers: dict[str, str],
        target_type: str,
        target_id: str,
        file_info: str,
        file_type: int,
        msg_id: str,
        qq_timestamp: str,
        passive_reply_selected: bool,
    ) -> bool:
        """上传成功后发送 media 消息 (msg_type=7) 并处理被动回复。"""
        target_label = "群聊" if target_type == "group" else "单聊"

        # 步骤 2：发送 media 消息 (msg_type=7)
        if target_type == "group":
            send_url = f"{self._base_url}/v2/groups/{target_id}/messages"
        else:
            send_url = f"{self._base_url}/v2/users/{target_id}/messages"

        send_body: dict[str, Any] = {
            "msg_type": MSG_TYPE_MEDIA,
            "media": {"file_info": file_info},
            "msg_seq": self._get_next_msg_seq(),
        }
        if target_type == "group":
            send_body["content"] = ""

        if not passive_reply_selected or not msg_id:
            logger.info(
                f"发送{target_label}富媒体消息到 {target_id} msg_type={MSG_TYPE_MEDIA} "
                f"msg_seq={send_body.get('msg_seq', '')} file_type={file_type} passive=False"
            )
            await self._post_api(send_url, headers, send_body)
            return True

        async with self._passive_reply_lock(target_type, target_id, msg_id):
            can_passive_reply = self._should_attach_msg_id(
                target_type,
                target_id,
                msg_id,
                qq_timestamp,
                passive_reply_selected,
            )
            if can_passive_reply:
                send_body["msg_id"] = msg_id

            logger.info(
                f"发送{target_label}富媒体消息到 {target_id} msg_type={MSG_TYPE_MEDIA} "
                f"msg_seq={send_body.get('msg_seq', '')} file_type={file_type} "
                f"passive={can_passive_reply}"
            )
            await self._post_api(send_url, headers, send_body)
            if can_passive_reply:
                self._reply_limiter.record(target_type, target_id, msg_id)
            return True

    async def _post_api(
        self,
        url: str,
        headers: dict[str, str],
        body: dict[str, Any],
    ) -> dict[str, Any]:
        """发送 POST 请求到 QQ REST API。

        包含错误处理、token 过期重试、网络错误兜底重试逻辑。

        - 网络错误（httpx.RequestError：ConnectError / TimeoutException / ReadError
          / NetworkError 等）按指数退避 + 抖动重试，最多 retry_max_attempts 次
        - 401 token 过期：刷新 token 后立即重试一次（与网络重试独立）
        - HTTP 状态码错误（4xx/5xx）：不重试，直接抛出
        - 429 限频：不重试，由调用方降级处理

        Args:
            url: 完整的 API URL
            headers: 请求头（不会就地修改，401 重试时用副本）
            body: 请求体

        Returns:
            dict: API 响应 JSON

        Raises:
            httpx.HTTPStatusError: QQ API 返回非 2xx 状态码
            httpx.RequestError: 网络/连接/超时错误（重试耗尽后抛出最后一次的异常）
        """
        last_exception: httpx.RequestError | None = None
        total_attempts = self._retry_max_attempts + 1  # +1 因为首次不算重试

        for attempt in range(total_attempts):
            try:
                if self._debug_log_outbound_payload:
                    logger.debug(f"QQ API POST 请求体: url={url} body={body}")
                response = await self._http_client.post(url, headers=headers, json=body)

                if response.status_code == 401:
                    # Token 过期，刷新后重试（用 headers 副本，不污染调用方栈上对象）
                    logger.warning("Token 可能已过期，刷新后重试")
                    await self._token_provider.fetch_token()
                    retry_headers = {
                        **headers,
                        "Authorization": f"QQBot {self._token_provider.access_token}",
                    }
                    if self._debug_log_outbound_payload:
                        logger.debug(f"QQ API POST 401 重试请求体: url={url} body={body}")
                    response = await self._http_client.post(url, headers=retry_headers, json=body)

                response.raise_for_status()

                if response.status_code == 204 or not response.content:
                    return {}

                return response.json()

            except httpx.HTTPStatusError as e:
                # 业务错误不重试，直接记录并抛出
                error_body = ""
                try:
                    error_body = e.response.text
                except Exception:
                    pass

                if e.response.status_code == 429:
                    # 429 响应体可能含 QQ 内部 trace，仅记 warning 不写完整 body
                    logger.warning(f'QQ API 限频 (429) status={e.response.status_code} url={url}')
                else:
                    logger.error(f'QQ API 错误 status={e.response.status_code} body={error_body[:500]} url={url}')
                raise
            except httpx.RequestError as e:
                last_exception = e
                if attempt >= self._retry_max_attempts:
                    logger.warning(
                        f'QQ API 请求失败 type={type(e).__name__} url={url} '
                        f'(已重试 {attempt} 次，放弃)'
                    )
                    raise
                delay = self._compute_retry_delay(attempt)
                logger.warning(
                    f'QQ API 请求失败 type={type(e).__name__} url={url} '
                    f'({attempt + 1}/{total_attempts})，{delay:.2f}s 后重试'
                )
                await asyncio.sleep(delay)

        # 理论不可达（循环要么 return 要么 raise），防御性抛出
        if last_exception:
            raise last_exception
        raise RuntimeError("unreachable")

    @staticmethod
    def _passive_reply_rules(target_type: str) -> tuple[int, int]:
        """返回当前消息场景的被动回复有效期和次数上限。"""
        if target_type == "user":
            return C2C_PASSIVE_REPLY_WINDOW, C2C_MESSAGE_REPLY_LIMIT
        if target_type == "group":
            return GROUP_PASSIVE_REPLY_WINDOW, GROUP_MESSAGE_REPLY_LIMIT
        return 0, 0

    def _can_passive_reply(
        self,
        target_type: str,
        msg_id: str,
        qq_timestamp: str,
    ) -> bool:
        """判断当前时刻是否仍可使用 msg_id 被动回复。"""
        if not msg_id:
            return False

        window, _limit = self._passive_reply_rules(target_type)
        if window <= 0:
            return False

        if qq_timestamp:
            try:
                dt_str = qq_timestamp.replace("Z", "+00:00")
                msg_time = datetime.fromisoformat(dt_str)
                now = datetime.now(timezone.utc)

                if msg_time.tzinfo is None:
                    msg_time = msg_time.replace(tzinfo=timezone.utc)

                elapsed = (now - msg_time).total_seconds()
                return elapsed < window

            except (ValueError, TypeError):
                logger.debug(f"无法解析时间戳 {qq_timestamp}，跳过时间窗口检查")
                return True

        return True

    def _passive_reply_lock(
        self,
        target_type: str,
        target_id: str,
        msg_id: str,
    ) -> asyncio.Lock:
        """返回当前被动回复键对应的分段锁。"""
        key = (target_type, target_id, msg_id)
        return self._passive_reply_locks[hash(key) % len(self._passive_reply_locks)]

    def _should_attach_msg_id(
        self,
        target_type: str,
        target_id: str,
        msg_id: str,
        qq_timestamp: str,
        passive_reply_selected: bool,
    ) -> bool:
        """在最终消息请求前即时检查是否应携带 msg_id。"""
        if not passive_reply_selected or not msg_id:
            return False

        if not self._can_passive_reply(target_type, msg_id, qq_timestamp):
            logger.info(f"消息 {msg_id} 被动回复已超时，降级为主动消息")
            return False

        _window, limit = self._passive_reply_rules(target_type)
        allowed, _remaining, fallback_reason = self._reply_limiter.check(
            target_type,
            target_id,
            msg_id,
            limit,
        )
        if allowed:
            return True

        reason_text = "超时" if fallback_reason == "expired" else "超过次数限制"
        logger.info(f"消息 {msg_id} 被动回复不可用（{reason_text}），降级为主动消息")
        return False

    def _render_text_segments(
        self,
        segments: list[dict[str, Any]],
        *,
        render_mentions: bool,
    ) -> str:
        """按原始顺序渲染文本和群聊 @ 消息段。

        Args:
            segments: 消息段列表
            render_mentions: 是否将 at 段渲染为 QQ 群聊 @ 标签

        Returns:
            str: 合并后的出站文本
        """
        texts: list[str] = []
        for seg in segments:
            seg_type = seg.get("type", "")
            data = seg.get("data", "")

            if seg_type == "text" and isinstance(data, str):
                texts.append(data)
            elif seg_type == "at" and render_mentions and isinstance(data, str) and data:
                openid = html.escape(data, quote=True)
                texts.append(f'<qqbot-at-user id="{openid}" />')
            elif seg_type == "seglist" and isinstance(data, list):
                texts.append(
                    self._render_text_segments(
                        data,
                        render_mentions=render_mentions,
                    )
                )

        return "".join(texts)

    @property
    def base_url(self) -> str:
        """返回 REST API 基础 URL（供 Service 等外部组件使用）。"""
        return self._base_url

    @property
    def env(self) -> str:
        """返回运行环境标识。"""
        return self._env

    @property
    def bot_name(self) -> str:
        """返回 Bot 名称。"""
        return self._bot_name

    async def get_token(self) -> str:
        """获取当前有效的 access_token（供 Service 等外部组件使用）。

        Returns:
            str: 当前有效的 access_token
        """
        return await self._token_provider.ensure_token()

    async def post_api(
        self,
        url: str,
        headers: dict[str, str],
        body: dict[str, Any],
    ) -> dict[str, Any]:
        """发送 POST 请求到 QQ REST API（供 Service 等外部组件使用）。

        包含错误处理和 token 过期重试逻辑。

        Args:
            url: 完整的 API URL
            headers: 请求头（不会就地修改，401 重试时用副本）
            body: 请求体

        Returns:
            dict: API 响应 JSON
        """
        return await self._post_api(url, headers, body)

    async def send_proactive_text(
        self,
        target_type: str,
        target_id: str,
        text: str,
    ) -> dict[str, Any]:
        """主动发送文本消息（不带 msg_id 被动回复）。

        供 QQBotService 调用，复用既有 _post_api 逻辑。

        Args:
            target_type: "user" (C2C) 或 "group"
            target_id: user_openid 或 group_openid
            text: 文本内容

        Returns:
            dict with success, message_id, error。
            对外 error 信息做白名单过滤，详细错误只进日志。
        """
        try:
            token = await self._token_provider.ensure_token()
            headers = {
                "Authorization": f"QQBot {token}",
                "Content-Type": "application/json",
            }

            if target_type == "group":
                url = f"{self._base_url}/v2/groups/{target_id}/messages"
            else:
                url = f"{self._base_url}/v2/users/{target_id}/messages"

            body = self._build_text_body(text)
            msg_type = body.get("msg_type", MSG_TYPE_TEXT)
            mode = "Markdown" if msg_type == MSG_TYPE_MARKDOWN else "文本"
            logger.info(
                f"主动发送{target_type}{mode}消息到 {target_id} "
                f"msg_type={msg_type} msg_seq={body.get('msg_seq', '')} length={len(text)}"
            )
            resp = await self._post_api(url, headers, body)
            message_id, ref_idx = _extract_sent_message_identifiers(resp)
            return {
                "success": True,
                "message_id": message_id,
                "ref_idx": ref_idx,
            }
        except Exception as e:
            logger.error("主动消息发送失败", exc_info=True)
            return {"success": False, "error": _sanitize_proactive_error(e)}

    async def send_proactive_image(
        self,
        target_type: str,
        target_id: str,
        image_data: str,
    ) -> dict[str, Any]:
        """主动发送图片消息。

        供 QQBotService 调用。对 URL 形式的 image_data 执行 SSRF 检查，
        与 _send_media_message 的安全策略保持一致。

        Args:
            target_type: "user" 或 "group"
            target_id: 目标 openid
            image_data: base64 字符串或公网 URL

        Returns:
            dict with success, message_id, error。
            对外 error 信息做白名单过滤，详细错误只进日志。
        """
        try:
            image_source, is_url, source_error = _normalize_media_source(
                image_data,
                FILE_TYPE_IMAGE,
            )
            if source_error or image_source is None:
                logger.warning(f"主动图片数据无效: {source_error or '未知错误'}")
                return {"success": False, "error": "图片数据无效"}
            if is_url and await is_private_url(image_source):
                logger.warning(f"SSRF 检查阻止主动上传: {image_source[:100]}")
                return {"success": False, "error": "URL 未通过 SSRF 检查"}

            token = await self._token_provider.ensure_token()
            headers = {
                "Authorization": f"QQBot {token}",
                "Content-Type": "application/json",
            }

            # 上传媒体
            if target_type == "group":
                upload_url = f"{self._base_url}/v2/groups/{target_id}/files"
            else:
                upload_url = f"{self._base_url}/v2/users/{target_id}/files"

            is_base64 = not is_url
            logger.info(
                f"准备主动上传图片 target_type={target_type} target_id={target_id} "
                f"source={'url' if is_url else 'base64'}"
            )

            if is_base64 and self._use_chunked_for_inline():
                chunked_resp = await self._upload_inline_base64_chunked(
                    target_type,
                    target_id,
                    image_source,
                    FILE_TYPE_IMAGE,
                )
                if not isinstance(chunked_resp, dict):
                    return {"success": False, "error": "媒体上传失败"}
                file_info = chunked_resp.get("file_info", "")
                if not isinstance(file_info, str) or not file_info.strip():
                    logger.error("主动图片分片上传响应缺少有效 file_info")
                    return {"success": False, "error": "媒体上传失败"}
            else:
                upload_body: dict[str, Any] = {
                    "file_type": FILE_TYPE_IMAGE,
                    "srv_send_msg": False,
                }
                if is_base64:
                    upload_body["file_data"] = image_source
                else:
                    upload_body["url"] = image_source

                upload_resp = await self._post_api(upload_url, headers, upload_body)
                file_info = upload_resp.get("file_info", "") if isinstance(upload_resp, dict) else ""
            if not isinstance(file_info, str) or not file_info.strip():
                logger.error(
                    "主动图片发送失败：响应缺少有效 file_info, "
                    f"code={upload_resp.get('code', '') if isinstance(upload_resp, dict) else ''}, "
                    f"message={str(upload_resp.get('message', ''))[:120] if isinstance(upload_resp, dict) else ''}"
                )
                return {"success": False, "error": "媒体上传失败"}

            # 发送 media 消息
            if target_type == "group":
                send_url = f"{self._base_url}/v2/groups/{target_id}/messages"
                send_body: dict[str, Any] = {
                    "msg_type": MSG_TYPE_MEDIA,
                    "media": {"file_info": file_info},
                    "msg_seq": self._get_next_msg_seq(),
                    "content": "",
                }
            else:
                send_url = f"{self._base_url}/v2/users/{target_id}/messages"
                send_body = {
                    "msg_type": MSG_TYPE_MEDIA,
                    "media": {"file_info": file_info},
                    "msg_seq": self._get_next_msg_seq(),
                }

            logger.info(
                f"主动发送图片消息 target_type={target_type} target_id={target_id} "
                f"msg_type={MSG_TYPE_MEDIA} msg_seq={send_body.get('msg_seq', '')}"
            )
            resp = await self._post_api(send_url, headers, send_body)
            message_id, ref_idx = _extract_sent_message_identifiers(resp)
            return {
                "success": True,
                "message_id": message_id,
                "ref_idx": ref_idx,
            }
        except Exception as e:
            logger.error("主动图片发送失败", exc_info=True)
            return {"success": False, "error": _sanitize_proactive_error(e)}

    async def _send_fallback_link(
        self,
        headers: dict[str, str],
        target_type: str,
        target_id: str,
        media_url: str,
        msg_id: str,
        qq_timestamp: str,
        passive_reply_selected: bool,
    ) -> None:
        """媒体发送失败时发送原始 URL 作为文本链接兜底。

        Args:
            headers: HTTP 请求头
            target_type: 目标类型 "group" 或 "user"
            target_id: group_openid 或 user_openid
            media_url: 原始媒体 URL
            msg_id: 原始消息 ID
            qq_timestamp: 原始消息时间戳
            passive_reply_selected: 当前 Envelope 是否选择被动回复模式
        """
        fallback_text = f"\U0001f4ce {media_url}"
        try:
            await self._send_text_message(
                headers,
                target_type,
                target_id,
                fallback_text,
                msg_id,
                qq_timestamp,
                passive_reply_selected,
            )
            logger.info(f"媒体发送失败，已发送链接兜底: {media_url[:80]}")
        except Exception:
            logger.error(f"链接兜底也发送失败: {media_url[:80]}", exc_info=True)

    async def upload_media_chunked(
        self,
        target_type: str,
        target_id: str,
        file_path: str,
        file_type: int,
    ) -> dict[str, Any]:
        """通过大文件分片上传将本地文件上传到 QQ。

        Args:
            target_type: 目标类型 "group" 或 "user"
            target_id: group_openid 或 user_openid
            file_path: 本地文件路径
            file_type: 1=图片, 2=视频, 3=语音, 4=文件

        Returns:
            dict with file_uuid, file_info, ttl

        Raises:
            UploadDailyLimitExceededError: 超过每日累积上传限制
        """
        return await chunked_upload(
            base_url=self._base_url,
            token_provider=self._token_provider.ensure_token,
            target_type=target_type,
            target_id=target_id,
            file_path=file_path,
            file_type=file_type,
            http_client=self._http_client,
        )