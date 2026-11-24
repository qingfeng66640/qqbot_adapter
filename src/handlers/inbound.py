"""QQ Bot 入站消息处理器：将 QQ Dispatch 事件转换为 MessageEnvelope"""
from __future__ import annotations

import base64
import copy
import json
import re
from typing import Any

import httpx
from mofox_wire import MessageEnvelope
from mofox_wire.builder import MessageBuilder
from mofox_wire.types import UserRole

from src.app.plugin_system.api.log_api import get_logger
from src.kernel.event import get_event_bus

from ..known_users import get_user_nickname, record_known_user
from ..media_diagnostics import private_media_diagnostics
from ..messaging.ark_payload import normalize_ark_data, summarize_ark_data
from ..ssrf_guard import is_private_url

logger = get_logger("qqbot_adapter.message_handler")

# QQ Bot Dispatch 事件类型
EVENT_C2C_MESSAGE_CREATE = "C2C_MESSAGE_CREATE"
EVENT_GROUP_AT_MESSAGE_CREATE = "GROUP_AT_MESSAGE_CREATE"
EVENT_GROUP_MESSAGE_CREATE = "GROUP_MESSAGE_CREATE"
EVENT_FRIEND_ADD = "FRIEND_ADD"
EVENT_FRIEND_DEL = "FRIEND_DEL"
EVENT_GROUP_ADD_ROBOT = "GROUP_ADD_ROBOT"
EVENT_GROUP_DEL_ROBOT = "GROUP_DEL_ROBOT"
EVENT_INTERACTION_CREATE = "INTERACTION_CREATE"
EVENT_GROUP_JOIN_REQUEST = "GROUP_JOIN_REQUEST"
EVENT_GROUP_MEMBER_ADD = "GROUP_MEMBER_ADD"
EVENT_GROUP_MEMBER_REMOVE = "GROUP_MEMBER_REMOVE"
QQBOT_INTERACTION_CREATE_EVENT = "qqbot_adapter.interaction_create"
QQBOT_GROUP_JOIN_REQUEST_EVENT = "qqbot_adapter.group_join_request"
QQBOT_GROUP_MEMBER_ADD_EVENT = "qqbot_adapter.group_member_add"
QQBOT_GROUP_MEMBER_REMOVE_EVENT = "qqbot_adapter.group_member_remove"


def _extract_message_ref_idx(payload: dict[str, Any]) -> str:
    """从消息场景扩展字段中提取当前消息的引用索引。"""
    message_scene = payload.get("message_scene")
    if not isinstance(message_scene, dict):
        return ""
    extensions = message_scene.get("ext")
    if not isinstance(extensions, list):
        return ""
    for extension in extensions:
        if not isinstance(extension, str) or not extension.startswith("msg_idx="):
            continue
        ref_idx = extension.removeprefix("msg_idx=").strip()
        if ref_idx:
            return ref_idx
    return ""


def _normalize_group_member_event(
    payload: dict[str, Any],
    event_type: str,
) -> dict[str, Any] | None:
    """标准化 QQ 群成员变更事件。"""
    group_openid = payload.get("group_openid")
    member_openid = payload.get("member_openid")
    if not isinstance(group_openid, str) or not group_openid.strip():
        return None
    if not isinstance(member_openid, str) or not member_openid.strip():
        return None
    timestamp = payload.get("timestamp", 0)
    if isinstance(timestamp, bool) or not isinstance(timestamp, int):
        timestamp = 0
    user_openid = payload.get("user_openid", "")
    if not isinstance(user_openid, str):
        user_openid = ""
    return {
        "event_type": event_type,
        "timestamp": timestamp,
        "group_openid": group_openid.strip(),
        "member_openid": member_openid.strip(),
        "user_openid": user_openid.strip(),
        "raw_event": copy.deepcopy(payload),
    }


def _optional_text(payload: dict[str, Any], field: str) -> str:
    """Accept nonblank platform text without stringifying malformed values."""
    value = payload.get(field)
    return value.strip() if isinstance(value, str) else ""


def _object_list(value: Any) -> list[dict[str, Any]]:
    """Keep only object entries from a QQ JSON array."""
    return [entry for entry in value if isinstance(entry, dict)] if isinstance(value, list) else []


class MessageHandler:
    """QQ Bot 入站消息处理器。

    将 QQ 官方 Bot 的 Dispatch 事件 JSON 转换为 Neo-MoFox 的 MessageEnvelope。
    支持单聊 (C2C_MESSAGE_CREATE) 和群聊消息 (GROUP_AT_MESSAGE_CREATE, GROUP_MESSAGE_CREATE)。
    INTERACTION_CREATE 与 GROUP_JOIN_REQUEST 通过专用 EventBus 事件开放，
    不生成 MessageEnvelope。

    群聊事件 author.username 可直接使用；C2C 事件不返回 username，
    需通过 `get_user_nickname` 跨场景查找（手动映射 > 群聊学习 > 兜底）。

    注意：命令路由完全交给 MoFox 框架的 distributor → CommandManager 统一识别和
    权限检查。本处理器不在入队前拦截 / 开头的消息，也不做任何命令旁路逻辑。
    """

    def __init__(self, http_client: httpx.AsyncClient | None = None) -> None:
        """初始化消息处理器。

        Args:
            http_client: 共享的 httpx.AsyncClient（由 QQBotAdapter 注入），
                         用于下载附件。None 时回退到独立 client
                         （仅用于单元测试，生产路径由 plugin 注入共享 client）。
        """
        self._http_client = http_client

    async def convert(
        self,
        t: str,
        d: dict[str, Any],
        platform: str,
        features_config: Any,
        account_id: str = "default",
        _full_config: Any = None,
        *,
        event_id: Any = None,
    ) -> MessageEnvelope | None:
        """将 QQ Bot 事件转换为 MessageEnvelope。

        Args:
            t: 事件类型（如 C2C_MESSAGE_CREATE）
            d: 事件数据
            platform: 平台标识
            features_config: 功能特性配置
            account_id: 账号 ID
            _full_config: 完整插件配置（私有保留参数，当前未使用）
            event_id: Gateway 外层 id，仅用于互动回调的被动回复。

        Returns:
            MessageEnvelope | None: 转换后的消息信封，不需要处理时返回 None
        """
        if t == EVENT_C2C_MESSAGE_CREATE:
            # 记录已知用户（异步，不阻塞事件循环）
            author = d.get("author", {})
            user_openid = author.get("user_openid", "")
            if user_openid:
                await record_known_user(
                    account_id, "c2c", user_openid, author.get("username", "")
                )
            return await self._handle_c2c_message(d, platform, features_config, account_id)
        elif t in (EVENT_GROUP_AT_MESSAGE_CREATE, EVENT_GROUP_MESSAGE_CREATE):
            # 记录已知用户（异步，不阻塞事件循环）
            author = d.get("author", {})
            member_openid = author.get("member_openid", "")
            group_openid = d.get("group_openid", "")
            if member_openid:
                await record_known_user(
                    account_id, "group", member_openid,
                    author.get("username", ""),
                    group_openid,
                )
            return await self._handle_group_at_message(d, t, platform, features_config)
        elif t == EVENT_INTERACTION_CREATE:
            await self._handle_interaction_create(d, features_config, event_id)
            return None
        elif t == EVENT_GROUP_JOIN_REQUEST:
            await self._handle_group_join_request(d, features_config)
            return None
        elif t in (EVENT_GROUP_MEMBER_ADD, EVENT_GROUP_MEMBER_REMOVE):
            await self._handle_group_member_event(t, d, features_config)
            return None
        elif t in (EVENT_FRIEND_ADD, EVENT_GROUP_ADD_ROBOT):
            logger.info(f"收到系统事件: {t}")
            return None
        else:
            # 未处理的事件类型，debug 级别打印 payload 避免生产环境刷屏/泄露用户数据
            # 同时保留排查能力（debug_log_raw_payload 开启时仍 info 打印）
            if getattr(features_config, "debug_log_raw_payload", False):
                logger.info(f'未处理事件 (t={t}) 原始 payload:\n{json.dumps(d, ensure_ascii=False, indent=2)}')
            else:
                logger.debug(f'未处理事件 (t={t}) 原始 payload:\n{json.dumps(d, ensure_ascii=False, indent=2)}')
            return None

    def _maybe_log_payload(self, d: dict[str, Any], t: str, features_config: Any) -> None:
        """如果开启了 debug_log_raw_payload 配置，打印原始 payload。"""
        if getattr(features_config, "debug_log_raw_payload", False):
            logger.info(f"收到 {t} 原始 payload:\n{json.dumps(d, ensure_ascii=False, indent=2)}")

    def _replace_mentions(self, content: str, mentions: list[dict[str, Any]]) -> str:
        """替换 content 中的 <@OPENID> 为可读格式 @<username：openid>。"""
        if not mentions:
            return content

        mention_map: dict[str, str] = {}
        for m in mentions:
            uid = m.get("id", "") or m.get("member_openid", "")
            username = m.get("username", "") or uid
            if uid:
                mention_map[uid] = f"@<{username}：{uid}>"

        def _replace(match: re.Match[str]) -> str:
            uid = match.group(1)
            return mention_map.get(uid, match.group(0))

        return re.sub(r"<@([A-F0-9]+)>", _replace, content)

    @staticmethod
    def _sanitize_content(content: str) -> str:
        """清理 QQ 消息中的特殊标记。

        - <faceType=N,faceId="M",ext="base64_json"> → 解析 ext 提取描述
        - <emoji:id> → 保留（标准格式）
        - <#channel_id> → [频道:channel_id]
        """
        def _replace_face_tag(match: re.Match[str]) -> str:
            """解析 faceType 标签并返回可读文本。"""
            face_type = match.group("ft")
            face_id = match.group("fid") or ""
            ext_b64 = match.group("ext") or ""

            # 尝试解析 ext 中的 base64 JSON
            ext_text = ""
            if ext_b64:
                try:
                    ext_json = json.loads(base64.b64decode(ext_b64).decode("utf-8"))
                    ext_text = ext_json.get("text", "").strip()
                except Exception:
                    pass

            # 有文本描述的优先使用
            if ext_text:
                return ext_text

            # 有 faceId 但不是 "0"（非默认），说明是已知系统表情
            if face_id and face_id != "0":
                return f"[QQ表情{face_type}#{face_id}]"

            # 无法解析，给通用占位符
            return "[QQ表情]"

        # 替换 <faceType=N,faceId="M",ext="base64"> 格式
        content = re.sub(
            r'<faceType=(?P<ft>\d+),faceId="(?P<fid>[^"]*)",ext="(?P<ext>[^"]*)"\s*>',
            _replace_face_tag,
            content,
        )

        # 替换 <#channel_id> 频道引用
        content = re.sub(r"<#(\d+)>", r"[频道:\1]", content)

        return content

    @staticmethod
    def _prepend_quote_content(content: str, msg_elements: Any) -> str:
        """将引用消息的原文拼接到 content 前。

        QQ Bot 引用消息会在 msg_elements 中包含被引用的消息内容。
        格式化为 "「引用xxx的消息：原文」\n当前消息" 供 LLM 理解上下文。

        Args:
            content: 当前消息文本
            msg_elements: msg_elements 数组

        Returns:
            str: 拼接后的完整内容
        """
        for elem in _object_list(msg_elements):
            author = elem.get("author")
            author_name = _optional_text(author, "username") if isinstance(author, dict) else ""
            author_name = author_name or "未知用户"
            quoted_content = elem.get("content")
            if not isinstance(quoted_content, str) or not quoted_content:
                quoted_content = "[非文本消息]"
            quote_line = f"「引用{author_name}的消息：{quoted_content}」"

            # 将引用内容放在最前面
            if content:
                content = f"{quote_line}\n{content}"
            else:
                content = quote_line

        return content

    async def _handle_c2c_message(
        self,
        d: dict[str, Any],
        platform: str,
        features_config: Any,
        account_id: str = "default",
    ) -> MessageEnvelope | None:
        """处理单聊消息 (C2C_MESSAGE_CREATE)"""
        if not getattr(features_config, "enable_c2c_message", True):
            return None

        author = d.get("author", {})
        user_openid = author.get("user_openid", "")
        # 私聊 username 通常为空（QQ 官方 C2C 事件不返回 username）
        # 按优先级查找昵称：手动映射 > 群聊学习 > c2c 记录 > 前 8 位兜底
        raw_username = author.get("username", "")
        if raw_username:
            username = raw_username
        else:
            manual_map = self._parse_alias_map(features_config)
            learned = await get_user_nickname(account_id, user_openid, manual_map)
            username = learned or f"QQ用户_{user_openid[:8]}"
        raw_content = d.get("content")
        content = raw_content if isinstance(raw_content, str) else ""
        message_id = d.get("id", "")
        attachments = d.get("attachments") or []
        timestamp = d.get("timestamp", "")
        msg_elements = d.get("msg_elements") or []

        # 调试：打印原始 payload
        self._maybe_log_payload(d, EVENT_C2C_MESSAGE_CREATE, features_config)

        # 引用消息：将引用的原文拼到 content 前
        content = self._prepend_quote_content(content, msg_elements)

        # 清理 QQ 特殊标记（表情等）
        content = self._sanitize_content(content)

        # 检查封禁列表
        if self._is_user_banned(user_openid, features_config):
            logger.debug(f"用户 {user_openid} 在封禁列表中，跳过消息")
            return None

        # 检查私聊黑白名单
        if not self._check_private_list(user_openid, features_config):
            return None

        # 卡片仅保留有界元数据；已有正文（含引用）不重复添加摘要。
        ark = normalize_ark_data(d.get("ark_data"))
        if ark is not None and not content.strip():
            content = summarize_ark_data(ark)

        # 处理附件（下载图片/语音等），不从卡片 preview 构造附件。
        segments = await self._build_segments(content, attachments)

        builder = (
            MessageBuilder()
            .direction("incoming")
            .message_id(message_id)
            .from_user(
                user_openid,
                platform=platform,
                nickname=username,
                role=UserRole.MEMBER,
            )
        )

        for seg in segments:
            builder.raw_segment(seg)

        envelope = builder.build()
        message_info = envelope["message_info"]
        extra = message_info.setdefault("extra", {})
        extra["qq_ref_idx"] = _extract_message_ref_idx(d)
        if ark is not None:
            extra["qq_ark"] = ark

        # 存储原始数据用于被动回复
        if "metadata" not in envelope:
            envelope["metadata"] = {}
        envelope["metadata"]["qq_event_id"] = d.get("id", "")
        envelope["metadata"]["qq_event_type"] = EVENT_C2C_MESSAGE_CREATE
        envelope["metadata"]["qq_user_openid"] = user_openid
        if timestamp:
            envelope["metadata"]["qq_timestamp"] = timestamp

        return envelope

    async def _handle_group_at_message(
        self,
        d: dict[str, Any],
        t: str,
        platform: str,
        features_config: Any,
    ) -> MessageEnvelope | None:
        """处理群聊消息 (GROUP_AT_MESSAGE_CREATE / GROUP_MESSAGE_CREATE)"""
        if not getattr(features_config, "enable_group_message", True):
            return None

        author = d.get("author", {})
        member_openid = author.get("member_openid", "")
        username = author.get("username", "") or f"群成员_{member_openid[:8]}"
        raw_content = d.get("content")
        content = raw_content.strip() if isinstance(raw_content, str) else ""
        group_openid = d.get("group_openid", "")
        message_id = d.get("id", "")
        attachments = d.get("attachments") or []
        timestamp = d.get("timestamp", "")
        mentions = _object_list(d.get("mentions"))
        msg_elements = d.get("msg_elements") or []

        # 调试：打印原始 payload
        self._maybe_log_payload(d, t, features_config)

        bot_was_mentioned = self._is_bot_mentioned(t, mentions)

        # ── 群消息门控检查 ──
        gate_result = self._apply_group_message_gate(
            mentions=mentions,
            bot_was_mentioned=bot_was_mentioned,
            features_config=features_config,
        )
        if gate_result == "skip":
            return None

        # 引用消息：将引用的原文拼到 content 前
        content = self._prepend_quote_content(content, msg_elements)

        # 替换 <@OPENID> 为 @<username：openid>
        content = self._replace_mentions(content, mentions)

        # 清理 QQ 特殊标记（表情等）
        content = self._sanitize_content(content)

        # 检查封禁列表
        if self._is_user_banned(member_openid, features_config):
            logger.debug(f"群成员 {member_openid} 在封禁列表中，跳过消息")
            return None

        # 检查群聊黑白名单
        if not self._check_group_list(group_openid, features_config):
            return None

        # 两种群事件与 C2C 共用卡片规范化，不改变附件和提及处理。
        ark = normalize_ark_data(d.get("ark_data"))
        if ark is not None and not content.strip():
            content = summarize_ark_data(ark)

        # 处理附件
        segments = await self._build_segments(content, attachments)

        builder = (
            MessageBuilder()
            .direction("incoming")
            .message_id(message_id)
            .from_user(
                member_openid,
                platform=platform,
                nickname=username,
                role=UserRole.MEMBER,
            )
            .from_group(group_openid, platform=platform)
        )

        for seg in segments:
            builder.raw_segment(seg)

        envelope = builder.build()
        message_info = envelope["message_info"]
        extra = message_info.setdefault("extra", {})
        extra["bot_was_mentioned"] = bot_was_mentioned
        extra["qq_ref_idx"] = _extract_message_ref_idx(d)
        if ark is not None:
            extra["qq_ark"] = ark

        # 存储原始数据用于被动回复
        if "metadata" not in envelope:
            envelope["metadata"] = {}
        envelope["metadata"]["qq_event_id"] = d.get("id", "")
        envelope["metadata"]["qq_event_type"] = t
        envelope["metadata"]["qq_group_openid"] = group_openid
        envelope["metadata"]["qq_member_openid"] = member_openid
        if timestamp:
            envelope["metadata"]["qq_timestamp"] = timestamp

        return envelope

    async def _build_segments(
        self,
        content: str,
        attachments: list[dict[str, Any]],
    ) -> list[dict[str, Any]]:
        """构建消息段列表。

        Args:
            content: 文本内容
            attachments: 附件列表

        Returns:
            list[dict]: 消息段列表
        """
        segments: list[dict[str, Any]] = []

        # 文本内容
        if content:
            segments.append({"type": "text", "data": content})

        # 附件（图片/语音/视频/文件）
        for att in attachments:
            content_type = att.get("content_type", "")
            att_url = att.get("url", "")

            if not att_url:
                continue

            if content_type.startswith("image/"):
                # 尝试下载图片并转为 base64
                try:
                    img_base64 = await self._download_as_base64(att_url)
                    if img_base64:
                        segments.append({"type": "image", "data": img_base64})
                    else:
                        segments.append({"type": "image", "data": att_url})
                except Exception:
                    logger.debug("下载图片失败，使用 URL 代替")
                    segments.append({"type": "image", "data": att_url})

            elif content_type.startswith("audio/") or att.get("voice_wav_url"):
                voice_url = att.get("voice_wav_url") or att_url
                try:
                    voice_base64 = await self._download_as_base64(voice_url)
                    if voice_base64:
                        segments.append({"type": "voice", "data": voice_base64})
                    else:
                        segments.append({"type": "voice", "data": voice_url})
                except Exception:
                    logger.debug("下载语音失败，使用 URL 代替")
                    segments.append({"type": "voice", "data": voice_url})

            elif content_type.startswith("video/"):
                segments.append({
                    "type": "video",
                    "data": {
                        "url": att_url,
                        "filename": att.get("filename", "video.mp4"),
                        "size_mb": round(att.get("size", 0) / (1024 * 1024), 2),
                    },
                })

            elif content_type == "file" or content_type.startswith("file/"):
                # QQ 图片可能以 "file" 类型发送（非 "image/xxx"），通过文件名后缀区分
                filename: str = att.get("filename", "")
                if filename.lower().endswith((".png", ".jpg", ".jpeg", ".gif", ".webp", ".bmp")):
                    try:
                        img_base64 = await self._download_as_base64(att_url)
                        if img_base64:
                            segments.append({"type": "image", "data": img_base64})
                        else:
                            segments.append({"type": "image", "data": att_url})
                    except Exception:
                        logger.debug("下载文件图片失败，使用 URL 代替")
                        segments.append({"type": "image", "data": att_url})
                else:
                    segments.append({
                        "type": "file",
                        "data": {
                            "url": att_url,
                            "filename": filename or "unknown",
                            "size": att.get("size", 0),
                        },
                    })

            else:
                # 未知附件类型（如合并转发卡片）：记录类型名方便后续支持
                logger.info("收到未识别类型的附件")
                segments.append({
                    "type": "unknown",
                    "data": {
                        "content_type": content_type,
                        "url": att_url,
                        "filename": att.get("filename", "未知附件"),
                        "size": att.get("size", 0),
                    },
                })

        # 兜底：没有任何段时（纯合并转发等），添加占位文本防止 builder.build() 崩溃
        if not segments:
            segments.append({"type": "text", "data": "[不支持的消息类型]"})

        return segments

    async def _download_as_base64(self, url: str) -> str | None:
        """下载 URL 内容并转为 base64 字符串。

        Args:
            url: 资源 URL

        Returns:
            str | None: base64 字符串，失败返回 None
        """
        try:
            # SSRF 检查（DNS 解析已异步化，不会阻塞事件循环）
            if await is_private_url(url):
                logger.warning("SSRF 检查阻止下载附件")
                return None

            # 共享 client（生产）或独立 client（测试回退）
            with private_media_diagnostics():
                if self._http_client is not None:
                    response = await self._http_client.get(url)
                else:
                    async with httpx.AsyncClient(timeout=30.0, trust_env=False) as client:
                        response = await client.get(url)
            response.raise_for_status()
            data = response.content
            return base64.b64encode(data).decode("utf-8")
        except Exception:
            logger.debug("下载附件资源失败")
            return None

    def _is_user_banned(self, user_id: str, features_config: Any) -> bool:
        """检查用户是否在封禁列表中"""
        ban_list = [str(item) for item in getattr(features_config, "ban_user_id", [])]
        return str(user_id) in ban_list

    def _check_group_list(self, group_openid: str, features_config: Any) -> bool:
        """检查群聊是否应该处理（黑白名单过滤）"""
        group_list_type = getattr(features_config, "group_list_type", "blacklist")
        group_list = [str(item) for item in getattr(features_config, "group_list", [])]

        if not group_list:
            return True

        gid = str(group_openid)
        if group_list_type == "blacklist":
            if gid in group_list:
                logger.debug(f"群聊 {gid} 在黑名单中，跳过")
                return False
            return True
        else:  # whitelist
            if gid not in group_list:
                logger.debug(f"群聊 {gid} 不在白名单中，跳过")
                return False
            return True

    def _check_private_list(self, user_openid: str, features_config: Any) -> bool:
        """检查私聊用户是否应该处理（黑白名单过滤）"""
        private_list_type = getattr(features_config, "private_list_type", "blacklist")
        private_list = [str(item) for item in getattr(features_config, "private_list", [])]

        if not private_list:
            return True

        uid = str(user_openid)
        if private_list_type == "blacklist":
            if uid in private_list:
                logger.debug(f"用户 {uid} 在私聊黑名单中，跳过")
                return False
            return True
        else:  # whitelist
            if uid not in private_list:
                logger.debug(f"用户 {uid} 不在私聊白名单中，跳过")
                return False
            return True

    @staticmethod
    def _parse_alias_map(features_config: Any) -> dict[str, str]:
        """解析 config.features.user_alias_map 列表为 {openid: nickname} 字典。

        列表项格式：openid:nickname（昵称可含冒号，仅按第一个冒号分割）
        """
        raw_list = getattr(features_config, "user_alias_map", []) or []
        result: dict[str, str] = {}
        for item in raw_list:
            if not isinstance(item, str) or ":" not in item:
                continue
            openid, nickname = item.split(":", 1)
            openid = openid.strip()
            nickname = nickname.strip()
            if openid and nickname:
                result[openid] = nickname
        return result

    @staticmethod
    def _is_bot_mentioned(
        t: str,
        mentions: list[dict[str, Any]],
    ) -> bool:
        """判断 QQ 平台是否已确认当前群消息 @ 了 Bot。"""
        return t == EVENT_GROUP_AT_MESSAGE_CREATE or any(
            mention.get("is_you") is True for mention in mentions
        )

    @staticmethod
    def _apply_group_message_gate(
        mentions: list[dict[str, Any]],
        bot_was_mentioned: bool,
        features_config: Any,
    ) -> str:
        """群消息门控：两层检查，返回 "pass" 或 "skip"。

        对照 openclaw-qqbot 的 resolveGroupMessageGate：
        1. ignoreOtherMentions: @了其他人但未@bot → skip
        2. requireMention: 需要@但未@ → skip

        命令授权（shouldBlock）由 mofox permission_manager 在 execute_command
        阶段统一处理，适配器层不再做命令识别或旁路逻辑。若用户希望未@bot
        也能触发框架命令，可将 require_mention 设为 false。

        Args:
            mentions: @提及列表
            bot_was_mentioned: 平台是否已确认当前 Bot 被 @
            features_config: 功能特性配置

        Returns:
            "pass" 放行 或 "skip" 跳过
        """
        has_any_mention = bool(mentions)

        # Layer 1: ignoreOtherMentions — @了其他人但未@bot
        ignore_other = getattr(features_config, "ignore_other_mentions", False)
        if ignore_other and has_any_mention and not bot_was_mentioned:
            logger.debug("群消息门控：ignoreOtherMentions — @了其他人但未@bot，跳过")
            return "skip"

        # Layer 2: requireMention — 需要@才响应
        require_mention = getattr(features_config, "require_mention", True)
        if require_mention and not bot_was_mentioned:
            logger.debug("群消息门控：requireMention — 未@机器人，跳过")
            return "skip"

        return "pass"

    async def _handle_group_member_event(
        self,
        event_type: str,
        d: dict[str, Any],
        features_config: Any,
    ) -> None:
        """将群成员加入或退出事件标准化后发布给业务插件。"""
        self._maybe_log_payload(d, event_type, features_config)
        params = _normalize_group_member_event(d, event_type)
        if params is None:
            logger.warning(f"收到 {event_type} 但缺少有效群或成员 OpenID，已跳过发布")
            return

        event_name = (
            QQBOT_GROUP_MEMBER_ADD_EVENT
            if event_type == EVENT_GROUP_MEMBER_ADD
            else QQBOT_GROUP_MEMBER_REMOVE_EVENT
        )
        bus = get_event_bus()
        if not bus.get_subscribers(event_name):
            logger.warning(
                f"收到 {event_type} 但没有事件消费者，不会自动执行业务动作: "
                f"group={params['group_openid']} member={params['member_openid']}"
            )
        await bus.publish(event_name, params)
        logger.info(
            f"已发布 {event_type}: group={params['group_openid']} "
            f"member={params['member_openid']}"
        )

    async def _handle_group_join_request(
        self,
        d: dict[str, Any],
        features_config: Any,
    ) -> None:
        """将 GROUP_JOIN_REQUEST 标准化后发布给业务插件。"""
        self._maybe_log_payload(d, EVENT_GROUP_JOIN_REQUEST, features_config)
        params = self._normalize_group_join_request(d)
        if params is None:
            return

        bus = get_event_bus()
        if not bus.get_subscribers(QQBOT_GROUP_JOIN_REQUEST_EVENT):
            logger.warning(
                "收到 GROUP_JOIN_REQUEST 但没有事件消费者，不会自动审批: "
                f"group={params['group_openid']} member={params['member_openid']}"
            )
        await bus.publish(QQBOT_GROUP_JOIN_REQUEST_EVENT, params)
        logger.info(
            "已发布 GROUP_JOIN_REQUEST: "
            f"group={params['group_openid']} member={params['member_openid']} "
            f"auto_approved={params['auto_approved'] is not None}"
        )

    @staticmethod
    def _normalize_group_join_request(d: dict[str, Any]) -> dict[str, Any] | None:
        """校验并标准化 QQ 入群申请事件。"""
        if not isinstance(d, dict):
            logger.warning("收到非对象 GROUP_JOIN_REQUEST，已跳过发布")
            return None

        required: dict[str, str] = {}
        for field in ("group_openid", "join_request_id", "member_openid"):
            value = d.get(field)
            if not isinstance(value, str) or not value.strip():
                logger.warning(f"收到 GROUP_JOIN_REQUEST 但没有有效 {field}，已跳过发布")
                return None
            required[field] = value.strip()

        def optional_text(field: str) -> str:
            value = d.get(field)
            return value if isinstance(value, str) else ""

        verify_info_raw = d.get("verify_info")
        verify_info_raw = verify_info_raw if isinstance(verify_info_raw, dict) else {}
        review_qa_raw = verify_info_raw.get("review_qa_list")
        review_qa_raw = review_qa_raw if isinstance(review_qa_raw, list) else []
        review_qa_list: list[dict[str, str]] = []
        for item in review_qa_raw:
            if not isinstance(item, dict):
                continue
            question = item.get("question")
            answer = item.get("answer")
            review_qa_list.append({
                "question": question if isinstance(question, str) else "",
                "answer": answer if isinstance(answer, str) else "",
            })

        method = verify_info_raw.get("method")
        verify_message = verify_info_raw.get("verify_message")
        verify_info = {
            "method": method if isinstance(method, str) else "",
            "verify_message": verify_message if isinstance(verify_message, str) else "",
            "review_qa_list": review_qa_list,
        }

        auto_approved_raw = d.get("auto_approved")
        auto_approved: dict[str, str] | None = None
        if isinstance(auto_approved_raw, dict):
            strategy_id = auto_approved_raw.get("strategy_id")
            auto_approved = {
                "strategy_id": strategy_id if isinstance(strategy_id, str) else "",
            }

        bot = d.get("bot")
        if not isinstance(bot, bool):
            bot = None

        return {
            "event_id": required["join_request_id"],
            "group_openid": required["group_openid"],
            "join_request_id": required["join_request_id"],
            "member_openid": required["member_openid"],
            "username": optional_text("username"),
            "risk_tips": optional_text("risk_tips"),
            "union_openid": optional_text("union_openid"),
            "apply_at": optional_text("apply_at"),
            "apply_source": optional_text("apply_source"),
            "invited_by": optional_text("invited_by"),
            "bot": bot,
            "verify_info": verify_info,
            "auto_approved": auto_approved,
            "raw_event": copy.deepcopy(d),
        }

    async def _handle_interaction_create(
        self,
        d: dict[str, Any],
        features_config: Any,
        event_id: Any,
    ) -> None:
        """将 INTERACTION_CREATE 标准化后发布给扩展插件。"""
        self._maybe_log_payload(d, EVENT_INTERACTION_CREATE, features_config)
        params = self._normalize_interaction_create(d, event_id)
        if params is None:
            return

        bus = get_event_bus()
        if not bus.get_subscribers(QQBOT_INTERACTION_CREATE_EVENT):
            logger.warning(
                "收到 INTERACTION_CREATE 但没有事件消费者，不会自动 ACK: "
                f"id={params['interaction_id']} type={params['interaction_type']}"
            )
        await bus.publish(QQBOT_INTERACTION_CREATE_EVENT, params)
        logger.info(
            f"已发布 INTERACTION_CREATE: id={params['interaction_id']} "
            f"type={params['interaction_type']} scene={params['scene'] or 'unknown'}"
        )

    @staticmethod
    def _normalize_interaction_create(
        d: dict[str, Any], event_id: Any = None
    ) -> dict[str, Any] | None:
        """分开验证回复用的外层 ID 和应答用的 d.id。"""
        if not isinstance(d, dict):
            logger.warning("收到非对象 INTERACTION_CREATE，已跳过发布")
            return None

        interaction_id = d.get("id")
        if not isinstance(interaction_id, str) or not interaction_id.strip():
            logger.warning("收到 INTERACTION_CREATE 但没有有效 id，已跳过发布")
            return None
        interaction_id = interaction_id.strip()

        interaction_type = d.get("type")
        if not isinstance(interaction_type, int) or isinstance(interaction_type, bool):
            interaction_type = None
        scene = d.get("scene")
        scene = scene if isinstance(scene, str) else ""
        chat_type = d.get("chat_type")
        if not isinstance(chat_type, int) or isinstance(chat_type, bool):
            chat_type = None

        data = d.get("data")
        data = data if isinstance(data, dict) else {}
        resolved = data.get("resolved")
        resolved = resolved if isinstance(resolved, dict) else {}
        button_id = resolved.get("button_id")
        button_id = button_id if isinstance(button_id, str) else ""
        button_data = resolved.get("button_data")
        button_data = button_data if isinstance(button_data, str) else ""

        chat_scenes = {0: "guild", 1: "group", 2: "c2c"}
        valid_scenes = {"c2c", "group", "guild"}
        effective_scene = scene if scene in valid_scenes else chat_scenes.get(chat_type, "")
        chat_scene = chat_scenes.get(chat_type)
        if scene in valid_scenes and chat_scene and scene != chat_scene:
            logger.warning(
                "INTERACTION_CREATE scene 与 chat_type 冲突，按 scene 处理: "
                f"id={interaction_id} scene={scene} chat_type={chat_type}"
            )

        target_type = ""
        target_id = ""
        operator_openid = ""
        if effective_scene == "c2c":
            target_type = "user"
            user_openid = d.get("user_openid")
            if isinstance(user_openid, str):
                target_id = user_openid
                operator_openid = user_openid
        elif effective_scene == "group":
            target_type = "group"
            group_openid = d.get("group_openid")
            member_openid = d.get("group_member_openid")
            target_id = group_openid if isinstance(group_openid, str) else ""
            operator_openid = member_openid if isinstance(member_openid, str) else ""
        elif effective_scene == "guild":
            target_type = "guild"
            guild_id = d.get("guild_id")
            target_id = guild_id if isinstance(guild_id, str) else ""

        return {
            "event_id": event_id.strip() if isinstance(event_id, str) else "",
            "interaction_id": interaction_id,
            "interaction_type": interaction_type,
            "scene": scene,
            "chat_type": chat_type,
            "target_type": target_type,
            "target_id": target_id,
            "operator_openid": operator_openid,
            "button_id": button_id,
            "button_data": button_data,
            "raw_event": copy.deepcopy(d),
        }
