"""QQ Bot 入站消息处理器：将 QQ Dispatch 事件转换为 MessageEnvelope"""
from __future__ import annotations

import json
import re
import base64
from typing import Any

import httpx
from mofox_wire import MessageEnvelope
from mofox_wire.builder import MessageBuilder
from mofox_wire.types import UserRole

from src.app.plugin_system.api.log_api import get_logger

from .ssrf_guard import is_private_url
from .slash_commands import match_command
from .known_users import record_known_user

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


class MessageHandler:
    """QQ Bot 入站消息处理器。

    将 QQ 官方 Bot 的 Dispatch 事件 JSON 转换为 Neo-MoFox 的 MessageEnvelope。
    支持单聊 (C2C_MESSAGE_CREATE) 和群聊消息 (GROUP_AT_MESSAGE_CREATE, GROUP_MESSAGE_CREATE)。
    支持按钮交互事件 (INTERACTION_CREATE) 的基本 ACK。

    QQ Bot 消息 payload 的 author 字段中包含 username，可直接提取使用。
    """

    def __init__(self, token_provider: Any = None) -> None:
        """初始化消息处理器。

        Args:
            token_provider: 可选，async callable 返回 access_token。
                           用于 INTERACTION_CREATE ACK 和斜杠指令回复等场景。
        """
        self._token_provider = token_provider

    async def convert(
        self,
        t: str,
        d: dict[str, Any],
        platform: str,
        features_config: Any,
        full_config: Any = None,
        account_id: str = "default",
    ) -> MessageEnvelope | None:
        """将 QQ Bot 事件转换为 MessageEnvelope。

        Args:
            t: 事件类型（如 C2C_MESSAGE_CREATE）
            d: 事件数据
            platform: 平台标识
            features_config: 功能特性配置
            full_config: 可选，完整插件配置（用于斜杠指令匹配）

        Returns:
            MessageEnvelope | None: 转换后的消息信封，不需要处理时返回 None
        """
        # 斜杠指令拦截：在消息处理流程最前端匹配
        if t in (EVENT_C2C_MESSAGE_CREATE, EVENT_GROUP_AT_MESSAGE_CREATE, EVENT_GROUP_MESSAGE_CREATE):
            content = d.get("content", "").strip()
            if content.startswith("/") and full_config:
                sender_id = (
                    d.get("author", {}).get("user_openid", "")
                    or d.get("author", {}).get("member_openid", "")
                )
                message_id = d.get("id", "")
                reply = await match_command(content, full_config, sender_id, message_id)
                if reply is not None:
                    logger.info(f"斜杠指令命中: {content[:40]}")
                    # 直接发送回复，不进入 AI 流程
                    await self._do_slash_reply(t, d, reply)
                    return None

        if t == EVENT_C2C_MESSAGE_CREATE:
            # 记录已知用户
            author = d.get("author", {})
            user_openid = author.get("user_openid", "")
            if user_openid:
                record_known_user(account_id, "c2c", user_openid, author.get("username", ""))
            return await self._handle_c2c_message(d, platform, features_config)
        elif t in (EVENT_GROUP_AT_MESSAGE_CREATE, EVENT_GROUP_MESSAGE_CREATE):
            # 记录已知用户
            author = d.get("author", {})
            member_openid = author.get("member_openid", "")
            group_openid = d.get("group_openid", "")
            if member_openid:
                record_known_user(
                    account_id, "group", member_openid,
                    author.get("username", ""),
                    group_openid,
                )
            return await self._handle_group_at_message(d, t, platform, features_config)
        elif t == EVENT_INTERACTION_CREATE:
            await self._handle_interaction_create(d, features_config)
            return None
        elif t in (EVENT_FRIEND_ADD, EVENT_GROUP_ADD_ROBOT):
            logger.info(f"收到系统事件: {t}")
            return None
        else:
            # 未处理的事件类型，始终 debug 打印 payload 方便排查
            logger.info(f"未处理事件 (t={t}) 原始 payload:\n{json.dumps(d, ensure_ascii=False, indent=2)}")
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
    def _prepend_quote_content(content: str, msg_elements: list[dict[str, Any]]) -> str:
        """将引用消息的原文拼接到 content 前。

        QQ Bot 引用消息会在 msg_elements 中包含被引用的消息内容。
        格式化为 "「引用xxx的消息：原文」\n当前消息" 供 LLM 理解上下文。

        Args:
            content: 当前消息文本
            msg_elements: msg_elements 数组

        Returns:
            str: 拼接后的完整内容
        """
        if not msg_elements:
            return content

        for elem in msg_elements:
            author = elem.get("author", {})
            author_name = author.get("username", "未知用户") or "未知用户"
            quoted_content = elem.get("content", "") or "[非文本消息]"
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
    ) -> MessageEnvelope | None:
        """处理单聊消息 (C2C_MESSAGE_CREATE)"""
        if not getattr(features_config, "enable_c2c_message", True):
            return None

        author = d.get("author", {})
        user_openid = author.get("user_openid", "")
        username = author.get("username", "") or f"QQ用户_{user_openid[:8]}"
        content = d.get("content", "")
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

        # 处理附件（下载图片/语音等）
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
        content = d.get("content", "").strip()
        group_openid = d.get("group_openid", "")
        message_id = d.get("id", "")
        attachments = d.get("attachments") or []
        timestamp = d.get("timestamp", "")
        mentions = d.get("mentions") or []
        msg_elements = d.get("msg_elements") or []

        # 调试：打印原始 payload
        self._maybe_log_payload(d, t, features_config)

        # ── 群消息门控检查 ──
        gate_result = self._apply_group_message_gate(
            t=t,
            mentions=mentions,
            features_config=features_config,
            content=content,
            sender_id=member_openid,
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

        # 存储原始数据用于被动回复
        if "metadata" not in envelope:
            envelope["metadata"] = {}
        envelope["metadata"]["qq_event_id"] = d.get("id", "")
        envelope["metadata"]["qq_event_type"] = EVENT_GROUP_AT_MESSAGE_CREATE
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
                logger.info(
                    f"未识别的附件类型: content_type={content_type!r}, "
                    f"filename={att.get('filename', '')}, url={att_url[:80]}"
                )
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
            # SSRF 检查
            if is_private_url(url):
                logger.warning(f"SSRF 检查阻止下载: {url[:100]}")
                return None

            async with httpx.AsyncClient(timeout=30.0, trust_env=False) as client:
                response = await client.get(url)
                response.raise_for_status()
                data = response.content
                return base64.b64encode(data).decode("utf-8")
        except Exception:
            logger.debug(f"下载资源失败: {url[:100]}")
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
    def _is_control_command(content: str) -> bool:
        """检测消息是否包含框架控制命令（/开头）。

        简单实现：任何 / 开头的消息都视为控制命令。
        对照 openclaw-qqbot 的 hasControlCommand，由框架运行时判断。
        """
        if not content:
            return False
        return content.startswith("/")

    @staticmethod
    def _apply_group_message_gate(
        t: str,
        mentions: list[dict[str, Any]],
        features_config: Any,
        content: str = "",
        sender_id: str = "",
    ) -> str:
        """群消息门控：四层检查，返回 "pass" 或 "skip"。

        对照 openclaw-qqbot 的 resolveGroupMessageGate：
        1. ignoreOtherMentions: @了其他人但未@bot → skip
        2. shouldBlock: 未授权控制命令 → skip
        3. requireMention: 需要@但未@ → skip
        4. commandBypass: 命令旁路（已授权命令可绕过 requireMention）

        Args:
            t: 事件类型
            mentions: @提及列表
            features_config: 功能特性配置
            content: 消息文本（用于命令检测）
            sender_id: 发送者 ID（用于授权检查）

        Returns:
            "pass" 放行 或 "skip" 跳过
        """
        has_any_mention = bool(mentions)
        was_mentioned = any(m.get("is_you") for m in mentions) or t == "GROUP_AT_MESSAGE_CREATE"

        # Layer 1: ignoreOtherMentions — @了其他人但未@bot
        ignore_other = getattr(features_config, "ignore_other_mentions", False)
        if ignore_other and has_any_mention and not was_mentioned:
            logger.debug("群消息门控：ignoreOtherMentions — @了其他人但未@bot，跳过")
            return "skip"

        # Layer 2: shouldBlock — 未授权控制命令静默拦截
        # 当斜杠指令关闭且消息是 / 开头命令时，由 mofox 处理（放行）
        # 这里不再做"未授权命令拦截"，因为命令授权由 mofox 框架统一处理
        # 保留接口位以兼容未来扩展

        # Layer 3: requireMention — 需要@才响应
        require_mention = getattr(features_config, "require_mention", True)
        if require_mention and not was_mentioned:
            # Layer 4: commandBypass — 命令旁路
            # 如果消息是控制命令且授权，可以绕过 requireMention
            # 命令授权检查：默认允许所有人发命令（mofox 框架会做进一步处理）
            # 这里仅在命令旁路开启时放行
            allow_command_bypass = getattr(features_config, "allow_command_bypass", False)
            is_cmd = bool(content) and content.startswith("/")
            if allow_command_bypass and is_cmd and not has_any_mention:
                logger.debug("群消息门控：commandBypass — 控制命令旁路放行")
                return "pass"
            logger.debug("群消息门控：requireMention — 未@机器人，跳过")
            return "skip"

        return "pass"

    async def _handle_interaction_create(
        self,
        d: dict[str, Any],
        features_config: Any,
    ) -> None:
        """处理 INTERACTION_CREATE 事件（按钮交互回调）。

        向 QQ 平台发送 ACK 回应，避免客户端按钮持续 loading。
        仅做最基础的 ACK，复杂的审批/配置更新逻辑由上层处理。

        Args:
            d: 交互事件数据
            features_config: 功能特性配置
        """
        interaction_id = d.get("id", "")
        if not interaction_id:
            logger.warning("收到 INTERACTION_CREATE 但没有 id")
            return

        scene = d.get("scene", "")
        chat_type = d.get("chat_type", 0)
        scene_desc = scene or {0: "guild", 1: "group", 2: "c2c"}.get(chat_type, "unknown")
        button_data = d.get("data", {}).get("resolved", {}).get("button_data", "")

        logger.info(
            f"收到 INTERACTION_CREATE: id={interaction_id}, scene={scene_desc}, "
            f"button_data={button_data[:80] if button_data else 'N/A'}"
        )

        # 发送 ACK 回应（code=0 表示成功）
        if self._token_provider:
            try:
                token = await self._token_provider()
                await self._acknowledge_interaction(token, interaction_id)
            except Exception:
                logger.warning(
                    f"INTERACTION_CREATE ACK 失败 (id={interaction_id})，"
                    "token_provider 不可用或 API 调用失败"
                )
        else:
            logger.debug(
                f"INTERACTION_CREATE (id={interaction_id})：无 token_provider，跳过 ACK"
            )

    async def _do_slash_reply(
        self,
        t: str,
        d: dict[str, Any],
        reply_text: str,
    ) -> None:
        """直接发送斜杠指令回复文本，绕过 AI 处理流程。

        Args:
            t: 事件类型
            d: 事件数据
            reply_text: 回复文本
        """
        import httpx

        if not self._token_provider:
            return

        author = d.get("author", {})
        msg_id = d.get("id", "")

        try:
            token = await self._token_provider()
            headers = {
                "Authorization": f"QQBot {token}",
                "Content-Type": "application/json",
            }

            if t == "C2C_MESSAGE_CREATE":
                user_openid = author.get("user_openid", "")
                if not user_openid:
                    return
                api_base = "https://api.sgroup.qq.com"
                url = f"{api_base}/v2/users/{user_openid}/messages"
            elif t in ("GROUP_AT_MESSAGE_CREATE", "GROUP_MESSAGE_CREATE"):
                group_openid = d.get("group_openid", "")
                if not group_openid:
                    return
                api_base = "https://api.sgroup.qq.com"
                url = f"{api_base}/v2/groups/{group_openid}/messages"
            else:
                return

            body: dict[str, Any] = {"content": reply_text, "msg_type": 0}
            if msg_id:
                body["msg_id"] = msg_id

            async with httpx.AsyncClient(timeout=30.0, trust_env=False) as client:
                resp = await client.post(url, headers=headers, json=body)
                resp.raise_for_status()

            logger.info(f"斜杠指令回复发送成功: {reply_text[:40]}")

        except Exception:
            logger.error("斜杠指令回复发送失败", exc_info=True)

    async def _acknowledge_interaction(self, token: str, interaction_id: str) -> None:
        """发送 INTERACTION_CREATE ACK 到 QQ API。

        PUT /interactions/{interaction_id} with code=0.
        """
        import httpx

        api_base = "https://api.sgroup.qq.com"
        url = f"{api_base}/interactions/{interaction_id}"
        headers = {
            "Authorization": f"QQBot {token}",
            "Content-Type": "application/json",
        }

        async with httpx.AsyncClient(timeout=10.0, trust_env=False) as client:
            response = await client.put(url, headers=headers, json={"code": 0})
            if response.status_code == 200 or response.status_code == 204:
                logger.debug(f"INTERACTION_CREATE ACK 成功: {interaction_id}")
            else:
                logger.warning(
                    f"INTERACTION_CREATE ACK 返回非预期状态码: "
                    f"{response.status_code} for {interaction_id}"
                )