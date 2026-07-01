"""QQBot 适配器内置命令组件。

将原 slash_commands.py 的内置斜杠指令迁移为 MoFox BaseCommand 子类，
由框架的 permission_manager 统一做权限检查，避免适配器层绕过权限系统。

指令：
- /bot-ping — 测试网络延迟（USER）
- /bot-version — 查看插件版本号（USER）
- /bot-help — 查看所有可用指令（USER）
- /bot-streaming [on|off] — 一键开关流式消息（OPERATOR）
- /bot-group-allways [on|off] — 修改群消息默认响应模式（OPERATOR）
"""
from __future__ import annotations

from typing import Any

from src.app.plugin_system.api import send_api
from src.app.plugin_system.base import BaseCommand, cmd_route
from src.app.plugin_system.types import PermissionLevel

from .config import QQBotAdapterConfig

_HELP = """\
QQBot 插件内置指令：

  /bot-ping — 测试网络延迟
  /bot-version — 查看插件版本号
  /bot-help — 查看所有可用指令
  /bot-streaming [on|off] — 开关流式消息（仅 C2C 私聊生效）
  /bot-group-allways [on|off] — 群消息默认响应模式

说明：
  - 不带参数执行子命令可查看当前状态
  - on/off 子命令需要 OPERATOR 及以上权限
"""


def _get_config(plugin: Any) -> QQBotAdapterConfig | None:
    """获取 QQBotAdapterConfig 实例。"""
    cfg = getattr(plugin, "config", None)
    if isinstance(cfg, QQBotAdapterConfig):
        return cfg
    return None


class QQBotPingCommand(BaseCommand):
    """QQBot ping 指令：测试端到端处理耗时。"""

    command_name = "bot-ping"
    command_description = "测试 QQ Bot 端到端处理延迟"
    permission_level = PermissionLevel.USER
    associated_platforms = ["qqbot"]

    @cmd_route()
    async def handle(self) -> tuple[bool, str]:
        """返回 pong 和处理时间。"""
        from datetime import datetime, timezone

        config = _get_config(self.plugin)
        env = getattr(config.connection, "env", "unknown") if config else "unknown"
        bot_name = getattr(config.bot, "bot_name", "QQBot") if config else "QQBot"
        now = datetime.now(timezone.utc)
        text = (
            f"✅ pong!\n"
            f"⏱ 插件处理时间: {now.strftime('%H:%M:%S.%f')[:-3]}\n"
            f"🤖 Bot: {bot_name}\n"
            f"🦞 环境: {env}"
        )
        await send_api.send_text(text, stream_id=self.stream_id, reply_to=self.message_id)
        return True, "ok"


class QQBotVersionCommand(BaseCommand):
    """QQBot version 指令：查看插件版本号。"""

    command_name = "bot-version"
    command_description = "查看 QQBot Adapter 插件版本号"
    permission_level = PermissionLevel.USER
    associated_platforms = ["qqbot"]

    @cmd_route()
    async def handle(self) -> tuple[bool, str]:
        """返回插件版本和 AppID 概览。"""
        config = _get_config(self.plugin)
        if config is None:
            await send_api.send_text(
                "配置未加载", stream_id=self.stream_id, reply_to=self.message_id,
            )
            return False, "config unavailable"
        app_id = str(config.bot.app_id)
        app_id_preview = f"{app_id[:8]}..." if len(app_id) > 8 else app_id
        text = (
            f"📦 QQBot Adapter 插件\n"
            f"版本: {config.plugin.config_version}\n"
            f"AppID: {app_id_preview}\n"
            f"环境: {config.connection.env}"
        )
        await send_api.send_text(text, stream_id=self.stream_id, reply_to=self.message_id)
        return True, "ok"


class QQBotHelpCommand(BaseCommand):
    """QQBot help 指令：列出所有内置指令。"""

    command_name = "bot-help"
    command_description = "查看 QQBot 插件内置指令"
    permission_level = PermissionLevel.USER
    associated_platforms = ["qqbot"]

    @cmd_route()
    async def handle(self) -> tuple[bool, str]:
        """返回所有 QQBot 内置指令列表。"""
        await send_api.send_text(_HELP, stream_id=self.stream_id, reply_to=self.message_id)
        return True, "ok"


class QQBotStreamingCommand(BaseCommand):
    """QQBot 流式消息开关（仅 OPERATOR 及以上）。

    /bot-streaming — 查看当前状态
    /bot-streaming on — 开启流式消息（C2C 私聊打字机效果）
    /bot-streaming off — 关闭流式消息
    """

    command_name = "bot-streaming"
    command_description = "一键开关流式消息（仅 C2C 私聊生效）"
    permission_level = PermissionLevel.OPERATOR
    associated_platforms = ["qqbot"]

    @cmd_route()
    async def handle_status(self) -> tuple[bool, str]:
        """显示当前流式消息状态。"""
        config = _get_config(self.plugin)
        current = bool(getattr(config.features, "streaming", False)) if config else False
        text = (
            f"📡 流式消息状态：{'✅ 已开启' if current else '❌ 已关闭'}\n\n"
            f"使用 /bot-streaming on 开启\n"
            f"使用 /bot-streaming off 关闭\n\n"
            f"注意：流式消息仅 C2C 私聊有效"
        )
        await send_api.send_text(text, stream_id=self.stream_id, reply_to=self.message_id)
        return True, "ok"

    @cmd_route("on")
    async def handle_on(self) -> tuple[bool, str]:
        """开启流式消息。"""
        config = _get_config(self.plugin)
        if config is None:
            await send_api.send_text(
                "配置未加载", stream_id=self.stream_id, reply_to=self.message_id,
            )
            return False, "config unavailable"
        if config.features.streaming is True:
            await send_api.send_text(
                "📡 流式消息已经是开启状态，无需操作",
                stream_id=self.stream_id, reply_to=self.message_id,
            )
            return True, "noop"
        config.features.streaming = True
        await send_api.send_text(
            "✅ 流式消息已开启\n\nAI 回复将以打字机效果逐步显示（仅私聊生效）",
            stream_id=self.stream_id, reply_to=self.message_id,
        )
        return True, "ok"

    @cmd_route("off")
    async def handle_off(self) -> tuple[bool, str]:
        """关闭流式消息。"""
        config = _get_config(self.plugin)
        if config is None:
            await send_api.send_text(
                "配置未加载", stream_id=self.stream_id, reply_to=self.message_id,
            )
            return False, "config unavailable"
        if config.features.streaming is False:
            await send_api.send_text(
                "📡 流式消息已经是关闭状态，无需操作",
                stream_id=self.stream_id, reply_to=self.message_id,
            )
            return True, "noop"
        config.features.streaming = False
        await send_api.send_text(
            "✅ 流式消息已关闭\n\nAI 回复将恢复为完整发送",
            stream_id=self.stream_id, reply_to=self.message_id,
        )
        return True, "ok"


class QQBotGroupAllwaysCommand(BaseCommand):
    """QQBot 群消息默认响应模式开关（仅 OPERATOR 及以上）。

    /bot-group-allways — 查看当前模式
    /bot-group-allways on — AI 自主判断何时发言（无需 @）
    /bot-group-allways off — 仅在被 @ 时回复

    优先级：具体群配置 > 通配符 > defaultRequireMention（本指令）
    """

    command_name = "bot-group-allways"
    command_description = "修改群消息默认响应模式（自主发言 / 仅被@时回复）"
    permission_level = PermissionLevel.OPERATOR
    associated_platforms = ["qqbot"]

    @cmd_route()
    async def handle_status(self) -> tuple[bool, str]:
        """显示当前群响应模式。"""
        config = _get_config(self.plugin)
        current = bool(getattr(config.features, "require_mention", True)) if config else True
        text = (
            f"🤖 群自主发言状态："
            f"{'❌ 仅被 @ 时回复' if current else '✅ 自主判断何时发言'}\n\n"
            f"使用 /bot-group-allways on 设为自主发言\n"
            f"使用 /bot-group-allways off 设为仅被 @ 时回复\n\n"
            f"优先级：具体群配置 > 通配符 > defaultRequireMention（本指令）"
        )
        await send_api.send_text(text, stream_id=self.stream_id, reply_to=self.message_id)
        return True, "ok"

    @cmd_route("on")
    async def handle_on(self) -> tuple[bool, str]:
        """设为自主发言模式（requireMention=false）。"""
        config = _get_config(self.plugin)
        if config is None:
            await send_api.send_text(
                "配置未加载", stream_id=self.stream_id, reply_to=self.message_id,
            )
            return False, "config unavailable"
        # on=自主发言(requireMention=false)
        if config.features.require_mention is False:
            await send_api.send_text(
                "🤖 群自主发言已经是 'on' 状态，无需操作",
                stream_id=self.stream_id, reply_to=self.message_id,
            )
            return True, "noop"
        config.features.require_mention = False
        await send_api.send_text(
            "✅ 群自主发言已设置为 **on**（AI 自主判断何时发言）\n\n"
            "AI 将自主判断群消息是否需要回复，无需被 @ 即可发言。",
            stream_id=self.stream_id, reply_to=self.message_id,
        )
        return True, "ok"

    @cmd_route("off")
    async def handle_off(self) -> tuple[bool, str]:
        """设为仅被@时回复模式（requireMention=true）。"""
        config = _get_config(self.plugin)
        if config is None:
            await send_api.send_text(
                "配置未加载", stream_id=self.stream_id, reply_to=self.message_id,
            )
            return False, "config unavailable"
        # off=仅被@时回复(requireMention=true)
        if config.features.require_mention is True:
            await send_api.send_text(
                "🤖 群自主发言已经是 'off' 状态，无需操作",
                stream_id=self.stream_id, reply_to=self.message_id,
            )
            return True, "noop"
        config.features.require_mention = True
        await send_api.send_text(
            "✅ 群自主发言已设置为 **off**（仅被 @ 时回复）\n\n"
            "仅在被 @ 机器人才会回复。",
            stream_id=self.stream_id, reply_to=self.message_id,
        )
        return True, "ok"
