"""QQ Bot 斜杠指令处理器。

对照 openclaw-qqbot 的 slash-commands.ts。
在消息入队前拦截插件级斜杠指令，命中后直接回复，不进入 AI 处理流程。
可通过配置 features.enable_slash_commands=False 关闭，关闭后 '/' 完整传给 MoFox。

内置指令：
- /bot-ping — 网络延迟测试
- /bot-version — 查看插件版本号
- /bot-help — 查看所有可用指令
- /bot-streaming on|off — 一键开关流式消息
- /bot-group-allways on|off — 修改群消息默认响应模式
"""
from __future__ import annotations

from typing import Callable, Awaitable

from .config import QQBotAdapterConfig

# 指令处理回调: async (cmd_args: str, config: QQBotAdapterConfig, sender_id: str, message_id: str) -> str | None
# 返回 None 表示不匹配，返回 str 表示直接回复文本
SlashHandler = Callable[[str, QQBotAdapterConfig, str, str], Awaitable[str | None]]

# 指令注册表: cmd_name → (description, handler)
_registry: dict[str, tuple[str, str | None, SlashHandler]] = {}


def register_command(
    name: str,
    description: str,
    usage: str | None = None,
) -> Callable[[SlashHandler], SlashHandler]:
    """注册斜杠指令的装饰器。

    Args:
        name: 指令名（不含 /）
        description: 简要描述
        usage: 可选，详细用法说明
    """
    def decorator(handler: SlashHandler) -> SlashHandler:
        _registry[name] = (description, usage, handler)
        return handler
    return decorator


def is_slash_commands_enabled(config: QQBotAdapterConfig) -> bool:
    """检查斜杠指令开关是否开启。"""
    return getattr(config.features, "enable_slash_commands", True) is True


async def match_command(
    content: str,
    config: QQBotAdapterConfig,
    sender_id: str,
    message_id: str,
) -> str | None:
    """尝试匹配并执行斜杠指令。

    如果配置 features.enable_slash_commands=False，直接返回 None，
    让 '/' 开头的消息完整传给 MoFox 框架处理。

    Args:
        content: 消息文本
        config: 插件配置
        sender_id: 发送者 openid
        message_id: 消息 ID

    Returns:
        str | None: 命中指令时返回回复文本，否则返回 None
    """
    # 开关检查：关闭时直接返回 None
    if not is_slash_commands_enabled(config):
        return None

    trimmed = content.strip()
    if not trimmed.startswith("/"):
        return None

    # 解析指令名和参数
    space_idx = trimmed.find(" ")
    cmd_name = (trimmed[1:] if space_idx == -1 else trimmed[1:space_idx]).lower()
    args = "" if space_idx == -1 else trimmed[space_idx + 1:].strip()

    entry = _registry.get(cmd_name)
    if entry is None:
        return None

    _description, usage, handler = entry

    # /指令 ? — 返回用法说明
    if args == "?":
        if usage:
            return f"📖 /{cmd_name} 用法：\n\n{usage}"
        return f"/{cmd_name} — {_description}"

    return await handler(args, config, sender_id, message_id)


# ============ 内置指令 ============

@register_command(
    "bot-ping",
    "测试网络延迟",
    "ping 指令，返回 QQ 推送 → 插件处理的端到端耗时",
)
async def _bot_ping(
    _args: str,
    config: QQBotAdapterConfig,
    _sender_id: str,
    _message_id: str,
) -> str | None:
    from datetime import datetime, timezone

    now = datetime.now(timezone.utc)
    return (
        f"✅ pong!\n"
        f"⏱ 插件处理时间: {now.strftime('%H:%M:%S.%f')[:-3]}\n"
        f"🤖 Bot: {config.bot.bot_name}\n"
        f"🦞 环境: {config.connection.env}"
    )


@register_command(
    "bot-version",
    "查看插件版本号",
)
async def _bot_version(
    _args: str,
    config: QQBotAdapterConfig,
    _sender_id: str,
    _message_id: str,
) -> str | None:
    return (
        f"📦 QQBot Adapter 插件\n"
        f"版本: {config.plugin.config_version}\n"
        f"AppID: {config.bot.app_id[:8]}...\n"
        f"环境: {config.connection.env}"
    )


@register_command(
    "bot-help",
    "查看所有可用指令",
    "/bot-help — 列出所有可用的 QQBot 指令",
)
async def _bot_help(
    _args: str,
    _config: QQBotAdapterConfig,
    _sender_id: str,
    _message_id: str,
) -> str | None:
    lines = ["### QQBot 插件内置指令", ""]
    for cmd_name, (desc, _usage, _handler) in sorted(_registry.items()):
        lines.append(f"/{cmd_name} — {desc}")
    lines.append("")
    lines.append("> 输入 /指令名 ? 可查看某条指令的详细用法")
    return "\n".join(lines)


@register_command(
    "bot-streaming",
    "一键开关流式消息",
    "/bot-streaming on|off — 开启/关闭流式消息\n"
    "/bot-streaming — 查看当前流式消息状态\n\n"
    "注意：流式消息仅 C2C 私聊有效",
)
async def _bot_streaming(
    args: str,
    config: QQBotAdapterConfig,
    _sender_id: str,
    _message_id: str,
) -> str | None:
    arg = args.strip().lower()
    current = config.features.streaming is True

    if not arg:
        return (
            f"📡 流式消息状态：{'✅ 已开启' if current else '❌ 已关闭'}\n\n"
            f"使用 /bot-streaming on 开启\n"
            f"使用 /bot-streaming off 关闭"
        )

    if arg not in ("on", "off"):
        return "❌ 参数错误，请使用 on 或 off\n\n示例：/bot-streaming on"

    new_val = arg == "on"
    if new_val == current:
        return f"📡 流式消息已经是{'开启' if new_val else '关闭'}状态，无需操作"

    # 运行时改配置（仅在内存中生效，不持久化）
    # 持久化由 mofox 配置热重载机制统一处理
    config.features.streaming = new_val
    return (
        f"✅ 流式消息已{'开启' if new_val else '关闭'}\n\n"
        f"{'AI 回复将以打字机效果逐步显示（仅私聊生效）' if new_val else 'AI 回复将恢复为完整发送'}"
    )


@register_command(
    "bot-group-allways",
    "修改群消息默认响应模式",
    "/bot-group-allways on — AI 自主判断何时发言（无需 @）\n"
    "/bot-group-allways off — 仅在被 @ 时回复\n"
    "/bot-group-allways — 查看当前设置\n\n"
    "优先级：具体群配置 > 通配符 > defaultRequireMention（本指令）",
)
async def _bot_group_allways(
    args: str,
    config: QQBotAdapterConfig,
    _sender_id: str,
    _message_id: str,
) -> str | None:
    arg = args.strip().lower()
    current = config.features.require_mention is True

    if not arg:
        return (
            f"🤖 群自主发言状态："
            f"{'❌ 仅被 @ 时回复' if current else '✅ 自主判断何时发言'}\n\n"
            f"使用 /bot-group-allways on 设为自主发言\n"
            f"使用 /bot-group-allways off 设为仅被 @ 时回复"
        )

    if arg not in ("on", "off"):
        return "❌ 参数错误，请使用 on 或 off\n\n示例：/bot-group-allways on"

    # on=自主发言(requireMention=false), off=仅被@时回复(requireMention=true)
    new_val = arg == "off"
    if new_val == current:
        return f"🤖 群自主发言已经是 '{arg}' 状态，无需操作"

    config.features.require_mention = new_val
    return (
        f"✅ 群自主发言已设置为 "
        f"{'**off**（仅被 @ 时回复）' if new_val else '**on**（AI 自主判断何时发言）'}\n\n"
        f"{'仅在被 @ 机器人才会回复。' if new_val else 'AI 将自主判断群消息是否需要回复，无需被 @ 即可发言。'}"
    )