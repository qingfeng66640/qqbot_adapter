"""QQ Bot Adapter 配置定义"""
from __future__ import annotations

from typing import ClassVar

from src.core.components.base.config import BaseConfig, Field, SectionBase, config_section


class QQBotAdapterConfig(BaseConfig):
    """QQ 小龙虾 Bot 适配器配置"""

    config_name: ClassVar[str] = "config"
    config_description: ClassVar[str] = "QQ 官方机器人适配器配置"

    @config_section("plugin", title="插件设置", tag="plugin")
    class PluginSection(SectionBase):
        """插件基本配置"""

        enabled: bool = Field(
            default=True,
            description="是否启用 QQ Bot 适配器",
            label="启用适配器",
            tag="plugin",
        )
        config_version: str = Field(
            default="1.0.0",
            description="配置文件版本",
            label="配置版本",
            disabled=True,
            tag="general",
        )

    @config_section("bot", title="Bot 配置", tag="user")
    class BotSection(SectionBase):
        """Bot 身份与认证配置"""

        app_id: str = Field(
            description="QQ 开放平台的 AppID",
            label="AppID",
            placeholder="输入你的 AppID",
            tag="user",
        )
        app_secret: str = Field(
            description="QQ 开放平台的 AppSecret",
            label="AppSecret",
            input_type="password",
            placeholder="输入你的 AppSecret",
            tag="security",
        )
        bot_name: str = Field(
            default="QQBot",
            description="Bot 的显示名称",
            label="Bot 名称",
            placeholder="Bot 显示名称",
            tag="user",
        )

    @config_section("connection", title="连接配置", tag="network")
    class ConnectionSection(SectionBase):
        """WebSocket 网关连接配置"""

        env: str = Field(
            default="sandbox",
            description="运行环境：sandbox(沙箱) / production(正式)",
            label="运行环境",
            input_type="select",
            choices=["sandbox", "production"],
            tag="network",
            hint="沙箱环境不需要 IP 白名单，正式环境需在 QQ 开放平台配置 IP 白名单",
        )
        intents: int = Field(
            default=33554432,
            description="事件订阅位掩码。默认 33554432=GROUP_AND_C2C_EVENT（群聊@+单聊）",
            label="Intents",
            tag="network",
            hint="传入未授权的 intents 会导致 WebSocket 连接被拒",
        )
        shard_count: int = Field(
            default=1,
            description="当前仅支持单分片，固定为 1",
            label="分片数",
            ge=1,
            le=1,
            tag="network",
            disabled=True,
        )
        reconnect_interval: float = Field(
            default=5.0,
            description="WebSocket 重连间隔（秒）",
            label="重连间隔",
            ge=1.0,
            le=60.0,
            step=1.0,
            tag="network",
        )
        max_reconnect_attempts: int = Field(
            default=0,
            description="最大重连次数，0 表示无限重连",
            label="最大重连次数",
            ge=0,
            le=100,
            tag="network",
        )

    @config_section("features", title="功能特性", tag="general")
    class FeaturesSection(SectionBase):
        """功能特性配置"""

        group_list_type: str = Field(
            default="blacklist",
            description="群聊名单模式: blacklist/whitelist",
            label="群聊名单模式",
            input_type="select",
            choices=["blacklist", "whitelist"],
            tag="list",
        )
        group_list: list[str | int] = Field(
            default_factory=list,
            description="群聊名单（填入 group_openid）；根据名单模式过滤",
            label="群聊名单",
            input_type="list",
            item_type="str",
            tag="list",
            hint="填入 group_openid，根据上面的模式进行过滤",
        )
        private_list_type: str = Field(
            default="blacklist",
            description="私聊名单模式: blacklist/whitelist",
            label="私聊名单模式",
            input_type="select",
            choices=["blacklist", "whitelist"],
            tag="list",
        )
        private_list: list[str | int] = Field(
            default_factory=list,
            description="私聊名单（填入 user_openid）；根据名单模式过滤",
            label="私聊名单",
            input_type="list",
            item_type="str",
            tag="list",
            hint="填入 user_openid，根据上面的模式进行过滤",
        )
        ban_user_id: list[str | int] = Field(
            default_factory=list,
            description="全局封禁的用户 openid 列表",
            label="封禁用户列表",
            input_type="list",
            item_type="str",
            tag="list",
            hint="这些用户的消息将被完全忽略",
        )
        enable_group_message: bool = Field(
            default=True,
            description="是否启用群聊消息处理（GROUP_AT_MESSAGE_CREATE 事件）",
            label="启用群聊消息",
            tag="general",
        )
        enable_c2c_message: bool = Field(
            default=True,
            description="是否启用单聊消息处理（C2C_MESSAGE_CREATE 事件）",
            label="启用单聊消息",
            tag="general",
        )
        debug_log_raw_payload: bool = Field(
            default=False,
            description="开启后将所有消息事件的原始 JSON payload 打印到日志（仅用于调试排查）",
            label="调试：打印原始 payload",
            tag="debug",
        )
        debug_log_outbound_payload: bool = Field(
            default=False,
            description="开启后将发往 QQ API 的完整请求体打印到日志（仅用于调试排查，可能包含完整回复内容）",
            label="调试：打印出站请求体",
            tag="debug",
        )
        require_mention: bool = Field(
            default=True,
            description="群聊中是否需要 @机器人才响应（默认 true）。设为 false 时所有群消息都会触发 AI 回复",
            label="群聊需要 @机器人",
            tag="group",
        )
        ignore_other_mentions: bool = Field(
            default=False,
            description="群聊中 @了其他用户但没有 @机器人时，是否丢弃消息（默认 false）。开启后 @其他人的消息不会触发 AI",
            label="忽略 @其他人（非bot）的消息",
            tag="group",
        )
        streaming: bool = Field(
            default=False,
            description="是否启用流式消息能力（仅 C2C 私聊有效）。"
            "注意：AI 自动流式回复未集成，需通过 QQBotService.start_streaming 显式触发",
            label="启用流式消息",
            tag="general",
        )
        streaming_content_type: str = Field(
            default="markdown",
            description="流式消息内容格式，独立于普通消息的 Markdown 开关",
            label="流式内容格式",
            choices=["text", "markdown"],
            tag="general",
            depends_on="streaming",
            depends_value=True,
        )
        streaming_update_interval_ms: int = Field(
            default=500,
            description="流式更新间隔（毫秒）。控制每次向 QQ 刷新一段文本的最小间隔，不是每个字的间隔",
            label="流式更新间隔",
            ge=300,
            le=3000,
            step=100,
            tag="general",
            depends_on="streaming",
            depends_value=True,
        )
        markdown_support: bool = Field(
            default=False,
            description="开启后普通文本回复以 QQ Markdown 消息体发送（需账号具备 QQ Markdown 能力）",
            label="Markdown 消息",
            tag="general",
        )
        media_upload_mode: str = Field(
            default="chunked",
            description="富媒体上传模式: chunked=分片上传(官方推荐)/url=URL直传/legacy=file_data直传(未文档化,随时可能失效)",
            label="媒体上传模式",
            input_type="select",
            choices=["chunked", "url", "legacy"],
            tag="general",
        )
        enable_passive_reply_probability: bool = Field(
            default=False,
            description="开启后在 5 分钟窗口内按概率决定是否使用 msg_id 被动回复",
            label="概率被动回复",
            tag="general",
        )
        passive_reply_rate: float = Field(
            default=1.0,
            description="使用被动回复的概率（0.0-1.0）",
            label="被动回复概率",
            ge=0.0,
            le=1.0,
            step=0.05,
            input_type="slider",
            tag="performance",
            depends_on="enable_passive_reply_probability",
            depends_value=True,
        )
        user_alias_map: list[str | int] = Field(
            default_factory=list,
            description="手动用户名映射，格式 openid:昵称（优先级最高）。私聊时按 openid 查找昵称",
            label="用户名映射",
            input_type="list",
            item_type="str",
            tag="user",
            hint="每项格式 openid:昵称，如 0D0C972A...:qf；私聊时优先使用此映射",
        )

    @config_section("http", title="HTTP 客户端", tag="network")
    class HttpSection(SectionBase):
        """HTTP 客户端连接池配置。

        各组件（TokenManager / SendHandler / MessageHandler / GatewayConnection /
        StreamingController / chunked_upload）共享同一组连接池参数，启用 keep-alive
        与 HTTP/2 复用 TLS 连接，降低握手开销。
        """

        max_keepalive_connections: int = Field(
            default=20,
            description="保持的空闲连接数上限",
            label="最大空闲连接",
            ge=1,
            le=100,
            tag="network",
        )
        max_connections: int = Field(
            default=50,
            description="总连接数上限（含活跃与空闲）",
            label="最大连接数",
            ge=1,
            le=200,
            tag="network",
        )
        keepalive_expiry: float = Field(
            default=30.0,
            description="空闲连接保活时间（秒）",
            label="保活时间",
            ge=1.0,
            le=300.0,
            step=1.0,
            tag="network",
        )
        connect_timeout: float = Field(
            default=10.0,
            description="连接建立超时（秒）",
            label="连接超时",
            ge=1.0,
            le=60.0,
            step=1.0,
            tag="network",
        )
        request_timeout: float = Field(
            default=30.0,
            description="默认请求超时（秒），部分长操作（分片上传）会单独覆盖",
            label="请求超时",
            ge=1.0,
            le=300.0,
            step=1.0,
            tag="network",
        )
        http2: bool = Field(
            default=True,
            description="启用 HTTP/2（服务端不支持时自动降级到 HTTP/1.1）",
            label="启用 HTTP/2",
            tag="network",
        )
        retry_max_attempts: int = Field(
            default=3,
            description="HTTP 请求失败重试次数（仅对网络错误重试，HTTP 状态码错误不重试）",
            label="重试次数",
            ge=0,
            le=10,
            tag="network",
        )
        retry_backoff_base: float = Field(
            default=1.0,
            description="重试退避基准时间（秒），实际等待 = base * 2^attempt（指数退避）",
            label="退避基准",
            ge=0.1,
            le=10.0,
            step=0.1,
            tag="network",
        )
        retry_backoff_max: float = Field(
            default=10.0,
            description="重试最大等待时间（秒），指数退避上限",
            label="退避上限",
            ge=1.0,
            le=60.0,
            step=1.0,
            tag="network",
        )
        retry_jitter: float = Field(
            default=0.3,
            description="重试抖动系数（0~1），在退避时间上加随机抖动避免雪崩",
            label="抖动系数",
            ge=0.0,
            le=1.0,
            step=0.1,
            tag="network",
        )

    plugin: PluginSection = Field(default_factory=PluginSection)
    bot: BotSection = Field(default_factory=BotSection)
    connection: ConnectionSection = Field(default_factory=ConnectionSection)
    features: FeaturesSection = Field(default_factory=FeaturesSection)
    http: HttpSection = Field(default_factory=HttpSection)