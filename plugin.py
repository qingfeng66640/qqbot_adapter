"""QQ 小龙虾 Bot 适配器（基于 QQ 官方 WebSocket OpCode 网关协议）

核心流程：
1. AppID + AppSecret → access_token（定时自动刷新）
2. WebSocket 连接 QQ 网关 → Hello → Identify → Ready
3. Dispatch 事件 → from_platform_message → MessageEnvelope
4. CoreSink → 推送到 Neo-MoFox 核心
5. 核心回复 → _send_platform_message → QQ REST API

与 OneBotAdapter 不同，QQ 官方 Bot 使用自定义 OpCode 网关协议，
无法使用 mofox_wire 的 WebSocketAdapterOptions 自动传输，
因此采用完全自定义的传输层（类似 MqttAdapter 的模式）。
"""
from __future__ import annotations

import asyncio
from math import isfinite
from typing import Any, cast

import httpx
from mofox_wire import CoreSink, MessageEnvelope

from src.app.plugin_system.api import adapter_api
from src.app.plugin_system.api.log_api import get_logger
from src.core.components.base import BaseAdapter, BasePlugin, PlatformSendResult
from src.core.components.loader import register_plugin
from src.kernel.concurrency import TaskInfo, get_task_manager

from .config import QQBotAdapterConfig
from .services.qqbot_service import QQBotService
from .src.gateway import GatewayConnection
from .src.lifecycle import (
    BLOCKING_TERMINATIONS,
    AllocationLease,
    current_dispatch_scope,
    detach_dispatch_scope,
    enter_dispatch_scope,
    leave_dispatch_scope,
    LifecyclePhase,
    GatewayTermination,
    ShutdownOperation,
    new_shutdown_operation,
    restore_dispatch_scope,
)
from .src.handlers.inbound import MessageHandler
from .src.handlers.outbound import SendHandler
from .src.token_manager import TokenManager

logger = get_logger("qqbot_adapter")


def _validate_bot_identity(config: QQBotAdapterConfig) -> None:
    """校验 Bot 身份配置。"""
    app_id = str(config.bot.app_id).strip()
    app_secret = str(config.bot.app_secret).strip()

    invalid_values = {"", "none", "null", "undefined", "pydanticundefined"}
    if app_id.lower() in invalid_values:
        raise ValueError("配置项 bot.app_id 无效：必须为非空 AppID")

    if app_secret.lower() in invalid_values:
        raise ValueError("配置项 bot.app_secret 无效：必须为非空 AppSecret")


class QQBotAdapter(BaseAdapter):
    """QQ 小龙虾 Bot 适配器。

    使用 QQ 官方 WebSocket OpCode 网关协议接收消息，
    通过 REST API 发送消息。
    完全自定义传输层，不依赖 mofox_wire 的自动传输。
    """

    name = "qqbot_adapter"
    adapter_version = "1.8.1"
    description = "QQ 官方机器人适配器（小龙虾 Bot），基于 WebSocket OpCode 网关协议"
    platform = "qq"

    def __init__(self, core_sink: CoreSink, plugin: QQBotAdapterPlugin | None = None, **kwargs: Any) -> None:
        """初始化 QQ Bot 适配器。

        不传 transport 参数，采用完全自定义的传输层。

        Args:
            core_sink: 核心消息接收器
            plugin: 所属插件实例
            **kwargs: 其他参数
        """
        super().__init__(core_sink, plugin=plugin, **kwargs)

        self._gateway: GatewayConnection | None = None
        self._token_mgr: TokenManager | None = None
        self._message_handler: MessageHandler | None = None
        self._send_handler: SendHandler | None = None
        self._gateway_task: TaskInfo | None = None
        self._reconnect_lock = asyncio.Lock()
        self._startup_lease: AllocationLease | None = None
        self._stopped_health_task: TaskInfo | None = None
        self._load_epoch = 0
        self._gateway_generation = 0
        # 共享 HTTP 客户端：所有组件复用同一连接池，启用 keep-alive + HTTP/2
        self._http_client: httpx.AsyncClient | None = None

    async def start(self) -> None:
        """在保留 BaseAdapter 副作用的同时持有完整启动租约。"""
        plugin = cast(QQBotAdapterPlugin, self.plugin)
        lease = await plugin.begin_allocation(self)
        self._startup_lease = lease
        try:
            await super().start()
        except BaseException:
            await plugin.finish_allocation(lease, success=False)
            self._startup_lease = None
            raise
        else:
            await plugin.finish_allocation(lease, success=True)
            self._startup_lease = None
            self._stopped_health_task = self._health_check_task_info

    async def stop(self) -> None:
        """保留 BaseAdapter 停止副作用并记录其健康任务所有权。"""
        if self._health_check_task_info is not None:
            self._stopped_health_task = self._health_check_task_info
        await super().stop()

    # ============ 公共访问器（供 QQBotService 等外部组件使用） ============

    @property
    def send_handler(self) -> SendHandler | None:
        """返回出站消息处理器（公共属性，避免外部访问私有 _send_handler）。"""
        return self._send_handler

    @property
    def gateway(self) -> GatewayConnection | None:
        """返回网关连接（公共属性，避免外部访问私有 _gateway）。"""
        return self._gateway

    @property
    def token_manager(self) -> TokenManager | None:
        """返回 token 管理器（公共属性）。"""
        return self._token_mgr

    async def on_adapter_loaded(self) -> None:
        """准备协议资源；直接调用时也建立完整启动租约。"""
        if self.plugin is None or not self.plugin.config:
            raise RuntimeError("QQ Bot 适配器启动失败：缺少插件配置")
        plugin = cast(QQBotAdapterPlugin, self.plugin)
        lease = self._startup_lease
        owned_lease = lease is None
        if owned_lease:
            lease = await plugin.begin_allocation(self)
            self._startup_lease = lease
        assert lease is not None
        async with self._reconnect_lock:
            if self._http_client is not None:
                if owned_lease:
                    await plugin.finish_allocation(lease, success=False)
                raise RuntimeError("QQ Bot 适配器已启动，不能重复加载")
            try:
                await self._load_adapter()
            except BaseException:
                await plugin.finish_allocation(lease, success=False)
                self._startup_lease = None
                try:
                    await plugin.request_stop(self)
                except BaseException:
                    logger.error("启动失败后的资源回滚失败", exc_info=True)
                raise
            finally:
                if owned_lease and not lease.done.done():
                    await plugin.finish_allocation(lease, success=True)
                if owned_lease:
                    self._startup_lease = None

    async def _load_adapter(self) -> None:
        """创建 Token、消息处理器和带运行代次的 Gateway。"""
        logger.info("QQ Bot 适配器正在启动...")
        if not self.plugin or not self.plugin.config:
            raise RuntimeError("QQ Bot 适配器启动失败：缺少插件配置")

        plugin = cast(QQBotAdapterPlugin, self.plugin)
        config = cast(QQBotAdapterConfig, plugin.config)
        _validate_bot_identity(config)
        http_cfg = config.http
        self._http_client = httpx.AsyncClient(
            timeout=httpx.Timeout(http_cfg.request_timeout, connect=http_cfg.connect_timeout),
            limits=httpx.Limits(
                max_keepalive_connections=http_cfg.max_keepalive_connections,
                max_connections=http_cfg.max_connections,
                keepalive_expiry=http_cfg.keepalive_expiry,
            ),
            http2=http_cfg.http2,
            trust_env=False,
        )
        token_mgr = TokenManager(
            config.bot.app_id, config.bot.app_secret, http_client=self._http_client,
        )
        self._token_mgr = token_mgr
        await token_mgr.start()
        if not plugin.allocation_active(self):
            raise RuntimeError("QQ Bot 适配器启动已被停止请求撤销")
        self._send_handler = SendHandler(
            token_provider=token_mgr,
            http_client=self._http_client,
            env=config.connection.env,
            bot_name=config.bot.bot_name,
            retry_max_attempts=config.http.retry_max_attempts,
            retry_backoff_base=config.http.retry_backoff_base,
            retry_backoff_max=config.http.retry_backoff_max,
            retry_jitter=config.http.retry_jitter,
            markdown_support=config.features.markdown_support,
            media_upload_mode=config.features.media_upload_mode,
            enable_passive_reply_probability=config.features.enable_passive_reply_probability,
            passive_reply_rate=config.features.passive_reply_rate,
            debug_log_outbound_payload=config.features.debug_log_outbound_payload,
            streaming_update_interval_ms=config.features.streaming_update_interval_ms,
            streaming_content_type=config.features.streaming_content_type,
        )
        self._message_handler = MessageHandler(http_client=self._http_client)
        if not plugin.allocation_active(self):
            raise RuntimeError("QQ Bot 适配器启动已被停止请求撤销")
        generation = plugin.next_gateway_generation()
        epoch, owner = self._load_epoch, plugin
        gateway = GatewayConnection(
            app_id=config.bot.app_id,
            token_provider=token_mgr.ensure_token,
            intents=config.connection.intents,
            http_client=self._http_client,
            shard=(0, config.connection.shard_count),
            env=config.connection.env,
            reconnect_interval=config.connection.reconnect_interval,
            max_reconnect_attempts=config.connection.max_reconnect_attempts,
            generation=generation,
            on_termination=lambda termination: plugin.on_gateway_termination(
                epoch, termination
            ),
        )
        self._gateway = gateway

        async def on_dispatch(t: str, d: dict[str, Any], s: int, event_id: str) -> None:
            """Mark the real listener-originated callback as a temporary scope."""
            scope, token = enter_dispatch_scope(
                owner, epoch, generation, asyncio.current_task()
            )
            try:
                await self.on_platform_message({"t": t, "d": d, "s": s, "id": event_id})
            finally:
                leave_dispatch_scope(scope, token)

        gateway.set_event_dispatch_callback(on_dispatch)
        self._gateway_task = get_task_manager().create_task(
            gateway.start(), name="qqbot_gateway"
        )
        if await gateway.wait_ready(timeout=30.0):
            if not plugin.allocation_active(self):
                raise RuntimeError("QQ Bot 适配器启动已被停止请求撤销")
            plugin.bind_adapter(self)
            logger.info("QQ Bot 适配器已就绪")
        else:
            raise RuntimeError("QQ Bot 适配器启动超时：未在 30 秒内收到 READY")

    async def _standalone_release(self) -> None:
        """为无插件单元替身完成局部资源清理，不参与生产生命周期。"""
        info = self._gateway_task
        if info is not None and not info.is_done():
            info.cancel()
        task = info.task if info is not None else None
        if task is not None:
            try:
                await task
            except asyncio.CancelledError:
                pass
            except Exception:
                logger.warning("网关任务退出时抛出异常", exc_info=True)
        if self._gateway is not None:
            await self._gateway.stop()
        if self._token_mgr is not None:
            await self._token_mgr.stop()
        if self._http_client is not None and not self._http_client.is_closed:
            await self._http_client.aclose()
        self._gateway = None
        self._gateway_task = None
        self._token_mgr = None
        self._message_handler = None
        self._send_handler = None
        self._http_client = None

    async def on_adapter_unloaded(self) -> None:
        """请求同一运行代次的共享停止操作。"""
        if self.plugin is None:
            await self._standalone_release()
            return
        plugin = cast(QQBotAdapterPlugin, self.plugin)
        await plugin.request_stop(self)

    async def _release_resources(self) -> None:
        """兼容旧内部入口，统一转到插件根停止协调器。"""
        plugin = cast(QQBotAdapterPlugin, self.plugin)
        await plugin.request_stop(self)

    async def _close_resources(self) -> None:
        """只关闭本代资源，不等待派发 listener 或 Gateway starter。"""
        errors: list[BaseException] = []
        gateway = self._gateway
        if gateway is not None:
            try:
                await gateway.stop(
                    wait_for_lifecycle=False, latch_requested=True
                )
            except BaseException as exc:
                errors.append(exc)

        gateway_info = self._gateway_task
        gateway_task = gateway_info.task if gateway_info is not None else None
        gateway_owner = gateway._start_task if gateway is not None else None
        if (
            gateway_task is not None
            and gateway_task is not gateway_owner
            and not gateway_task.done()
            and not gateway_task.cancelling()
        ):
            gateway_info.cancel()

        token_mgr = self._token_mgr
        if token_mgr is not None:
            try:
                await token_mgr.stop()
            except BaseException as exc:
                errors.append(exc)
            else:
                if self._token_mgr is token_mgr:
                    self._token_mgr = None

        client = self._http_client
        if client is not None and not client.is_closed:
            try:
                await client.aclose()
            except BaseException as exc:
                errors.append(exc)
            else:
                if self._http_client is client:
                    self._http_client = None
        if self._http_client is None:
            self._message_handler = None
            self._send_handler = None
        if errors:
            raise RuntimeError("QQ Bot 适配器资源关闭失败") from errors[0]

    async def _drain_resources(self) -> None:
        """资源屏障后等待旧代任务自然退栈并观察异常。"""
        errors: list[BaseException] = []
        info = self._gateway_task
        task = info.task if info is not None else None
        if task is not None and task is not asyncio.current_task():
            try:
                await task
            except asyncio.CancelledError:
                pass
            except BaseException:
                logger.warning("网关任务退出时抛出异常", exc_info=True)
        health_info = self._stopped_health_task
        health_task = health_info.task if health_info is not None else None
        if health_task is not None and health_task is not asyncio.current_task():
            try:
                await health_task
            except asyncio.CancelledError:
                pass
            except BaseException:
                logger.warning("健康监控任务退出时抛出异常", exc_info=True)
        if self._gateway is not None:
            try:
                await self._gateway._discard_ws()
            except BaseException as exc:
                errors.append(exc)
        if info is None or info.task is None or info.task.done():
            if not errors:
                self._gateway = None
                self._gateway_task = None
        if self._http_client is None:
            self._message_handler = None
            self._send_handler = None
        if self._gateway is None and self._http_client is None and self._token_mgr is None:
            if self.plugin:
                cast(QQBotAdapterPlugin, self.plugin).unbind_adapter(self)
        if errors:
            raise RuntimeError("QQ Bot 适配器任务退栈失败") from errors[0]
        logger.info("QQ Bot 适配器已关闭")

    async def from_platform_message(self, raw: dict[str, Any]) -> MessageEnvelope | None:  # type: ignore[override]
        """将 QQ Bot 事件转换为 MessageEnvelope。

        由父类 AdapterBase.on_platform_message 调用。

        Args:
            raw: 含 t（类型）、d（事件数据）、s（序列号）及可选外层 id。

        Returns:
            MessageEnvelope | None: 转换后的消息信封，不需要处理时返回 None
        """
        if not self.plugin or not self.plugin.config:
            return None

        if not self._message_handler:
            return None

        config = cast(QQBotAdapterConfig, self.plugin.config)
        t = raw.get("t", "")
        d = raw.get("d", {})

        return await self._message_handler.convert(
            t=t,
            d=d,
            platform=self.platform,
            features_config=config.features,
            account_id="default",
            event_id=raw.get("id"),
        )

    async def _send_platform_message(self, envelope: MessageEnvelope) -> PlatformSendResult:  # type: ignore[override]
        """将 MessageEnvelope 发送到 QQ 平台并返回平台结果。

        通过 QQ REST API 发送消息。
        由于未使用自动传输，必须重写此方法。

        Args:
            envelope: 要发送的消息信封

        Returns:
            PlatformSendResult: QQ 出站发送结果
        """
        if not self._send_handler:
            logger.error("发送处理器未初始化，无法发送消息")
            return PlatformSendResult(success=False, error="发送处理器未初始化")

        try:
            success = await self._send_handler.send(envelope)
        except Exception:
            logger.error("发送 QQ 消息失败", exc_info=True)
            return PlatformSendResult(success=False, error="QQ 消息发送失败")

        if not success:
            return PlatformSendResult(success=False, error="QQ 消息发送失败")
        return PlatformSendResult(success=True)

    async def _health_check_loop(self) -> None:
        """QQ 自定义重连只替换网关，复用同一健康任务继续下一轮监控。

        基类在重连后退出循环，假定 reconnect 会重新 start；QQ 的实现
        不重启整个 Adapter，因此需要在非停止、非取消时继续基类监控。
        """
        plugin = cast(QQBotAdapterPlugin, self.plugin)
        while self._running and plugin.reconnect_allowed(self):
            await super()._health_check_loop()
            current = asyncio.current_task()
            if current is not None and current.cancelling():
                return
            if not plugin.reconnect_allowed(self):
                return

    async def health_check(self) -> bool:
        """自定义健康检查：检查网关连接状态。

        Returns:
            bool: 网关是否已连接且就绪
        """
        if self._gateway is None:
            return False

        return self._gateway.is_connected

    async def reconnect(self) -> None:
        """串行执行尊重本代终态闩锁的自定义重连逻辑。"""
        async with self._reconnect_lock:
            if not self.plugin or not self.plugin.config:
                await self._reconnect()
                return
            plugin = cast(QQBotAdapterPlugin, self.plugin)
            if not plugin.reconnect_allowed(self):
                logger.warning("当前 Adapter 运行代次禁止自动重连")
                return
            await self._reconnect()

    async def _reconnect(self) -> None:
        """停止当前网关并重新启动连接。

        Resume 逻辑由 GatewayConnection 内部处理。
        """
        logger.info("手动触发重连...")

        if not self.plugin or not self.plugin.config:
            logger.error("插件配置不可用，无法重连")
            return

        if self._token_mgr is None:
            logger.error("TokenManager 未初始化，无法重连")
            return

        if self._http_client is None or self._http_client.is_closed:
            logger.error("HTTP 客户端未初始化或已关闭，无法重连")
            return

        plugin = cast(QQBotAdapterPlugin, self.plugin)
        if not plugin.reconnect_allowed(self):
            logger.warning("当前 Adapter 运行代次禁止创建新 Gateway")
            return
        config = cast(QQBotAdapterConfig, self.plugin.config)
        await self._token_mgr.ensure_token()
        if not plugin.reconnect_allowed(self):
            return

        if self._gateway:
            await self._gateway.stop()

        if self._gateway_task and not self._gateway_task.is_done():
            self._gateway_task.cancel()
            gateway_task = self._gateway_task.task
            if gateway_task is not None:
                try:
                    await gateway_task
                except asyncio.CancelledError:
                    pass
                except Exception:
                    logger.warning("旧网关任务退出时抛出异常", exc_info=True)
        self._gateway_task = None
        if not plugin.reconnect_allowed(self):
            return
        token_mgr = self._token_mgr
        http_client = self._http_client
        if token_mgr is None or http_client is None or http_client.is_closed:
            return

        # 重新创建网关连接；旧代的终态回调不能覆盖新 generation。
        generation = plugin.next_gateway_generation()
        epoch = self._load_epoch
        gateway = GatewayConnection(
            app_id=config.bot.app_id,
            token_provider=token_mgr.ensure_token,
            intents=config.connection.intents,
            http_client=http_client,
            shard=(0, config.connection.shard_count),
            env=config.connection.env,
            reconnect_interval=config.connection.reconnect_interval,
            max_reconnect_attempts=config.connection.max_reconnect_attempts,
            generation=generation,
            on_termination=lambda termination: plugin.on_gateway_termination(
                epoch, termination
            ),
        )
        self._gateway = gateway

        async def on_dispatch(t: str, d: dict[str, Any], s: int, event_id: str) -> None:
            """Mark reconnect dispatches with the current temporary scope."""
            scope, token = enter_dispatch_scope(
                plugin, epoch, generation, asyncio.current_task()
            )
            try:
                await self.on_platform_message({"t": t, "d": d, "s": s, "id": event_id})
            finally:
                leave_dispatch_scope(scope, token)

        gateway.set_event_dispatch_callback(on_dispatch)

        tm = get_task_manager()
        self._gateway_task = tm.create_task(gateway.start(), name="qqbot_gateway_reconnect")

        if await gateway.wait_ready(timeout=30.0):
            logger.info("QQ Bot 适配器重连成功")
        else:
            logger.error("QQ Bot 适配器重连超时")

    async def get_bot_info(self) -> dict[str, Any]:  # type: ignore[override]
        """获取 Bot 信息。

        bot_id 必须是 QQ 内部用户 ID（来自 READY 事件的 user.id），
        而非 AppID（AppID 是开发者后台标识，仅用于认证，不用于消息路由）。

        优先级：实时网关数据 > 网关缓存的旧数据 > unknown_bot

        Returns:
            dict: 包含 bot_id、bot_name、platform 的信息
        """
        if not self.plugin or not self.plugin.config:
            return {
                "bot_id": "unknown_bot",
                "bot_name": "Unknown Bot",
                "platform": self.platform,
            }

        config = cast(QQBotAdapterConfig, self.plugin.config)

        # 确定有效的 bot_user 来源
        bot_user: dict[str, Any] = {}
        if self._gateway:
            # gateway._bot_user 在重连期间不会被清空（stop() 才清），
            # 实时或缓存数据均从 bot_user 读取
            bot_user = self._gateway.bot_user

        bot_id = bot_user.get("id", "")
        if bot_id:
            return {
                "bot_id": bot_id,
                "bot_name": bot_user.get("username", "") or config.bot.bot_name,
                "bot_is_bot": bot_user.get("bot", True),
                "platform": self.platform,
            }

        # 从未获取到 Ready 信息（罕见：首次连接且 READY 尚未到达）
        logger.warning("Bot 信息不可用，网关尚未收到 READY 事件")
        return {
            "bot_id": "unknown_bot",
            "bot_name": config.bot.bot_name,
            "platform": self.platform,
        }


@register_plugin
class QQBotAdapterPlugin(BasePlugin):
    """QQ 小龙虾 Bot 适配器插件"""

    plugin_name = "qqbot_adapter"
    plugin_description = "对接腾讯 QQ 官方机器人（小龙虾 Bot），支持 AppID + AppSecret 认证"
    # 版本和描述以 manifest 为唯一来源，由 PluginManager 注入实例。
    configs = [QQBotAdapterConfig]

    def __init__(self, config: QQBotAdapterConfig | None = None) -> None:
        """初始化插件实例。"""
        super().__init__(config)
        # _adapter 由 loader 在实例化 QQBotAdapter 后注入
        self._adapter: QQBotAdapter | None = None
        self._lifecycle_lock = asyncio.Lock()
        self._startup_settled = asyncio.Event()
        self._phase = LifecyclePhase.NEW
        self._load_epoch = 0
        self._gateway_generation = 0
        self._allocation: AllocationLease | None = None
        self._shutdown: ShutdownOperation | None = None
        self._termination: GatewayTermination | None = None

    @property
    def lifecycle_phase(self) -> LifecyclePhase:
        """返回插件内部生命周期阶段。"""
        return self._phase

    @property
    def load_epoch(self) -> int:
        """返回当前插件运行代次。"""
        return self._load_epoch

    async def wait_until_ready(self, *, timeout: float) -> bool:
        """等待当前（或首次）启动结算，再核对真实可用的 Adapter 实例。"""
        if not isfinite(timeout) or timeout < 0:
            raise ValueError("timeout 必须为非负有限秒数")
        settled = self._startup_settled
        try:
            async with asyncio.timeout(timeout):
                await settled.wait()
        except TimeoutError:
            return False
        adapter = self.adapter
        if settled is not self._startup_settled or self._phase != LifecyclePhase.RUNNING or adapter is None:
            return False
        gateway = adapter.gateway
        return (
            gateway is not None
            and gateway.is_connected
            and adapter.send_handler is not None
            and adapter_api.get_adapter("qqbot_adapter:adapter:qqbot_adapter") is adapter
        )

    async def begin_allocation(self, adapter: QQBotAdapter) -> AllocationLease:
        """登记完整启动租约；外部 start 等旧代 quiescent 后再分配。"""
        while True:
            async with self._lifecycle_lock:
                if self._phase == LifecyclePhase.RUNNING:
                    raise RuntimeError("QQ Bot 适配器已启动，不能重复加载")
                if self._phase == LifecyclePhase.CLOSE_FAILED:
                    raise RuntimeError("QQ Bot 适配器上一次关闭失败，不能自动复活")
                if self._phase in {
                    LifecyclePhase.STOPPING, LifecyclePhase.DRAINING,
                }:
                    scope = current_dispatch_scope()
                    if scope is not None and scope.active and scope.owner is self:
                        raise RuntimeError("QQ Bot 适配器生命周期正忙，不能在派发链内重启")
                    operation = self._shutdown
                    if operation is None:
                        raise RuntimeError("停止阶段缺少共享生命周期操作")
                    barrier = operation.quiescent_result
                elif self._phase == LifecyclePhase.STARTING:
                    raise RuntimeError("QQ Bot 适配器生命周期正忙，不能重复启动")
                else:
                    if self._startup_settled.is_set():
                        # 保留首批等待者；重启则更换信号，旧代等待者不能复用新代。
                        self._startup_settled = asyncio.Event()
                    self._load_epoch += 1
                    self._gateway_generation = 0
                    self._termination = None
                    self._shutdown = None
                    self._phase = LifecyclePhase.STARTING
                    lease = AllocationLease(
                        owner=adapter,
                        load_epoch=self._load_epoch,
                        done=asyncio.get_running_loop().create_future(),
                    )
                    self._allocation = lease
                    adapter._load_epoch = self._load_epoch
                    return lease
            await self._await_barrier(barrier)

    def allocation_active(self, adapter: QQBotAdapter) -> bool:
        """检查启动阶段是否仍拥有可发布资源的租约。"""
        lease = adapter._startup_lease
        return (
            lease is not None
            and self._allocation is lease
            and lease.owner is adapter
            and not lease.revoked
            and lease.load_epoch == self._load_epoch
            and self._phase == LifecyclePhase.STARTING
        )

    async def finish_allocation(
        self, lease: AllocationLease, *, success: bool
    ) -> None:
        """结算启动租约并唤醒停止屏障。"""
        async with self._lifecycle_lock:
            if self._allocation is lease:
                self._allocation = None
                if success and self._phase == LifecyclePhase.STARTING:
                    self._phase = LifecyclePhase.RUNNING
                # 正常 start 返回后，框架在下一次 await 前同步登记活跃实例。
                # wait_until_ready 仍会核对登记结果，直接调用加载钩子不会误报就绪。
                self._startup_settled.set()
            if not lease.done.done():
                lease.done.set_result(None)

    def next_gateway_generation(self) -> int:
        """为当前运行代次分配单调 Gateway generation。"""
        self._gateway_generation += 1
        return self._gateway_generation

    def on_gateway_termination(
        self, load_epoch: int, termination: GatewayTermination
    ) -> None:
        """同步锁存匹配代次的阻断终态；旧 Gateway 不得污染新代。"""
        if load_epoch != self._load_epoch:
            return
        if termination.generation != self._gateway_generation:
            return
        if termination.reason in BLOCKING_TERMINATIONS and self._termination is None:
            self._termination = termination

    def reconnect_allowed(self, adapter: QQBotAdapter) -> bool:
        """检查健康循环是否仍可为本代创建新 Gateway。"""
        return (
            self._adapter is adapter
            and self._phase == LifecyclePhase.RUNNING
            and self._shutdown is None
            and self._allocation is None
            and (
                self._termination is None
                or self._termination.reason not in BLOCKING_TERMINATIONS
            )
        )

    async def request_stop(self, adapter: QQBotAdapter) -> None:
        """加入同代共享停止操作，按调用来源选择资源或 quiescent 屏障。"""
        scope = current_dispatch_scope()
        async with self._lifecycle_lock:
            operation = self._shutdown
            if operation is not None and (
                operation.owner is not adapter
                or operation.load_epoch != adapter._load_epoch
            ):
                return
            if operation is None:
                if (
                    adapter._load_epoch != self._load_epoch
                    or (self._adapter is not None and self._adapter is not adapter)
                    or (
                        self._allocation is not None
                        and (
                            self._allocation.owner is not adapter
                            or self._allocation.load_epoch != self._load_epoch
                        )
                    )
                ):
                    return
                if self._phase == LifecyclePhase.CLOSED:
                    return
                if self._allocation is not None:
                    self._allocation.revoked = True
                self._phase = LifecyclePhase.STOPPING
                self._startup_settled.set()
                operation = new_shutdown_operation(
                    adapter, self._load_epoch, self._gateway_generation
                )
                self._shutdown = operation
                operation.cleanup_task = get_task_manager().create_task(
                    self._run_shutdown(operation, adapter),
                    name="qqbot_adapter_cleanup",
                )
            participates = bool(
                scope is not None
                and scope.active
                and scope.owner is self
                and scope.load_epoch == operation.load_epoch
                and scope.gateway_generation == operation.gateway_generation
            )
            barrier = (
                operation.resources_result
                if participates
                else operation.quiescent_result
            )
        await self._await_barrier(barrier)

    async def _await_barrier(self, barrier: asyncio.Future[None]) -> None:
        """屏蔽调用方取消直到共享屏障结算，再传播本次取消。"""
        cancelled = False
        while not barrier.done():
            try:
                await asyncio.shield(barrier)
            except asyncio.CancelledError:
                cancelled = True
        barrier.result()
        if cancelled:
            raise asyncio.CancelledError()

    async def _run_shutdown(
        self, operation: ShutdownOperation, adapter: QQBotAdapter
    ) -> None:
        """执行资源屏障和最终退栈，并观察所有阶段异常。"""
        scope_token = detach_dispatch_scope()
        resource_error: BaseException | None = None
        drain_error: BaseException | None = None
        lease = self._allocation
        try:
            await adapter._close_resources()
        except BaseException as exc:
            resource_error = exc
            operation.resources_error = exc
            if not operation.resources_result.done():
                operation.resources_result.set_exception(exc)
                operation.resources_result.exception()
        else:
            if lease is not None and lease.owner is adapter:
                await asyncio.shield(lease.done)
            if not operation.resources_result.done():
                operation.resources_result.set_result(None)
        async with self._lifecycle_lock:
            self._phase = LifecyclePhase.DRAINING
        try:
            await adapter._drain_resources()
        except BaseException as exc:
            drain_error = exc
            operation.quiescent_error = exc
        final_error = resource_error or drain_error
        async with self._lifecycle_lock:
            self._phase = (
                LifecyclePhase.CLOSE_FAILED
                if final_error is not None
                else LifecyclePhase.CLOSED
            )
        if not operation.resources_result.done():
            operation.resources_result.set_result(None)
        if final_error is not None:
            operation.quiescent_error = final_error
            if not operation.quiescent_result.done():
                operation.quiescent_result.set_exception(final_error)
                operation.quiescent_result.exception()
        elif not operation.quiescent_result.done():
            operation.quiescent_result.set_result(None)
        restore_dispatch_scope(scope_token)

    @property
    def adapter(self) -> QQBotAdapter | None:
        """返回 QQBotAdapter 实例（公共属性，供 Service 等外部组件使用）。"""
        return self._adapter

    def bind_adapter(self, adapter: QQBotAdapter) -> None:
        """绑定已就绪的 QQBotAdapter 实例。"""
        self._adapter = adapter

    def unbind_adapter(self, adapter: QQBotAdapter) -> None:
        """仅在实例匹配时解除 QQBotAdapter 绑定。"""
        if self._adapter is adapter:
            self._adapter = None

    def get_components(self) -> list[type]:
        """获取启用的插件组件类。"""
        config = cast(QQBotAdapterConfig, self.config)
        if not config.plugin.enabled:
            return []

        return [
            QQBotAdapter,
            QQBotService,
        ]