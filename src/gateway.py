"""QQ Bot WebSocket OpCode 网关连接管理。

实现 QQ 官方 Bot 的 WebSocket 网关协议，包括：
- 获取网关地址（含 fallback）
- 建立 WSS 连接
- OpCode 握手 (Hello → Identify)
- 心跳维持 (Heartbeat / Heartbeat ACK)
- 事件分发 (Dispatch)
- 断线恢复 (Resume)
- intents 自动降级探测
- 指数退避重连（含 jitter）
"""
from __future__ import annotations

import asyncio
import json
import random
import sys
from typing import Any, Callable, Awaitable

import httpx
import websockets
from websockets.asyncio.client import ClientConnection

from src.app.plugin_system.api.log_api import get_logger
from src.kernel.concurrency import TaskInfo, get_task_manager

from .lifecycle import GatewayTermination, TerminationReason

logger = get_logger("qqbot_adapter.gateway")

# OpCode 常量
OP_DISPATCH = 0
OP_HEARTBEAT = 1
OP_IDENTIFY = 2
OP_RESUME = 6
OP_RECONNECT = 7
OP_INVALID_SESSION = 9
OP_HELLO = 10
OP_HEARTBEAT_ACK = 11

# 网关 API 端点
GATEWAY_URL_SANDBOX = "https://api.bot.qq.com/gateway"
GATEWAY_URL_PRODUCTION = "https://api.bot.qq.com/gateway"

# 硬编码 fallback WSS 地址（当 /gateway 接口不可用时使用）
FALLBACK_WSS_SANDBOX = "wss://api.bot.qq.com/websocket/"
FALLBACK_WSS_PRODUCTION = "wss://api.bot.qq.com/websocket/"

# Dispatch 事件类型
DISPATCH_READY = "READY"
DISPATCH_RESUMED = "RESUMED"

# 消息事件类型
EVENT_C2C_MESSAGE_CREATE = "C2C_MESSAGE_CREATE"
EVENT_GROUP_AT_MESSAGE_CREATE = "GROUP_AT_MESSAGE_CREATE"

# 网关获取超时（秒）
GATEWAY_FETCH_TIMEOUT = 5.0

# intents 位定义与降级优先级（从高到低剥离）
# 参考 karin-plugin-adapter-qqbot 的 intents 探测机制
INTENT_BIT_MAP: dict[int, str] = {
    1 << 0: "GUILDS",
    1 << 1: "GUILD_MEMBERS",
    1 << 9: "GUILD_MESSAGES",
    1 << 12: "DIRECT_MESSAGE",
    1 << 24: "GROUP_MEMBER_EVENT",
    1 << 25: "GROUP_AND_C2C_EVENT",
    1 << 26: "INTERACTION",
    1 << 27: "MESSAGE_AUDIT",
    1 << 28: "FORUMS_EVENT",
    1 << 29: "AUDIO_ACTION",
    1 << 30: "PUBLIC_GUILD_MESSAGES",
}

# 降级剥离顺序：按优先级从高到低逐位移除
INTENT_FALLBACK_ORDER: tuple[int, ...] = (
    1 << 1,   # GUILD_MEMBERS
    1 << 9,   # GUILD_MESSAGES (私域)
    1 << 30,  # PUBLIC_GUILD_MESSAGES (公域)
    1 << 12,  # DIRECT_MESSAGE
    1 << 24,  # GROUP_MEMBER_EVENT
    1 << 25,  # GROUP_AND_C2C_EVENT
    1 << 0,   # GUILDS
)


def _describe_intents(intents: int) -> str:
    """将 intents 位掩码转换为可读名称列表。"""
    names = []
    for bit, name in INTENT_BIT_MAP.items():
        if intents & bit:
            names.append(name)
    return ", ".join(names) if names else "NONE"


def _compute_fallback_intents(current: int) -> int:
    """按优先级降级 intents：移除当前最高优先级的一个 intent 位。

    用于鉴权失败时自动探测机器人实际拥有的权限。

    Args:
        current: 当前的 intents 位掩码

    Returns:
        降级后的 intents 位掩码；如果无可降级的位，返回当前值（不变）
    """
    for bit in INTENT_FALLBACK_ORDER:
        if current & bit:
            return current & ~bit
    return current  # 无法再降级


DispatchCallback = Callable[[str, dict[str, Any], int], Awaitable[None]]
EventDispatchCallback = Callable[[str, dict[str, Any], int, str], Awaitable[None]]
TerminationCallback = Callable[[GatewayTermination], None]


class GatewayConnection:
    """QQ Bot WebSocket 网关连接。

    管理完整的 OpCode 协议生命周期：
    连接 → Hello → Identify → 心跳循环 → Dispatch 事件 → 断线恢复

    特性：
    - intents 自动降级探测（鉴权失败时逐级回退）
    - 指数退避重连（含随机 jitter 防惊群）
    - /gateway 接口 fallback 到硬编码 WSS 地址
    """

    def __init__(
        self,
        app_id: str,
        token_provider: Callable[[], Awaitable[str]],
        intents: int,
        http_client: httpx.AsyncClient,
        shard: tuple[int, int] = (0, 1),
        env: str = "sandbox",
        reconnect_interval: float = 5.0,
        max_reconnect_attempts: int = 0,
        generation: int = 0,
        on_termination: TerminationCallback | None = None,
    ) -> None:
        self._app_id = app_id
        self._token_provider = token_provider
        self._intents = intents
        self._original_intents = intents  # 保存原始 intents 用于日志
        self._shard = shard
        self._env = env
        self._reconnect_interval = reconnect_interval
        self._max_reconnect_attempts = max_reconnect_attempts
        self._http_client = http_client
        self._generation = generation
        self._on_termination = on_termination
        self._termination: GatewayTermination | None = None

        # 运行时状态
        self._ws: ClientConnection | None = None
        self._ws_closed = False
        self._running = False
        # task_manager.create_task 返回 TaskInfo（封装 asyncio.Task），
        # 此处用 TaskInfo 类型注解；对外仍以 .cancel() / .is_done() 操作
        self._heartbeat_task: TaskInfo | None = None
        self._listen_task: TaskInfo | None = None
        self._start_task: asyncio.Task[Any] | None = None
        self._cleanup_task: TaskInfo | None = None

        # 会话状态（用于 Resume）
        self._session_id: str | None = None
        self._last_seq: int | None = None

        # Ready 事件
        self._ready_event = asyncio.Event()
        self._bot_user: dict[str, Any] = {}

        # dispatch 回调
        self._on_dispatch: EventDispatchCallback | None = None

        # intents 探测历史
        self._intent_history: list[int] = [intents]

    @property
    def termination(self) -> GatewayTermination | None:
        """返回已锁存的固定终态。"""
        return self._termination

    def _latch_termination(
        self, reason: TerminationReason, close_code: int | None = None
    ) -> None:
        """在任何清理 await 前锁存本代终态并同步通知所有者。"""
        if self._termination is not None:
            return
        termination = GatewayTermination(
            reason=reason, close_code=close_code, generation=self._generation
        )
        self._termination = termination
        if self._on_termination is not None:
            self._on_termination(termination)

    @property
    def is_connected(self) -> bool:
        """检查 WebSocket 是否已连接且认证通过"""
        return (
            self._running
            and self._ws is not None
            and self._ready_event.is_set()
        )

    @property
    def session_id(self) -> str | None:
        """获取当前会话 ID，用于 Resume"""
        return self._session_id

    @property
    def last_seq(self) -> int | None:
        """获取最后一个事件的序列号"""
        return self._last_seq

    @property
    def bot_user(self) -> dict[str, Any]:
        """获取 Bot 用户信息（READY 事件中包含的 user 字段）"""
        return self._bot_user

    def set_dispatch_callback(self, callback: DispatchCallback | None) -> None:
        """设置只接收事件类型、数据、序号的兼容回调。"""
        if callback is None:
            self.set_event_dispatch_callback(None)
            return

        async def without_event_id(t: str, d: dict[str, Any], s: int, _event_id: str) -> None:
            """向旧回调保留原有三参数契约。"""
            await callback(t, d, s)

        self.set_event_dispatch_callback(without_event_id)


    def set_event_dispatch_callback(self, callback: EventDispatchCallback | None) -> None:
        """设置额外接收 Dispatch 外层事件 ID 的回调，替换旧回调。"""
        self._on_dispatch = callback

    def set_termination_callback(
        self, callback: TerminationCallback | None, generation: int
    ) -> None:
        """设置本代终态回调及 generation。"""
        self._on_termination = callback
        self._generation = generation

    async def _get_gateway_url(self) -> str:
        """获取 WebSocket 网关地址（带 fallback）。

        优先调用 /gateway 接口，失败或超时时降级到硬编码 WSS 地址。
        """
        api_url = GATEWAY_URL_PRODUCTION if self._env == "production" else GATEWAY_URL_SANDBOX
        fallback_wss = FALLBACK_WSS_PRODUCTION if self._env == "production" else FALLBACK_WSS_SANDBOX

        try:
            token = await self._token_provider()

            response = await self._http_client.get(
                api_url,
                headers={"Authorization": f"QQBot {token}"},
                timeout=GATEWAY_FETCH_TIMEOUT,
            )
            response.raise_for_status()
            data = response.json()
            if not isinstance(data, dict):
                logger.warning("/gateway 返回格式无效，使用硬编码 WSS")
                return fallback_wss

            # 仅拒绝明确的非零业务码，不对未确认的字段格式作额外假设。
            for field in ("code", "err_code"):
                business_code = data.get(field)
                if isinstance(business_code, str):
                    try:
                        business_code = int(business_code)
                    except ValueError:
                        continue
                if (
                    isinstance(business_code, (int, float))
                    and not isinstance(business_code, bool)
                    and business_code != 0
                ):
                    logger.warning(
                        f"/gateway 返回业务错误 (business_code={business_code})，使用硬编码 WSS"
                    )
                    return fallback_wss

            url = data.get("url", "")
            if isinstance(url, str) and url.strip():
                logger.info("获取网关地址成功")
                return url

            logger.warning("/gateway 未返回有效地址，使用硬编码 WSS")
            return fallback_wss

        except httpx.HTTPStatusError as e:
            logger.warning(
                f"/gateway 调用失败 (status={e.response.status_code})，使用硬编码 WSS"
            )
            return fallback_wss
        except Exception as e:
            logger.warning(f"/gateway 调用失败 (error_type={type(e).__name__})，使用硬编码 WSS")
            return fallback_wss

    async def connect(self) -> None:
        """建立 WebSocket 连接并完成认证握手"""
        wss_url = await self._get_gateway_url()

        token = await self._token_provider()

        extra_headers = {
            "Authorization": f"QQBot {token}",
            "X-Union-Appid": str(self._app_id),
        }

        logger.info("正在连接 QQ Bot WebSocket 网关...")
        self._ws = await websockets.connect(
            wss_url,
            additional_headers=extra_headers,
            max_size=32 * 1024 * 1024,
            ping_interval=None,  # 自行管理心跳
        )
        self._ws_closed = False
        logger.info("WebSocket 连接已建立")

        # 启动监听循环（使用 task_manager 管理任务）
        tm = get_task_manager()
        self._listen_task = tm.create_task(self._listen_loop(), name="qqbot_gateway_listen")

    async def start(self) -> None:
        """启动唯一网关生命周期，并在每轮连接和最终退出时收束资源。"""
        if self._start_task is not None or self._cleanup_task is not None:
            return
        self._start_task = asyncio.current_task()
        self._ready_event.clear()
        self._running = True
        attempt = 0

        try:
            while self._running:
                try:
                    await self.connect()
                    if not self._running:
                        break
                    listen_task = self._listen_task.task if self._listen_task else None
                    if listen_task is not None:
                        # 统一由清理任务取消 listener，避免父任务重复取消打断其 finalizer。
                        await asyncio.shield(listen_task)
                except asyncio.CancelledError:
                    break
                except Exception:
                    logger.error("网关连接异常", exc_info=True)
                finally:
                    if self._running:
                        attempt += 1
                        if (
                            self._max_reconnect_attempts > 0
                            and attempt > self._max_reconnect_attempts
                        ):
                            self._latch_termination(
                                TerminationReason.RETRY_EXHAUSTED
                            )
                            self._running = False
                            logger.error(
                                f"已达到最大重连次数 {self._max_reconnect_attempts}，停止重连"
                            )
                    await self._cleanup_connection()

                if not self._running:
                    break

                # 指数退避 + jitter，保持既有重连次数和延迟策略。
                base = self._reconnect_interval
                wait_time = min(30.0, base * (2 ** min(attempt - 1, 5))) + random.uniform(0, base / 2)
                logger.info(f"将在 {wait_time} 秒后重连（第 {attempt} 次）...")
                await asyncio.sleep(wait_time)
        except asyncio.CancelledError:
            pass
        finally:
            self._running = False
            self._ready_event.clear()
            try:
                await self._cleanup_connection()
            finally:
                self._start_task = None

    async def _close_current_ws(self) -> None:
        """关闭当前 WebSocket，但保留引用供重连流程使用。"""
        ws = self._ws
        if ws is None:
            return
        if self._ws_closed:
            return
        try:
            await ws.close()
            self._ws_closed = True
        except Exception:
            logger.debug("关闭当前 WebSocket 时出错", exc_info=True)

    async def _discard_ws(self) -> None:
        """关闭当前 WebSocket 并丢弃引用；可重复调用。"""
        ws = self._ws
        if ws is None:
            return
        if not self._ws_closed:
            try:
                await ws.close()
                self._ws_closed = True
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.debug("关闭并丢弃 WebSocket 时出错", exc_info=True)
        if self._ws is ws:
            self._ws = None
            self._ws_closed = False

    @staticmethod
    async def _wait_lifecycle_task(task: asyncio.Task[Any]) -> None:
        """等待生命周期任务完成；调用方重复取消不向清理操作传播。"""
        cancelled = False
        while not task.done():
            try:
                await asyncio.shield(task)
            except asyncio.CancelledError:
                if not task.cancelled():
                    cancelled = True
        if not task.cancelled():
            task.result()
        if cancelled:
            raise asyncio.CancelledError

    async def _cleanup_resources(self, caller: asyncio.Task[Any] | None) -> None:
        """仅回收本连接的子任务和 socket，保留会话信息供 Resume 使用。"""
        heartbeat, listener = self._heartbeat_task, self._listen_task
        try:
            for info in (heartbeat, listener):
                if info is None or info.task is caller:
                    continue
                if not info.is_done() and (info.task is None or not info.task.cancelling()):
                    info.cancel()
            for info in (heartbeat, listener):
                if info is None or info.task is None or info.task is caller:
                    continue
                try:
                    await info.task
                except asyncio.CancelledError:
                    pass
                except Exception:
                    logger.debug("网关子任务退出时出错", exc_info=True)
        finally:
            try:
                await self._discard_ws()
            finally:
                if self._heartbeat_task is heartbeat:
                    self._heartbeat_task = None
                if self._listen_task is listener:
                    self._listen_task = None
                self._ready_event.clear()

    async def _cleanup_connection(self) -> None:
        """合并并发清理请求，避免自等待及二次取消中断异步关闭。"""
        self._ready_event.clear()
        caller = asyncio.current_task()
        if self._cleanup_task is not None:
            # 被清理的子任务可能在 finalizer 中再次 stop；不能反向等待清理者。
            if any(
                info is not None and info.task is caller
                for info in (self._heartbeat_task, self._listen_task)
            ):
                return
        else:
            if self._ws is None and self._heartbeat_task is None and self._listen_task is None:
                return
            self._cleanup_task = get_task_manager().create_task(
                self._cleanup_resources(caller), name="qqbot_gateway_cleanup",
            )
        cleanup = self._cleanup_task
        assert cleanup.task is not None
        try:
            await self._wait_lifecycle_task(cleanup.task)
        finally:
            if cleanup.is_done() and self._cleanup_task is cleanup:
                self._cleanup_task = None

    async def stop(
        self, *, wait_for_lifecycle: bool = True, latch_requested: bool = False
    ) -> None:
        """停止网关；资源阶段可跳过派发链，完整停止才等待生命周期退栈。"""
        if latch_requested:
            self._latch_termination(TerminationReason.REQUESTED_STOP)
        self._running = False
        # Wake a startup wait_ready caller; is_connected remains false while stopped.
        self._ready_event.set()
        caller = asyncio.current_task()
        if not wait_for_lifecycle:
            heartbeat = self._heartbeat_task
            if heartbeat is not None and heartbeat.task is not caller:
                if not heartbeat.is_done() and heartbeat.task is not None and not heartbeat.task.cancelling():
                    heartbeat.cancel()
                if heartbeat.task is not None:
                    await self._wait_lifecycle_task(heartbeat.task)
            starter = self._start_task
            if (
                self._listen_task is None
                and starter is not None
                and starter is not caller
                and not starter.done()
                and not starter.cancelling()
            ):
                starter.cancel()
            await self._close_current_ws()
            return
        from_child = any(
            info is not None and info.task is caller
            for info in (self._heartbeat_task, self._listen_task)
        )
        starter = self._start_task
        if starter is not None and starter is not caller and not starter.done():
            if not starter.cancelling():
                starter.cancel()
        try:
            await self._cleanup_connection()
        finally:
            # start 的 finally 会加入同一个清理任务；子任务不能反向等待 start。
            if starter is not None and starter is not caller and not from_child:
                await self._wait_lifecycle_task(starter)
        logger.info("网关连接已停止")

    async def _listen_loop(self) -> None:
        """监听当前连接，并在接收结束后按该连接的关闭码决定恢复方式。"""
        ws = self._ws
        try:
            if ws is None:
                # stop() 并发清空 _ws 时不应进入此处，但防御性检查避免 AttributeError
                logger.warning("_listen_loop 启动时 _ws 已为 None")
                return
            async for raw in ws:
                if not self._running:
                    break
                try:
                    payload = json.loads(raw)
                    await self._handle_payload(payload)
                except json.JSONDecodeError:
                    logger.warning(f"收到非 JSON 消息: {raw[:200]}")
                except Exception:
                    logger.error("处理网关消息异常", exc_info=True)
        except asyncio.CancelledError:
            raise
        except websockets.exceptions.ConnectionClosed:
            pass  # 在接收结束后读取 ws.close_code，不记录可能含敏感数据的 reason。
        except Exception:
            logger.error("WebSocket 监听循环异常", exc_info=True)

        # stop/cancel 不参与恢复决策，也不能借用另一轮连接的关闭码。
        if self._running and ws is not None and self._ws is ws:
            self._handle_close_code(getattr(ws, "close_code", None))

    async def _handle_payload(self, payload: Any) -> None:
        """按 OpCode 分发处理网关消息。"""
        if not isinstance(payload, dict):
            logger.warning(f"收到非对象网关 payload: type={type(payload).__name__}")
            return

        op = payload.get("op")
        d = payload.get("d")
        s = payload.get("s")
        t = payload.get("t")

        if isinstance(s, int) and not isinstance(s, bool):
            self._last_seq = s
        elif s is not None:
            logger.warning(f"忽略无效网关序列号: type={type(s).__name__} value={s!r}")

        if op == OP_HELLO:
            if not isinstance(d, dict):
                logger.warning(f"收到无效 Hello 数据: type={type(d).__name__}")
                return
            await self._handle_hello(d)
        elif op == OP_DISPATCH:
            dispatch_id = payload.get("id")
            await self._handle_dispatch(
                d,
                s if isinstance(s, int) and not isinstance(s, bool) else None,
                t,
                dispatch_id if isinstance(dispatch_id, str) else "",
            )
        elif op == OP_HEARTBEAT_ACK:
            logger.debug("收到心跳 ACK")
        elif op == OP_RECONNECT:
            logger.info("服务端要求重连 (op=7)")
            await self._handle_reconnect()
        elif op == OP_INVALID_SESSION:
            await self._handle_invalid_session()
        else:
            logger.debug(f"收到未知 op={op}")

    async def _handle_hello(self, d: dict[str, Any]) -> None:
        """处理 OpCode 10 Hello"""
        heartbeat_interval = d.get("heartbeat_interval", 45000)
        interval_sec = heartbeat_interval / 1000.0

        logger.info(f"收到 Hello，心跳间隔 {interval_sec} 秒")

        # 取消旧的心跳任务（避免重连时多个心跳并存）
        if self._heartbeat_task and not self._heartbeat_task.is_done():
            self._heartbeat_task.cancel()
            old_task = self._heartbeat_task.task
            if old_task is not None:
                try:
                    await old_task
                except asyncio.CancelledError:
                    pass

        # 判断使用 Identify 还是 Resume
        if self._session_id and self._last_seq is not None:
            logger.info(f"尝试 Resume（session_id={self._session_id}, seq={self._last_seq})")
            await self._send_resume()
        else:
            await self._send_identify()

        # 启动心跳循环（首心跳带 jitter 防止惊群和超时）
        tm = get_task_manager()
        self._heartbeat_task = tm.create_task(
            self._heartbeat_loop(interval_sec),
            name="qqbot_gateway_heartbeat",
        )

    async def _handle_dispatch(
        self, d: Any, s: int | None, t: Any, event_id: str = ""
    ) -> None:
        """处理 OpCode 0 Dispatch 事件。"""
        if not isinstance(t, str) or not t:
            logger.warning(f"收到 Dispatch 但事件类型无效: type={type(t).__name__} value={t!r}")
            return

        if t == DISPATCH_READY:
            if not isinstance(d, dict):
                logger.warning(f"收到无效 READY 数据: type={type(d).__name__}")
                return

            session_id = d.get("session_id")
            bot_user = d.get("user")
            if not isinstance(session_id, str) or not session_id:
                logger.warning("READY 数据缺少有效 session_id")
                return
            if not isinstance(bot_user, dict):
                logger.warning(f"READY 数据的 user 类型无效: type={type(bot_user).__name__}")
                bot_user = {}

            self._session_id = session_id
            self._bot_user = bot_user
            bot_name = self._bot_user.get("username", "unknown")
            bot_id = self._bot_user.get("id", "unknown")
            self._ready_event.set()
            session_preview = (
                self._session_id[:16] + "..."
                if len(self._session_id) > 16
                else self._session_id
            )
            logger.info(
                f"Ready! Bot: {bot_name} (id={bot_id}), session_id={session_preview}, "
                f"version={d.get('version', 'unknown')}"
            )
            return

        if t == DISPATCH_RESUMED:
            self._ready_event.set()
            if isinstance(d, dict):
                resumed_user = d.get("user")
                if isinstance(resumed_user, dict):
                    self._bot_user = resumed_user
                elif resumed_user is not None:
                    logger.warning(
                        f"RESUMED 数据的 user 类型无效: type={type(resumed_user).__name__}"
                    )
            elif d not in (None, ""):
                logger.debug(
                    f"RESUMED 携带非对象数据，按恢复成功处理: "
                    f"type={type(d).__name__} value={d!r}"
                )
            logger.info("Resumed 成功！")
            return

        if not isinstance(d, dict):
            logger.warning(
                f"忽略非对象 Dispatch 数据: t={t} type={type(d).__name__} value={d!r}"
            )
            return

        # 调用业务回调
        if self._on_dispatch:
            try:
                await self._on_dispatch(t, d, s or 0, event_id)
            except Exception:
                logger.error(f"Dispatch 回调处理异常 (t={t})", exc_info=True)

    async def _handle_reconnect(self) -> None:
        """处理 OpCode 7 Reconnect（服务端要求重连）。

        保留 session_id 和 seq 用于 Resume。
        """
        await self._close_current_ws()

    async def _handle_invalid_session(self) -> None:
        """OP9 只使会话失效；关闭当前连接，由原重连退避重新 Identify。

        OP9 本身不能证明 intents 无权限。关闭握手完成后，listener 才能
        读取同一连接的数值关闭码；等待仍受 socket close_timeout/stop 约束。
        """
        self._session_id = None
        self._last_seq = None
        self._ready_event.clear()
        logger.warning("网关会话无效 (op=9 action=reidentify)")
        await self._close_current_ws()

    def _handle_close_code(self, code: object) -> None:
        """只按明确数值关闭码分类，不从 OP9 或远端 reason 推断权限。"""
        if not isinstance(code, int) or isinstance(code, bool):
            logger.warning("WebSocket 连接结束 (code=unknown action=reconnect)")
            return
        code = int(code)  # 接受 websockets CloseCode (IntEnum)，拒绝 bool 伪码。
        if code in (4006, 4007, 4013, 4014) or 4900 <= code <= 4913:
            self._session_id = None
            self._last_seq = None
            self._ready_event.clear()

        if code in (4013, 4014):
            fallback = _compute_fallback_intents(self._intents)
            if fallback and fallback != self._intents:
                self._intents = fallback
                self._intent_history.append(fallback)
                logger.warning(f"WebSocket 连接结束 (code={code} action=intent_fallback)")
            else:
                self._latch_termination(TerminationReason.INTENT_EXHAUSTED, code)
                self._running = False
                logger.error(f"WebSocket 连接结束 (code={code} action=intent_exhausted)")
        elif code in (4001, 4002, 4010, 4011, 4012, 4914, 4915):
            self._latch_termination(TerminationReason.FATAL_CLOSE, code)
            self._running = False
            logger.error(f"WebSocket 连接结束 (code={code} action=fatal_close)")
        elif code in (4006, 4007) or 4900 <= code <= 4913:
            logger.warning(f"WebSocket 连接结束 (code={code} action=reidentify)")
        else:
            # 包含允许 Resume 的 4009；未知码沿用原重连上限和退避策略。
            logger.warning(f"WebSocket 连接结束 (code={code} action=reconnect)")

    async def _send_identify(self) -> None:
        """发送 OpCode 2 Identify"""
        token = await self._token_provider()

        payload = {
            "op": OP_IDENTIFY,
            "d": {
                "token": f"QQBot {token}",
                "intents": self._intents,
                "shard": list(self._shard),
                "properties": {
                    "$os": sys.platform,
                    "$browser": "neo-mofox-qqbot-adapter",
                    "$device": "neo-mofox-qqbot-adapter",
                },
            },
        }

        logger.info(
            f"发送 Identify (intents={self._intents} [{_describe_intents(self._intents)}], "
            f"shard={list(self._shard)})"
        )
        await self._ws.send(json.dumps(payload))

    async def _send_resume(self) -> None:
        """发送 OpCode 6 Resume"""
        token = await self._token_provider()

        payload = {
            "op": OP_RESUME,
            "d": {
                "token": f"QQBot {token}",
                "session_id": self._session_id,
                "seq": self._last_seq or 0,
            },
        }

        logger.info(f"发送 Resume (session_id={self._session_id}, seq={self._last_seq})")
        await self._ws.send(json.dumps(payload))

    async def _heartbeat_loop(self, interval: float) -> None:
        """心跳循环。

        首心跳使用随机 jitter（0 ~ interval）避免惊群，
        之后按固定间隔发送 OpCode 1 Heartbeat。
        d 字段填最近一次的 s 序列号，首次连接传 null。
        """
        logger.info(f"心跳循环启动，间隔 {interval} 秒")

        try:
            # 首心跳：随机延迟 0 ~ interval 防惊群
            first_jitter = interval * random.random()
            logger.debug(f"首心跳将在 {first_jitter} 秒后发送")
            await asyncio.sleep(first_jitter)

            while self._running and self._ws is not None:
                if not self._running:
                    break

                seq = self._last_seq
                payload = {
                    "op": OP_HEARTBEAT,
                    "d": seq,
                }

                try:
                    await self._ws.send(json.dumps(payload))
                    logger.debug(f"发送心跳 (seq={seq})")
                except websockets.exceptions.ConnectionClosed:
                    logger.warning("心跳发送失败，连接已关闭")
                    break

                # 等待下一个心跳周期
                await asyncio.sleep(interval)

        except asyncio.CancelledError:
            pass
        except Exception:
            logger.error("心跳循环异常", exc_info=True)

    async def wait_ready(self, timeout: float = 30.0) -> bool:
        """等待 READY 事件（认证成功）"""
        try:
            await asyncio.wait_for(self._ready_event.wait(), timeout=timeout)
            return True
        except asyncio.TimeoutError:
            logger.error(f"等待 READY 超时（{timeout} 秒）")
            return False


