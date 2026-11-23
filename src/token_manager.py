"""access_token 获取与定时刷新管理器"""
from __future__ import annotations

import asyncio
import math
import time

import httpx

from src.app.plugin_system.api.log_api import get_logger
from src.kernel.concurrency import TaskInfo, get_task_manager

logger = get_logger("qqbot_adapter.token")

# API 端点
TOKEN_URL = "https://api.bot.qq.com/app/getAppAccessToken"

# Token 刷新策略：在过期前 60 秒刷新（利用新旧 token 共存窗口）
REFRESH_BEFORE_EXPIRY = 60


class TokenManager:
    """QQ Bot access_token 管理器。

    负责获取 token 并在后台定时刷新。
    利用 QQ API 的特性：在 token 过期前 60 秒内申请新 token，
    新旧两个 token 可共存使用。

    并发安全：start / ensure_token / _refresh_loop 在 `_refresh_lock` 保护下刷新，
    fetch_token 本身不持锁，直接调用时由调用方负责串行化。
    """

    def __init__(self, app_id: str, app_secret: str, http_client: httpx.AsyncClient) -> None:
        """保存凭据和共享 HTTP 客户端，初始化刷新及生命周期锁。"""
        self._app_id = app_id
        self._app_secret = app_secret
        self._http_client = http_client
        self._access_token: str = ""
        self._expires_at: float = 0  # Unix timestamp
        self._refresh_task: TaskInfo | None = None
        self._running = False
        # 并发刷新锁：所有 token 状态变更（读-改-写）均在此锁保护下进行，
        # 防止 _refresh_loop 与 ensure_token 并发触发 fetch_token
        self._refresh_lock = asyncio.Lock()
        # 串行化启动和停止，避免并发 start 创建多个刷新任务。
        self._lifecycle_lock = asyncio.Lock()

    @property
    def access_token(self) -> str:
        """获取当前有效的 access_token"""
        return self._access_token

    def is_token_valid(self) -> bool:
        """检查 token 是否在有效期内"""
        return bool(self._access_token) and time.time() < self._expires_at

    async def fetch_token(self) -> str:
        """从 QQ API 获取新的 access_token。

        本方法**不持锁**，调用方（`ensure_token` / `_refresh_loop`）负责持 `_refresh_lock`
        后再调用，以确保 token 状态读-改-写的原子性。

        Returns:
            str: access_token 字符串

        Raises:
            RuntimeError: API 请求失败时抛出
        """
        logger.info("正在获取 QQ Bot access_token...")

        try:
            response = await self._http_client.post(
                TOKEN_URL,
                json={
                    "appId": self._app_id,
                    "clientSecret": self._app_secret,
                },
            )
            response.raise_for_status()
            data = response.json()

            if not isinstance(data, dict):
                raise ValueError("token 响应必须是对象")
            token = data.get("access_token")
            if not isinstance(token, str) or not token.strip():
                raise ValueError("access_token 必须是非空字符串")

            expires_in_raw = data.get("expires_in")
            if isinstance(expires_in_raw, str) and expires_in_raw.isascii() and expires_in_raw.isdecimal():
                expires_in = int(expires_in_raw)
            elif type(expires_in_raw) is int:
                expires_in = expires_in_raw
            else:
                raise ValueError("expires_in 必须是正整数秒数")
            if expires_in <= 0:
                raise ValueError("expires_in 必须是正整数秒数")
            expires_at = time.time() + expires_in
            if not math.isfinite(expires_at):
                raise ValueError("到期时间无法表示")

        except httpx.HTTPStatusError as e:
            # 只保留状态码，异常链中的 URL、响应及网络错误也可能含秘密。
            raise RuntimeError(f"获取 access_token HTTP 错误 (status={e.response.status_code})") from None
        except Exception:
            raise RuntimeError("获取 access_token 失败：请求或响应无效") from None

        # 所有校验和到期时间计算成功后再提交，畸形响应不得覆盖可用缓存。
        self._access_token, self._expires_at = token, expires_at
        logger.info(f"QQ Bot access_token 获取成功，有效期 {expires_in} 秒")
        return token

    async def _refresh_loop(self) -> None:
        """后台 token 刷新循环。

        所有 token 检查与刷新均在 `_refresh_lock` 保护下进行；等待睡眠在锁外执行，
        不阻塞 `ensure_token`。
        """
        while self._running:
            try:
                async with self._refresh_lock:
                    remaining = self._expires_at - time.time()
                    if not self._access_token or remaining <= REFRESH_BEFORE_EXPIRY:
                        await self.fetch_token()
                    remaining = self._expires_at - time.time()
                    if remaining <= REFRESH_BEFORE_EXPIRY:
                        # 短期响应按剩余时间的一半退避（1–30 秒），不连续打端点。
                        wait_time = max(min(remaining / 2, 30), 1)
                    else:
                        wait_time = max(remaining - REFRESH_BEFORE_EXPIRY, 1)
                    logger.debug(f"距离 token 刷新还有 {wait_time} 秒")

                await asyncio.sleep(wait_time)

            except asyncio.CancelledError:
                break
            except Exception:
                logger.error("Token 刷新失败，30 秒后重试")
                # stop() 期间不阻塞 30s：先检查 _running，再用短轮询等待
                if not self._running:
                    break
                # 等待 30s，但每 1s 检查一次 _running，确保 stop() 能及时退出
                for _ in range(30):
                    if not self._running:
                        break
                    await asyncio.sleep(1)

    async def start(self) -> None:
        """幂等启动；初次获取失败或取消时不进入运行状态。"""
        async with self._lifecycle_lock:
            if self._running:
                return

            # 首次获取成功后才进入运行状态；取消和失败均释放两把锁。
            async with self._refresh_lock:
                await self.fetch_token()

            tm = get_task_manager()
            refresh = self._refresh_loop()
            self._running = True
            try:
                self._refresh_task = tm.create_task(refresh, name="qqbot_token_refresh")
            except BaseException:
                self._running = False
                refresh.close()
                raise
            logger.info("Token 管理器已启动")

    async def stop(self) -> None:
        """停止并回收刷新任务；不关闭调用方持有的共享 HTTP 客户端。"""
        async with self._lifecycle_lock:
            self._running = False
            info, self._refresh_task = self._refresh_task, None
            parent_cancelled = False
            if info is not None:
                task = info.task
                if not info.is_done() and (task is None or not task.cancelling()):
                    info.cancel()
                if task is not None:
                    current = asyncio.current_task()
                    while not task.done():
                        try:
                            # 等待HTTP请求释放资源；调用方取消不能再次打断刷新任务。
                            await asyncio.shield(task)
                        except asyncio.CancelledError:
                            if current is not None and current.cancelling():
                                parent_cancelled = True
                        except Exception:
                            break
                    if not task.cancelled() and task.exception() is not None:
                        logger.error("Token 刷新任务已异常结束")
            logger.info("Token 管理器已停止")
            if parent_cancelled:
                raise asyncio.CancelledError()

    async def ensure_token(self) -> str:
        """确保有一个有效的 token，必要时刷新。

        在 `_refresh_lock` 保护下检查 token 有效性，失效时调用 `fetch_token`（在锁内）。
        多个协程并发调用时，第一个完成刷新后，后续协程进入锁会发现 token 已更新，
        直接返回新 token，不会重复发起 HTTP 请求。

        Returns:
            str: 有效的 access_token
        """
        async with self._refresh_lock:
            if not self.is_token_valid():
                await self.fetch_token()
            return self._access_token

