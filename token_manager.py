"""access_token 获取与定时刷新管理器"""
from __future__ import annotations

import asyncio
import time
from typing import Any

import httpx

from src.app.plugin_system.api.log_api import get_logger
from src.kernel.concurrency import TaskInfo, get_task_manager

logger = get_logger("qqbot_adapter.token")

# API 端点
TOKEN_URL = "https://bots.qq.com/app/getAppAccessToken"

# Token 刷新策略：在过期前 60 秒刷新（利用新旧 token 共存窗口）
REFRESH_BEFORE_EXPIRY = 60


class TokenManager:
    """QQ Bot access_token 管理器。

    负责获取 token 并在后台定时刷新。
    利用 QQ API 的特性：在 token 过期前 60 秒内申请新 token，
    新旧两个 token 可共存使用。

    并发安全：所有 token 状态变更（fetch_token / ensure_token / _refresh_loop 内的刷新）
    均在 `_refresh_lock` 保护下进行，确保同一时刻只有一个协程发起 token endpoint 请求。
    """

    def __init__(self, app_id: str, app_secret: str, http_client: httpx.AsyncClient) -> None:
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

            token = data.get("access_token", "")
            expires_in_raw = data.get("expires_in", 7200)
            try:
                expires_in = int(expires_in_raw)
            except (TypeError, ValueError):
                # API 返回 null / 缺失 / 非数字字符串时回退到默认值
                expires_in = 7200

            if not token:
                # 不打印完整响应 data（可能含敏感字段），仅记录原因
                raise RuntimeError("获取 access_token 失败：响应中没有 access_token")

            self._access_token = token
            self._expires_at = time.time() + expires_in

            logger.info(
                f"QQ Bot access_token 获取成功，有效期 {expires_in} 秒，"
                f"将在 {time.strftime('%H:%M:%S', time.localtime(self._expires_at))} 过期"
            )
            return token

        except httpx.HTTPStatusError as e:
            # 不拼入完整 response.text（可能含内部 trace / 敏感字段），仅记状态码
            raise RuntimeError(f"获取 access_token HTTP 错误 (status={e.response.status_code})") from e
        except Exception as e:
            # 保留异常消息以便排查（TypeError 等异常消息本身不含敏感字段）
            raise RuntimeError(f"获取 access_token 失败: {type(e).__name__}: {e}") from e

    async def _refresh_loop(self) -> None:
        """后台 token 刷新循环。

        所有 token 检查与刷新均在 `_refresh_lock` 保护下进行；等待睡眠在锁外执行，
        不阻塞 `ensure_token`。
        """
        while self._running:
            try:
                wait_time: float | None = None
                async with self._refresh_lock:
                    if not self._access_token:
                        # 首次获取
                        await self.fetch_token()
                        continue
                    remaining = self._expires_at - time.time()
                    if remaining <= REFRESH_BEFORE_EXPIRY:
                        logger.info(f"Token 即将过期（剩余 {remaining} 秒），正在刷新...")
                        await self.fetch_token()
                        continue
                    wait_time = max(remaining - REFRESH_BEFORE_EXPIRY, 1)
                    logger.debug(f"距离 token 刷新还有 {wait_time} 秒")

                if wait_time is not None:
                    await asyncio.sleep(wait_time)

            except asyncio.CancelledError:
                break
            except Exception:
                logger.error("Token 刷新失败，30 秒后重试", exc_info=True)
                # stop() 期间不阻塞 30s：先检查 _running，再用短轮询等待
                if not self._running:
                    break
                # 等待 30s，但每 1s 检查一次 _running，确保 stop() 能及时退出
                for _ in range(30):
                    if not self._running:
                        break
                    await asyncio.sleep(1)

    async def start(self) -> None:
        """启动 token 管理器（获取首个 token 并启动后台刷新）"""
        self._running = True

        # 先获取首个 token（持锁，与 _refresh_loop 一致）
        async with self._refresh_lock:
            await self.fetch_token()

        # 启动后台刷新任务（纳入 task_manager 统一管理，便于 WatchDog 监控）
        tm = get_task_manager()
        self._refresh_task = tm.create_task(
            self._refresh_loop(),
            name="qqbot_token_refresh",
        )
        logger.info("Token 管理器已启动")

    async def stop(self) -> None:
        """停止 token 管理器"""
        self._running = False
        if self._refresh_task and not self._refresh_task.is_done():
            self._refresh_task.cancel()
            refresh_task = self._refresh_task.task
            if refresh_task is not None:
                try:
                    await refresh_task
                except asyncio.CancelledError:
                    pass
            self._refresh_task = None
        logger.info("Token 管理器已停止")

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

