"""QQ Bot 流式消息控制器。

对照 openclaw-qqbot 的 streaming.ts。
仅支持 C2C（私聊）场景，通过 stream_messages API 实现打字机效果。

简化版：不包含媒体标签中断/恢复的复杂逻辑，
专注于基本的流式发送：开始 → 更新 → 终结。
"""
from __future__ import annotations

import asyncio
import time
from typing import Any, Callable, Awaitable

from .config import QQBotAdapterConfig

# 流式消息常量
STREAM_INPUT_MODE_REPLACE = "replace"
STREAM_INPUT_STATE_GENERATING = 1
STREAM_INPUT_STATE_DONE = 10
STREAM_CONTENT_TYPE_MARKDOWN = "markdown"

# 节流间隔（毫秒）
STREAM_THROTTLE_MS = 500
STREAM_MIN_THROTTLE_MS = 300


class StreamingController:
    """QQ Bot C2C 流式消息控制器。

    管理一个流式消息会话的生命周期：
    1. idle → streaming: 首次文本到达，调用 stream_messages API
    2. streaming: 定期发送增量更新
    3. completed: 发送 DONE 终结分片
    """

    def __init__(
        self,
        token_provider: Callable[[], Awaitable[str]],
        base_url: str,
        user_openid: str,
        event_id: str,
        msg_id: str,
    ) -> None:
        self._token = token_provider
        self._base_url = base_url
        self._user_openid = user_openid
        self._event_id = event_id
        self._msg_id = msg_id

        # 状态
        self._stream_msg_id: str | None = None
        self._msg_seq: int = 0
        self._stream_index: int = 0
        self._last_full_text: str = ""
        self._sent_length: int = 0
        self._is_done: bool = False
        self._throttle_ms: int = STREAM_THROTTLE_MS
        self._last_flush_time: float = 0

        # 并发控制
        self._flush_lock = asyncio.Lock()
        self._pending_text: str | None = None

        # 统计
        self.sent_chunks: int = 0

    @property
    def is_done(self) -> bool:
        return self._is_done

    def _get_next_seq(self) -> int:
        """获取下一个消息序号 (0~65535)。"""
        self._msg_seq = (int(time.time() * 1000) ^ hash(str(time.time()))) % 65536
        return self._msg_seq

    async def send_input_notify(self) -> str | None:
        """发送"正在输入"状态通知（仅 C2C 有效）。

        Returns:
            ref_idx 或 None
        """
        import httpx

        try:
            token = await self._token()
            url = f"{self._base_url}/v2/users/{self._user_openid}/messages"
            body = {
                "msg_type": 6,
                "input_notify": {"input_type": 1, "input_second": 60},
                "msg_seq": self._get_next_seq(),
                "msg_id": self._msg_id,
            }
            headers = {
                "Authorization": f"QQBot {token}",
                "Content-Type": "application/json",
            }
            async with httpx.AsyncClient(timeout=10.0, trust_env=False) as client:
                resp = await client.post(url, headers=headers, json=body)
                resp.raise_for_status()
                data = resp.json() if resp.content else {}
                return (data.get("ext_info") or {}).get("ref_idx")
        except Exception:
            return None

    async def start(self, text: str) -> bool:
        """启动流式会话，发送首个分片。

        Args:
            text: 当前完整文本

        Returns:
            True 表示流式会话已成功启动
        """
        import httpx

        if self._stream_msg_id or self._is_done:
            return True

        clean_text = text or ""
        if not clean_text.strip():
            return False

        try:
            token = await self._token()
            url = f"{self._base_url}/v2/users/{self._user_openid}/stream_messages"
            body = {
                "input_mode": STREAM_INPUT_MODE_REPLACE,
                "input_state": STREAM_INPUT_STATE_GENERATING,
                "content_type": STREAM_CONTENT_TYPE_MARKDOWN,
                "content_raw": clean_text,
                "event_id": self._event_id,
                "msg_id": self._msg_id,
                "msg_seq": self._get_next_seq(),
                "index": 0,
            }
            headers = {
                "Authorization": f"QQBot {token}",
                "Content-Type": "application/json",
            }
            async with httpx.AsyncClient(timeout=30.0, trust_env=False) as client:
                resp = await client.post(url, headers=headers, json=body)
                resp.raise_for_status()
                data = resp.json() if resp.content else {}

            self._stream_msg_id = data.get("id", "") or body.get("stream_msg_id", "")
            self._last_full_text = clean_text
            self._sent_length = len(clean_text)
            self._stream_index = 1
            self.sent_chunks = 1
            self._last_flush_time = time.time()
            return True

        except Exception:
            return False

    async def update(self, text: str) -> None:
        """更新流式消息内容（节流发送）。

        Args:
            text: 最新的完整文本
        """
        if self._is_done:
            return

        self._pending_text = text

        now = time.time()
        elapsed = (now - self._last_flush_time) * 1000

        if elapsed >= self._throttle_ms:
            await self._flush()
        else:
            # 在节流窗口内，启动延迟 flush（纳入 task_manager 统一管理）
            from src.kernel.concurrency import get_task_manager
            tm = get_task_manager()
            tm.create_task(
                self._delayed_flush(self._throttle_ms - elapsed),
                name="qqbot_stream_flush",
            )

    async def end(self, text: str | None = None) -> None:
        """终结流式会话。

        Args:
            text: 可选，最终完整文本
        """
        if self._is_done:
            return

        if text is not None:
            self._pending_text = text

        # 等待最后的 flush 完成
        await self._flush(final=True)

    async def _delayed_flush(self, delay_ms: float) -> None:
        """延迟 flush。"""
        await asyncio.sleep(delay_ms / 1000)
        await self._flush()

    async def _flush(self, final: bool = False) -> None:
        """发送一次流式更新。

        Args:
            final: 是否是终结分片
        """
        import httpx

        async with self._flush_lock:
            if self._is_done:
                return

            text = self._pending_text
            if text is None:
                return

            # 如果没有活跃的流式会话，先尝试启动
            if not self._stream_msg_id:
                if final:
                    self._is_done = True
                return

            # 只发送增量部分
            content = text[self._sent_length:] if not final else text[self._sent_length:]
            if not content and not final:
                self._pending_text = None
                return

            # 终结时即使没有增量也要发 DONE
            if final and not content:
                content = text

            try:
                token = await self._token()
                url = f"{self._base_url}/v2/users/{self._user_openid}/stream_messages"
                body: dict[str, Any] = {
                    "input_mode": STREAM_INPUT_MODE_REPLACE,
                    "input_state": STREAM_INPUT_STATE_DONE if final else STREAM_INPUT_STATE_GENERATING,
                    "content_type": STREAM_CONTENT_TYPE_MARKDOWN,
                    "content_raw": content,
                    "event_id": self._event_id,
                    "msg_id": self._msg_id,
                    "msg_seq": self._get_next_seq(),
                    "index": self._stream_index,
                    "stream_msg_id": self._stream_msg_id,
                }
                headers = {
                    "Authorization": f"QQBot {token}",
                    "Content-Type": "application/json",
                }
                async with httpx.AsyncClient(timeout=30.0, trust_env=False) as client:
                    resp = await client.post(url, headers=headers, json=body)
                    resp.raise_for_status()

                self._last_full_text = text
                self._sent_length = len(text)
                self._stream_index += 1
                self.sent_chunks += 1
                self._last_flush_time = time.time()

                if final:
                    self._is_done = True

            except Exception:
                if final:
                    self._is_done = True  # 失败也标记结束

            finally:
                self._pending_text = None


def should_use_streaming(
    config: QQBotAdapterConfig,
    target_type: str,
) -> bool:
    """判断是否应该使用流式模式。

    Args:
        config: 插件配置
        target_type: "user" (C2C) 或 "group"

    Returns:
        True 表示应使用流式
    """
    # 仅 C2C 支持流式
    if target_type != "user":
        return False
    # 检查配置开关
    streaming_enabled = getattr(config.features, "streaming", False)
    return streaming_enabled is True