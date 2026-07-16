"""QQ Bot 流式消息控制器。

对照 openclaw-qqbot 的 streaming.ts。
仅支持 C2C（私聊）场景，通过 stream_messages API 实现打字机效果。

实现基本的流式发送：开始 → 更新 → 终结，不支持媒体标签中断/恢复。
"""
from __future__ import annotations

import asyncio
import time
from typing import Any, Callable, Awaitable

import httpx

from src.app.plugin_system.api.log_api import get_logger
from src.kernel.concurrency import TaskInfo, get_task_manager

logger = get_logger("qqbot_adapter.streaming")

# 流式消息常量
STREAM_INPUT_MODE_REPLACE = "replace"
STREAM_INPUT_STATE_GENERATING = 1
STREAM_INPUT_STATE_DONE = 10
STREAM_CONTENT_TYPE_MARKDOWN = "markdown"

# 节流间隔（毫秒）
STREAM_THROTTLE_MS = 500

# msg_seq 模数：QQ API 要求 msg_seq 在 0~65535 范围内，超出后回绕
MSG_SEQ_MAX = 65536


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
        http_client: httpx.AsyncClient,
        seq_provider: Callable[[], int] | None = None,
        debug_log_outbound_payload: bool = False,
        throttle_ms: int = STREAM_THROTTLE_MS,
    ) -> None:
        self._token = token_provider
        self._base_url = base_url
        self._user_openid = user_openid
        self._event_id = event_id
        self._msg_id = msg_id
        self._http_client = http_client
        self._seq_provider = seq_provider
        self._debug_log_outbound_payload = debug_log_outbound_payload

        # 状态
        self._stream_msg_id: str | None = None
        self._stream_msg_seq: int | None = None
        self._seq_counter: int = 0
        self._stream_index: int = 0
        self._last_full_text: str = ""
        self._sent_length: int = 0
        self._is_done: bool = False
        self._throttle_ms: int = max(300, min(3000, throttle_ms))
        self._last_flush_time: float = 0

        # 并发控制
        self._flush_lock = asyncio.Lock()
        self._pending_text: str | None = None
        # 标记是否已有 delayed_flush 在等待，避免节流窗口内多次 update 重复创建任务
        self._flush_pending: bool = False
        self._delayed_flush_task: TaskInfo | None = None

        # 统计
        self.sent_chunks: int = 0

    @property
    def is_done(self) -> bool:
        return self._is_done

    def _get_next_seq(self) -> int:
        """获取下一个消息序号 (0~65535)。

        使用单调递增计数器，避免 hash() 受 PYTHONHASHSEED 影响产生重复值。
        """
        if self._seq_provider is not None:
            return self._seq_provider()
        self._seq_counter = (self._seq_counter + 1) % MSG_SEQ_MAX
        return self._seq_counter

    def _get_stream_msg_seq(self) -> int:
        """获取当前流式会话共享的消息序号。"""
        if self._stream_msg_seq is None:
            self._stream_msg_seq = self._get_next_seq()
        return self._stream_msg_seq

    async def send_input_notify(self) -> str | None:
        """发送"正在输入"状态通知（仅 C2C 有效）。

        Returns:
            ref_idx 或 None
        """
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
            if self._debug_log_outbound_payload:
                logger.debug(f"流式 input_notify 请求体: url={url} body={body}")
            resp = await self._http_client.post(url, headers=headers, json=body, timeout=10.0)
            resp.raise_for_status()
            data = resp.json() if resp.content else {}
            ref_idx = (data.get("ext_info") or {}).get("ref_idx")
            logger.debug(
                f"流式 input_notify 已发送: user={self._user_openid} "
                f"msg_type=6 msg_seq={body.get('msg_seq', '')} ref_idx={ref_idx}"
            )
            return ref_idx
        except Exception:
            logger.debug(f"流式 input_notify 发送失败: user={self._user_openid}", exc_info=True)
            return None

    async def start(self, text: str) -> bool:
        """启动流式会话，发送首个分片。

        Args:
            text: 当前完整文本

        Returns:
            True 表示流式会话已成功启动
        """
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
                "msg_seq": self._get_stream_msg_seq(),
                "index": 0,
            }
            headers = {
                "Authorization": f"QQBot {token}",
                "Content-Type": "application/json",
            }
            if self._debug_log_outbound_payload:
                logger.debug(f"流式 start 请求体: url={url} body={body}")
            resp = await self._http_client.post(url, headers=headers, json=body, timeout=30.0)
            resp.raise_for_status()
            data = resp.json() if resp.content else {}

            self._stream_msg_id = data.get("id", "") or body.get("stream_msg_id", "")
            self._last_full_text = clean_text
            self._sent_length = len(clean_text)
            self._stream_index = 1
            self.sent_chunks = 1
            self._last_flush_time = time.time()
            logger.info(
                f'流式会话已启动: user={self._user_openid} stream_msg_id={self._stream_msg_id} '
                f"content_type={STREAM_CONTENT_TYPE_MARKDOWN} msg_seq={body.get('msg_seq', '')} "
                f'index=0 length={len(clean_text)} update_interval_ms={self._throttle_ms}'
            )
            return True

        except Exception as e:
            error_detail = ""
            if isinstance(e, httpx.HTTPStatusError):
                try:
                    error_detail = f" status={e.response.status_code} body={e.response.text[:300]}"
                except Exception:
                    error_detail = f" status={e.response.status_code}"
            logger.warning(f'流式会话启动失败: user={self._user_openid}{error_detail}', exc_info=True)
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
            # 单一 pending flush 标志：避免多次 update 触发多个 delayed_flush 竞跑
            if not self._flush_pending:
                self._flush_pending = True
                tm = get_task_manager()
                self._delayed_flush_task = tm.create_task(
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

        if self._delayed_flush_task and not self._delayed_flush_task.is_done():
            self._delayed_flush_task.cancel()
            delayed_task = self._delayed_flush_task.task
            if delayed_task is not None and delayed_task is not asyncio.current_task():
                try:
                    await delayed_task
                except asyncio.CancelledError:
                    pass
        self._delayed_flush_task = None
        self._flush_pending = False

        if text is not None:
            self._pending_text = text

        # 等待最后的 flush 完成
        await self._flush(final=True)

    async def _delayed_flush(self, delay_ms: float) -> None:
        """延迟 flush。结束时清 _flush_pending，让下一次 update 可重新调度。"""
        try:
            await asyncio.sleep(delay_ms / 1000)
            await self._flush()
        finally:
            self._flush_pending = False
            self._delayed_flush_task = None

    async def _flush(self, final: bool = False) -> None:
        """发送一次流式更新。

        Args:
            final: 是否是终结分片
        """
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

            # replace 模式要求后续 content_raw 保持已下发内容为前缀，只能发送当前完整文本
            content = text
            if not content and not final:
                self._pending_text = None
                return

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
                    "msg_seq": self._get_stream_msg_seq(),
                    "index": self._stream_index,
                    "stream_msg_id": self._stream_msg_id,
                }
                headers = {
                    "Authorization": f"QQBot {token}",
                    "Content-Type": "application/json",
                }
                if self._debug_log_outbound_payload:
                    logger.debug(f"流式 {'end' if final else 'flush'} 请求体: url={url} body={body}")
                resp = await self._http_client.post(url, headers=headers, json=body, timeout=30.0)
                resp.raise_for_status()

                self._last_full_text = text
                self._sent_length = len(text)
                self._stream_index += 1
                self.sent_chunks += 1
                self._last_flush_time = time.time()

                if final:
                    self._is_done = True
                    logger.info(
                        f'流式会话已终结: user={self._user_openid} chunks={self.sent_chunks} '
                        f"content_type={STREAM_CONTENT_TYPE_MARKDOWN} msg_seq={body.get('msg_seq', '')} "
                        f"index={body.get('index', '')} length={len(content)} (DONE 已发送)"
                    )
                else:
                    logger.debug(
                        f'流式 flush 成功: user={self._user_openid} '
                        f"content_type={STREAM_CONTENT_TYPE_MARKDOWN} msg_seq={body.get('msg_seq', '')} "
                        f"index={body.get('index', '')} length={len(content)} sent_chunks={self.sent_chunks}"
                    )

            except Exception as e:
                error_detail = ""
                if isinstance(e, httpx.HTTPStatusError):
                    try:
                        error_detail = f" status={e.response.status_code} body={e.response.text[:300]}"
                    except Exception:
                        error_detail = f" status={e.response.status_code}"
                if final:
                    self._is_done = True  # 失败也标记结束
                    logger.warning(
                        f'流式终结分片发送失败: user={self._user_openid} chunks={self.sent_chunks} '
                        f'index={self._stream_index}{error_detail}',
                        exc_info=True,
                    )
                else:
                    logger.warning(
                        f'流式 flush 失败: user={self._user_openid} index={self._stream_index}{error_detail}',
                        exc_info=True,
                    )

            finally:
                self._pending_text = None
