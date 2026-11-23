"""QQ Bot C2C 流式消息控制器与共享限流器。"""
from __future__ import annotations

import asyncio
import time
from collections import deque
from collections.abc import Awaitable, Callable
from typing import Any

import httpx

from src.app.plugin_system.api.log_api import get_logger
from src.kernel.concurrency import TaskInfo, get_task_manager

logger = get_logger("qqbot_adapter.streaming")

STREAM_INPUT_MODE_REPLACE = "replace"
STREAM_INPUT_STATE_GENERATING = 1
STREAM_INPUT_STATE_DONE = 10
STREAM_CONTENT_TYPES = {"text", "markdown"}
STREAM_THROTTLE_MS = 500
STREAM_MESSAGES_MAX_QPS = 50
STREAM_MESSAGES_WINDOW_SECONDS = 1.0
STREAM_MESSAGES_MIN_INTERVAL_SECONDS = 1.0 / STREAM_MESSAGES_MAX_QPS
MSG_SEQ_MAX = 65536

STATE_NEW = "new"
STATE_STREAMING = "streaming"
STATE_FINALIZING = "finalizing"
STATE_DONE = "done"

StreamingError = dict[str, Any]


class _StreamingBusinessError(RuntimeError):
    """QQ 流式接口返回的业务错误。"""

    def __init__(self, code: str, message: str, status_code: int) -> None:
        super().__init__(message)
        self.code = code
        self.status_code = status_code


class StreamMessagesRateLimiter:
    """对一个 Adapter 内的 stream_messages 请求实施 50 QPS 保护。"""

    def __init__(
        self,
        *,
        max_qps: int = STREAM_MESSAGES_MAX_QPS,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self._max_qps = max_qps
        self._min_interval = 1.0 / max_qps
        self._clock = clock
        self._sleep = sleep
        self._lock = asyncio.Lock()
        self._grants: deque[float] = deque()
        self._last_grant: float | None = None

    async def acquire(self) -> None:
        """等待并取得一个发送许可。"""
        while True:
            async with self._lock:
                now = self._clock()
                cutoff = now - STREAM_MESSAGES_WINDOW_SECONDS
                while self._grants and self._grants[0] <= cutoff:
                    self._grants.popleft()

                interval_wait = 0.0
                if self._last_grant is not None:
                    interval_wait = max(0.0, self._last_grant + self._min_interval - now)

                window_wait = 0.0
                if len(self._grants) >= self._max_qps:
                    window_wait = max(
                        0.0,
                        self._grants[0] + STREAM_MESSAGES_WINDOW_SECONDS - now,
                    )

                delay = max(interval_wait, window_wait)
                if delay <= 0:
                    granted_at = self._clock()
                    self._grants.append(granted_at)
                    self._last_grant = granted_at
                    return

            await self._sleep(delay)


class StreamingController:
    """管理一个 QQ Bot C2C 流式消息会话。"""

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
        content_type: str = "markdown",
        rate_limiter: StreamMessagesRateLimiter | None = None,
    ) -> None:
        event_id = event_id.strip()
        msg_id = msg_id.strip()
        if event_id and msg_id:
            raise ValueError("event_id 和 msg_id 不能同时提供")
        if content_type not in STREAM_CONTENT_TYPES:
            raise ValueError("content_type 必须为 'text' 或 'markdown'")

        self._token = token_provider
        self._base_url = base_url
        self._user_openid = user_openid
        self._event_id = event_id
        self._msg_id = msg_id
        self._http_client = http_client
        self._seq_provider = seq_provider
        self._debug_log_outbound_payload = debug_log_outbound_payload
        self._content_type = content_type
        self._rate_limiter = rate_limiter or StreamMessagesRateLimiter()

        self._stream_msg_id: str | None = None
        self._stream_msg_seq: int | None = None
        self._seq_counter = 0
        self._stream_index = 0
        self._last_full_text = ""
        self._pending_text: str | None = None
        self._final_text: str | None = None
        self._state = STATE_NEW
        self._throttle_ms = max(300, min(3000, throttle_ms))
        self._last_flush_time = 0.0

        self._state_lock = asyncio.Lock()
        self._send_lock = asyncio.Lock()
        self._flush_pending = False
        self._delayed_flush_task: TaskInfo | None = None

        self.sent_chunks = 0
        self.last_error: StreamingError | None = None
        self.input_notify_sent = False
        self.input_notify_ref_idx: str | None = None
        self.input_notify_error: StreamingError | None = None

    @property
    def is_done(self) -> bool:
        return self._state == STATE_DONE

    @property
    def state(self) -> str:
        return self._state

    def _get_next_seq(self) -> int:
        if self._seq_provider is not None:
            return self._seq_provider()
        self._seq_counter = (self._seq_counter + 1) % MSG_SEQ_MAX
        return self._seq_counter

    def _get_stream_msg_seq(self) -> int:
        if self._stream_msg_seq is None:
            self._stream_msg_seq = self._get_next_seq()
        return self._stream_msg_seq

    def _reply_reference_fields(self) -> dict[str, str]:
        if self._msg_id:
            return {"msg_id": self._msg_id}
        if self._event_id:
            return {"event_id": self._event_id}
        return {}

    @staticmethod
    def _error(
        operation: str,
        code: str,
        message: str,
        *,
        retryable: bool,
        status_code: int | None = None,
    ) -> StreamingError:
        return {
            "operation": operation,
            "code": code,
            "message": message,
            "retryable": retryable,
            "status_code": status_code,
        }

    @staticmethod
    def _response_business_error(data: Any) -> tuple[str, str] | None:
        if not isinstance(data, dict):
            return None
        code = data.get("code", data.get("err_code"))
        if code in (None, 0, "0", ""):
            return None
        return str(code), str(data.get("message", "QQ API 返回业务错误"))

    def _record_exception(self, operation: str, exc: Exception) -> StreamingError:
        status_code = None
        code = "network_error"
        message = "QQ 流式请求发生网络错误"
        retryable = True
        if isinstance(exc, _StreamingBusinessError):
            return self._error(
                operation,
                "business_error",
                f"QQ 流式接口返回业务错误 {exc.code}",
                retryable=exc.code in {"50001", "50002"},
                status_code=exc.status_code,
            )
        if isinstance(exc, httpx.HTTPStatusError):
            status_code = exc.response.status_code
            code = "http_error"
            message = f"QQ 流式请求返回 HTTP {status_code}"
            retryable = status_code >= 500 or status_code == 429
        return self._error(
            operation,
            code,
            message,
            retryable=retryable,
            status_code=status_code,
        )

    async def send_input_notify(self) -> str | None:
        """尽力发送输入状态，失败不阻止流式会话启动。"""
        self.input_notify_sent = False
        self.input_notify_ref_idx = None
        self.input_notify_error = None
        try:
            token = await self._token()
            url = f"{self._base_url}/v2/users/{self._user_openid}/messages"
            body: dict[str, Any] = {
                "msg_type": 6,
                "input_notify": {"input_type": 1, "input_second": 60},
                "msg_seq": self._get_next_seq(),
                **self._reply_reference_fields(),
            }
            headers = {
                "Authorization": f"QQBot {token}",
                "Content-Type": "application/json",
            }
            if self._debug_log_outbound_payload:
                logger.debug(f"流式 input_notify 请求摘要: fields={sorted(body)}")
            response = await self._http_client.post(
                url, headers=headers, json=body, timeout=10.0
            )
            data = response.json() if response.content else {}
            business_error = self._response_business_error(data)
            if business_error:
                code, _ = business_error
                self.input_notify_error = self._error(
                    "input_notify",
                    "business_error",
                    f"QQ 输入状态返回业务错误 {code}",
                    retryable=code in {"50001", "50002"},
                    status_code=response.status_code,
                )
                return None
            response.raise_for_status()
            ext_info = data.get("ext_info") if isinstance(data, dict) else None
            ref_idx = ext_info.get("ref_idx") if isinstance(ext_info, dict) else None
            self.input_notify_sent = True
            self.input_notify_ref_idx = ref_idx if isinstance(ref_idx, str) else None
            return self.input_notify_ref_idx
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.input_notify_error = self._record_exception("input_notify", exc)
            logger.debug(
                f"流式 input_notify 发送失败: user={self._user_openid}",
                exc_info=True,
            )
            return None

    async def _post_stream(self, body: dict[str, Any], operation: str) -> dict[str, Any]:
        await self._rate_limiter.acquire()
        token = await self._token()
        url = f"{self._base_url}/v2/users/{self._user_openid}/stream_messages"
        headers = {
            "Authorization": f"QQBot {token}",
            "Content-Type": "application/json",
        }
        if self._debug_log_outbound_payload:
            logger.debug(f"流式 {operation} 请求摘要: fields={sorted(body)}")
        response = await self._http_client.post(
            url, headers=headers, json=body, timeout=30.0
        )
        data = response.json() if response.content else {}
        business_error = self._response_business_error(data)
        if business_error:
            code, message = business_error
            raise _StreamingBusinessError(code, message, response.status_code)
        response.raise_for_status()
        return data if isinstance(data, dict) else {}

    async def start(self, text: str) -> bool:
        """发送首片并启动流式会话。"""
        clean_text = text or ""
        if not clean_text.strip():
            self.last_error = self._error(
                "start", "invalid_content", "初始文本不能为空", retryable=False
            )
            return False

        async with self._send_lock:
            if self._state == STATE_DONE:
                return True
            if self._state != STATE_NEW:
                return self._state == STATE_STREAMING
            body: dict[str, Any] = {
                "input_mode": STREAM_INPUT_MODE_REPLACE,
                "input_state": STREAM_INPUT_STATE_GENERATING,
                "content_type": self._content_type,
                "content_raw": clean_text,
                "msg_seq": self._get_stream_msg_seq(),
                "index": 0,
                **self._reply_reference_fields(),
            }
            try:
                data = await self._post_stream(body, "start")
                stream_msg_id = data.get("id")
                if not isinstance(stream_msg_id, str) or not stream_msg_id.strip():
                    self.last_error = self._error(
                        "start",
                        "missing_stream_msg_id",
                        "QQ 流式首片响应缺少有效 id",
                        retryable=True,
                    )
                    return False
                self._stream_msg_id = stream_msg_id
                self._last_full_text = clean_text
                self._stream_index = 1
                self.sent_chunks = 1
                self._last_flush_time = time.monotonic()
                self._state = STATE_STREAMING
                self.last_error = None
                logger.info(
                    f"流式会话已启动: user={self._user_openid} "
                    f"stream_msg_id={stream_msg_id} content_type={self._content_type} "
                    f"msg_seq={body['msg_seq']} index=0 length={len(clean_text)} "
                    f"update_interval_ms={self._throttle_ms}"
                )
                return True
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.last_error = self._record_exception("start", exc)
                logger.warning(
                    f"流式会话启动失败: user={self._user_openid}",
                    exc_info=True,
                )
                return False

    def _validate_prefix(self, text: str, operation: str) -> bool:
        if text.startswith(self._last_full_text):
            return True
        self.last_error = self._error(
            operation,
            "prefix_violation",
            "replace 模式不能修改已成功下发的内容前缀",
            retryable=False,
        )
        return False

    async def update(self, text: str) -> bool:
        """接受最新完整文本；立即发送时返回实际结果，排队时返回 True。"""
        async with self._state_lock:
            if self._state != STATE_STREAMING:
                self.last_error = self._error(
                    "update", "closed", "流式会话不接受更新", retryable=False
                )
                return False
            if not self._validate_prefix(text, "update"):
                return False
            self._pending_text = text
            if self._flush_pending:
                return True

            self._flush_pending = True
            elapsed_ms = (time.monotonic() - self._last_flush_time) * 1000
            delay_ms = max(0.0, self._throttle_ms - elapsed_ms)
            if delay_ms > 0:
                self._delayed_flush_task = get_task_manager().create_task(
                    self._delayed_flush(delay_ms),
                    name="qqbot_stream_flush",
                )
                return True

        succeeded = False
        retry_unsent = False
        try:
            succeeded = await self._flush_update()
        except asyncio.CancelledError:
            retry_unsent = True
            raise
        finally:
            self._flush_pending = False
            try:
                await self._finish_flush_cycle(succeeded, retry_unsent=retry_unsent)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.warning(
                    f"流式 flush 清理失败: user={self._user_openid}", exc_info=True
                )
        return succeeded

    async def _delayed_flush(self, delay_ms: float) -> None:
        succeeded = False
        try:
            await asyncio.sleep(delay_ms / 1000)
            succeeded = await self._flush_update()
        finally:
            await self._finish_flush_cycle(succeeded)

    async def _finish_flush_cycle(
        self, succeeded: bool, *, retry_unsent: bool = False
    ) -> None:
        """释放当前 flush 所有权，并为发送期间到达的新正文安排下一轮。"""
        async with self._state_lock:
            self._flush_pending = False
            self._delayed_flush_task = None
            has_unsent_text = (
                self._pending_text is not None
                and self._pending_text != self._last_full_text
            )
            if (
                (succeeded or (retry_unsent and has_unsent_text))
                and self._state == STATE_STREAMING
                and self._pending_text is not None
            ):
                elapsed_ms = (time.monotonic() - self._last_flush_time) * 1000
                delay_ms = max(0.0, self._throttle_ms - elapsed_ms)
                self._flush_pending = True
                self._delayed_flush_task = get_task_manager().create_task(
                    self._delayed_flush(delay_ms),
                    name="qqbot_stream_flush",
                )

    async def _flush_update(self) -> bool:
        async with self._send_lock:
            async with self._state_lock:
                if self._state != STATE_STREAMING:
                    return False
                text = self._pending_text
                if text is None:
                    return True
                if not self._validate_prefix(text, "update"):
                    return False
                # 在请求发出前即占用 index：请求一旦发出，服务端已记录该值，
                # 后续请求（含 end）必须使用更大的 index，否则被拒绝为“index需要递增”
                index = self._stream_index
                self._stream_index += 1

            body: dict[str, Any] = {
                "input_mode": STREAM_INPUT_MODE_REPLACE,
                "input_state": STREAM_INPUT_STATE_GENERATING,
                "content_type": self._content_type,
                "content_raw": text,
                "msg_seq": self._get_stream_msg_seq(),
                "index": index,
                "stream_msg_id": self._stream_msg_id,
                **self._reply_reference_fields(),
            }
            try:
                await self._post_stream(body, "update")
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.last_error = self._record_exception("update", exc)
                logger.warning(
                    f"流式更新失败: user={self._user_openid} index={index}",
                    exc_info=True,
                )
                return False

            async with self._state_lock:
                self._last_full_text = text
                if self._pending_text == text:
                    self._pending_text = None
                self.sent_chunks += 1
                self._last_flush_time = time.monotonic()
                self.last_error = None
            return True

    def _release_delayed_flush_locked(self, owner: TaskInfo | None) -> None:
        """在持有状态锁时释放指定 flush 的句柄，不影响后来的所有者。"""
        if self._delayed_flush_task is not owner:
            return
        self._delayed_flush_task = None
        self._flush_pending = False

    async def end(self, text: str | None = None) -> bool:
        """发送 DONE；失败时保留状态，允许再次调用重试。"""
        current_task = asyncio.current_task()
        cancellation_baseline = (
            current_task.cancelling() if current_task is not None else 0
        )
        async with self._state_lock:
            if self._state == STATE_DONE:
                return True
            if self._state == STATE_NEW:
                self.last_error = self._error(
                    "end", "not_started", "流式会话尚未启动", retryable=False
                )
                return False
            if self._state == STATE_FINALIZING and self._final_text is not None:
                candidate = self._final_text
                if text is not None and text != candidate:
                    self.last_error = self._error(
                        "end",
                        "final_content_locked",
                        "流式终结重试不能修改首次提交的最终正文",
                        retryable=False,
                    )
                    return False
            else:
                candidate = text if text is not None else (
                    self._pending_text if self._pending_text is not None else self._last_full_text
                )
            if not self._validate_prefix(candidate, "end"):
                return False
            if self._state == STATE_STREAMING:
                self._state = STATE_FINALIZING
            # 先停止接受更新，最终正文须等在途发送完成后复检再冻结。
            delayed_info = self._delayed_flush_task

        parent_cancelled = False
        if delayed_info is not None:
            delayed_task = delayed_info.task
            if delayed_task is not None and delayed_task is not current_task:
                if not delayed_task.done() and not delayed_task.cancelling():
                    delayed_info.cancel()
                while not delayed_task.done():
                    try:
                        # 只观察本次 end 新增的父取消；不递归取消子任务。
                        await asyncio.shield(delayed_task)
                    except asyncio.CancelledError:
                        if (
                            current_task is not None
                            and current_task.cancelling() > cancellation_baseline
                        ):
                            parent_cancelled = True
                    except Exception:
                        logger.warning(
                            "流式 delayed flush 退出异常",
                            exc_info=True,
                        )
                try:
                    if delayed_task.cancelled():
                        pass
                    else:
                        delayed_task.result()
                except asyncio.CancelledError:
                    pass
                except Exception:
                    logger.warning(
                        "流式 delayed flush 任务失败",
                        exc_info=True,
                    )

        async with self._state_lock:
            self._release_delayed_flush_locked(delayed_info)
        if parent_cancelled:
            raise asyncio.CancelledError()

        async with self._send_lock:
            async with self._state_lock:
                if self._state == STATE_DONE:
                    return True
                if self._final_text is not None:
                    # 另一并发 end 可能已提交正文；失败重试仍不能换文。
                    if text is not None and text != self._final_text:
                        self.last_error = self._error(
                            "end",
                            "final_content_locked",
                            "流式终结重试不能修改首次提交的最终正文",
                            retryable=False,
                        )
                        return False
                    candidate = self._final_text
                if not self._validate_prefix(candidate, "end"):
                    return False
                self._final_text = candidate
                final_text = candidate
                # 与 update 一致：发出前占用 index，服务端记录的值不会被后续请求复用
                index = self._stream_index
                self._stream_index += 1
            body: dict[str, Any] = {
                "input_mode": STREAM_INPUT_MODE_REPLACE,
                "input_state": STREAM_INPUT_STATE_DONE,
                "content_type": self._content_type,
                "content_raw": final_text,
                "msg_seq": self._get_stream_msg_seq(),
                "index": index,
                "stream_msg_id": self._stream_msg_id,
                **self._reply_reference_fields(),
            }
            try:
                await self._post_stream(body, "end")
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.last_error = self._record_exception("end", exc)
                logger.warning(
                    f"流式终结失败: user={self._user_openid} index={index}",
                    exc_info=True,
                )
                return False

            async with self._state_lock:
                self._last_full_text = final_text
                self._pending_text = None
                self.sent_chunks += 1
                self._last_flush_time = time.monotonic()
                self._state = STATE_DONE
                self.last_error = None
            logger.info(
                f"流式会话已终结: user={self._user_openid} chunks={self.sent_chunks} "
                f"content_type={self._content_type} msg_seq={body['msg_seq']} "
                f"index={index} length={len(final_text)}"
            )
            return True
