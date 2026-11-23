"""Validate token responses and lifecycles through real HTTP/task boundaries."""
from __future__ import annotations

import asyncio
import logging
import time
import traceback
from collections.abc import AsyncIterator
from types import SimpleNamespace

import httpx
import pytest

from src.kernel.concurrency import TaskManager

from ..src import token_manager as token_module
from ..src.token_manager import TokenManager

SENSITIVE = "upstream-token-and-client-secret-must-not-escape"


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    """Freeze only the token module's clock, leaving asyncio and logging real."""
    state = SimpleNamespace(now=1000.0)
    monkeypatch.setattr(
        token_module, "time",
        SimpleNamespace(time=lambda: state.now, strftime=time.strftime, localtime=time.localtime),
    )
    return state


@pytest.fixture(autouse=True)
def token_logs(monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture) -> None:
    """Capture messages and exception chains at the logger boundary."""
    logger = logging.getLogger("qqbot.token.validation")
    monkeypatch.setattr(token_module, "logger", logger)
    caplog.set_level(logging.DEBUG, logger=logger.name)


@pytest.fixture
async def tasks(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[TaskManager]:
    """Own a real isolated TaskManager and drain it even after assertion failures."""
    manager = TaskManager(process_workers=1)
    monkeypatch.setattr(token_module, "get_task_manager", lambda: manager)
    try:
        yield manager
    finally:
        pending = [info.task for info in manager.get_all_tasks() if info.task is not None]
        for task in pending:
            if not task.done():
                task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
        manager.shutdown_process_pool(wait=True, cancel_futures=True)


@pytest.mark.parametrize(
    "payload",
    [
        pytest.param(None, id="null-object"),
        pytest.param([], id="array-object"),
        pytest.param("bad", id="string-object"),
        pytest.param(1, id="number-object"),
        pytest.param(True, id="boolean-object"),
        pytest.param({"expires_in": 7200}, id="missing-token"),
        *[
            pytest.param({"access_token": value, "expires_in": 7200}, id=f"token-{label}")
            for label, value in [
                ("null", None), ("empty", ""), ("blank", " \t\r\n"),
                ("true", True), ("false", False), ("integer", 1), ("float", 1.5),
                ("array", ["token"]), ("object", {"value": "token"}),
            ]
        ],
        pytest.param({"access_token": "replacement"}, id="missing-expiry"),
        *[
            pytest.param({"access_token": "replacement", "expires_in": value}, id=f"expiry-{label}")
            for label, value in [
                ("null", None), ("true", True), ("false", False), ("zero", 0),
                ("negative", -1), ("float", 1.5), ("integral-float", 7200.0),
                ("empty", ""), ("text", "bad"), ("zero-string", "0"),
                ("negative-string", "-1"), ("decimal-string", "1.5"),
                ("exponent", "1e3"), ("separator", "1_000"), ("sign", "+1"),
                ("spaces", " 1 "), ("unicode", "２"), ("superscript", "²"),
                ("array", [7200]), ("object", {"seconds": 7200}),
                ("unrepresentable", 10**400),
            ]
        ],
    ],
)
async def test_invalid_response_preserves_usable_token(
    payload: object, clock: SimpleNamespace,
) -> None:
    """Reject malformed responses without partially replacing an existing token."""
    requests: list[httpx.Request] = []

    def respond(request: httpx.Request) -> httpx.Response:
        """Return a valid cached token before the malformed response."""
        requests.append(request)
        body = {"access_token": "cached", "expires_in": 7200} if len(requests) == 1 else payload
        return httpx.Response(200, json=body)

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        manager = TokenManager("app", "secret", client)
        assert await manager.fetch_token() == "cached"
        before = (manager.access_token, manager._expires_at)
        with pytest.raises(RuntimeError):
            await manager.fetch_token()
        assert (manager.access_token, manager._expires_at) == before
        assert manager.is_token_valid()
        assert await manager.ensure_token() == "cached"
        assert len(requests) == 2
        assert not client.is_closed


@pytest.mark.parametrize("expires_in", [1, 30, 60, 61, 7200, 7201, 10**12, "1", "0002", "7200", "7201"])
async def test_valid_positive_expiry_has_no_guessed_platform_limit(
    expires_in: int | str, clock: SimpleNamespace,
) -> None:
    """Accept decimal integer strings and positive integers, not an assumed cap."""
    requests: list[httpx.Request] = []

    def respond(request: httpx.Request) -> httpx.Response:
        """Return the expiry under test through httpx's JSON decoder."""
        requests.append(request)
        return httpx.Response(200, json={"access_token": "valid", "expires_in": expires_in})

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        manager = TokenManager("app", "secret", client)
        assert await manager.fetch_token() == "valid"
        assert manager._expires_at == clock.now + int(expires_in)
        assert manager.is_token_valid()
        assert len(requests) == 1


@pytest.mark.parametrize("expires_in", [1, 30, 60])
@pytest.mark.parametrize("initial", ["missing", "expiring"])
async def test_short_tokens_wait_between_successful_refreshes(
    monkeypatch: pytest.MonkeyPatch, tasks: TaskManager, clock: SimpleNamespace,
    expires_in: int, initial: str,
) -> None:
    """Repeated short-lived tokens require a positive bounded wait per request."""
    observed = asyncio.Event()
    permits = asyncio.Semaphore(0)
    requests = 0
    sleeps: list[float] = []
    manager: TokenManager

    def respond(request: httpx.Request) -> httpx.Response:
        """Bound the broken loop too, so RED cannot hang the event loop."""
        nonlocal requests
        requests += 1
        if requests >= 4:
            manager._running = False
            observed.set()
        return httpx.Response(200, json={"access_token": "short", "expires_in": expires_in})

    async def sleep(delay: float) -> None:
        """Expose a scheduling barrier without touching the global asyncio module."""
        assert not manager._refresh_lock.locked()
        sleeps.append(delay)
        observed.set()
        await permits.acquire()

    monkeypatch.setattr(token_module, "asyncio", SimpleNamespace(**{**vars(asyncio), "sleep": sleep}))
    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        manager = TokenManager("app", "secret", client)
        if initial == "expiring":
            manager._access_token = "old"
            manager._expires_at = clock.now + expires_in
        manager._running = True
        manager._refresh_task = tasks.create_task(manager._refresh_loop(), name="short-token-refresh")
        try:
            for expected in (1, 2):
                async with asyncio.timeout(2):
                    await observed.wait()
                assert requests == expected
                assert len(sleeps) == expected
                assert 1 <= sleeps[-1] <= 30
                assert manager.access_token == "short"
                assert manager.is_token_valid()
                observed.clear()
                clock.now += sleeps[-1]
                permits.release()
        finally:
            await manager.stop()
        assert manager._refresh_task is None
        assert not client.is_closed


@pytest.mark.parametrize("failure", ["invalid", "network", "status"])
async def test_start_failure_rolls_back_and_can_retry(
    tasks: TaskManager, clock: SimpleNamespace, failure: str,
) -> None:
    """A failed initial request leaves no running flag/task and permits a retry."""
    requests = 0

    def respond(request: httpx.Request) -> httpx.Response:
        """Fail the first real request and succeed on the second."""
        nonlocal requests
        requests += 1
        if requests == 1:
            if failure == "network":
                raise httpx.ConnectError(SENSITIVE, request=request)
            if failure == "status":
                return httpx.Response(401, text=SENSITIVE)
            return httpx.Response(200, json={"expires_in": 7200})
        return httpx.Response(200, json={"access_token": "ready", "expires_in": 7200})

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        manager = TokenManager("app", "secret", client)
        with pytest.raises(RuntimeError):
            await manager.start()
        assert not manager._running
        assert manager._refresh_task is None
        assert requests == 1
        assert tasks.get_task_count() == 0
        await manager.start()
        refresh = manager._refresh_task
        await manager.start()
        assert manager._running
        assert manager._refresh_task is refresh
        assert requests == 2
        assert tasks.get_task_count() == 1
        await manager.stop()
        assert not client.is_closed


async def test_cancelled_start_rolls_back_and_can_retry(
    tasks: TaskManager, clock: SimpleNamespace,
) -> None:
    """Cancel an in-flight HTTP request, then restart using the same manager."""
    entered = asyncio.Event()
    release = asyncio.Event()
    requests = 0

    async def respond(request: httpx.Request) -> httpx.Response:
        """Hold the first request until its owning start task is cancelled."""
        nonlocal requests
        requests += 1
        if requests == 1:
            entered.set()
            await release.wait()
        return httpx.Response(200, json={"access_token": "ready", "expires_in": 7200})

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        manager = TokenManager("app", "secret", client)
        start = tasks.create_task(manager.start(), name="cancelled-start")
        async with asyncio.timeout(2):
            await entered.wait()
        start.cancel()
        assert start.task is not None
        with pytest.raises(asyncio.CancelledError):
            await start.task
        assert not manager._running
        assert manager._refresh_task is None
        assert manager.access_token == ""
        assert manager._expires_at == 0
        assert not manager._refresh_lock.locked()
        await manager.start()
        assert manager.access_token == "ready"
        assert requests == 2
        await manager.stop()
        assert not client.is_closed


async def test_concurrent_and_repeated_start_create_only_one_refresh_task(
    tasks: TaskManager, clock: SimpleNamespace,
) -> None:
    """Concurrent start callers share one initial request and one refresh task."""
    entered = asyncio.Event()
    release = asyncio.Event()
    requests = 0

    async def respond(request: httpx.Request) -> httpx.Response:
        """Expose the initial request to a second concurrent start caller."""
        nonlocal requests
        requests += 1
        entered.set()
        await release.wait()
        return httpx.Response(200, json={"access_token": "ready", "expires_in": 7200})

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        manager = TokenManager("app", "secret", client)
        first = tasks.create_task(manager.start(), name="first-start")
        async with asyncio.timeout(2):
            await entered.wait()
        second = tasks.create_task(manager.start(), name="second-start")
        await asyncio.sleep(0)
        assert second.task is not None and not second.task.done()
        release.set()
        assert first.task is not None
        await asyncio.gather(first.task, second.task)
        refresh = manager._refresh_task
        await manager.start()
        assert manager._refresh_task is refresh
        assert manager._running
        assert requests == 1
        refreshes = [info for info in tasks.get_all_tasks() if info.name == "qqbot_token_refresh"]
        assert len(refreshes) == 1
        await manager.stop()
        assert all(info.is_done() for info in refreshes)
        assert not client.is_closed


async def test_stop_serializes_with_inflight_start(tasks: TaskManager, clock: SimpleNamespace) -> None:
    """Stopping during initial HTTP acquisition must not leave a late refresh task."""
    entered = asyncio.Event()
    release = asyncio.Event()
    requests = 0

    async def respond(request: httpx.Request) -> httpx.Response:
        """Let stop overlap the initial request deterministically."""
        nonlocal requests
        requests += 1
        entered.set()
        await release.wait()
        return httpx.Response(200, json={"access_token": "ready", "expires_in": 7200})

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        manager = TokenManager("app", "secret", client)
        starting = tasks.create_task(manager.start(), name="overlapping-start")
        async with asyncio.timeout(2):
            await entered.wait()
        stopping = tasks.create_task(manager.stop(), name="overlapping-stop")
        await asyncio.sleep(0)
        release.set()
        assert starting.task is not None and stopping.task is not None
        await asyncio.gather(starting.task, stopping.task)
        assert not manager._running
        assert manager._refresh_task is None
        assert all(info.is_done() for info in tasks.get_all_tasks())
        assert requests == 1
        assert not client.is_closed


@pytest.mark.parametrize("outcome", ["pending", "success", "cancelled", "failed"])
async def test_stop_drains_every_task_state_and_forgets_handle(
    tasks: TaskManager, caplog: pytest.LogCaptureFixture, outcome: str,
) -> None:
    """Consume completed/cancelled/failed tasks without closing the shared client."""
    entered = asyncio.Event()
    release = asyncio.Event()

    async def background() -> None:
        """Provide a real TaskInfo in each lifecycle state without mocking stop."""
        entered.set()
        if outcome in {"pending", "cancelled"}:
            await release.wait()
        elif outcome == "failed":
            raise RuntimeError(SENSITIVE)

    async with httpx.AsyncClient(transport=httpx.MockTransport(lambda request: httpx.Response(500))) as client:
        manager = TokenManager("app", "secret", client)
        info = tasks.create_task(background(), name="stop-state")
        manager._refresh_task = info
        manager._running = True
        async with asyncio.timeout(2):
            await entered.wait()
        if outcome == "cancelled":
            info.cancel()
            await asyncio.sleep(0)
        assert info.is_done() is (outcome != "pending")
        await manager.stop()
        await manager.stop()
        assert info.is_done()
        assert not manager._running
        assert manager._refresh_task is None
        assert not client.is_closed
        assert SENSITIVE not in caplog.text
        assert all(record.exc_info is None for record in caplog.records)


@pytest.mark.parametrize("failure", ["network", "status", "unexpected", "json"])
async def test_fetch_error_and_formatted_chain_do_not_leak_upstream(
    clock: SimpleNamespace, caplog: pytest.LogCaptureFixture, failure: str,
) -> None:
    """Exception messages, causes and formatted tracebacks exclude upstream text."""
    requests = 0

    def respond(request: httpx.Request) -> httpx.Response:
        """Raise errors containing a sentinel at the actual transport boundary."""
        nonlocal requests
        requests += 1
        if failure == "network":
            raise httpx.ConnectError(SENSITIVE, request=request)
        if failure == "status":
            raise httpx.HTTPStatusError(
                SENSITIVE, request=request, response=httpx.Response(401, request=request, text=SENSITIVE),
            )
        if failure == "unexpected":
            raise ValueError(SENSITIVE)
        return httpx.Response(200, content=SENSITIVE.encode())

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        manager = TokenManager("app", SENSITIVE, client)
        with pytest.raises(RuntimeError) as error:
            await manager.fetch_token()
        rendered = "".join(traceback.format_exception(error.value))
        assert SENSITIVE not in rendered + caplog.text
        assert error.value.__cause__ is None
        assert error.value.__suppress_context__
        assert manager.access_token == ""
        assert manager._expires_at == 0
        assert requests == 1


async def test_background_error_logs_no_exception_chain(
    monkeypatch: pytest.MonkeyPatch, tasks: TaskManager, clock: SimpleNamespace,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A background transport failure reports a safe retry message, not exc_info."""
    requests = 0
    sleeps: list[float] = []
    manager: TokenManager

    def respond(request: httpx.Request) -> httpx.Response:
        """Fail inside httpx with private upstream text."""
        nonlocal requests
        requests += 1
        raise httpx.ConnectError(SENSITIVE, request=request)

    async def sleep(delay: float) -> None:
        """Stop after the first retry wait, preserving the actual error path."""
        sleeps.append(delay)
        manager._running = False

    monkeypatch.setattr(token_module, "asyncio", SimpleNamespace(**{**vars(asyncio), "sleep": sleep}))
    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        manager = TokenManager("app", SENSITIVE, client)
        manager._running = True
        info = tasks.create_task(manager._refresh_loop(), name="failing-refresh")
        manager._refresh_task = info
        assert info.task is not None
        await info.task
        assert requests == 1
        assert sleeps == [1]
        assert manager.access_token == ""
        assert manager._expires_at == 0
        assert any(record.levelno == logging.ERROR for record in caplog.records)
        assert SENSITIVE not in caplog.text
        assert all(record.exc_info is None for record in caplog.records)
        await manager.stop()


@pytest.mark.parametrize("cancel_count", [0, 1, 2])
async def test_stop_waits_for_http_finalizer_and_propagates_parent_cancellation(
    tasks: TaskManager, clock: SimpleNamespace, cancel_count: int,
) -> None:
    """停止者取消不能打断刷新请求清理，收束后必须传播调用方取消。"""
    entered, closing, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
    completed = False
    calls = 0

    async def respond(request: httpx.Request) -> httpx.Response:
        """首次取得有效Token，第二次刷新使用带异步关闭屏障的响应边界。"""
        nonlocal calls, completed
        calls += 1
        if calls == 1:
            return httpx.Response(200, json={"access_token": "ready", "expires_in": 7200})
        entered.set()
        try:
            await asyncio.Event().wait()
        finally:
            closing.set()
            await release.wait()
            completed = True
        return httpx.Response(200, json={"access_token": "unused", "expires_in": 7200})

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        manager = TokenManager("app", "secret", client)
        await manager.start()
        clock.now += 7200
        await asyncio.wait_for(entered.wait(), timeout=2)
        refresh = manager._refresh_task
        assert refresh is not None and refresh.task is not None
        owner = tasks.create_task(manager.stop(), name="cancel-token-stop")
        assert owner.task is not None
        try:
            await asyncio.wait_for(closing.wait(), timeout=2)
            for _ in range(cancel_count):
                owner.cancel()
                await asyncio.sleep(0)
            waited_for_close = not owner.task.done()
            child_cancel_count = refresh.task.cancelling()
        finally:
            release.set()
            await asyncio.gather(owner.task, return_exceptions=True)
        assert waited_for_close and child_cancel_count == 1 and completed
        assert owner.task.cancelled() is bool(cancel_count)
        assert not client.is_closed
        assert not manager._running and manager._refresh_task is None
        assert not manager._refresh_lock.locked() and not manager._lifecycle_lock.locked()
        assert tasks.get_active_task_count() == 0
