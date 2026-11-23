"""Exercise real token scheduling and shutdown without network or wall-clock waits."""
from __future__ import annotations

import asyncio
import logging
import socket
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import NoReturn

import httpx
import pytest

from src.kernel.concurrency import TaskManager

from ..src import token_manager as token_module
from ..src.token_manager import TokenManager


@dataclass(eq=False)
class ScheduledSleep:
    """Record a real refresh loop's wait and expose its cancellation state."""

    started_at: float
    delay: float
    release: asyncio.Event = field(default_factory=asyncio.Event)
    cancelled: bool = False


class ManualClock:
    """Advance only token time and wake sleeps only after their full deadline."""

    def __init__(self) -> None:
        """Keep the event loop's actual clock and timeout machinery untouched."""
        self.now = 1000.0
        self.pending: list[ScheduledSleep] = []
        self.observed: asyncio.Queue[ScheduledSleep] = asyncio.Queue()

    async def sleep(self, delay: float) -> None:
        """Suspend the caller until virtual time reaches its requested deadline."""
        wait = ScheduledSleep(self.now, delay)
        self.pending.append(wait)
        self.observed.put_nowait(wait)
        try:
            await wait.release.wait()
        except asyncio.CancelledError:
            wait.cancelled = True
            raise
        finally:
            self.pending.remove(wait)

    async def next_sleep(self) -> ScheduledSleep:
        """Wait for a scheduling barrier, failing promptly if the loop exits."""
        async with asyncio.timeout(2):
            return await self.observed.get()

    async def advance(self, seconds: float) -> None:
        """Release due waits and let the real managed coroutine resume."""
        assert seconds >= 0
        self.now += seconds
        for wait in tuple(self.pending):
            if self.now >= wait.started_at + wait.delay:
                wait.release.set()
        await asyncio.sleep(0)


@pytest.fixture
def clock(
    monkeypatch: pytest.MonkeyPatch, local_task_manager: TaskManager,
) -> ManualClock:
    """Reuse the isolated TaskManager and forbid real DNS/socket connections."""
    state = ManualClock()

    def deny_network(*args: object, **kwargs: object) -> NoReturn:
        """Fail any accidental real network attempt before it reaches the OS."""
        raise AssertionError("Token scheduling tests must remain offline")

    monkeypatch.setattr(socket, "getaddrinfo", deny_network)
    monkeypatch.setattr(socket.socket, "connect", deny_network)
    monkeypatch.setattr(socket.socket, "connect_ex", deny_network)
    monkeypatch.setattr(token_module, "time", SimpleNamespace(time=lambda: state.now))
    monkeypatch.setattr(
        token_module, "asyncio",
        SimpleNamespace(**{**vars(asyncio), "sleep": state.sleep}),
    )
    monkeypatch.setattr(token_module, "get_task_manager", lambda: local_task_manager)
    # Match test_token_validation: framework logging spawns unrelated event tasks.
    monkeypatch.setattr(token_module, "logger", logging.getLogger("qqbot.token.scheduling"))
    return state


def assert_stopped(
    manager: TokenManager, tasks: TaskManager, clock: ManualClock, client: httpx.AsyncClient,
) -> None:
    """Check owned live resources, without demanding closure of the shared client."""
    assert not manager._running
    assert manager._refresh_task is None
    assert not manager._refresh_lock.locked()
    assert not manager._lifecycle_lock.locked()
    assert tasks.get_active_task_count() == 0
    assert not clock.pending
    assert not client.is_closed


async def test_refresh_loop_replaces_token_at_its_scheduled_deadline(
    clock: ManualClock, local_task_manager: TaskManager,
) -> None:
    """The background task, not an explicit fetch/ensure call, renews the token."""
    requested_at: list[float] = []
    request_owners: list[asyncio.Task[object] | None] = []

    def respond(request: httpx.Request) -> httpx.Response:
        """Give the replacement a different lifetime to verify rescheduling."""
        requested_at.append(clock.now)
        request_owners.append(asyncio.current_task())
        first = len(requested_at) == 1
        return httpx.Response(200, json={
            "access_token": "original" if first else "replacement",
            "expires_in": 120 if first else 180,
        })

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        manager = TokenManager("offline-app", "offline-secret", client)
        try:
            await manager.start()
            refresh = manager._refresh_task
            assert refresh is not None and refresh.task is not None
            wait = await clock.next_sleep()
            assert (wait.started_at, wait.delay) == (1000.0, 60)
            assert manager._expires_at == 1120.0
            assert not manager._refresh_lock.locked()

            await clock.advance(59)
            assert requested_at == [1000.0]
            assert manager.access_token == "original"
            assert clock.pending == [wait]

            await clock.advance(1)
            next_wait = await clock.next_sleep()
            assert requested_at == [1000.0, 1060.0]
            assert request_owners == [asyncio.current_task(), refresh.task]
            assert manager.access_token == "replacement"
            assert manager._expires_at == 1240.0
            assert manager.is_token_valid()
            assert (next_wait.started_at, next_wait.delay) == (1060.0, 120)
        finally:
            async with asyncio.timeout(2):
                await manager.stop()
        assert_stopped(manager, local_task_manager, clock, client)


async def test_refresh_failure_retries_only_after_all_thirty_backoff_seconds(
    clock: ManualClock, local_task_manager: TaskManager,
) -> None:
    """Complete all thirty retry waits before the real loop recovers by itself."""
    requested_at: list[float] = []

    def respond(request: httpx.Request) -> httpx.Response:
        """Fail exactly the scheduled refresh, then return a usable replacement."""
        requested_at.append(clock.now)
        if len(requested_at) == 2:
            raise httpx.ConnectError("offline transient failure", request=request)
        first = len(requested_at) == 1
        return httpx.Response(200, json={
            "access_token": "original" if first else "recovered",
            "expires_in": 90 if first else 120,
        })

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        manager = TokenManager("offline-app", "offline-secret", client)
        try:
            await manager.start()
            assert (await clock.next_sleep()).delay == 30
            await clock.advance(30)
            for elapsed in range(30):
                retry = await clock.next_sleep()
                assert (retry.started_at, retry.delay) == (1030.0 + elapsed, 1)
                assert requested_at == [1000.0, 1030.0]
                assert (manager.access_token, manager._expires_at) == ("original", 1090.0)
                assert not manager._refresh_lock.locked()
                await clock.advance(1)

            resumed = await clock.next_sleep()
            assert requested_at == [1000.0, 1030.0, 1060.0]
            assert manager.access_token == "recovered"
            assert manager._expires_at == 1180.0
            assert manager.is_token_valid()
            assert (resumed.started_at, resumed.delay) == (1060.0, 60)
        finally:
            async with asyncio.timeout(2):
                await manager.stop()
        assert_stopped(manager, local_task_manager, clock, client)


@pytest.mark.parametrize("phase", ["backoff", "request"])
async def test_stop_cancels_actual_refresh_backoff_or_inflight_request(
    clock: ManualClock, local_task_manager: TaskManager, phase: str,
) -> None:
    """Stop drains a genuine scheduled failure/request without advancing time."""
    entered = asyncio.Event()
    finalized = asyncio.Event()
    requests = 0
    active_requests = 0
    cancelled_requests = 0

    async def respond(request: httpx.Request) -> httpx.Response:
        """Expose request ownership and an asynchronous cancellation finalizer."""
        nonlocal requests, active_requests, cancelled_requests
        requests += 1
        if requests == 1:
            return httpx.Response(200, json={"access_token": "original", "expires_in": 120})
        active_requests += 1
        entered.set()
        try:
            if phase == "backoff":
                raise httpx.ConnectError("offline transient failure", request=request)
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled_requests += 1
            raise
        finally:
            await asyncio.sleep(0)
            active_requests -= 1
            finalized.set()
        raise AssertionError("The held request must be cancelled, not completed")

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        manager = TokenManager("offline-app", "offline-secret", client)
        try:
            await manager.start()
            refresh = manager._refresh_task
            assert refresh is not None and refresh.task is not None
            assert (await clock.next_sleep()).delay == 60
            await clock.advance(60)
            async with asyncio.timeout(2):
                await entered.wait()
            retry = await clock.next_sleep() if phase == "backoff" else None
            if retry is not None:
                assert retry.delay == 1
            else:
                assert active_requests == 1
                assert manager._refresh_lock.locked()
                assert not finalized.is_set()
        finally:
            async with asyncio.timeout(2):
                await manager.stop()

        assert clock.now == 1060.0
        assert requests == 2
        assert active_requests == 0 and finalized.is_set()
        assert cancelled_requests == (1 if phase == "request" else 0)
        assert refresh.task.done()
        if retry is not None:
            assert retry.cancelled
        assert (manager.access_token, manager._expires_at) == ("original", 1120.0)
        assert_stopped(manager, local_task_manager, clock, client)


@pytest.mark.parametrize("seconds_after_expiry", [0, 1], ids=["at-expiry", "past-expiry"])
async def test_ensure_expired_token_raises_on_failure_instead_of_returning_stale_cache(
    clock: ManualClock, local_task_manager: TaskManager, seconds_after_expiry: int,
) -> None:
    """The usable-token API fails closed at/past expiry, then permits recovery."""
    requests = 0

    def respond(request: httpx.Request) -> httpx.Response:
        """Seed a token, fail its replacement once, and then recover."""
        nonlocal requests
        requests += 1
        if requests == 2:
            return httpx.Response(503)
        return httpx.Response(200, json={
            "access_token": "original" if requests == 1 else "recovered", "expires_in": 120,
        })

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        manager = TokenManager("offline-app", "offline-secret", client)
        assert await manager.ensure_token() == "original"
        await clock.advance(120 + seconds_after_expiry)
        assert not manager.is_token_valid()
        with pytest.raises(RuntimeError, match="status=503"):
            await manager.ensure_token()
        assert requests == 2
        assert not manager.is_token_valid()
        assert (manager.access_token, manager._expires_at) == ("original", 1120.0)
        assert_stopped(manager, local_task_manager, clock, client)

        assert await manager.ensure_token() == "recovered"
        assert manager.is_token_valid()
        assert manager._expires_at == clock.now + 120
        assert requests == 3
        assert_stopped(manager, local_task_manager, clock, client)


async def test_rapid_stop_start_releases_real_token_manager_resources(
    clock: ManualClock, local_task_manager: TaskManager,
) -> None:
    """Alternate stop-before-first-tick and stop-while-sleeping over twenty starts."""
    baseline = asyncio.all_tasks()
    refresh_ids: set[str] = set()
    requests = 0
    active_requests = 0

    async def respond(request: httpx.Request) -> httpx.Response:
        """Count request resources across real httpx and TokenManager lifecycles."""
        nonlocal requests, active_requests
        requests += 1
        active_requests += 1
        try:
            await asyncio.sleep(0)
            return httpx.Response(200, json={
                "access_token": f"generation-{requests}", "expires_in": 120,
            })
        finally:
            active_requests -= 1

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        manager = TokenManager("offline-app", "offline-secret", client)
        try:
            for cycle in range(20):
                await manager.start()
                refresh = manager._refresh_task
                assert refresh is not None and refresh.task is not None
                assert refresh.task_id not in refresh_ids
                refresh_ids.add(refresh.task_id)
                assert local_task_manager.get_active_task_count() == 1
                if cycle % 2:
                    assert (await clock.next_sleep()).delay == 60

                async with asyncio.timeout(2):
                    await manager.stop()
                assert refresh.task.done()
                assert_stopped(manager, local_task_manager, clock, client)
                assert requests == cycle + 1 and active_requests == 0
                assert manager.access_token == f"generation-{cycle + 1}"
                assert asyncio.all_tasks() - baseline == set()
                # Completed TaskInfo history is owned by TaskManager, not TokenManager.
                assert local_task_manager.cleanup_tasks() == 1
                assert local_task_manager.get_task_count() == 0
        finally:
            async with asyncio.timeout(2):
                await manager.stop()
        assert len(refresh_ids) == 20
        assert clock.observed.empty()
    assert client.is_closed
