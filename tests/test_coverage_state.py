"""Exercise persistent user state and token lifecycles through I/O boundaries."""
from __future__ import annotations

import asyncio
import time
from types import SimpleNamespace
from typing import Any

import httpx
import pytest

from ..services.qqbot_service import QQBotService
from ..src import known_users
from ..src import token_manager as token_module
from ..src.token_manager import TokenManager
from .conftest import FakeTaskInfo
from .coverage_runtime_support import MemoryStore, RuntimeTasks, patch_asyncio


def freeze_token_time(monkeypatch: pytest.MonkeyPatch, now: float = 1000.0) -> None:
    """Freeze the token clock without changing the logger's wall clock."""
    monkeypatch.setattr(
        token_module, "time",
        SimpleNamespace(time=lambda: now, strftime=time.strftime, localtime=time.localtime),
    )


async def test_known_user_updates_preserve_first_seen_and_nickname(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Repeated sightings preserve learned names and isolate account/type keys."""
    store = MemoryStore()
    store.install(monkeypatch)
    clock = SimpleNamespace(time=lambda: 100.0)
    monkeypatch.setattr(known_users, "time", clock)
    await known_users.record_known_user("one", "group", "u", "群昵称", "g")
    first = await known_users.get_known_user("one", "group", "u")
    assert first == {
        "account_id": "one", "type": "group", "openid": "u", "nickname": "群昵称",
        "group_openid": "g", "first_seen": 100.0, "last_seen": 100.0,
    }
    clock.time = lambda: 200.0
    await known_users.record_known_user("one", "group", "u", group_openid="g")
    updated = await known_users.get_known_user("one", "group", "u")
    assert updated == {**first, "last_seen": 200.0}
    await known_users.record_known_user("one", "group", "u", "新昵称", "g")
    assert (await known_users.get_known_user("one", "group", "u"))["nickname"] == "新昵称"
    await known_users.record_known_user("one", "c2c", "u", "私聊昵称")
    await known_users.record_known_user("two", "c2c", "u", "另一账号")
    assert len(store.data) == 3
    assert "group_openid" not in await known_users.get_known_user("one", "c2c", "u")
    assert await known_users.get_known_user("missing", "c2c", "u") is None


@pytest.mark.parametrize("account,openid", [("", "u"), ("a", ""), ("", "")])
async def test_empty_user_identity_never_touches_storage(
    monkeypatch: pytest.MonkeyPatch, account: str, openid: str,
) -> None:
    """Missing identity cannot create records or resolve aliases."""
    store = MemoryStore()
    store.install(monkeypatch)
    await known_users.record_known_user(account, "c2c", openid, "name")
    assert await known_users.get_user_nickname(account, openid, {openid: "alias"}) is None
    assert store.loads == 0
    assert store.saves == []


async def test_legacy_record_without_first_seen_is_upgraded(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Older records without optional timestamps receive safe new defaults."""
    store = MemoryStore({"a:c2c:u": {"openid": "u"}})
    store.install(monkeypatch)
    monkeypatch.setattr(known_users, "time", SimpleNamespace(time=lambda: 123.0))
    await known_users.record_known_user("a", "c2c", "u")
    entry = await known_users.get_known_user("a", "c2c", "u")
    assert entry["first_seen"] == entry["last_seen"] == 123.0
    assert entry["nickname"] == ""


@pytest.mark.parametrize(
    "group_name,c2c_name,manual,expected",
    [
        ("group", "private", {"u": "alias:with:colon"}, "alias:with:colon"),
        ("group", "private", {"other": "alias"}, "group"),
        ("", "private", {}, "private"),
        (None, "private", None, "private"),
        ("", "", None, None),
        (None, None, None, None),
    ],
)
async def test_nickname_priority_and_account_isolation(
    monkeypatch: pytest.MonkeyPatch,
    group_name: str | None,
    c2c_name: str | None,
    manual: dict[str, str] | None,
    expected: str | None,
) -> None:
    """Manual aliases win, then learned group names, then C2C names."""
    data: dict[str, dict[str, Any]] = {"other:group:u": {"nickname": "not-this-account"}}
    if group_name is not None:
        data["a:group:u"] = {"nickname": group_name, "openid": "u"}
    if c2c_name is not None:
        data["a:c2c:u"] = {"nickname": c2c_name, "openid": "u"}
    store = MemoryStore(data)
    store.install(monkeypatch)
    assert await known_users.get_user_nickname("a", "u", manual) == expected
    assert store.loads == (0 if manual and "u" in manual else 1)
    assert store.saves == []


async def test_known_user_queries_sort_filter_remove_and_clear(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Read and deletion APIs maintain per-account counts and persistence."""
    store = MemoryStore({
        "a:c2c:old": {"account_id": "a", "type": "c2c", "openid": "old"},
        "b:group:new": {"account_id": "b", "type": "group", "openid": "new", "last_seen": 30},
        "a:group:mid": {"account_id": "a", "type": "group", "openid": "mid", "last_seen": 20},
    })
    store.install(monkeypatch)
    assert [u["openid"] for u in await known_users.list_known_users()] == ["new", "mid", "old"]
    assert [u["openid"] for u in await known_users.list_known_users(sort_by_last_seen=False)] == [
        "old", "new", "mid",
    ]
    assert [u["openid"] for u in await known_users.list_known_users("a", "group", limit=1)] == ["mid"]
    assert len(await known_users.list_known_users(limit=-1)) == 3
    assert await known_users.get_known_users_stats() == {"total": 3, "c2c": 1, "group": 2}
    assert await known_users.get_known_users_stats("a") == {"total": 2, "c2c": 1, "group": 1}
    assert await known_users.remove_known_user("a", "c2c", "old") is True
    save_count = len(store.saves)
    assert await known_users.remove_known_user("a", "c2c", "old") is False
    assert len(store.saves) == save_count
    assert await known_users.clear_known_users("a") == 1
    assert await known_users.clear_known_users("missing") == 0
    assert await known_users.get_known_users_stats() == {"total": 1, "c2c": 0, "group": 1}
    assert await known_users.clear_known_users() == 1
    assert await known_users.clear_known_users() == 0
    assert store.data == {}


@pytest.mark.parametrize("raw", [None, [], "bad", 123])
async def test_corrupt_storage_is_treated_as_empty(
    monkeypatch: pytest.MonkeyPatch, raw: Any,
) -> None:
    """Non-object JSON is never exposed as a known-user collection."""
    store = MemoryStore()
    store.data = raw
    store.install(monkeypatch)
    assert await known_users.list_known_users() == []
    await known_users.record_known_user("a", "c2c", "u", "recovered")
    assert (await known_users.get_known_user("a", "c2c", "u"))["nickname"] == "recovered"


async def test_storage_failures_do_not_escape_user_tracking(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Read failures return empty state and failed saves leave data untouched."""
    store = MemoryStore()
    store.install(monkeypatch)
    store.load_error = OSError("read unavailable")
    assert await known_users.get_known_users_stats() == {"total": 0, "c2c": 0, "group": 0}
    store.load_error = None
    store.save_error = OSError("write unavailable")
    await known_users.record_known_user("a", "group", "u", "name")
    assert store.data == {}
    assert store.saves == []


async def test_service_queries_use_default_account_and_unbound_guards(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Service state APIs use real persistence helpers and handle no Adapter."""
    store = MemoryStore()
    store.install(monkeypatch)
    await known_users.record_known_user("default", "c2c", "u", "name")
    await known_users.record_known_user("other", "group", "v", "hidden")
    service = QQBotService(SimpleNamespace(
        adapter=None, config=SimpleNamespace(features=SimpleNamespace(streaming=True)),
    ))
    assert service._get_gateway() is None
    assert await service.get_status() == {"connected": False, "error": "适配器未初始化"}
    assert [u["openid"] for u in await service.list_known_users()] == ["u"]
    assert (await service.get_known_user("c2c", "u"))["nickname"] == "name"
    assert await service.get_known_users_stats() == {"total": 1, "c2c": 1, "group": 0}
    assert await service.remove_known_user("c2c", "u") is True
    assert await service.send_proactive_image("user", "u", "aGVsbG8=") == {
        "success": False, "error": "SendHandler 未初始化",
    }
    assert await service.start_streaming("u", "hello") == {
        "success": False, "controller": None, "error": "SendHandler 未初始化",
    }
    assert await known_users.get_known_user("other", "group", "v") is not None


@pytest.mark.parametrize("initial", ["missing", "expiring", "valid", "near_boundary"])
async def test_refresh_loop_fetches_only_when_needed_and_sleeps_outside_lock(
    monkeypatch: pytest.MonkeyPatch, initial: str,
) -> None:
    """Refresh missing/expiring tokens, retaining usable tokens until the window."""
    freeze_token_time(monkeypatch)
    requests: list[httpx.Request] = []

    def respond(request: httpx.Request) -> httpx.Response:
        """Provide a real HTTP response at the token endpoint."""
        requests.append(request)
        return httpx.Response(200, json={"access_token": "fresh", "expires_in": 7200})

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        manager = TokenManager("app", "secret", client)
        if initial != "missing":
            manager._access_token = "cached"
            manager._expires_at = {"expiring": 1060.0, "valid": 1200.0, "near_boundary": 1060.5}[initial]
        manager._running = True
        sleeps: list[float] = []

        async def sleep(delay: float) -> None:
            """Observe the scheduling boundary and simulate task cancellation."""
            assert not manager._refresh_lock.locked()
            sleeps.append(delay)
            raise asyncio.CancelledError

        patch_asyncio(monkeypatch, token_module, sleep=sleep)
        await manager._refresh_loop()
        refreshed = initial in {"missing", "expiring"}
        assert manager.access_token == ("fresh" if refreshed else "cached")
        assert len(requests) == int(refreshed)
        assert sleeps == [7140.0 if refreshed else 140.0 if initial == "valid" else 1]
        assert manager.is_token_valid()


@pytest.mark.parametrize("stop_at", ["request", "poll", "recovered"])
async def test_refresh_failure_retries_or_stops_promptly(
    monkeypatch: pytest.MonkeyPatch, stop_at: str,
) -> None:
    """A failed request retries after 30 polls, but shutdown exits immediately."""
    freeze_token_time(monkeypatch)
    requests = 0
    sleeps: list[float] = []
    manager: TokenManager

    def respond(request: httpx.Request) -> httpx.Response:
        """Fail once, optionally signal shutdown, then provide a usable token."""
        nonlocal requests
        requests += 1
        if requests == 1:
            if stop_at == "request":
                manager._running = False
            return httpx.Response(503, text="unavailable")
        return httpx.Response(200, json={"access_token": "recovered", "expires_in": 7200})

    async def sleep(delay: float) -> None:
        """Advance retry polling without real waits."""
        sleeps.append(delay)
        if stop_at == "poll" and len(sleeps) == 3:
            manager._running = False
        elif delay != 1:
            manager._running = False

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        manager = TokenManager("app", "secret", client)
        manager._running = True
        patch_asyncio(monkeypatch, token_module, sleep=sleep)
        await manager._refresh_loop()
        assert requests == (2 if stop_at == "recovered" else 1)
        expected = {"request": [], "poll": [1] * 3, "recovered": [1] * 30 + [7140.0]}
        assert sleeps == expected[stop_at]
        assert manager.access_token == ("recovered" if stop_at == "recovered" else "")
        assert not manager._refresh_lock.locked()


async def test_token_lifecycle_and_concurrent_refresh_use_real_http(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """TaskManager lifecycle, HTTP credentials and concurrent refresh share one token."""
    freeze_token_time(monkeypatch)
    tasks = RuntimeTasks()
    monkeypatch.setattr(token_module, "get_task_manager", lambda: tasks)
    requests: list[httpx.Request] = []

    async def respond(request: httpx.Request) -> httpx.Response:
        """Yield once to expose lock races, returning a real token response."""
        requests.append(request)
        await asyncio.sleep(0)
        return httpx.Response(200, json={"access_token": f"token-{len(requests)}", "expires_in": 7200})

    try:
        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
            manager = TokenManager("app", "secret", client)
            await manager.stop()
            await manager.start()
            assert manager.access_token == "token-1"
            refresh = manager._refresh_task
            assert refresh.name == "qqbot_token_refresh"
            await manager.stop()
            assert refresh.is_done()
            assert manager._refresh_task is None
            manager._expires_at = 999.0
            infos = [tasks.create_task(manager.ensure_token(), name=f"ensure-{i}") for i in range(5)]
            assert await asyncio.gather(*(info.task for info in infos)) == ["token-2"] * 5
            assert len(requests) == 2
            assert requests[0].url == httpx.URL(token_module.TOKEN_URL)
            assert requests[0].content == b'{"appId":"app","clientSecret":"secret"}'
            assert await manager.ensure_token() == "token-2"
            assert len(requests) == 2
    finally:
        await tasks.close()


@pytest.mark.parametrize("done", [False, True])
async def test_stop_handles_task_manager_handles_without_attached_task(done: bool) -> None:
    """A scheduler handle may have no asyncio task or already be complete."""
    async with httpx.AsyncClient(transport=httpx.MockTransport(lambda request: httpx.Response(500))) as client:
        manager = TokenManager("app", "secret", client)
        handle = FakeTaskInfo(done=done)
        manager._refresh_task = handle
        manager._running = True
        await manager.stop()
        assert handle.cancelled is (not done)
        assert not manager._running
        assert manager._refresh_task is None
