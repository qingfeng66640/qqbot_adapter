"""已知用户存储模块。

对照 openclaw-qqbot 的 known-users.ts 和 proactive.ts。
JSON 文件持久化记录与机器人交互过的用户，
用于主动消息、广播等场景。

存储格式：每个用户一条记录，按 (account_id, type, openid) 唯一索引。

注意：本模块的 _load/_save 是同步文件 I/O，调用方在 async 路径中
应通过 record_known_user_async 等异步包装调用，避免阻塞事件循环。
"""
from __future__ import annotations

import asyncio
import json
import time
from pathlib import Path
from typing import Any

from src.app.plugin_system.api.log_api import get_logger

logger = get_logger("qqbot_adapter.known_users")

# 存储目录
_STORAGE_DIR_NAME = "data"

# 文件写入锁，避免并发调用 _save 互相覆盖
_save_lock = asyncio.Lock()


def _get_storage_dir() -> Path:
    """获取已知用户存储目录。"""
    base = Path(__file__).parent / _STORAGE_DIR_NAME
    base.mkdir(parents=True, exist_ok=True)
    return base


def _get_storage_path() -> Path:
    """获取已知用户存储文件路径。"""
    return _get_storage_dir() / "known_users.json"


def _load() -> dict[str, dict[str, Any]]:
    """从文件加载已知用户。

    Returns:
        以 "{account_id}:{type}:{openid}" 为 key 的用户字典
    """
    try:
        path = _get_storage_path()
        if not path.exists():
            return {}
        with open(path, "r", encoding="utf-8") as f:
            raw = json.load(f)
        if not isinstance(raw, dict):
            return {}
        return raw
    except Exception:
        logger.error("加载已知用户数据失败", exc_info=True)
        return {}


def _save(data: dict[str, dict[str, Any]]) -> None:
    """保存已知用户到文件（原子写入）。"""
    try:
        path = _get_storage_path()
        # 原子写入：先写临时文件再 rename，避免进程崩溃截断主文件
        tmp_path = path.with_suffix(".json.tmp")
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
        tmp_path.replace(path)
    except Exception:
        logger.error("保存已知用户数据失败", exc_info=True)


def _make_key(account_id: str, user_type: str, openid: str) -> str:
    """生成用户唯一键。"""
    return f"{account_id}:{user_type}:{openid}"


def record_known_user(
    account_id: str,
    user_type: str,
    openid: str,
    nickname: str = "",
    group_openid: str = "",
) -> None:
    """记录一个已知用户（同步版本，谨慎在 async 路径直接调用）。

    Args:
        account_id: 账户 ID
        user_type: "c2c" 或 "group"
        openid: 用户 openid
        nickname: 昵称
        group_openid: 群 openid（仅群聊）
    """
    if not account_id or not openid:
        return

    data = _load()
    key = _make_key(account_id, user_type, openid)
    now = time.time()

    existing = data.get(key)
    entry = {
        "account_id": account_id,
        "type": user_type,
        "openid": openid,
        "nickname": nickname or existing.get("nickname", "") if existing else nickname,
        "first_seen": existing.get("first_seen", now) if existing else now,
        "last_seen": now,
    }
    if group_openid:
        entry["group_openid"] = group_openid

    data[key] = entry
    _save(data)


async def record_known_user_async(
    account_id: str,
    user_type: str,
    openid: str,
    nickname: str = "",
    group_openid: str = "",
) -> None:
    """记录一个已知用户（异步版本，在 async 路径中使用）。

    将同步文件 I/O 移到线程池执行，避免阻塞事件循环。
    使用 asyncio.Lock 保证并发安全。

    Args:
        account_id: 账户 ID
        user_type: "c2c" 或 "group"
        openid: 用户 openid
        nickname: 昵称
        group_openid: 群 openid（仅群聊）
    """
    if not account_id or not openid:
        return

    async with _save_lock:
        # _load + _save 包在锁里，避免并发覆盖
        # to_thread 避免阻塞事件循环
        data = await asyncio.to_thread(_load)

        key = _make_key(account_id, user_type, openid)
        now = time.time()

        existing = data.get(key)
        entry = {
            "account_id": account_id,
            "type": user_type,
            "openid": openid,
            "nickname": nickname or existing.get("nickname", "") if existing else nickname,
            "first_seen": existing.get("first_seen", now) if existing else now,
            "last_seen": now,
        }
        if group_openid:
            entry["group_openid"] = group_openid

        data[key] = entry
        await asyncio.to_thread(_save, data)


def get_known_user(account_id: str, user_type: str, openid: str) -> dict[str, Any] | None:
    """获取指定用户信息（同步，文件 I/O 阻塞）。

    调用方在 async 路径中应使用 get_known_user_async。

    Args:
        account_id: 账户 ID
        user_type: "c2c" 或 "group"
        openid: 用户 openid

    Returns:
        用户记录 dict 或 None
    """
    data = _load()
    return data.get(_make_key(account_id, user_type, openid))


async def get_known_user_async(
    account_id: str, user_type: str, openid: str
) -> dict[str, Any] | None:
    """获取指定用户信息（异步，不阻塞事件循环）。"""
    data = await asyncio.to_thread(_load)
    return data.get(_make_key(account_id, user_type, openid))


def list_known_users(
    account_id: str | None = None,
    user_type: str | None = None,
    sort_by_last_seen: bool = True,
    limit: int = 0,
) -> list[dict[str, Any]]:
    """列出已知用户（同步，文件 I/O 阻塞）。

    调用方在 async 路径中应使用 list_known_users_async。

    Args:
        account_id: 可选，按账户过滤
        user_type: 可选，按类型过滤 ("c2c" / "group")
        sort_by_last_seen: 按最后交互时间降序
        limit: 最大返回数，0 表示不限制

    Returns:
        用户记录列表
    """
    data = _load()
    return _filter_and_sort(data, account_id, user_type, sort_by_last_seen, limit)


async def list_known_users_async(
    account_id: str | None = None,
    user_type: str | None = None,
    sort_by_last_seen: bool = True,
    limit: int = 0,
) -> list[dict[str, Any]]:
    """列出已知用户（异步，不阻塞事件循环）。"""
    data = await asyncio.to_thread(_load)
    return _filter_and_sort(data, account_id, user_type, sort_by_last_seen, limit)


def _filter_and_sort(
    data: dict[str, dict[str, Any]],
    account_id: str | None,
    user_type: str | None,
    sort_by_last_seen: bool,
    limit: int,
) -> list[dict[str, Any]]:
    """公共过滤排序逻辑。"""
    result = list(data.values())

    if account_id:
        result = [u for u in result if u.get("account_id") == account_id]
    if user_type:
        result = [u for u in result if u.get("type") == user_type]

    if sort_by_last_seen:
        result.sort(key=lambda u: u.get("last_seen", 0), reverse=True)

    if limit > 0:
        result = result[:limit]

    return result


def remove_known_user(account_id: str, user_type: str, openid: str) -> bool:
    """删除指定用户（同步，文件 I/O 阻塞）。

    调用方在 async 路径中应使用 remove_known_user_async。

    Returns:
        True 表示已删除，False 表示用户不存在
    """
    data = _load()
    key = _make_key(account_id, user_type, openid)
    if key in data:
        del data[key]
        _save(data)
        return True
    return False


async def remove_known_user_async(
    account_id: str, user_type: str, openid: str
) -> bool:
    """删除指定用户（异步，不阻塞事件循环）。"""
    async with _save_lock:
        data = await asyncio.to_thread(_load)
        key = _make_key(account_id, user_type, openid)
        if key in data:
            del data[key]
            await asyncio.to_thread(_save, data)
            return True
        return False


def clear_known_users(account_id: str | None = None) -> int:
    """清除已知用户（同步，文件 I/O 阻塞）。

    调用方在 async 路径中应使用 clear_known_users_async。

    Args:
        account_id: 可选，只清除指定账户的用户

    Returns:
        清除的用户数
    """
    data = _load()
    if account_id:
        keys_to_del = [k for k, v in data.items() if v.get("account_id") == account_id]
        for k in keys_to_del:
            del data[k]
        _save(data)
        return len(keys_to_del)

    count = len(data)
    _save({})
    return count


async def clear_known_users_async(account_id: str | None = None) -> int:
    """清除已知用户（异步，不阻塞事件循环）。"""
    async with _save_lock:
        data = await asyncio.to_thread(_load)
        if account_id:
            keys_to_del = [k for k, v in data.items() if v.get("account_id") == account_id]
            for k in keys_to_del:
                del data[k]
            await asyncio.to_thread(_save, data)
            return len(keys_to_del)

        count = len(data)
        await asyncio.to_thread(_save, {})
        return count


def get_known_users_stats(account_id: str | None = None) -> dict[str, int]:
    """获取已知用户统计（同步，文件 I/O 阻塞）。

    调用方在 async 路径中应使用 get_known_users_stats_async。

    Returns:
        dict with total, c2c, group counts
    """
    users = list_known_users(account_id=account_id)
    return {
        "total": len(users),
        "c2c": sum(1 for u in users if u.get("type") == "c2c"),
        "group": sum(1 for u in users if u.get("type") == "group"),
    }


async def get_known_users_stats_async(account_id: str | None = None) -> dict[str, int]:
    """获取已知用户统计（异步，不阻塞事件循环）。"""
    users = await list_known_users_async(account_id=account_id)
    return {
        "total": len(users),
        "c2c": sum(1 for u in users if u.get("type") == "c2c"),
        "group": sum(1 for u in users if u.get("type") == "group"),
    }