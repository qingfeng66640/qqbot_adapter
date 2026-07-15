"""已知用户存储模块。

对照 openclaw-qqbot 的 known-users.ts 和 proactive.ts。
通过框架 `storage_api` 持久化记录与机器人交互过的用户，
用于主动消息、广播等场景。

存储格式：每个用户一条记录，按 (account_id, type, openid) 唯一索引。

所有公共入口均为 async，文件 I/O 由 `storage_api` 内部用 `aiofiles`
+ `asyncio.Lock` 异步处理，不会阻塞事件循环。
"""
from __future__ import annotations

import time
from typing import Any

from src.app.plugin_system.api import storage_api
from src.app.plugin_system.api.log_api import get_logger

logger = get_logger("qqbot_adapter.known_users")

# 存储命名空间与键名
_STORE_NAME = "qqbot_adapter"
_KEY_NAME = "known_users"


def _make_key(account_id: str, user_type: str, openid: str) -> str:
    """生成用户唯一键。"""
    return f"{account_id}:{user_type}:{openid}"


async def _load() -> dict[str, dict[str, Any]]:
    """从框架存储加载已知用户字典。"""
    try:
        raw = await storage_api.load_json(_STORE_NAME, _KEY_NAME)
        if not isinstance(raw, dict):
            return {}
        return raw
    except Exception:
        logger.error("加载已知用户数据失败", exc_info=True)
        return {}


async def _save(data: dict[str, dict[str, Any]]) -> None:
    """保存已知用户字典到框架存储。"""
    try:
        await storage_api.save_json(_STORE_NAME, _KEY_NAME, data)
    except Exception:
        logger.error("保存已知用户数据失败", exc_info=True)


async def record_known_user(
    account_id: str,
    user_type: str,
    openid: str,
    nickname: str = "",
    group_openid: str = "",
) -> None:
    """记录一个已知用户。

    Args:
        account_id: 账户 ID
        user_type: "c2c" 或 "group"
        openid: 用户 openid
        nickname: 昵称
        group_openid: 群 openid（仅群聊）
    """
    if not account_id or not openid:
        return

    data = await _load()
    key = _make_key(account_id, user_type, openid)
    now = time.time()

    existing = data.get(key)
    if existing:
        # 保留旧昵称（若未提供新昵称）和 first_seen
        nickname = nickname or existing.get("nickname", "")
        first_seen = existing.get("first_seen", now)
    else:
        first_seen = now

    entry: dict[str, Any] = {
        "account_id": account_id,
        "type": user_type,
        "openid": openid,
        "nickname": nickname,
        "first_seen": first_seen,
        "last_seen": now,
    }
    if group_openid:
        entry["group_openid"] = group_openid

    data[key] = entry
    await _save(data)


async def get_user_nickname(
    account_id: str,
    openid: str,
    manual_map: dict[str, str] | None = None,
) -> str | None:
    """按优先级查找用户昵称：手动映射 > 群聊学习 > c2c 记录 > None。

    用于私聊场景：QQ 官方 C2C 事件不返回 username，需跨场景查昵称。

    Args:
        account_id: 账户 ID
        openid: 用户 openid（私聊 user_openid 或群聊 member_openid）
        manual_map: 手动映射字典 {openid: nickname}（来自 config.features.user_alias_map）

    Returns:
        昵称字符串，找不到返回 None
    """
    if not account_id or not openid:
        return None

    # 1. 手动映射（优先级最高）
    if manual_map and openid in manual_map:
        return manual_map[openid]

    # 2. 群聊学习（type="group"）
    data = await _load()
    group_key = _make_key(account_id, "group", openid)
    group_entry = data.get(group_key)
    if group_entry and group_entry.get("nickname"):
        return group_entry["nickname"]

    # 3. c2c 记录（之前私聊时存过 nickname）
    c2c_key = _make_key(account_id, "c2c", openid)
    c2c_entry = data.get(c2c_key)
    if c2c_entry and c2c_entry.get("nickname"):
        return c2c_entry["nickname"]

    return None


async def get_known_user(
    account_id: str, user_type: str, openid: str
) -> dict[str, Any] | None:
    """获取指定用户信息。

    Args:
        account_id: 账户 ID
        user_type: "c2c" 或 "group"
        openid: 用户 openid

    Returns:
        用户记录 dict 或 None
    """
    data = await _load()
    return data.get(_make_key(account_id, user_type, openid))


async def list_known_users(
    account_id: str | None = None,
    user_type: str | None = None,
    sort_by_last_seen: bool = True,
    limit: int = 0,
) -> list[dict[str, Any]]:
    """列出已知用户。

    Args:
        account_id: 可选，按账户过滤
        user_type: 可选，按类型过滤 ("c2c" / "group")
        sort_by_last_seen: 按最后交互时间降序
        limit: 最大返回数，0 表示不限制

    Returns:
        用户记录列表
    """
    data = await _load()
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


async def remove_known_user(account_id: str, user_type: str, openid: str) -> bool:
    """删除指定用户。

    Returns:
        True 表示已删除，False 表示用户不存在
    """
    data = await _load()
    key = _make_key(account_id, user_type, openid)
    if key in data:
        del data[key]
        await _save(data)
        return True
    return False


async def clear_known_users(account_id: str | None = None) -> int:
    """清除已知用户。

    Args:
        account_id: 可选，只清除指定账户的用户

    Returns:
        清除的用户数
    """
    data = await _load()
    if account_id:
        keys_to_del = [k for k, v in data.items() if v.get("account_id") == account_id]
        for k in keys_to_del:
            del data[k]
        await _save(data)
        return len(keys_to_del)

    count = len(data)
    await _save({})
    return count


async def get_known_users_stats(account_id: str | None = None) -> dict[str, int]:
    """获取已知用户统计。

    Args:
        account_id: 可选，按账户过滤

    Returns:
        dict with total, c2c, group counts
    """
    users = await list_known_users(account_id=account_id)
    return {
        "total": len(users),
        "c2c": sum(1 for u in users if u.get("type") == "c2c"),
        "group": sum(1 for u in users if u.get("type") == "group"),
    }
