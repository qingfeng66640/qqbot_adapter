"""凭证备份与恢复模块。

对照 openclaw-qqbot 的 credential-backup.ts。
在启动成功时将 appId + clientSecret 快照保存到本地 JSON 文件，
热重载/配置丢失时自动从备份恢复凭证。

安全警告：
    备份文件以**明文 JSON** 形式保存 client_secret，位于
    plugins/qqbot_adapter/data/credentials/{account_id}.json。
    - 生产环境应严格限制该目录的文件系统访问权限（Linux: chmod 0600 + 限定
      运行用户；Windows: 通过 ACL 仅允许运行账户读取）。
    - 不要把该目录纳入版本控制或备份到公开存储。
    - 如需更强保护，可改为从环境变量读取密钥并使用对称加密（如
      cryptography.fernet），本插件暂未实现以减少外部依赖。
"""
from __future__ import annotations

import json
import os
import time
from pathlib import Path

from src.app.plugin_system.api.log_api import get_logger

logger = get_logger("qqbot_adapter.credential_backup")

# 备份目录：插件数据目录下的 credentials 子目录
_BACKUP_DIR_NAME = "credentials"

# 在非 Windows 平台尝试设置的文件权限（仅所有者可读写）
_FILE_PERM = 0o600


def _get_backup_dir() -> Path:
    """获取凭证备份目录。"""
    # 使用插件所在目录的 data 子目录
    base = Path(__file__).parent / "data" / _BACKUP_DIR_NAME
    base.mkdir(parents=True, exist_ok=True)
    return base


def _get_backup_path(account_id: str) -> Path:
    """获取指定账户的凭证备份文件路径。

    Args:
        account_id: 账户 ID（通常为 "default"）
    """
    safe_id = "".join(c for c in account_id if c.isalnum() or c in "._-")
    if not safe_id:
        # account_id 全特殊字符时回退到 "default"，避免文件名 ".json"
        safe_id = "default"
    return _get_backup_dir() / f"{safe_id}.json"


def save_credential_backup(
    account_id: str,
    app_id: str,
    client_secret: str,
) -> None:
    """保存凭证快照到本地文件。

    启动成功 / Token 刷新成功后调用，确保热重载或进程重启后
    仍可从备份文件恢复凭证。

    Args:
        account_id: 账户 ID
        app_id: QQ AppID
        client_secret: QQ AppSecret
    """
    try:
        path = _get_backup_path(account_id)
        data = {
            "account_id": account_id,
            "app_id": app_id,
            "client_secret": client_secret,
            "saved_at": time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime()),
        }
        # 使用 os.open + os.fdopen 创建时即设权限，避免「写入到 chmod」之间的权限窗口
        # POSIX 平台生效；Windows 上权限位仅影响只读标志，依赖 ACL
        flags = os.O_WRONLY | os.O_CREAT | os.O_TRUNC
        fd = os.open(path, flags, _FILE_PERM)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump(data, f, ensure_ascii=False, indent=2)
        except Exception:
            # fdopen 失败时确保 fd 不泄漏
            try:
                os.close(fd)
            except OSError:
                pass
            raise
        logger.info("凭证备份已保存: %s (app_id=%s...)", path, app_id[:8])
    except Exception:
        logger.error("凭证备份保存失败", exc_info=True)


def load_credential_backup(
    account_id: str,
) -> dict[str, str] | None:
    """从本地文件加载凭证快照。

    Args:
        account_id: 账户 ID

    Returns:
        dict with app_id, client_secret, saved_at 或 None（备份不存在/损坏）
    """
    try:
        path = _get_backup_path(account_id)
        if not path.exists():
            return None

        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)

        app_id = data.get("app_id", "")
        client_secret = data.get("client_secret", "")
        if not app_id or not client_secret:
            logger.warning("凭证备份数据不完整（缺少 app_id 或 client_secret）")
            return None

        saved_at = data.get("saved_at", "unknown")
        logger.info(
            f"凭证备份已加载: account_id={account_id}, "
            f"app_id={app_id[:8]}..., saved_at={saved_at}"
        )
        return {
            "app_id": app_id,
            "client_secret": client_secret,
            "saved_at": saved_at,
        }
    except Exception:
        logger.error("凭证备份加载失败", exc_info=True)
        return None


def clear_credential_backup(account_id: str) -> None:
    """清除指定账户的凭证备份文件。

    Args:
        account_id: 账户 ID
    """
    try:
        path = _get_backup_path(account_id)
        if path.exists():
            path.unlink()
            logger.info("凭证备份已清除: %s", path)
    except Exception:
        logger.error("凭证备份清除失败", exc_info=True)