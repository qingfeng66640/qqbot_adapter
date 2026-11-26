"""显式运行时路径、一次性标记与凭据边界辅助函数。"""
from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

FIXED_CREDENTIAL_NAME = "credential-once.json"
STARTED_MARKER_NAME = "started.json"
RESULT_MARKER_NAME = "result.json"
SUPERVISOR_MARKER_NAME = "supervisor-started.json"
SUPERVISOR_RESULT_NAME = "supervisor-result.json"


@dataclass(frozen=True)
class RuntimePaths:
    """由验收运行的调用方提供并经过验证的根目录。"""

    plugin_root: Path
    framework_root: Path
    run_directory: Path


def require_directory(path: Path) -> Path:
    """要求目录已存在，且不创建或修改该目录。"""
    candidate = Path(path)
    if not candidate.is_absolute() or not candidate.is_dir():
        raise ValueError("run_directory must be an existing absolute directory")
    return candidate


def require_plugin_root(path: Path) -> Path:
    """要求插件源码根目录已存在，且不解析隐式路径。"""
    candidate = Path(path)
    required = candidate / "tools" / "acceptance" / "problem2" / "live_runner.py"
    if not candidate.is_absolute() or not candidate.is_dir() or not required.is_file():
        raise ValueError("plugin_root does not contain the canonical Problem 2 runner")
    return candidate


def require_framework_root(path: Path) -> Path:
    """要求框架根目录存在，以便显式导入生产代码。"""
    candidate = Path(path)
    required = candidate / "src" / "core" / "components" / "base" / "adapter.py"
    if not candidate.is_absolute() or not candidate.is_dir() or not required.is_file():
        raise ValueError("framework_root does not contain the framework sources")
    return candidate


def configure_paths(
    *, plugin_root: Path, framework_root: Path, run_directory: Path
) -> RuntimePaths:
    """验证所有根目录，并确保后续每个文件系统目标均为显式指定。"""
    plugin = require_plugin_root(Path(plugin_root))
    framework = require_framework_root(Path(framework_root))
    run = require_directory(Path(run_directory))
    return RuntimePaths(plugin, framework, run)


def fixed_credential_path(run_directory: Path) -> Path:
    """返回测试框架唯一允许读取的凭据路径。"""
    return Path(run_directory) / FIXED_CREDENTIAL_NAME


def validate_credential_argument(value: str | Path | None, run_directory: Path) -> Path:
    """在查询文件系统或执行标记读写前拒绝任意凭据路径。"""
    fixed = fixed_credential_path(run_directory)
    if value is None:
        return fixed
    raw = str(value)
    if raw not in {FIXED_CREDENTIAL_NAME, str(fixed)}:
        raise ValueError("only the fixed run-directory credential copy is permitted")
    return fixed


def marker_paths(run_directory: Path) -> tuple[Path, Path, Path]:
    """返回注入的运行目录下固定的尝试标记路径。"""
    root = Path(run_directory)
    return (
        root / STARTED_MARKER_NAME,
        root / RESULT_MARKER_NAME,
        root / SUPERVISOR_MARKER_NAME,
    )


def attempt_exists(run_directory: Path, *, supervisor: bool = False) -> bool:
    """仅检查属于此显式运行目录的固定标记。"""
    started, result, supervisor_started = marker_paths(run_directory)
    return result.exists() or started.exists() or (supervisor and supervisor_started.exists())


def claim_marker(path: Path, record: dict[str, Any]) -> None:
    """以原子方式创建一个固定标记，并拒绝已存在的尝试。"""
    with Path(path).open("x", encoding="utf-8") as marker:
        marker.write(json.dumps(record, ensure_ascii=False) + "\n")


def consume_fixed_credential(path: Path, run_directory: Path) -> dict[str, str]:
    """读取获准的独立凭据副本后立即将其删除。"""
    fixed = fixed_credential_path(run_directory)
    if Path(path) != fixed:
        raise ValueError("credential path is outside the approved run directory")
    candidate = Path(path)
    if candidate.is_symlink() or not candidate.is_file() or candidate.stat().st_nlink != 1:
        raise ValueError("credential copy must be a standalone regular file")
    payload = candidate.read_text(encoding="utf-8")
    try:
        candidate.unlink()
    finally:
        del candidate
    value = json.loads(payload)
    if (
        type(value) is not dict
        or set(value) != {"app_id", "app_secret"}
        or not all(isinstance(item, str) and item.strip() for item in value.values())
    ):
        raise ValueError("invalid single-use credential shape")
    return {"app_id": value["app_id"], "app_secret": value["app_secret"]}
