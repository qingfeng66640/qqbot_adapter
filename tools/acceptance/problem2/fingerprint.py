"""对显式指定的候选源码根目录和框架根目录计算指纹。"""
from __future__ import annotations

import hashlib
from pathlib import Path

CANONICAL_FILES = (
    "tools/acceptance/problem2/__init__.py",
    "tools/acceptance/problem2/policy.py",
    "tools/acceptance/problem2/problem2_live_policy.py",
    "tools/acceptance/problem2/problem2_followup_policy.py",
    "tools/acceptance/problem2/bootstrap.py",
    "tools/acceptance/problem2/observer.py",
    "tools/acceptance/problem2/adjudication.py",
    "tools/acceptance/problem2/fingerprint.py",
    "tools/acceptance/problem2/live_runner.py",
    "tools/acceptance/problem2/supervise.py",
    "tools/acceptance/problem2/windows_job.py",
    "tools/acceptance/problem2/offline_runner_probe.py",
    "tools/acceptance/problem2/supervisor_probe.py",
    "tools/acceptance/problem2/final_acceptance_probe.py",
    "tests/problem2_live_policy.py",
    "tests/problem2_followup_policy.py",
    "manifest.json",
    "config.py",
    "plugin.py",
    "__init__.py",
)
FRAMEWORK_FILES = (
    "src/core/components/base/adapter.py",
    "src/kernel/concurrency/task_manager.py",
    "src/kernel/concurrency/task_info.py",
)


def _digest(path: Path) -> str:
    """计算单个源码文件的哈希值，不暴露其内容。"""
    return hashlib.sha256(path.read_bytes()).hexdigest()


def fingerprints(plugin_root: Path, framework_root: Path) -> dict[str, str]:
    """仅对显式列出的运行时代码和规范支持源码计算哈希值。"""
    plugin = Path(plugin_root)
    framework = Path(framework_root)
    source_files = list(CANONICAL_FILES)
    for directory in (plugin / "src", plugin / "services"):
        source_files.extend(
            path.relative_to(plugin).as_posix()
            for path in sorted(directory.rglob("*.py"))
            if path.is_file()
        )
    missing = [relative for relative in source_files if not (plugin / relative).is_file()]
    if missing:
        raise FileNotFoundError("missing fingerprint inputs: " + ", ".join(missing))
    result = {relative: _digest(plugin / relative) for relative in dict.fromkeys(source_files)}
    result.update(
        {
            "framework:" + relative: _digest(framework / relative)
            for relative in FRAMEWORK_FILES
        }
    )
    return result


__all__ = ["CANONICAL_FILES", "FRAMEWORK_FILES", "fingerprints"]
