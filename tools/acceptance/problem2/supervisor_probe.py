"""离线验证 Windows Job 是否能终止实际解释器及其后代进程。"""
from __future__ import annotations

import argparse
import ctypes
import json
import sys
import time
from ctypes import wintypes as w
from pathlib import Path
from typing import Any
from uuid import uuid4

from . import supervise
from .windows_job import WindowsJobProcess


def _build_parser() -> argparse.ArgumentParser:
    """构建离线 Job 探测的显式路径参数解析器。"""
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-directory", required=True)
    parser.add_argument("--framework-root", required=True)
    return parser


def main() -> None:
    """在 Job 时限内检查真实子解释器及其所有后代进程。"""
    args = _build_parser().parse_args()
    root = Path(args.run_directory)
    if not root.is_absolute() or not root.is_dir():
        raise ValueError("run_directory must be an existing absolute directory")
    directory = root / ("offline-job-" + uuid4().hex)
    directory.mkdir()
    pid_file = directory / "job-probe-once.pid"
    start = time.monotonic()
    code = (
        "import os,sys,time;from pathlib import Path;"
        "Path(sys.argv[1]).write_text(str(os.getpid()));time.sleep(60)"
    )
    child = WindowsJobProcess(
        [sys.executable, "-B", "-c", code, str(pid_file)],
        cwd=Path(args.framework_root),
    )
    handle: Any = None
    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.OpenProcess.argtypes, kernel.OpenProcess.restype = [w.DWORD, w.BOOL, w.DWORD], w.HANDLE
    kernel.WaitForSingleObject.argtypes, kernel.WaitForSingleObject.restype = [w.HANDLE, w.DWORD], w.DWORD
    kernel.CloseHandle.argtypes, kernel.CloseHandle.restype = [w.HANDLE], w.BOOL
    try:
        until = time.monotonic() + 5
        while not pid_file.exists() and time.monotonic() < until:
            time.sleep(0.02)
        actual_pid = int(pid_file.read_text())
        handle = kernel.OpenProcess(0x00100000, False, actual_pid)
        assert handle
        descendants_before = child.active_processes()
        result = supervise.enforce_deadline(
            child,
            start,
            11,
            progress_path=directory / "progress.json",
        )
        actual_exited = kernel.WaitForSingleObject(handle, 5000) == 0
        assert result["forced_termination"]
        assert result["real_unload_proven"] is False
        assert actual_exited
        assert child.active_processes() == 0
        assert result["elapsed_seconds"] < 11
        record = {
            "independent_job_deadline_probe": "PASS",
            "real_network": False,
            "credentials_read": False,
            "launcher_differs_from_actual_interpreter": child.pid != actual_pid,
            "job_processes_before_termination": descendants_before,
            "job_total_processes_seen": child.total_processes_seen,
            "actual_interpreter_handle_signaled": actual_exited,
            "job_active_processes_after_termination": child.active_processes(),
            **result,
        }
        (directory / "job-supervisor-probe-result.json").write_text(
            json.dumps(record, indent=2) + "\n", encoding="utf-8"
        )
        print(json.dumps({**record, "evidence_directory": str(directory)}))
    finally:
        child.close()
        if handle:
            kernel.CloseHandle(handle)
        pid_file.unlink(missing_ok=True)


__all__ = ["main"]


if __name__ == "__main__":
    main()
