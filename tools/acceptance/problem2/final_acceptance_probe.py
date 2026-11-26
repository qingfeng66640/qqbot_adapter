"""离线完成 Windows 句柄与授权证明检查。"""
from __future__ import annotations

import argparse
import ctypes
import json
import sys
from pathlib import Path
from typing import Any
from unittest.mock import patch
from uuid import uuid4

from . import windows_job
from .policy import discovery_authentication_proved
from .windows_job import WindowsJobProcess


def handle_failure_case(failure: str, *, cwd: Path) -> dict[str, Any]:
    """确认每个已获取的原生句柄均由真实的 CloseHandle 调用成功关闭。"""
    original_dll = ctypes.WinDLL
    handles: set[int] = set()
    errors: list[str] = []
    reached: list[str] = []

    class Function:
        """注入一个 Win32 故障，同时保留真实的 ABI 配置。"""

        def __init__(self, name: str, real: Any) -> None:
            object.__setattr__(self, "name", name)
            object.__setattr__(self, "real", real)

        def __setattr__(self, name: str, value: Any) -> None:
            setattr(self.real, name, value)

        def __call__(self, *args: Any) -> Any:
            name = self.name
            if name == failure:
                reached.append(name)
                if name == "CreateFileW":
                    return ctypes.c_void_p(-1).value
                if name == "ResumeThread":
                    return 0xFFFFFFFF
                return 0
            value = self.real(*args)
            if name in {"CreateJobObjectW", "CreateFileW"} and value and value != ctypes.c_void_p(-1).value:
                handles.add(int(value))
            elif name == "CreateProcessW" and value:
                pointer = ctypes.cast(args[-1], ctypes.POINTER(ctypes.c_void_p))
                handles.update((int(pointer[0]), int(pointer[1])))
            elif name == "CloseHandle":
                handle = int(args[0])
                if not value or handle not in handles:
                    errors.append("close_failed_or_unpaired")
                else:
                    handles.remove(handle)
            return value

    class DLL:
        """封装真实 Win32 函数，但不替换操作系统行为。"""

        def __init__(self, *args: Any, **kwargs: Any) -> None:
            self.real = original_dll(*args, **kwargs)
            self.functions: dict[str, Any] = {}

        def __getattr__(self, name: str) -> Any:
            if name not in self.functions:
                self.functions[name] = Function(name, getattr(self.real, name))
            return self.functions[name]

    with patch.object(windows_job.ctypes, "WinDLL", DLL):
        try:
            process = WindowsJobProcess([sys.executable, "-B", "-c", "pass"], cwd)
        except OSError:
            pass
        else:
            process.close()
            raise AssertionError("Failure injection was not exercised")
    assert reached == [failure], reached
    assert not handles, (failure, len(handles))
    assert not errors, errors
    return {"injected_boundary": failure, "all_acquired_handles_paired_closed": True}


def _build_parser() -> argparse.ArgumentParser:
    """构建离线探测的显式路径参数解析器。"""
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-directory", required=True)
    parser.add_argument("--framework-root", required=True)
    return parser


def main() -> None:
    """在注入的目录下运行句柄与授权证明检查，不进行网络访问。"""
    args = _build_parser().parse_args()
    directory = Path(args.run_directory)
    framework_root = Path(args.framework_root)
    if not directory.is_absolute() or not directory.is_dir():
        raise ValueError("run_directory must be an existing absolute directory")
    results = [
        handle_failure_case(name, cwd=framework_root)
        for name in (
            "CreateJobObjectW",
            "SetInformationJobObject",
            "CreateFileW",
            "CreateProcessW",
            "AssignProcessToJobObject",
            "ResumeThread",
        )
    ]
    valid = {
        "request_shape_valid": True,
        "status": 200,
        "business_error": False,
        "gateway_url_present": True,
        "token_generation": 7,
    }
    assert discovery_authentication_proved([valid], 7, 7)
    assert not discovery_authentication_proved(
        [{**valid, "request_shape_valid": False}], 7, 7
    )
    assert not discovery_authentication_proved([valid], 8, 8)
    report = {
        "status": "passed",
        "scope": "remaining_offline_safety_gates_only",
        "real_network": False,
        "credentials_read": False,
        "failure_handle_pairing": results,
        "actual_authorization_header_required": True,
        "wrong_generation_rejected": True,
        "not_live_A_B_C_acceptance": True,
        "independent_security_review_performed": False,
    }
    evidence = directory / ("offline-handles-" + uuid4().hex)
    evidence.mkdir()
    (evidence / "handle-failure-evidence.json").write_text(
        json.dumps(report, indent=2) + "\n", encoding="utf-8"
    )
    print(json.dumps({**report, "evidence_directory": str(evidence)}))


__all__ = ["discovery_authentication_proved", "handle_failure_case", "main"]


if __name__ == "__main__":
    main()
