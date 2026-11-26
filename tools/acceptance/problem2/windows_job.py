"""延迟初始化原生平台接口的 Windows Job Object 进程树。"""
from __future__ import annotations

import ctypes
import subprocess
import sys
import time
from pathlib import Path
from typing import Any


class WindowsJobProcess:
    """将挂起的根进程分配到关闭时终止进程的 Windows Job Object。"""

    def __init__(self, command: list[str], cwd: Path) -> None:
        """仅在显式使用此运行时路径时创建进程树。"""
        if sys.platform != "win32":
            raise RuntimeError("This acceptance supervisor requires Windows Job Objects")
        from ctypes import wintypes as w

        class Security(ctypes.Structure):
            """包含可继承 NUL 句柄的 SECURITY_ATTRIBUTES。"""

            _fields_ = [
                ("nLength", w.DWORD),
                ("lpSecurityDescriptor", ctypes.c_void_p),
                ("bInheritHandle", w.BOOL),
            ]

        class Startup(ctypes.Structure):
            """原生 STARTUPINFOW 布局。"""

            _fields_ = [
                ("cb", w.DWORD),
                ("lpReserved", w.LPWSTR),
                ("lpDesktop", w.LPWSTR),
                ("lpTitle", w.LPWSTR),
            ] + [
                (name, w.DWORD)
                for name in (
                    "dwX",
                    "dwY",
                    "dwXSize",
                    "dwYSize",
                    "dwXCountChars",
                    "dwYCountChars",
                    "dwFillAttribute",
                    "dwFlags",
                )
            ] + [
                ("wShowWindow", w.WORD),
                ("cbReserved2", w.WORD),
                ("lpReserved2", ctypes.POINTER(w.BYTE)),
                ("hStdInput", w.HANDLE),
                ("hStdOutput", w.HANDLE),
                ("hStdError", w.HANDLE),
            ]

        class ProcessInfo(ctypes.Structure):
            """原生 PROCESS_INFORMATION 布局。"""

            _fields_ = [
                ("hProcess", w.HANDLE),
                ("hThread", w.HANDLE),
                ("dwProcessId", w.DWORD),
                ("dwThreadId", w.DWORD),
            ]

        class BasicLimit(ctypes.Structure):
            """原生 JOBOBJECT_BASIC_LIMIT_INFORMATION 布局。"""

            _fields_ = [
                ("PerProcessUserTimeLimit", ctypes.c_longlong),
                ("PerJobUserTimeLimit", ctypes.c_longlong),
                ("LimitFlags", w.DWORD),
                ("MinimumWorkingSetSize", ctypes.c_size_t),
                ("MaximumWorkingSetSize", ctypes.c_size_t),
                ("ActiveProcessLimit", w.DWORD),
                ("Affinity", ctypes.c_size_t),
                ("PriorityClass", w.DWORD),
                ("SchedulingClass", w.DWORD),
            ]

        class IO(ctypes.Structure):
            """原生 IO_COUNTERS 布局。"""

            _fields_ = [
                (name, ctypes.c_ulonglong)
                for name in (
                    "ReadOperationCount",
                    "WriteOperationCount",
                    "OtherOperationCount",
                    "ReadTransferCount",
                    "WriteTransferCount",
                    "OtherTransferCount",
                )
            ]

        class Limits(ctypes.Structure):
            """原生 JOBOBJECT_EXTENDED_LIMIT_INFORMATION 布局。"""

            _fields_ = [
                ("BasicLimitInformation", BasicLimit),
                ("IoInfo", IO),
            ] + [
                (name, ctypes.c_size_t)
                for name in (
                    "ProcessMemoryLimit",
                    "JobMemoryLimit",
                    "PeakProcessMemoryUsed",
                    "PeakJobMemoryUsed",
                )
            ]

        class Accounting(ctypes.Structure):
            """基本计费信息包含所有活动的后代进程。"""

            _fields_ = [
                (name, ctypes.c_longlong)
                for name in (
                    "TotalUserTime",
                    "TotalKernelTime",
                    "ThisPeriodTotalUserTime",
                    "ThisPeriodTotalKernelTime",
                )
            ] + [
                (name, w.DWORD)
                for name in (
                    "TotalPageFaultCount",
                    "TotalProcesses",
                    "ActiveProcesses",
                    "TotalTerminatedProcesses",
                )
            ]

        kernel = ctypes.WinDLL("kernel32", use_last_error=True)
        signatures = {
            "CreateJobObjectW": ([ctypes.c_void_p, w.LPCWSTR], w.HANDLE),
            "SetInformationJobObject": ([w.HANDLE, ctypes.c_int, ctypes.c_void_p, w.DWORD], w.BOOL),
            "QueryInformationJobObject": ([w.HANDLE, ctypes.c_int, ctypes.c_void_p, w.DWORD, ctypes.c_void_p], w.BOOL),
            "AssignProcessToJobObject": ([w.HANDLE, w.HANDLE], w.BOOL),
            "CreateFileW": ([w.LPCWSTR, w.DWORD, w.DWORD, ctypes.c_void_p, w.DWORD, w.DWORD, w.HANDLE], w.HANDLE),
            "CreateProcessW": ([w.LPCWSTR, w.LPWSTR, ctypes.c_void_p, ctypes.c_void_p, w.BOOL, w.DWORD, ctypes.c_void_p, w.LPCWSTR, ctypes.c_void_p, ctypes.c_void_p], w.BOOL),
            "ResumeThread": ([w.HANDLE], w.DWORD),
            "GetExitCodeProcess": ([w.HANDLE, ctypes.POINTER(w.DWORD)], w.BOOL),
            "TerminateProcess": ([w.HANDLE, w.UINT], w.BOOL),
            "TerminateJobObject": ([w.HANDLE, w.UINT], w.BOOL),
            "WaitForSingleObject": ([w.HANDLE, w.DWORD], w.DWORD),
            "CloseHandle": ([w.HANDLE], w.BOOL),
        }
        for name, (arguments, result) in signatures.items():
            function = getattr(kernel, name)
            function.argtypes, function.restype = arguments, result
        self.kernel, self.Accounting = kernel, Accounting
        self._job: Any = None
        self._process: Any = None
        self.returncode: int | None = None
        self.pid: int | None = None
        self.total_processes_seen = 0
        null: Any = None
        info = ProcessInfo()
        try:
            self._job = kernel.CreateJobObjectW(None, None)
            if not self._job:
                raise OSError("Job creation failed")
            limits = Limits()
            limits.BasicLimitInformation.LimitFlags = 0x2000
            if not kernel.SetInformationJobObject(
                self._job, 9, ctypes.byref(limits), ctypes.sizeof(limits)
            ):
                raise OSError("Job limit setup failed")
            security = Security(ctypes.sizeof(Security), None, True)
            null = kernel.CreateFileW(
                "NUL", 0xC0000000, 3, ctypes.byref(security), 3, 0x80, None
            )
            if not null or null == ctypes.c_void_p(-1).value:
                raise OSError("NUL handle setup failed")
            startup = Startup()
            startup.cb, startup.dwFlags = ctypes.sizeof(startup), 0x100
            startup.hStdInput = startup.hStdOutput = startup.hStdError = null
            text = ctypes.create_unicode_buffer(subprocess.list2cmdline(command))
            if not kernel.CreateProcessW(
                command[0],
                text,
                None,
                None,
                True,
                0x08000004,
                None,
                str(cwd),
                ctypes.byref(startup),
                ctypes.byref(info),
            ):
                raise OSError("Suspended process creation failed")
            self._process, self.pid = info.hProcess, info.dwProcessId
            if not kernel.AssignProcessToJobObject(self._job, self._process):
                raise OSError("Job assignment failed before resume")
            if kernel.ResumeThread(info.hThread) == 0xFFFFFFFF:
                raise OSError("Process resume failed")
        except BaseException:
            if self._process:
                kernel.TerminateProcess(self._process, 1)
                kernel.WaitForSingleObject(self._process, 5000)
            self.close()
            raise
        finally:
            if info.hThread:
                kernel.CloseHandle(info.hThread)
            if null and null != ctypes.c_void_p(-1).value:
                kernel.CloseHandle(null)

    def active_processes(self) -> int:
        """查询整个作业中的活动后代进程数。"""
        data = self.Accounting()
        if not self.kernel.QueryInformationJobObject(
            self._job, 1, ctypes.byref(data), ctypes.sizeof(data), None
        ):
            raise OSError("Job accounting query failed")
        self.total_processes_seen = max(self.total_processes_seen, data.TotalProcesses)
        return data.ActiveProcesses

    def poll(self) -> int | None:
        """只要仍有后代进程活动，就将进程树视为运行中。"""
        from ctypes import wintypes as w

        if self.active_processes():
            return None
        code = w.DWORD()
        if not self.kernel.GetExitCodeProcess(self._process, ctypes.byref(code)):
            raise OSError("Process exit query failed")
        self.returncode = int(code.value)
        return self.returncode

    def terminate(self) -> None:
        """终止 Job Object 中的所有进程。"""
        if not self.kernel.TerminateJobObject(self._job, 1):
            raise OSError("Job termination failed")

    def kill(self) -> None:
        """终止完整的进程树。"""
        self.terminate()

    def wait(self, timeout: float) -> int:
        """等待整个作业中的活动进程数归零，而不只等待启动器句柄。"""
        end = time.monotonic() + timeout
        while self.poll() is None:
            if time.monotonic() >= end:
                raise subprocess.TimeoutExpired("approved_problem2_process_tree", timeout)
            time.sleep(0.02)
        assert self.returncode is not None
        return self.returncode

    def communicate(self, timeout: float) -> tuple[str, None]:
        """不返回原始子进程诊断信息，因为子进程标准输入输出已指向 NUL。"""
        self.wait(timeout)
        return "", None

    def close(self) -> None:
        """释放 Job 和进程句柄；关闭 Job 是最后一道终止保护。"""
        if self._job:
            self.kernel.CloseHandle(self._job)
            self._job = None
        if self._process:
            self.kernel.CloseHandle(self._process)
            self._process = None


__all__ = ["WindowsJobProcess"]
