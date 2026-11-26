"""用于可移植问题 2 运行器的独立硬截止时间监督器。"""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .bootstrap import (
    attempt_exists,
    claim_marker,
    require_directory,
    require_framework_root,
    require_plugin_root,
    validate_credential_argument,
)
from .policy import followup_valid_limits
from .windows_job import WindowsJobProcess


def enforce_deadline(
    process: Any,
    start: float,
    maximum: float,
    *,
    progress_path: Path,
    clock: Any = time.monotonic,
    pause: Any = time.sleep,
) -> dict[str, Any]:
    """独立于 asyncio 取消机制，终止整个子进程作业。"""
    observed_soak = False
    while process.poll() is None:
        elapsed = clock() - start
        if elapsed >= maximum - 10:
            process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=4)
            return {
                "forced_termination": True,
                "elapsed_seconds": round(clock() - start, 3),
                "child_exit_code": process.returncode,
                "real_unload_proven": False,
            }
        if not observed_soak:
            try:
                current = json.loads(Path(progress_path).read_text(encoding="utf-8"))
                if current.get("phase") == "continuous_soak":
                    print('{"event":"REAL_SOAK_STARTED_UNDER_HARD_DEADLINE"}', flush=True)
                    observed_soak = True
            except (OSError, ValueError):
                pass
        pause(1)
    return {
        "forced_termination": False,
        "elapsed_seconds": round(clock() - start, 3),
        "child_exit_code": process.returncode,
    }


def _build_parser() -> argparse.ArgumentParser:
    """构建显式路径监督器参数解析器。"""
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-directory", required=True)
    parser.add_argument("--framework-root", required=True)
    parser.add_argument("--plugin-root", required=True)
    parser.add_argument("--credential-copy", default=None)
    parser.add_argument("--max-seconds", type=int, default=21600)
    parser.add_argument("--min-soak-seconds", type=int, default=14400)
    parser.add_argument("--wss-budget", type=int, default=32)
    parser.add_argument("--discovery-budget", type=int, default=40)
    parser.add_argument("--token-budget", type=int, default=24)
    return parser


def main() -> int:
    """使用固定运行目录和独立硬截止时间启动一个子进程。"""
    args = _build_parser().parse_args()
    # 在验证或接触任何路径前，拒绝任意凭据路径。
    raw_run_directory = Path(args.run_directory)
    try:
        credential = validate_credential_argument(args.credential_copy, raw_run_directory)
    except ValueError:
        raise SystemExit(2) from None
    run_directory = require_directory(raw_run_directory)
    framework_root = require_framework_root(Path(args.framework_root))
    plugin_root = require_plugin_root(Path(args.plugin_root))
    if not followup_valid_limits(
        args.min_soak_seconds,
        args.max_seconds,
        args.wss_budget,
        args.discovery_budget,
        args.token_budget,
    ):
        print('{"event":"REFUSED_UNAPPROVED_LIMITS"}')
        return 2
    if attempt_exists(run_directory, supervisor=True):
        print('{"event":"REFUSED_EXISTING_ATTEMPT"}')
        return 2
    marker = run_directory / "supervisor-started.json"
    claim_marker(
        marker,
        {
            "started_at": datetime.now(timezone.utc).isoformat(),
            "authorized_maximum_seconds": args.max_seconds,
            "child_command_contains_credentials": False,
        },
    )
    start = time.monotonic()
    record: dict[str, Any] = {
        "started_at": datetime.now(timezone.utc).isoformat(),
        "authorized_maximum_seconds": args.max_seconds,
        "child_command_contains_credentials": False,
    }
    bootstrap_code = (
        "import runpy,sys;"
        f"sys.path[:0]=[{str(framework_root)!r},{str(plugin_root)!r}];"
        "runpy.run_module('tools.acceptance.problem2.live_runner', run_name='__main__')"
    )
    command = [
        sys.executable,
        "-B",
        "-X",
        "utf8",
        "-c",
        bootstrap_code,
        "problem2-live-runner",
        "--run-directory",
        str(run_directory),
        "--framework-root",
        str(framework_root),
        "--plugin-root",
        str(plugin_root),
        "--max-seconds",
        str(args.max_seconds),
        "--min-soak-seconds",
        str(args.min_soak_seconds),
        "--wss-budget",
        str(args.wss_budget),
        "--discovery-budget",
        str(args.discovery_budget),
        "--token-budget",
        str(args.token_budget),
    ]
    process: Any = None
    try:
        process = WindowsJobProcess(command, cwd=framework_root)
        print('{"event":"PROBLEM2_CHILD_STARTED_WITH_INDEPENDENT_HARD_DEADLINE"}', flush=True)
        record.update(
            enforce_deadline(
                process,
                start,
                args.max_seconds,
                progress_path=run_directory / "progress.json",
            )
        )
        output, _ = process.communicate(timeout=1)
        milestones = []
        for line in output.splitlines():
            try:
                value = json.loads(line)
            except ValueError:
                continue
            event = value.get("event") if isinstance(value, dict) else None
            if event in {
                "SOAK_RUNNING_NO_BUSINESS_MESSAGES",
                "PROBLEM2_RUN_FINISHED",
                "REFUSED_EXISTING_ATTEMPT_NO_AUTOMATIC_RERUN",
                "REFUSED_UNAPPROVED_LIMITS",
            }:
                milestones.append(event)
        record["child_milestones"] = milestones
    except BaseException as error:
        record["supervisor_error_type"] = type(error).__name__
    finally:
        if process is not None:
            try:
                if process.active_processes() > 0:
                    process.kill()
                    process.wait(timeout=5)
                    record["forced_termination"] = True
                    record["real_unload_proven"] = False
                record["job_active_processes_after_cleanup"] = process.active_processes()
                record["job_total_processes_seen"] = process.total_processes_seen
                record["child_process_exited"] = record["job_active_processes_after_cleanup"] == 0
            except BaseException as error:
                record["job_cleanup_error_type"] = type(error).__name__
                record["child_process_exited"] = False
            finally:
                process.close()
        record["credential_copy_absent"] = not credential.exists()
        record["finished_at"] = datetime.now(timezone.utc).isoformat()
        record["elapsed_seconds"] = round(time.monotonic() - start, 3)
        record.setdefault("child_process_exited", False)
        record["within_authorized_window"] = record["elapsed_seconds"] <= args.max_seconds
        (run_directory / "supervisor-result.json").write_text(
            json.dumps(record, indent=2) + "\n", encoding="utf-8"
        )
    passed = (
        record.get("child_exit_code") == 0
        and not record.get("forced_termination")
        and record.get("credential_copy_absent")
        and record.get("child_process_exited")
        and not record.get("job_cleanup_error_type")
        and record["within_authorized_window"]
    )
    print(
        json.dumps(
            {
                "event": "PROBLEM2_SUPERVISED_RUN_FINISHED",
                "process_passed": bool(passed),
                "forced_termination": record.get("forced_termination"),
                "within_authorized_window": record["within_authorized_window"],
            }
        ),
        flush=True,
    )
    return 0 if passed else 1


__all__ = ["WindowsJobProcess", "enforce_deadline", "main"]


if __name__ == "__main__":
    raise SystemExit(main())
