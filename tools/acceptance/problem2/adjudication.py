"""供运行器和测试共享的 A/B/C 与清理判定逻辑。"""
from __future__ import annotations

import math
from typing import Any


REQUIRED_RESTART_STAGES = (
    "initial_start",
    "initial_start_unload",
    "quick_restart",
    "quick_restart_unload",
    "paced_restart",
)
C_PHASES = (
    "initial_start",
    "initial_start_unload",
    "quick_restart",
    "quick_restart_unload",
    "paced_restart_wait",
    "paced_restart",
)


def _stage_rows(report: dict[str, Any], name: str) -> list[dict[str, Any]]:
    """仅返回某个生命周期阶段中以映射形式表示的记录。"""
    return [
        row for row in report.get("stages", []) if isinstance(row, dict) and row.get("name") == name
    ]


def restart_stage_failures(report: dict[str, Any]) -> list[str]:
    """查找缺失或失败的必需 C 生命周期阶段。"""
    return [
        name
        for name in REQUIRED_RESTART_STAGES
        if len(_stage_rows(report, name)) != 1 or _stage_rows(report, name)[0].get("passed") is not True
    ]


def adjudicate_c(report: dict[str, Any], *, max_gateway_inflight: int) -> dict[str, Any]:
    """构建 C 对比结果，不修改报告或读取文件。"""
    discovery = [
        row for row in report.get("http", [])
        if isinstance(row, dict) and row.get("kind") == "discovery"
    ]
    all400 = [row for row in discovery if row.get("status") == 400]
    bad400 = [
        row for row in all400
        if row.get("phase") in {"quick_restart", "paced_restart"}
    ]
    quick_calls = [row for row in discovery if row.get("phase") == "quick_restart"]
    paced_calls = [row for row in discovery if row.get("phase") == "paced_restart"]
    failed = restart_stage_failures(report)
    no_overlapping_discovery = type(max_gateway_inflight) is int and max_gateway_inflight == 1
    quick_valid = len(quick_calls) == 1 and type(quick_calls[0].get("status")) is int and quick_calls[0]["status"] in {200, 400}
    paced_valid = len(paced_calls) == 1 and type(paced_calls[0].get("status")) is int and paced_calls[0]["status"] in {200, 400}
    shutdowns = report.get("shutdowns")
    comparison = (
        quick_valid and paced_valid and isinstance(shutdowns, list)
        and len(shutdowns) >= 2 and no_overlapping_discovery
    )
    if failed:
        conclusion = "restart_lifecycle_failed_requires_review"
    elif not comparison:
        conclusion = "comparison_not_completed"
    elif bad400:
        conclusion = "still_undetermined_review_numeric_evidence"
    else:
        conclusion = "not_reproduced_in_bounded_comparison"
    return {
        "lifecycle_stages_passed": not failed,
        "failed_or_missing_restart_stages": failed,
        "comparison_performed": comparison,
        "reproduced": bool(bad400),
        "other_phase_http400": [
            row for row in all400
            if row.get("phase") not in {"quick_restart", "paced_restart"}
        ],
        "conclusion": conclusion,
        "historical_root_cause_confirmed": False,
        "quick_discovery": quick_calls,
        "paced_discovery": paced_calls,
        "no_overlapping_discovery": no_overlapping_discovery,
        "same_code_and_config": report.get("source_unchanged_during_run") is True,
        "rate_limit_not_inferred_from_http400_alone": True,
        "rate_limit_not_inferred_from_op9_alone": True,
        "http400_fixed_claimed": False,
    }


def adjudicate_a(report: dict[str, Any]) -> str:
    """对自然刷新证据分类，不为缺失的观测结果计分。"""
    return "passed" if report.get("natural_refresh_proof_count", 0) >= 2 else "observation_target_not_reached"


def adjudicate_b(report: dict[str, Any], *, minimum_soak_seconds: int) -> str:
    """仅在样本完整且汇总一致、达到时长并通过资源检查后判定稳定性。"""
    trend = report.get("resource_trend")
    signals = report.get("signals")
    samples = report.get("samples")
    if not isinstance(trend, dict) or not isinstance(signals, dict) or not isinstance(samples, list):
        return "requires_review_or_duration_not_reached"
    if any(not isinstance(sample, dict) for sample in samples):
        return "requires_review_or_duration_not_reached"
    steady_samples = [
        sample for sample in samples
        if type(sample.get("soak_seconds")) in (int, float)
        and math.isfinite(sample["soak_seconds"])
        and sample["soak_seconds"] >= 900
    ]
    reported_steady = trend.get("steady_samples")
    rss = trend.get("rss_bytes")
    stable = (
        type(report.get("soak_seconds")) in (int, float)
        and math.isfinite(report["soak_seconds"])
        and report["soak_seconds"] >= minimum_soak_seconds
        and type(signals.get("heartbeat_ack")) is int
        and signals["heartbeat_ack"] > 0
        and type(reported_steady) is int
        and reported_steady == len(steady_samples)
        and len(steady_samples) >= 60
        and isinstance(rss, dict)
        and rss.get("available") is True
        and trend.get("review_required") is False
        and all(
            sample.get("health_monitor_alive") is True
            and type(sample.get("unhealthy_seconds")) in (int, float)
            and math.isfinite(sample["unhealthy_seconds"])
            and sample["unhealthy_seconds"] <= 120
            and sample.get("token_valid") is True
            and (
                sample.get("ack_age_seconds") is None
                or (
                    type(sample.get("ack_age_seconds")) in (int, float)
                    and math.isfinite(sample["ack_age_seconds"])
                    and sample["ack_age_seconds"] < 180
                )
            )
            for sample in steady_samples
        )
    )
    return "passed_within_observed_window" if stable else "requires_review_or_duration_not_reached"


def adjudicate_cleanup(report: dict[str, Any], *, before_forced: int) -> bool:
    """返回所有受管资源和源完整性检查是否均已通过。"""
    return (
        report.get("real_adapter_unload_clean") is True
        and before_forced == 0
        and report.get("all_http_clients_closed") is True
        and report.get("all_http_transports_closed") is True
        and report.get("transport_safety_close_needed") is not True
        and report.get("all_wss_closed") is True
        and report.get("source_unchanged_during_run") is True
    )


def adjudicate_status(
    report: dict[str, Any],
    *,
    minimum_soak_seconds: int,
    max_gateway_inflight: int,
    before_forced: int,
) -> dict[str, Any]:
    """应用共享的 A/B/C 与清理规则；A 或 B 不会掩盖 C。"""
    a = adjudicate_a(report)
    b = adjudicate_b(report, minimum_soak_seconds=minimum_soak_seconds)
    c = adjudicate_c(report, max_gateway_inflight=max_gateway_inflight)
    cleanup_failed = not adjudicate_cleanup(report, before_forced=before_forced)
    status = "passed" if a == "passed" and b == "passed_within_observed_window" else "incomplete"
    if cleanup_failed:
        status = "failed"
    elif (
        c["reproduced"]
        or c["other_phase_http400"]
        or c["failed_or_missing_restart_stages"]
        or not c["comparison_performed"]
    ):
        if status == "passed":
            status = "requires_c_review"
    return {
        "A_natural_refresh": a,
        "B_stability": b,
        "C_quick_restart_400": c,
        "cleanup_failed": cleanup_failed,
        "status": status,
    }


def build_phase_evidence(report: dict[str, Any]) -> dict[str, dict[str, list[dict[str, Any]]]]:
    """仅使用有界报告记录构建按阶段索引的证据。"""
    return {
        phase: {
            "stages": [
                row for row in report.get("stages", [])
                if isinstance(row, dict) and row.get("name") == phase
            ],
            "http": [
                row for row in report.get("http", [])
                if isinstance(row, dict) and row.get("phase") == phase
            ],
            "wss_attempts": [
                row for row in report.get("wss_attempts", [])
                if isinstance(row, dict) and row.get("phase") == phase
            ],
            "protocol": [
                row for row in report.get("protocol", [])
                if isinstance(row, dict) and row.get("phase") == phase
            ],
        }
        for phase in C_PHASES
    }


__all__ = [
    "C_PHASES",
    "REQUIRED_RESTART_STAGES",
    "adjudicate_a",
    "adjudicate_b",
    "adjudicate_c",
    "adjudicate_cleanup",
    "adjudicate_status",
    "build_phase_evidence",
    "restart_stage_failures",
]
