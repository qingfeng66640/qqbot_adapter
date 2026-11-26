"""Offline red/green regressions for independent Problem 2 review findings."""
from __future__ import annotations

import json
import sys
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any

import pytest
from websockets.frames import CloseCode
from websockets.protocol import Protocol, Side, State

from tools.acceptance.problem2 import adjudication
from tools.acceptance.problem2 import live_runner as canonical_runner
from tools.acceptance.problem2 import problem2_followup_policy as policy

PLUGIN_ROOT = Path(__file__).resolve().parents[1]
FRAMEWORK_ROOT = PLUGIN_ROOT.parents[1]
sys.path[:] = [
    str(FRAMEWORK_ROOT),
    *(entry for entry in sys.path if entry not in {"", str(PLUGIN_ROOT)}),
]
CANARY = "review-secret-canary-never-persist"


@pytest.fixture
def runner() -> ModuleType:
    """Return the candidate runner without calling the live network entry point."""
    return canonical_runner


@pytest.mark.parametrize("empty_close,expected", [(False, 1006), (True, 1005)])
def test_real_sans_io_close_code_survives(empty_close: bool, expected: int) -> None:
    """Websocket enum-valued close statuses remain plain numeric evidence."""
    protocol = Protocol(Side.CLIENT, state=State.OPEN)
    if empty_close:
        protocol.receive_data(bytes([0x88, 0]))
    protocol.receive_eof()
    assert isinstance(protocol.close_code, CloseCode)
    result = policy.close_code(protocol.close_code)
    assert result == expected and type(result) is int
    assert policy.close_code(True) is None
    assert policy.close_code(str(expected)) is None


@pytest.mark.parametrize("keyword", [False, True])
@pytest.mark.parametrize("failure", [False, True, "cancel"])
async def test_real_send_parameter_binding_is_transparent(
    runner: ModuleType, keyword: bool, failure: Any, tmp_path: Path
) -> None:
    """Legal message/text bindings forward once, including errors."""
    class Manager:
        """Hashable current-token owner, never serialized."""

        access_token = CANARY

    ws = SimpleNamespace()
    manager = Manager()
    report = {
        "phase": "quick_restart",
        "authorized_limits": {"max_seconds": 21600},
    }
    audit = runner.Audit(report, tmp_path, {"wss": 32, "discovery": 40, "token": 24})
    audit.adapter = SimpleNamespace(token_manager=manager, gateway=SimpleNamespace(_session_id=""))
    audit.generations[manager] = 3
    audit.socket_generations[id(ws)] = 2
    message = json.dumps({"op": 2, "d": {"token": "QQBot " + CANARY}})
    returned = object()
    error = runner.asyncio.CancelledError() if failure == "cancel" else RuntimeError("injected_send_failure")
    calls: list[Any] = []

    async def original(socket: Any, message: Any, text: bool | None = None) -> Any:
        """Match websockets parameter names without opening a socket."""
        calls.append((socket, message, text))
        if failure:
            raise error
        return returned

    forward = runner.observing_forward(original, audit.observe_send)
    arguments = (ws,) if keyword else (ws, message)
    keywords = {"message": message, "text": True} if keyword else {"text": True}
    if failure:
        with pytest.raises(type(error)) as caught:
            await forward(*arguments, **keywords)
        assert caught.value is error
    else:
        assert await forward(*arguments, **keywords) is returned
    assert len(calls) == 1 and calls[0][0] is ws and calls[0][1] is message
    assert calls[0][2] is True
    assert report["protocol"][0]["token_current"] is True
    assert report["protocol"][0]["completed"] is (not failure)
    assert CANARY not in json.dumps(report)


def final_summary(report: dict[str, Any]) -> dict[str, Any]:
    """Execute the shared pure C adjudicator rather than extracting runner AST."""
    report.update(
        adjudication.adjudicate_status(
            report,
            minimum_soak_seconds=14400,
            max_gateway_inflight=1,
            before_forced=0,
        )
    )
    return report


def steady_samples(count: int = 60) -> list[dict[str, Any]]:
    """Construct only the well-formed post-warmup samples required by B."""
    return [
        {
            "soak_seconds": 900 + index * 60,
            "health_monitor_alive": True,
            "unhealthy_seconds": 0,
            "token_valid": True,
            "ack_age_seconds": 30,
        }
        for index in range(count)
    ]


@pytest.mark.parametrize(
    "failed_stage",
    [
        "initial_start",
        "initial_start_unload",
        "quick_restart",
        "quick_restart_unload",
        "paced_restart",
        "missing_quick",
        None,
    ],
)
def test_A_B_success_cannot_hide_failed_or_missing_C_stage(failed_stage: str | None) -> None:
    """HTTP200 discovery is insufficient when required restart READY never occurs."""
    names = (
        "initial_start",
        "initial_start_unload",
        "quick_restart",
        "quick_restart_unload",
        "paced_restart",
    )
    stages = [
        {"name": name, "passed": name != failed_stage}
        for name in names
        if not (name == "quick_restart" and failed_stage == "missing_quick")
    ]
    report = {
        "status": "passed",
        "natural_refresh_proof_count": 2,
        "soak_seconds": 14400,
        "signals": {"heartbeat_ack": 1},
        "resource_trend": {
            "steady_samples": 60,
            "review_required": False,
            "rss_bytes": {"available": True},
        },
        "samples": steady_samples(),
        "http": [
            {"kind": "discovery", "phase": phase, "status": 200}
            for phase in ("quick_restart", "paced_restart")
        ],
        "stages": stages,
        "shutdowns": [{}, {}],
        "protocol": [],
        "wss_attempts": [],
        "source_unchanged_during_run": True,
        "real_adapter_unload_clean": True,
        "active_tasks_after_cleanup": 0,
        "all_http_clients_closed": True,
        "all_http_transports_closed": True,
        "all_wss_closed": True,
    }
    report = final_summary(report)
    if failed_stage is None:
        assert report["status"] == "passed"
    else:
        assert report["status"] == "requires_c_review"
        assert report["C_quick_restart_400"]["conclusion"] == "restart_lifecycle_failed_requires_review"
    assert report["A_natural_refresh"] == "passed"
    assert report["B_stability"] == "passed_within_observed_window"
    assert report["C_quick_restart_400"]["historical_root_cause_confirmed"] is False


def test_any_http400_remains_reviewable_and_cleanup_booleans_are_exact() -> None:
    """A/B success and unrelated HTTP400 cannot produce an unqualified pass."""
    report = {
        "status": "passed",
        "natural_refresh_proof_count": 2,
        "soak_seconds": 14400,
        "signals": {"heartbeat_ack": 1},
        "resource_trend": {
            "steady_samples": 60,
            "review_required": False,
            "rss_bytes": {"available": True},
        },
        "samples": steady_samples(),
        "http": [
            {"kind": "discovery", "phase": "quick_restart", "status": 200},
            {"kind": "discovery", "phase": "paced_restart", "status": 200},
            {"kind": "discovery", "phase": "initial_start", "status": 400},
        ],
        "stages": [
            {"name": name, "passed": True}
            for name in adjudication.REQUIRED_RESTART_STAGES
        ],
        "shutdowns": [{}, {}],
        "source_unchanged_during_run": True,
        "real_adapter_unload_clean": True,
        "all_http_clients_closed": True,
        "all_http_transports_closed": True,
        "all_wss_closed": True,
    }
    result = final_summary(report)
    assert result["status"] == "requires_c_review"
    assert result["C_quick_restart_400"]["other_phase_http400"]
    assert adjudication.adjudicate_cleanup(result, before_forced=0)
    result["all_wss_closed"] = "true"
    assert not adjudication.adjudicate_cleanup(result, before_forced=0)


def test_B_rejects_missing_or_inconsistent_sample_evidence() -> None:
    """B requires at least 60 real steady samples matching the aggregate count."""
    malformed = steady_samples()
    malformed[-1]["soak_seconds"] = 899
    cases = [
        ([], 60),
        (steady_samples(59), 60),
        (steady_samples(), 59),
        (malformed, 60),
    ]
    for samples, reported_count in cases:
        report = {
            "soak_seconds": 14400,
            "signals": {"heartbeat_ack": 1},
            "resource_trend": {
                "steady_samples": reported_count,
                "review_required": False,
                "rss_bytes": {"available": True},
            },
            "samples": samples,
        }
        assert adjudication.adjudicate_b(report, minimum_soak_seconds=14400) == (
            "requires_review_or_duration_not_reached"
        )


def test_C_rejects_overlapping_or_failed_discovery_comparison() -> None:
    """A C conclusion needs nonoverlapping, successful-or-400 bounded requests."""
    base = {
        "stages": [{"name": name, "passed": True} for name in adjudication.REQUIRED_RESTART_STAGES],
        "shutdowns": [{}, {}],
    }
    report = {
        **base,
        "http": [
            {"kind": "discovery", "phase": "quick_restart", "status": 200},
            {"kind": "discovery", "phase": "paced_restart", "status": 200},
        ],
    }
    overlapping = adjudication.adjudicate_c(report, max_gateway_inflight=2)
    assert overlapping["no_overlapping_discovery"] is False
    assert overlapping["comparison_performed"] is False
    assert overlapping["conclusion"] == "comparison_not_completed"

    failed_request = {
        **base,
        "http": [
            {"kind": "discovery", "phase": "quick_restart", "status": 500},
            {"kind": "discovery", "phase": "paced_restart", "status": 200},
        ],
    }
    failed = adjudication.adjudicate_c(failed_request, max_gateway_inflight=1)
    assert failed["comparison_performed"] is False
    assert failed["conclusion"] == "comparison_not_completed"


def test_overlapping_successful_C_discoveries_cannot_pass_overall_status() -> None:
    """An otherwise successful A/B report still requires C review if C overlapped."""
    report = {
        "status": "passed",
        "natural_refresh_proof_count": 2,
        "soak_seconds": 14400,
        "signals": {"heartbeat_ack": 1},
        "resource_trend": {
            "steady_samples": 60,
            "review_required": False,
            "rss_bytes": {"available": True},
        },
        "samples": steady_samples(),
        "http": [
            {"kind": "discovery", "phase": "quick_restart", "status": 200},
            {"kind": "discovery", "phase": "paced_restart", "status": 200},
        ],
        "stages": [{"name": name, "passed": True} for name in adjudication.REQUIRED_RESTART_STAGES],
        "shutdowns": [{}, {}],
        "source_unchanged_during_run": True,
        "real_adapter_unload_clean": True,
        "all_http_clients_closed": True,
        "all_http_transports_closed": True,
        "all_wss_closed": True,
    }
    result = adjudication.adjudicate_status(
        report, minimum_soak_seconds=14400, max_gateway_inflight=2, before_forced=0,
    )
    assert result["A_natural_refresh"] == "passed"
    assert result["B_stability"] == "passed_within_observed_window"
    assert result["status"] == "requires_c_review"
    assert result["C_quick_restart_400"]["comparison_performed"] is False


@pytest.mark.parametrize("boundary", ["audit", "payload_patch"])
async def test_setup_failure_restores_earlier_patches_and_owned_manager(
    runner: ModuleType,
    monkeypatch: pytest.MonkeyPatch,
    boundary: str,
    tmp_path: Path,
) -> None:
    """Setup faults use one outer rollback from the first owned resource."""
    calls: list[str] = []

    class Owned:
        """No threads or processes are created by this failure-only fixture."""

        def __init__(self, process_workers: int) -> None:
            """Accept the real manager constructor contract."""
            assert process_workers == 1

        def cleanup_tasks(self) -> None:
            """Record failure-path reclamation."""
            calls.append("cleanup_tasks")

        def shutdown_process_pool(self, *, wait: bool, cancel_futures: bool) -> None:
            """Record pool shutdown without creating an executor."""
            assert wait and cancel_futures
            calls.append("shutdown_process_pool")

    async def original(*args: Any, **kwargs: Any) -> None:
        """Never run a gateway listener or payload on this setup fixture."""

    class FailingMeta(type):
        """Reject only installation of the payload observer."""

        def __setattr__(cls, name: str, value: Any) -> None:
            """Fail before the lifecycle guard to reproduce the reviewed defect."""
            if name == "_handle_payload" and value is not original:
                raise RuntimeError("injected_setup_failure")
            super().__setattr__(name, value)

    class FakeGateway(metaclass=FailingMeta):
        """Minimal class for observer-install failure."""

        _listen_loop = original
        _handle_payload = original

    def stub_package(name: str, path: Path) -> ModuleType:
        """Provide only import namespaces needed before the injected failure."""
        module = ModuleType(name)
        module.__path__ = [str(path)]
        monkeypatch.setitem(sys.modules, name, module)
        return module

    stub_package("src", FRAMEWORK_ROOT / "src")
    stub_package("src.kernel", FRAMEWORK_ROOT / "src" / "kernel")
    stub_package("src.core", FRAMEWORK_ROOT / "src" / "core")
    stub_package("src.core.components", FRAMEWORK_ROOT / "src" / "core" / "components")
    stub_package(
        "src.core.components.base",
        FRAMEWORK_ROOT / "src" / "core" / "components" / "base",
    )
    concurrency = ModuleType("src.kernel.concurrency")
    concurrency.TaskManager = Owned
    monkeypatch.setitem(sys.modules, "src.kernel.concurrency", concurrency)
    base = ModuleType("src.core.components.base.adapter")
    base.get_task_manager = lambda: None
    monkeypatch.setitem(sys.modules, "src.core.components.base.adapter", base)

    stub_package("plugins", FRAMEWORK_ROOT / "plugins")
    stub_package("plugins.qqbot_adapter", PLUGIN_ROOT)
    stub_package("plugins.qqbot_adapter.src", PLUGIN_ROOT / "src")
    plugin_module = ModuleType("plugins.qqbot_adapter.plugin")
    plugin_module.logger = object()
    plugin_module.get_task_manager = lambda: None
    monkeypatch.setitem(sys.modules, "plugins.qqbot_adapter.plugin", plugin_module)
    gateway = ModuleType("plugins.qqbot_adapter.src.gateway")
    gateway.GatewayConnection = FakeGateway
    gateway.websockets = SimpleNamespace(connect=original)
    monkeypatch.setitem(sys.modules, "plugins.qqbot_adapter.src.gateway", gateway)

    class TokenManager:
        """Import-only token owner for the setup-failure boundary."""

        async def fetch_token(self) -> str:
            """Never run because setup fails before network work."""
            raise AssertionError("offline_setup_must_not_fetch_token")

    token_module = ModuleType("plugins.qqbot_adapter.src.token_manager")
    token_module.TokenManager = TokenManager
    monkeypatch.setitem(sys.modules, "plugins.qqbot_adapter.src.token_manager", token_module)
    monkeypatch.setitem(
        sys.modules,
        "plugins.qqbot_adapter.config",
        ModuleType("plugins.qqbot_adapter.config"),
    )

    def fail_audit(*args: Any, **kwargs: Any) -> None:
        """Exercise the first failure after ownership acquisition."""
        raise RuntimeError("injected_setup_failure")

    monkeypatch.setattr(concurrency, "TaskManager", Owned)
    monkeypatch.setattr(gateway, "GatewayConnection", FakeGateway)
    if boundary == "audit":
        monkeypatch.setattr(runner, "Audit", fail_audit)
    snapshots = [
        (module, name, getattr(module, name))
        for key, module in list(sys.modules.items())
        if key == "plugins.qqbot_adapter" or key.startswith("plugins.qqbot_adapter.")
        for name in ("logger", "get_task_manager")
        if hasattr(module, name)
    ]
    snapshots.append((base, "get_task_manager", base.get_task_manager))
    credentials = {"app_id": "offline-app", "app_secret": CANARY}
    report = {"phase": "initialize", "authorized_limits": {"max_seconds": 21600}}
    options = SimpleNamespace(token_budget=24, discovery_budget=40, wss_budget=32)
    try:
        with pytest.raises(RuntimeError, match="injected_setup_failure"):
            await runner.exercise(
                credentials,
                report,
                options,
                run_directory=tmp_path,
                plugin_root=PLUGIN_ROOT,
                framework_root=FRAMEWORK_ROOT,
            )
        restored = all(getattr(module, name) is value for module, name, value in snapshots)
    finally:
        for module, name, value in snapshots:
            setattr(module, name, value)
    assert restored
    assert calls == ["cleanup_tasks", "shutdown_process_pool"]
    assert credentials == {}
