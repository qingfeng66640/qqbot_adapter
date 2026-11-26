"""Offline follow-up policy and transparent observer regressions."""
from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any

import pytest

from tools.acceptance.problem2 import bootstrap
from tools.acceptance.problem2 import live_runner as canonical_runner
from tools.acceptance.problem2 import observer
from tools.acceptance.problem2 import problem2_followup_policy as policy
from tools.acceptance.problem2 import problem2_live_policy as canonical
from tools.acceptance.problem2 import supervise as canonical_supervisor

PLUGIN_ROOT = Path(__file__).resolve().parents[1]
FRAMEWORK_ROOT = PLUGIN_ROOT.parents[1]
sys.path[:] = [
    str(FRAMEWORK_ROOT),
    *(entry for entry in sys.path if entry not in {"", str(PLUGIN_ROOT)}),
]
CANARY = "secret-canary-never-persist"
CONTEXT = {
    "phase": "quick_restart",
    "t": 1.25,
    "phase_t": 0.25,
    "wss_generation": 2,
    "token_generation": 3,
    "has_session": True,
}


def test_support_modules_import_from_the_selected_plugin_copy() -> None:
    """Policy, runner and supervisor must share this test's candidate root."""
    modules = (canonical_runner, canonical_supervisor, policy, canonical, observer)
    for module in modules:
        assert Path(module.__file__).resolve().is_relative_to(PLUGIN_ROOT)


@pytest.fixture
def runner() -> ModuleType:
    """Return the tracked candidate runner without calling its live entry point."""
    return canonical_runner


@pytest.fixture
def supervisor() -> ModuleType:
    """Return the tracked independent supervisor without launching a child."""
    return canonical_supervisor


def test_canonical_helpers_are_reused_without_a_fork() -> None:
    """Follow-up totals are new while numeric, rate and auth logic stays canonical."""
    for name in (
        "NetworkBudget",
        "BudgetExceeded",
        "number",
        "resource_trend",
        "discovery_authentication_proved",
    ):
        assert getattr(policy, name) is getattr(canonical, name)
    assert not canonical.valid_limits(14400, 21600, 32, 40, 24)
    assert policy.valid_limits(14400, 21600, 32, 40, 24)


@pytest.mark.parametrize(
    "values",
    [
        (14400, 21600, 32, 40, 24),
        (14400, 14580, 1, 1, 1),
        (14400, 21600, 8, 10, 12),
    ],
)
def test_followup_limits_allow_only_bounded_totals(values: tuple[int, ...]) -> None:
    """Expanded totals do not change absolute or continuous time targets."""
    assert policy.valid_limits(*values)


@pytest.mark.parametrize(
    "index,value",
    [
        (0, 14399),
        (0, 21600),
        (1, 21601),
        (1, 14579),
        (2, 33),
        (3, 41),
        (4, 25),
        (2, 0),
        (3, -1),
        (4, True),
        (0, 14400.0),
        (3, "40"),
    ],
)
def test_limits_fail_closed_on_unapproved_values(index: int, value: Any) -> None:
    """Boolean, string and float lookalikes cannot authorize a run."""
    values: list[Any] = [14400, 21600, 32, 40, 24]
    values[index] = value
    assert not policy.valid_limits(*values)


@pytest.mark.parametrize("kind,total", [("wss", 32), ("discovery", 40), ("token", 24)])
def test_totals_expand_but_do_not_reset(kind: str, total: int) -> None:
    """Elapsed time never resets the total safety budget."""
    budget = policy.NetworkBudget({kind: total})
    for index in range(total):
        budget.reserve(kind, 65 * index)
    with pytest.raises(policy.BudgetExceeded):
        budget.reserve(kind, 100000)
    assert budget.counts[kind] == total


def test_discovery_rolling_window_is_unchanged_and_sticky() -> None:
    """A third discovery is refused, not delayed until it becomes permissible."""
    budget = policy.NetworkBudget({"discovery": 40})
    budget.reserve("discovery", 0)
    budget.reserve("discovery", 0.1)
    with pytest.raises(policy.BudgetExceeded):
        budget.reserve("discovery", 59.999)
    with pytest.raises(policy.BudgetExceeded):
        budget.reserve("discovery", 65)
    assert budget.counts["discovery"] == 2


@pytest.mark.parametrize(
    "remaining,expected",
    [
        (7200, 7140),
        (60, 30),
        (60.5, 1),
        (61, 1),
        (59, 29.5),
        (2, 1),
        (1.9, 1),
        (0.01, 1),
        (0, 1),
        (-1, 1),
        (True, None),
        (False, None),
        (None, None),
        ("60", None),
        (float("nan"), None),
        (float("inf"), None),
        (2**4096, None),
    ],
)
def test_expected_refresh_delay_matches_production_branches(
    remaining: Any, expected: float | None
) -> None:
    """The 60-second token branch predicts 30 seconds without changing timers."""
    assert policy.expected_refresh_delay(remaining) == expected


@pytest.mark.parametrize(
    "payload,label",
    [
        ({"op": 10}, "HELLO"),
        ({"op": 9}, "OP9"),
        ({"op": 7}, "RECONNECT"),
        ({"op": 11}, "HEARTBEAT_ACK"),
        ({"op": 1}, "HEARTBEAT"),
        ({"op": 0, "t": "READY"}, "READY"),
        ({"op": 0, "t": "RESUMED"}, "RESUMED"),
        ({"op": 0, "t": CANARY}, "DISPATCH_OTHER"),
        ({"op": 255}, "OTHER_OP"),
        ({"op": True}, "INVALID_OP"),
        ({"op": False}, "INVALID_OP"),
        ({"op": "9"}, "INVALID_OP"),
        ({"op": 256}, "INVALID_OP"),
        ({"op": -1}, "INVALID_OP"),
        (CANARY, "INVALID_OP"),
        (None, "INVALID_OP"),
    ],
)
def test_protocol_labels_are_fixed_and_bool_is_not_an_opcode(
    payload: Any, label: str
) -> None:
    """No dispatch name, noninteger op or server text survives."""
    row = policy.protocol_record(payload, direction="receive", **CONTEXT)
    assert row["label"] == label
    assert CANARY not in json.dumps(row)
    if label == "INVALID_OP":
        assert row["op"] is None


@pytest.mark.parametrize("op", [2, 6])
@pytest.mark.parametrize("matches", [True, False])
def test_actual_identify_resume_token_is_compared_without_retention(
    op: int, matches: bool
) -> None:
    """Generation metadata alone is not authentication proof."""
    payload = {
        "op": op,
        "d": {
            "token": "QQBot " + CANARY if matches else "old-token",
            "session_id": CANARY,
            "seq": 123,
            "reason": CANARY,
        },
    }
    row = policy.protocol_record(payload, direction="send", current_token=CANARY, **CONTEXT)
    assert row["token_current"] is matches
    assert row["has_session"] is True
    assert not ({"session_id", "seq", "token", "reason", "d", "t_payload"} & row.keys())
    assert CANARY not in json.dumps(row)


def test_metadata_whitelist_rejects_unbounded_values_and_strings() -> None:
    """Only fixed phase, valid generations, finite times and booleans survive."""
    row = policy.protocol_record(
        {"op": 0, "t": CANARY, "d": {"token": CANARY}, "s": CANARY},
        direction=CANARY,
        phase=CANARY,
        t=float("nan"),
        phase_t=True,
        wss_generation=True,
        token_generation=2**60,
        has_session=CANARY,
    )
    assert row == {
        "phase": "unknown",
        "t": None,
        "phase_t": None,
        "wss_generation": None,
        "token_generation": None,
        "has_session": None,
        "direction": "unknown",
        "op": 0,
        "label": "DISPATCH_OTHER",
    }


def test_protocol_labels_reject_string_subclass_directions() -> None:
    """Only an exact str may enter the fixed direction whitelist."""
    class Direction(str):
        """String subclass used to exercise exact-type filtering."""

    row = policy.protocol_record(
        {"op": 2, "d": {"token": "QQBot " + CANARY}},
        direction=Direction("send"),
        current_token=CANARY,
        **CONTEXT,
    )
    assert row["direction"] == "unknown"
    assert "token_current" not in row


@pytest.mark.parametrize(
    "value,expected",
    [
        (1000, 1000),
        (1006, 1006),
        (1015, 1015),
        (3000, 3000),
        (4999, 4999),
        (1004, None),
        (1016, None),
        (2999, None),
        (5000, None),
        (-1, None),
        (True, None),
        (1000.0, None),
        ("1000", None),
        (CANARY, None),
        (None, None),
    ],
)
def test_close_codes_are_legal_bounded_numeric_observations(
    value: Any, expected: int | None
) -> None:
    """Reserved wire values are not invented; local no-status codes remain meaningful."""
    row = policy.close_record(value, boundary="listener_exit", **CONTEXT)
    assert row["close_code"] == expected
    assert CANARY not in json.dumps(row)


@pytest.mark.parametrize("boundary", ["send", "receive", "close"])
@pytest.mark.parametrize("failure", [False, True, "cancel"])
async def test_observers_forward_once_and_preserve_identity_and_exceptions(
    runner: ModuleType, boundary: str, failure: Any
) -> None:
    """Cancellation passes unchanged; observation never edits requests."""
    request = {"op": 2, "d": {"token": "QQBot " + CANARY, "session_id": CANARY}}
    snapshot = json.dumps(request, sort_keys=True)
    result = object()
    error = asyncio.CancelledError(CANARY) if failure == "cancel" else RuntimeError(CANARY)
    calls: list[Any] = []
    rows: list[dict[str, Any]] = []

    async def original(data: Any, *, extra: Any) -> Any:
        """Record exact argument identity without serializing the report."""
        calls.append((data, extra))
        if failure:
            raise error
        return result

    def observe(data: Any, *, extra: Any) -> dict[str, Any]:
        """Build a safe row and retain no secret-bearing request object."""
        assert data is request and extra is result
        row = policy.protocol_record(data, direction="send", current_token=CANARY, **CONTEXT)
        rows.append(row)
        return row

    wrapped = (
        runner.observing_close if boundary == "close" else runner.observing_forward
    )(original, observe)
    if failure:
        with pytest.raises(type(error)) as caught:
            await wrapped(request, extra=result)
        assert caught.value is error
    else:
        assert await wrapped(request, extra=result) is result
    assert len(calls) == len(rows) == 1
    assert calls[0][0] is request and calls[0][1] is result
    assert rows[0]["completed"] is (not failure)
    assert json.dumps(request, sort_keys=True) == snapshot
    assert CANARY not in json.dumps(rows)


def test_audit_send_and_close_never_read_reason_or_persist_secrets(
    runner: ModuleType, tmp_path: Path
) -> None:
    """Exercise actual Audit sanitizers, not only pure helpers."""
    class Manager:
        """Hashable synthetic current-token owner."""

        access_token = CANARY

    class Socket:
        """Close reason trap proving the observer reads only close_code."""

        close_code = 1000

        @property
        def close_reason(self) -> str:
            """Any inspection of raw close reason is a test failure."""
            raise AssertionError(CANARY)

    report = {"phase": "quick_restart", "authorized_limits": {"max_seconds": 21600}}
    audit = runner.Audit(report, tmp_path, {"wss": 32, "discovery": 40, "token": 24})
    manager, ws = Manager(), Socket()
    gateway = SimpleNamespace(_ws=ws, _session_id=CANARY)
    audit.adapter = SimpleNamespace(token_manager=manager, gateway=gateway)
    audit.generations[manager] = 3
    audit.socket_generations[id(ws)] = 2
    row = audit.observe_send(
        ws,
        json.dumps({"op": 6, "d": {"token": "QQBot " + CANARY, "seq": 555, "session_id": CANARY}}),
    )
    assert row["token_current"] and row["wss_generation"] == 2
    assert audit.observe_send(ws, CANARY)["label"] == "INVALID_OP"
    assert audit.observe_close(ws)["close_code"] == 1000
    assert audit.observe_payload(gateway, {"op": 9, "d": CANARY})["label"] == "OP9"
    assert CANARY not in json.dumps(report)
    assert report["controlled_recovery_executed"] is False
    assert report["manual_reconnect_executed"] is False
    assert "historical_evidence_not_repeated" in report["prior_evidence_not_repeated"]["manual_reconnect"]


@pytest.mark.parametrize("component", ["runner", "supervisor"])
def test_arbitrary_credential_cli_path_is_rejected_before_io(
    request: pytest.FixtureRequest,
    component: str,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Neither entry point accepts an arbitrary credential path."""
    module = request.getfixturevalue(component)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "offline-parser-test",
            "--run-directory",
            str(tmp_path),
            "--framework-root",
            str(FRAMEWORK_ROOT),
            "--plugin-root",
            str(PLUGIN_ROOT),
            "--credential-copy",
            "never-open-this.json",
        ],
    )
    with pytest.raises(SystemExit) as caught:
        module.main()
    assert caught.value.code == 2


@pytest.mark.parametrize("component", ["runner", "supervisor"])
def test_existing_marker_prevents_reuse_without_touching_credentials(
    request: pytest.FixtureRequest,
    component: str,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Only an isolated tmp marker is consulted; package paths stay untouched."""
    module = request.getfixturevalue(component)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "offline-marker-test",
            "--run-directory",
            str(tmp_path),
            "--framework-root",
            str(FRAMEWORK_ROOT),
            "--plugin-root",
            str(PLUGIN_ROOT),
        ],
    )
    (tmp_path / "started.json").write_text("{}\n", encoding="utf-8")
    assert module.main() == 2
    assert not (tmp_path / "result.json").exists()


def test_supervisor_enforces_deadline_without_treating_kill_as_unload(
    supervisor: ModuleType, tmp_path: Path
) -> None:
    """An independent forced stop never claims a successful real Adapter unload."""
    class Process:
        """Deterministic process boundary with a visible termination count."""

        returncode = 1
        terminated = 0

        def poll(self) -> None:
            """Keep the child alive until the hard deadline branch executes."""
            return None

        def terminate(self) -> None:
            """Record exactly one independent process termination."""
            self.terminated += 1

        def wait(self, timeout: float) -> int:
            """Complete immediately without creating a real process."""
            return self.returncode

    process = Process()
    row = supervisor.enforce_deadline(
        process,
        0,
        21600,
        progress_path=tmp_path / "progress.json",
        clock=lambda: 21590,
    )
    assert process.terminated == 1
    assert row["forced_termination"] and row["real_unload_proven"] is False


async def test_proof_wait_rechecks_intervening_production_discovery(
    runner: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An intervening production retry cannot shorten the 65-second proof gap."""
    now = 0.0
    calls = [0.0]
    waits: list[float] = []

    async def pause(seconds: float) -> None:
        """Model a natural discovery at t=30 while waiting toward t=65."""
        nonlocal now
        waits.append(seconds)
        if len(waits) == 1:
            calls.append(30.0)
        now += seconds

    monkeypatch.setattr(observer, "asyncio", SimpleNamespace(sleep=pause))
    audit = SimpleNamespace(now=lambda: now, budget=SimpleNamespace(discovery_times=calls))
    await runner.wait_discovery_window(audit)
    assert waits == [65, 30]
    assert now - calls[-1] == 65
    assert calls == [0, 30]


async def test_proof_wait_does_not_insert_a_request_or_unneeded_sleep(
    runner: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An already quiet window or empty history returns without polling."""
    async def forbidden(seconds: float) -> None:
        """A needless harness wait is a test failure."""
        raise AssertionError("unexpected_wait")

    monkeypatch.setattr(observer, "asyncio", SimpleNamespace(sleep=forbidden))
    for times in ([], [0.0]):
        await runner.wait_discovery_window(
            SimpleNamespace(now=lambda: 65.0, budget=SimpleNamespace(discovery_times=times))
        )


def test_bootstrap_rejects_arbitrary_credential_path_before_filesystem_io(
    tmp_path: Path,
) -> None:
    """Arbitrary paths fail without creating markers or consulting their targets."""
    run_directory = tmp_path / "run"
    run_directory.mkdir()
    arbitrary = tmp_path / "outside-credential.json"
    with pytest.raises(ValueError, match="fixed run-directory"):
        bootstrap.validate_credential_argument(arbitrary, run_directory)
    assert not arbitrary.exists()
    assert list(run_directory.iterdir()) == []


def test_bootstrap_consumes_only_a_standalone_fixed_credential_once(
    tmp_path: Path,
) -> None:
    """The fixed credential is removed before its decoded values are returned."""
    run_directory = tmp_path / "run"
    run_directory.mkdir()
    credential = bootstrap.fixed_credential_path(run_directory)
    credential.write_text(
        json.dumps({"app_id": "offline-app", "app_secret": CANARY}),
        encoding="utf-8",
    )
    assert bootstrap.consume_fixed_credential(credential, run_directory) == {
        "app_id": "offline-app",
        "app_secret": CANARY,
    }
    assert not credential.exists()
    with pytest.raises(ValueError, match="standalone regular file"):
        bootstrap.consume_fixed_credential(credential, run_directory)


def test_marker_claim_is_atomic_and_scoped_to_injected_directory(tmp_path: Path) -> None:
    """A fixed marker cannot be reused and no acceptance-package output is made."""
    first = tmp_path / "first"
    second = tmp_path / "second"
    first.mkdir()
    second.mkdir()
    marker = first / "started.json"
    bootstrap.claim_marker(marker, {"attempt": 1})
    assert bootstrap.attempt_exists(first)
    assert not bootstrap.attempt_exists(second)
    with pytest.raises(FileExistsError):
        bootstrap.claim_marker(marker, {"attempt": 2})
    assert json.loads(marker.read_text(encoding="utf-8")) == {"attempt": 1}


def test_fingerprints_include_policy_and_identical_runtime_scope(
    runner: ModuleType,
) -> None:
    """The candidate hash covers policy, runner, supervisor, runtime and framework inputs."""
    fingerprints = runner.fingerprints(PLUGIN_ROOT, FRAMEWORK_ROOT)
    for name in (
        "tools/acceptance/problem2/live_runner.py",
        "tools/acceptance/problem2/supervise.py",
        "tools/acceptance/problem2/windows_job.py",
    ):
        assert name in fingerprints
    assert "tools/acceptance/problem2/problem2_followup_policy.py" in fingerprints
    assert "tools/acceptance/problem2/problem2_live_policy.py" in fingerprints
    assert "src/token_manager.py" in fingerprints and "src/gateway.py" in fingerprints
    assert "framework:src/core/components/base/adapter.py" in fingerprints
    assert "framework:src/kernel/concurrency/task_manager.py" in fingerprints
    assert "framework:src/kernel/concurrency/task_info.py" in fingerprints
    assert not any(".progress" in name for name in fingerprints)
