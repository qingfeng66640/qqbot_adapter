"""Offline safety acceptance for the tracked no-message Problem 2 policy."""
from __future__ import annotations

import json
from types import ModuleType
from typing import Any

import pytest

from tools.acceptance.problem2 import problem2_live_policy


@pytest.fixture
def policy() -> ModuleType:
    """Return only the pure canonical policy module."""
    return problem2_live_policy


@pytest.mark.parametrize(
    "value, expected",
    [
        (True, None),
        (None, None),
        ("secret-token", None),
        ("１２", None),
        ("7200", 7200),
        (7200, 7200),
        (0, 0),
        (2**60, None),
        ("9" * 32, None),
    ],
)
def test_only_safe_bounded_numeric_fields_survive(
    policy: ModuleType, value: Any, expected: int | None
) -> None:
    """Raw strings, booleans and unbounded data are not reported."""
    assert policy.number(value) == expected


def test_discovery_limit_is_rolling_and_abort_is_sticky(policy: ModuleType) -> None:
    """The third request is denied before network, not delayed into a green run."""
    budget = policy.NetworkBudget({"discovery": 10})
    budget.reserve("discovery", 0)
    budget.reserve("discovery", 0.5)
    with pytest.raises(policy.BudgetExceeded):
        budget.reserve("discovery", 59.999)
    assert budget.counts["discovery"] == 2
    with pytest.raises(policy.BudgetExceeded):
        budget.reserve("discovery", 1000)
    assert budget.counts["discovery"] == 2


def test_exact_rolling_boundary_allows_no_more_than_two(policy: ModuleType) -> None:
    """At 60 seconds the oldest request leaves the rolling window."""
    budget = policy.NetworkBudget({"discovery": 10})
    for stamp in (0, 0.5, 60):
        budget.reserve("discovery", stamp)
    assert budget.counts["discovery"] == 3


@pytest.mark.parametrize("kind,limit", [("wss", 8), ("discovery", 10), ("token", 12)])
def test_total_request_budget_cannot_be_reset_by_elapsed_time(
    policy: ModuleType, kind: str, limit: int
) -> None:
    """The run-wide allowance is independent of the rate window."""
    budget = policy.NetworkBudget({kind: limit})
    for index in range(limit):
        budget.reserve(kind, index * 65)
    with pytest.raises(policy.BudgetExceeded):
        budget.reserve(kind, 100_000)
    assert budget.counts[kind] == limit


def test_unapproved_operation_is_fail_closed(policy: ModuleType) -> None:
    """Business sends and media never have a network budget."""
    budget = policy.NetworkBudget({"wss": 8, "token": 12, "discovery": 10})
    with pytest.raises(policy.BudgetExceeded):
        budget.reserve("messages", 0)
    assert not budget.counts


def test_memory_spike_does_not_claim_leak(policy: ModuleType) -> None:
    """A temporary peak is described, but not classified as sustained growth."""
    samples = [
        {
            "soak_seconds": 900 + index * 60,
            "rss_bytes": (500 if index == 60 else 100) * 1024**2,
            "active_tasks": 5,
            "open_wss": 1,
            "pool_connections": 1,
        }
        for index in range(120)
    ]
    trend = policy.resource_trend(samples)
    assert not trend["review_required"]
    assert trend["rss_bytes"]["max"] == 500 * 1024**2
    assert trend["rss_bytes"]["median_growth"] == 0


def test_warmup_excluded_and_sustained_growth_requires_review(policy: ModuleType) -> None:
    """Multiple rising steady epochs are flagged instead of hidden by survival."""
    samples = [{"soak_seconds": 0, "rss_bytes": 2**40}]
    samples += [
        {
            "soak_seconds": 900 + index * 60,
            "rss_bytes": (100 + (index // 30) * 20) * 1024**2,
        }
        for index in range(120)
    ]
    trend = policy.resource_trend(samples)
    assert trend["steady_samples"] == 120
    assert trend["review_required"]
    assert trend["rss_bytes"]["max"] == 160 * 1024**2
    assert trend["rss_bytes"]["sustained_growth_review_required"]
    assert "secret" not in json.dumps(trend)


def test_memory_growth_with_intermediate_plateau_requires_review(policy: ModuleType) -> None:
    """A plateau does not erase persistent growth across steady epochs."""
    samples = [
        {
            "soak_seconds": 900 + index * 60,
            "rss_bytes": (100, 500, 500, 1000)[index // 56] * 1024**2,
        }
        for index in range(224)
    ]
    trend = policy.resource_trend(samples)
    assert trend["review_required"]
    assert trend["rss_bytes"]["median_growth"] == 900 * 1024**2


@pytest.mark.parametrize(
    "minimum,maximum,wss,discovery,token,expected",
    [
        (14400, 21600, 8, 10, 12, True),
        (1, 21600, 8, 10, 12, False),
        (14400, 21780, 8, 10, 12, False),
        (14400, 14400, 8, 10, 12, False),
        (14400, 21600, 9, 10, 12, False),
    ],
)
def test_approved_time_and_request_limits_cannot_be_widened(
    policy: ModuleType,
    minimum: int,
    maximum: int,
    wss: int,
    discovery: int,
    token: int,
    expected: bool,
) -> None:
    """Cleanup reserve is not subtracted from the approved six-hour cap."""
    assert policy.valid_limits(minimum, maximum, wss, discovery, token) is expected


@pytest.mark.parametrize("shape", [True, False, None])
def test_refresh_auth_proof_requires_actual_current_token_header(
    policy: ModuleType, shape: bool | None
) -> None:
    """HTTP200 during token coexistence does not prove the new token was sent."""
    row = {
        "request_shape_valid": shape,
        "status": 200,
        "business_error": False,
        "gateway_url_present": True,
        "token_generation": 3,
    }
    assert policy.discovery_authentication_proved([row], 3, 3) is (shape is True)


@pytest.mark.parametrize("request_generation", [2, 4])
def test_refresh_auth_proof_cannot_credit_another_generation(
    policy: ModuleType, request_generation: int
) -> None:
    """Only the naturally refreshed generation receives its own proof."""
    row = {
        "request_shape_valid": True,
        "status": 200,
        "business_error": False,
        "gateway_url_present": True,
        "token_generation": request_generation,
    }
    assert not policy.discovery_authentication_proved([row], 3, 3)
