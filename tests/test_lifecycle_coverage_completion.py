"""Behavioral coverage for the success-only lifecycle barrier properties."""
from __future__ import annotations

import asyncio

import pytest

from ..src.lifecycle import new_shutdown_operation


@pytest.mark.parametrize("barrier_name", ["resources", "quiescent"])
@pytest.mark.parametrize("state", ["pending", "success", "failed", "cancelled"])
async def test_shutdown_properties_require_successful_settlement(
    barrier_name: str, state: str,
) -> None:
    """A completed failure/cancellation is not successful resource release or drain."""
    owner = object()
    operation = new_shutdown_operation(owner, load_epoch=3, gateway_generation=7)
    barrier: asyncio.Future[None] = getattr(operation, f"{barrier_name}_result")
    assert operation.owner is owner
    assert (operation.load_epoch, operation.gateway_generation) == (3, 7)
    assert not operation.resources_closed
    assert not operation.quiescent

    if state == "success":
        barrier.set_result(None)
    elif state == "failed":
        error = OSError("release failed")
        setattr(operation, f"{barrier_name}_error", error)
        barrier.set_exception(error)
        with pytest.raises(OSError, match="release failed") as caught:
            barrier.result()
        assert caught.value is error
    elif state == "cancelled":
        barrier.cancel()
        assert barrier.cancelled()

    expected = state == "success"
    assert operation.resources_closed is (expected and barrier_name == "resources")
    assert operation.quiescent is (expected and barrier_name == "quiescent")
    # The other phase remains pending: resource completion does not imply drain.
    other = "quiescent" if barrier_name == "resources" else "resources"
    assert not getattr(operation, f"{other}_result").done()
