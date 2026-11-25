"""Unit-test the release wrapper with isolated MPDT interfaces, never publishing.

These tests do not validate MPDT integration or create a real release/package.
The existing MPDT integration tests still require the optional dependency.
"""
from __future__ import annotations

import importlib
import importlib.util
import runpy
import sys
from collections.abc import Iterator
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any

import pytest


@pytest.fixture
def release_boundary(monkeypatch: pytest.MonkeyPatch) -> Iterator[SimpleNamespace]:
    """Load the actual wrapper with temporary external MPDT modules only."""
    names = (
        "mpdt", "mpdt.commands", "mpdt.commands.build", "mpdt.commands.market",
        "mpdt.utils", "mpdt.utils.managers", "mpdt.utils.managers.package_manager",
    )
    missing = object()
    originals = {name: sys.modules.get(name, missing) for name in names}
    calls: list[tuple[str, dict[str, Any], set[str]]] = []

    class PackageResult:
        """Minimal external result type whose identity the wrapper must preserve."""

    class PackageManager:
        """Expose the documented mutable exclusion set used by the wrapper."""

        EXCLUDE_NAMES: Any = {"__pycache__", "tests"}

    boundary = SimpleNamespace(
        calls=calls, manager=PackageManager, result=PackageResult(),
        build_error=None, publish_error=None,
    )

    def build_plugin(**kwargs: Any) -> PackageResult | None:
        """Record build arguments without touching Git, files or MPDT itself."""
        calls.append(("build", kwargs, set(PackageManager.EXCLUDE_NAMES)))
        if boundary.build_error is not None:
            raise boundary.build_error
        return boundary.result

    def market_package_new_version(**kwargs: Any) -> None:
        """Record publication arguments without performing any remote operation."""
        calls.append(("publish", kwargs, set(PackageManager.EXCLUDE_NAMES)))
        if boundary.publish_error is not None:
            raise boundary.publish_error

    package = importlib.import_module("..tools", __package__)
    source = Path(package.__file__).with_name("package_release.py")
    wrapper_name = f"{package.__name__}._coverage_runtime_package_release"
    original_wrapper = sys.modules.get(wrapper_name, missing)
    with monkeypatch.context() as patch:
        for name in names:
            module = ModuleType(name)
            if name in {"mpdt", "mpdt.commands", "mpdt.utils", "mpdt.utils.managers"}:
                module.__path__ = []
            patch.setitem(sys.modules, name, module)
        sys.modules["mpdt.commands.build"].build_plugin = build_plugin
        sys.modules["mpdt.commands.market"].market_package_new_version = market_package_new_version
        sys.modules["mpdt.utils.managers.package_manager"].PackageManager = PackageManager
        sys.modules["mpdt.utils.managers.package_manager"].PackageResult = PackageResult
        spec = importlib.util.spec_from_file_location(wrapper_name, source)
        assert spec is not None and spec.loader is not None
        wrapper = importlib.util.module_from_spec(spec)
        patch.setitem(sys.modules, wrapper_name, wrapper)
        spec.loader.exec_module(wrapper)
        boundary.wrapper = wrapper
        boundary.source = source
        yield boundary
    for name, original in originals.items():
        assert sys.modules.get(name, missing) is original
    assert sys.modules.get(wrapper_name, missing) is original_wrapper


def test_exclusion_context_restores_identity_after_nested_use_and_exception(
    release_boundary: SimpleNamespace,
) -> None:
    """Temporary exclusions restore exact contents and keep the same shared set."""
    wrapper = release_boundary.wrapper
    manager = release_boundary.manager
    original = manager.EXCLUDE_NAMES
    saved = original.copy()
    with pytest.raises(OSError, match="external failure"):
        with wrapper.temporary_package_exclusions():
            assert {"tests", "tools", "pytest.ini"} <= original
            with wrapper.temporary_package_exclusions():
                manager.EXCLUDE_NAMES.add("transient")
            assert "transient" not in manager.EXCLUDE_NAMES
            assert "tools" in manager.EXCLUDE_NAMES
            raise OSError("external failure")
    assert manager.EXCLUDE_NAMES is original
    assert manager.EXCLUDE_NAMES == saved


@pytest.mark.parametrize("invalid", [[], (), None])
def test_incompatible_external_exclusion_api_fails_before_build(
    release_boundary: SimpleNamespace, invalid: Any,
) -> None:
    """An incompatible MPDT API is rejected before any build or publication."""
    release_boundary.manager.EXCLUDE_NAMES = invalid
    with pytest.raises(RuntimeError, match="不兼容"):
        release_boundary.wrapper.package_local()
    assert release_boundary.calls == []
    assert release_boundary.manager.EXCLUDE_NAMES is invalid


@pytest.mark.parametrize("with_docs", [False, True])
def test_local_build_forwards_options_and_preserves_result(
    release_boundary: SimpleNamespace, with_docs: bool,
) -> None:
    """Build options reach MPDT with temporary exclusions active only during the call."""
    wrapper = release_boundary.wrapper
    original = release_boundary.manager.EXCLUDE_NAMES.copy()
    result = wrapper.package_local(output_dir="offline-output", with_docs=with_docs)
    assert result is release_boundary.result
    assert release_boundary.calls == [(
        "build", {"plugin_path": str(wrapper.PLUGIN_ROOT), "output_dir": "offline-output",
                  "with_docs": with_docs, "fmt": "mfp"},
        original | {"tests", "tools", "pytest.ini"},
    )]
    assert release_boundary.manager.EXCLUDE_NAMES == original


@pytest.mark.parametrize("failure", ["empty_result", "raised"])
def test_failed_build_always_restores_exclusions(
    release_boundary: SimpleNamespace, failure: str,
) -> None:
    """No build result or an external error cannot leak packaging exclusions."""
    original = release_boundary.manager.EXCLUDE_NAMES.copy()
    if failure == "empty_result":
        release_boundary.result = None
        expected = "插件构建失败"
    else:
        release_boundary.build_error = RuntimeError("build failed")
        expected = "build failed"
    with pytest.raises(RuntimeError, match=expected):
        release_boundary.wrapper.package_local()
    assert release_boundary.calls[0][1]["output_dir"] == "dist"
    assert release_boundary.calls[0][1]["with_docs"] is False
    assert release_boundary.manager.EXCLUDE_NAMES == original


@pytest.mark.parametrize("fail", [False, True])
def test_publish_forwards_options_and_restores_on_error(
    release_boundary: SimpleNamespace, fail: bool,
) -> None:
    """The publication wrapper delegates only to our offline MPDT boundary."""
    wrapper = release_boundary.wrapper
    original = release_boundary.manager.EXCLUDE_NAMES.copy()
    if fail:
        release_boundary.publish_error = OSError("publish failed")
        with pytest.raises(OSError, match="publish failed"):
            wrapper.publish_new_version(owner="owner", repo="repo", release_notes="notes",
                                        skip_push=True, with_docs=True)
    else:
        wrapper.publish_new_version(owner="owner", repo="repo", release_notes="notes",
                                    skip_push=True, with_docs=True)
    assert release_boundary.calls == [(
        "publish", {"plugin_path": str(wrapper.PLUGIN_ROOT), "owner": "owner", "repo": "repo",
                    "release_notes": "notes", "skip_push": True, "with_docs": True},
        original | {"tests", "tools", "pytest.ini"},
    )]
    assert release_boundary.manager.EXCLUDE_NAMES == original


@pytest.mark.parametrize(
    "argv,operation,expected",
    [
        (["build"], "build", {"output_dir": "dist", "with_docs": False, "fmt": "mfp"}),
        (["build", "--output-dir", "custom", "--with-docs"], "build",
         {"output_dir": "custom", "with_docs": True, "fmt": "mfp"}),
        (["publish", "--owner", "o", "--repo", "r"], "publish",
         {"owner": "o", "repo": "r", "release_notes": None, "skip_push": False, "with_docs": False}),
        (["publish", "--owner", "o", "--repo", "r", "--release-notes", "notes",
          "--skip-push", "--with-docs"], "publish",
         {"owner": "o", "repo": "r", "release_notes": "notes", "skip_push": True, "with_docs": True}),
    ],
)
def test_cli_runs_real_wrapper_with_external_operations_disabled(
    monkeypatch: pytest.MonkeyPatch, release_boundary: SimpleNamespace,
    argv: list[str], operation: str, expected: dict[str, Any],
) -> None:
    """CLI dispatch and argparse defaults reach the same isolated external boundary."""
    monkeypatch.setattr(sys, "argv", [str(release_boundary.source), *argv])
    runpy.run_path(str(release_boundary.source), run_name="__main__")
    assert len(release_boundary.calls) == 1
    actual_operation, kwargs, exclusions = release_boundary.calls[0]
    assert actual_operation == operation
    assert kwargs == {"plugin_path": str(release_boundary.source.parents[1]), **expected}
    assert {"tests", "tools", "pytest.ini"} <= exclusions
    assert release_boundary.manager.EXCLUDE_NAMES == {"__pycache__", "tests"}


@pytest.mark.parametrize("argv", [[], ["publish"], ["publish", "--owner", "owner"], ["unknown"]])
def test_cli_requires_subcommand_and_publication_identity(
    release_boundary: SimpleNamespace, argv: list[str],
) -> None:
    """Incomplete CLI input is rejected before any external call."""
    with pytest.raises(SystemExit) as caught:
        release_boundary.wrapper._build_parser().parse_args(argv)
    assert caught.value.code == 2
    assert release_boundary.calls == []
