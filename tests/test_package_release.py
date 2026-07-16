from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import MagicMock

import pytest

pytest.importorskip("mpdt")

from mpdt.utils.managers.package_manager import PackageManager, PackageResult
from ..tools import package_release


def fake_result(tmp_path: Path) -> PackageResult:
    package = tmp_path / "plugin.mfp"
    package.write_bytes(b"data")
    return PackageResult(package, "qqbot_adapter", "1.6.0", 1, 4, 4, "hash", "mfp")


def test_package_local_excludes_tests_and_restores(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    original = PackageManager.EXCLUDE_NAMES.copy()
    seen: set[str] = set()

    def build_plugin(**kwargs):
        seen.update(PackageManager.EXCLUDE_NAMES)
        assert kwargs["plugin_path"] == str(package_release.PLUGIN_ROOT)
        assert kwargs["with_docs"] is False
        return fake_result(tmp_path)

    monkeypatch.setattr(package_release, "build_plugin", build_plugin)
    result = package_release.package_local(output_dir="out")
    assert result.plugin_name == "qqbot_adapter"
    assert {"tests", "tools", "pytest.ini"} <= seen
    assert PackageManager.EXCLUDE_NAMES == original


def test_package_local_restores_after_error(monkeypatch: pytest.MonkeyPatch) -> None:
    original = PackageManager.EXCLUDE_NAMES.copy()
    monkeypatch.setattr(package_release, "build_plugin", MagicMock(side_effect=RuntimeError("boom")))
    with pytest.raises(RuntimeError, match="boom"):
        package_release.package_local()
    assert PackageManager.EXCLUDE_NAMES == original


def test_publish_arguments_and_restoration(monkeypatch: pytest.MonkeyPatch) -> None:
    original = PackageManager.EXCLUDE_NAMES.copy()
    captured = {}

    def publish(**kwargs):
        captured.update(kwargs)
        assert {"tests", "tools", "pytest.ini"} <= PackageManager.EXCLUDE_NAMES

    monkeypatch.setattr(package_release, "market_package_new_version", publish)
    package_release.publish_new_version(
        owner="owner",
        repo="repo",
        release_notes="notes",
        skip_push=True,
        with_docs=True,
    )
    assert captured == {
        "plugin_path": str(package_release.PLUGIN_ROOT),
        "owner": "owner",
        "repo": "repo",
        "with_docs": True,
        "release_notes": "notes",
        "skip_push": True,
    }
    assert PackageManager.EXCLUDE_NAMES == original


def test_collect_files_excludes_tests_and_tools(tmp_path: Path) -> None:
    (tmp_path / "manifest.json").write_text(
        json.dumps({"name": "p", "version": "1.0.0", "description": "d", "author": "a", "entry_point": "plugin.py"}),
        encoding="utf-8",
    )
    (tmp_path / "plugin.py").write_text("", encoding="utf-8")
    (tmp_path / "pytest.ini").write_text("[pytest]", encoding="utf-8")
    (tmp_path / "tests").mkdir()
    (tmp_path / "tests" / "test_x.py").write_text("", encoding="utf-8")
    (tmp_path / "tools").mkdir()
    (tmp_path / "tools" / "release.py").write_text("", encoding="utf-8")

    with package_release.temporary_package_exclusions():
        names = {path.relative_to(tmp_path).as_posix() for path in PackageManager(tmp_path).collect_files()}
    assert names == {"manifest.json", "plugin.py"}


def test_incompatible_mpdt_api_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(PackageManager, "EXCLUDE_NAMES", tuple())
    with pytest.raises(RuntimeError, match="不兼容"):
        with package_release.temporary_package_exclusions():
            pass
