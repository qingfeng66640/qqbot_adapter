from __future__ import annotations

import argparse
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

from mpdt.commands.build import build_plugin
from mpdt.commands.market import market_package_new_version
from mpdt.utils.managers.package_manager import PackageManager, PackageResult

PLUGIN_ROOT = Path(__file__).resolve().parents[1]
_PACKAGE_EXCLUSIONS = {"tests", "tools", "pytest.ini"}


def _validate_mpdt_api() -> None:
    if not isinstance(PackageManager.EXCLUDE_NAMES, set):
        raise RuntimeError("当前 MPDT 的 PackageManager.EXCLUDE_NAMES 不兼容，请更新打包工具")


@contextmanager
def temporary_package_exclusions() -> Iterator[None]:
    _validate_mpdt_api()
    original = PackageManager.EXCLUDE_NAMES.copy()
    PackageManager.EXCLUDE_NAMES.update(_PACKAGE_EXCLUSIONS)
    try:
        yield
    finally:
        PackageManager.EXCLUDE_NAMES.clear()
        PackageManager.EXCLUDE_NAMES.update(original)


def package_local(*, output_dir: str = "dist", with_docs: bool = False) -> PackageResult:
    with temporary_package_exclusions():
        result = build_plugin(
            plugin_path=str(PLUGIN_ROOT),
            output_dir=output_dir,
            with_docs=with_docs,
            fmt="mfp",
        )
    if result is None:
        raise RuntimeError("插件构建失败")
    return result


def publish_new_version(
    *,
    owner: str,
    repo: str,
    release_notes: str | None = None,
    skip_push: bool = False,
    with_docs: bool = False,
) -> None:
    with temporary_package_exclusions():
        market_package_new_version(
            plugin_path=str(PLUGIN_ROOT),
            owner=owner,
            repo=repo,
            with_docs=with_docs,
            release_notes=release_notes,
            skip_push=skip_push,
        )


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="QQBot Adapter 本地构建与市场发布工具")
    subparsers = parser.add_subparsers(dest="command", required=True)

    build = subparsers.add_parser("build", help="构建不含 tests/tools 的 .mfp")
    build.add_argument("--output-dir", default="dist")
    build.add_argument("--with-docs", action="store_true")

    publish = subparsers.add_parser("publish", help="发布不含 tests/tools 的新版本")
    publish.add_argument("--owner", required=True)
    publish.add_argument("--repo", required=True)
    publish.add_argument("--release-notes")
    publish.add_argument("--skip-push", action="store_true")
    publish.add_argument("--with-docs", action="store_true")
    return parser


def main() -> None:
    args = _build_parser().parse_args()
    if args.command == "build":
        package_local(output_dir=args.output_dir, with_docs=args.with_docs)
        return
    publish_new_version(
        owner=args.owner,
        repo=args.repo,
        release_notes=args.release_notes,
        skip_push=args.skip_push,
        with_docs=args.with_docs,
    )


if __name__ == "__main__":
    main()
