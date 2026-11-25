"""管理 QQBot Adapter 的本地打包与市场发布。"""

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
    """检查 MPDT 的排除项接口是否兼容。

    Raises:
        RuntimeError: MPDT 的排除项接口与本工具不兼容。
    """
    if not isinstance(PackageManager.EXCLUDE_NAMES, set):
        raise RuntimeError("当前 MPDT 的 PackageManager.EXCLUDE_NAMES 不兼容，请更新打包工具")


@contextmanager
def temporary_package_exclusions() -> Iterator[None]:
    """临时添加打包排除项，并在上下文结束时恢复原设置。

    Yields:
        None: 临时排除项生效期间的上下文。

    Raises:
        RuntimeError: MPDT 的排除项接口不兼容。
    """
    _validate_mpdt_api()
    original = PackageManager.EXCLUDE_NAMES.copy()
    PackageManager.EXCLUDE_NAMES.update(_PACKAGE_EXCLUSIONS)
    try:
        yield
    finally:
        PackageManager.EXCLUDE_NAMES.clear()
        PackageManager.EXCLUDE_NAMES.update(original)


def package_local(*, output_dir: str = "dist", with_docs: bool = False) -> PackageResult:
    """在本地构建插件发布包。

    Args:
        output_dir: 构建产物的输出目录。
        with_docs: 是否将文档包含在发布包中。

    Returns:
        MPDT 返回的插件打包结果。

    Raises:
        RuntimeError: 插件构建失败或 MPDT 接口不兼容。
    """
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
    """将插件新版本发布到指定仓库。

    Args:
        owner: 发布仓库的所有者。
        repo: 发布仓库名称。
        release_notes: 可选的版本说明。
        skip_push: 是否跳过推送步骤。
        with_docs: 是否将文档包含在发布包中。
    """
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
    """创建本地构建与市场发布命令行解析器。

    Returns:
        配置完成的命令行解析器。
    """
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
    """解析命令行参数并执行所选的构建或发布操作。"""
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
