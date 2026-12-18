#!/usr/bin/env python3
"""校验 CMakeLists.txt、bbt/infra/common/Version.hpp 与 CHANGELOG.md 三段版本真源一致。

设计约定：
- 源码（CMakeLists.txt、Version.hpp、CHANGELOG.md 顶部发布节）仅维护三段版本号 X.Y.Z，
  不把 -rc.N 写死进源码；预发布与正式发布身份由不可移动 Git tag（vX.Y.Z-rc.N / vX.Y.Z）
  承载，从而保证 Stable 能够从已验证 RC 的严格同一 commit SHA 晋级。
- 严格剥离注释并要求唯一声明，拒绝 4 段版本号（如 0.1.0.7）、前导零（如 010）、
  重复定义以及 MINOR/PATCH >= 100（防止 BBT_INFRA_VERSION_NUMBER 编码碰撞）。

用法：
  python3 -I scripts/ci/check_version_sync.py --root .
  python3 -I scripts/ci/check_version_sync.py --root . --expect-tag v0.1.0-rc.1
  python3 -I scripts/ci/check_version_sync.py --root . --expect-tag v0.1.0

退出码：0 一致；1 版本漂移或格式非法；2 参数/IO 错误。
"""
from __future__ import annotations

import argparse
import os
import re
import sys

XYZ_RE = re.compile(r"^(?P<major>0|[1-9][0-9]*)\.(?P<minor>0|[1-9][0-9]*)\.(?P<patch>0|[1-9][0-9]*)$")
TAG_RE = re.compile(
    r"^v(?P<major>0|[1-9][0-9]*)\.(?P<minor>0|[1-9][0-9]*)\.(?P<patch>0|[1-9][0-9]*)"
    r"(?:-rc\.(?P<rc>[1-9][0-9]*))?$"
)
CMAKE_PROJECT_RE = re.compile(
    r"\bproject\s*\(\s*bbtools-infra\b([^)]*)\)", re.S
)
CMAKE_VERSION_ARG_RE = re.compile(r"\bVERSION\s+([^\s)]+)")
HPP_INT_RE = re.compile(r"^\s*#define\s+BBT_INFRA_VERSION_(MAJOR|MINOR|PATCH)\s+(\S+)\s*$", re.M)
HPP_STR_RE = re.compile(r'^\s*#define\s+BBT_INFRA_VERSION_STRING\s+"([^"]*)"\s*$', re.M)
HPP_COND_RE = re.compile(r"^\s*#\s*(?:if|ifdef|ifndef|elif|else)\b", re.M)
CHANGELOG_SEC_RE = re.compile(r"^##\s+\[(?P<ver>[^\]]+)\](?:\s*-\s*.+)?\s*$", re.M)


def strip_cmake_comments(text: str) -> str:
    text = re.sub(r"#\[\[.*?\]\]", "", text, flags=re.S)
    return re.sub(r"#[^\n]*", "", text)


def strip_cpp_comments(text: str) -> str:
    text = re.sub(r"/\*.*?\*/", "", text, flags=re.S)
    return re.sub(r"//[^\n]*", "", text)


def parse_xyz(raw: str) -> tuple[int, int, int, str]:
    m = XYZ_RE.fullmatch(raw)
    if not m:
        raise ValueError(f"非法三段版本号 '{raw}'（期望严格 X.Y.Z，无前导零、无第四段、无后缀）")
    major, minor, patch = int(m.group("major")), int(m.group("minor")), int(m.group("patch"))
    if minor >= 100 or patch >= 100:
        raise ValueError(f"MINOR/PATCH 必须 < 100 以保证 BBT_INFRA_VERSION_NUMBER 唯一编码: '{raw}'")
    return major, minor, patch, f"{major}.{minor}.{patch}"


def parse_tag(tag: str) -> tuple[int, int, int, str]:
    m = TAG_RE.fullmatch(tag or "")
    if not m:
        raise ValueError(f"非法目标 tag '{tag}'（期望 vX.Y.Z 或 vX.Y.Z-rc.N，N >= 1）")
    return parse_xyz(f"{m.group('major')}.{m.group('minor')}.{m.group('patch')}")


def read_cmake_version(path: str) -> tuple[int, int, int, str]:
    with open(path, encoding="utf-8") as fh:
        cleaned = strip_cmake_comments(fh.read())
    matches = list(CMAKE_PROJECT_RE.finditer(cleaned))
    if len(matches) != 1:
        raise ValueError(f"CMakeLists.txt 必须包含唯一一次 project(bbtools-infra ...) 声明（当前 {len(matches)} 次）")
    ver_matches = list(CMAKE_VERSION_ARG_RE.finditer(matches[0].group(1)))
    if len(ver_matches) != 1:
        raise ValueError("CMakeLists.txt project(bbtools-infra ...) 必须包含唯一一次 VERSION X.Y.Z")
    return parse_xyz(ver_matches[0].group(1))


def read_header_version(path: str) -> tuple[int, int, int, str]:
    with open(path, encoding="utf-8") as fh:
        cleaned = strip_cpp_comments(fh.read())
    if HPP_COND_RE.search(cleaned):
        raise ValueError("Version.hpp 不允许使用条件编译分支定义版本号")
    ints: dict[str, str] = {}
    for key, val in HPP_INT_RE.findall(cleaned):
        if key in ints:
            raise ValueError(f"Version.hpp 重复定义 BBT_INFRA_VERSION_{key}")
        ints[key] = val
    for key in ("MAJOR", "MINOR", "PATCH"):
        if key not in ints:
            raise ValueError(f"Version.hpp 缺少 BBT_INFRA_VERSION_{key}")
    strs = HPP_STR_RE.findall(cleaned)
    if len(strs) != 1:
        raise ValueError(f"Version.hpp 必须包含唯一一次 BBT_INFRA_VERSION_STRING 定义（当前 {len(strs)} 次）")
    composed = f"{ints['MAJOR']}.{ints['MINOR']}.{ints['PATCH']}"
    parsed = parse_xyz(composed)
    if strs[0] != parsed[3]:
        raise ValueError(
            f"Version.hpp 内部不一致: BBT_INFRA_VERSION_STRING='{strs[0]}' != '{parsed[3]}'"
        )
    return parsed


def read_changelog_versions(path: str) -> list[str]:
    with open(path, encoding="utf-8") as fh:
        text = fh.read()
    versions = [m.group("ver").strip() for m in CHANGELOG_SEC_RE.finditer(text)]
    return [v for v in versions if v.lower() != "unreleased"]


def check_sync(root: str, expect_tag: str | None = None) -> str:
    cmake_ver = read_cmake_version(os.path.join(root, "CMakeLists.txt"))
    header_ver = read_header_version(os.path.join(root, "bbt", "infra", "common", "Version.hpp"))
    if cmake_ver != header_ver:
        raise ValueError(
            f"CMakeLists.txt 版本 ({cmake_ver[3]}) 与 Version.hpp ({header_ver[3]}) 不一致"
        )
    changelog_versions = read_changelog_versions(os.path.join(root, "CHANGELOG.md"))
    if not changelog_versions:
        raise ValueError("CHANGELOG.md 缺少具体版本章节")
    if changelog_versions[0] != cmake_ver[3]:
        raise ValueError(
            f"CHANGELOG.md 顶部版本 [{changelog_versions[0]}] 与当前版本 ({cmake_ver[3]}) 不一致"
        )
    if expect_tag is not None:
        expected = parse_tag(expect_tag)
        if expected != cmake_ver:
            raise ValueError(
                f"期望 tag '{expect_tag}' 的三段版本 ({expected[3]}) 与仓内版本 ({cmake_ver[3]}) 不一致"
            )
    return cmake_ver[3]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="校验 bbtools-infra 三段版本真源同源性")
    parser.add_argument("--root", default=".", help="仓库根目录")
    parser.add_argument("--expect-tag", default=None, help="可选：校验目标 tag（vX.Y.Z 或 vX.Y.Z-rc.N）与仓内 X.Y.Z 一致")
    args = parser.parse_args(argv)
    try:
        version = check_sync(os.path.abspath(args.root), args.expect_tag)
    except OSError as exc:
        print(f"version-sync: IO 错误: {exc}", file=sys.stderr)
        return 2
    except ValueError as exc:
        print(f"version-sync: FAIL: {exc}", file=sys.stderr)
        return 1
    print(f"version-sync: OK ({version})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
