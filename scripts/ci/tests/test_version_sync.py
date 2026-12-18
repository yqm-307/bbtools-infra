#!/usr/bin/env python3
"""scripts/ci/check_version_sync.py 离线单测（仅标准库）。"""
from __future__ import annotations

import os
import subprocess
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
SCRIPT = os.path.normpath(os.path.join(HERE, "..", "check_version_sync.py"))
REPO_ROOT = os.path.normpath(os.path.join(HERE, "..", "..", ".."))


def write_tree(root: str, cmake_body: str, hpp_body: str, changelog: str) -> None:
    os.makedirs(os.path.join(root, "bbt", "infra", "common"), exist_ok=True)
    with open(os.path.join(root, "CMakeLists.txt"), "w", encoding="utf-8") as fh:
        fh.write(cmake_body)
    with open(os.path.join(root, "bbt", "infra", "common", "Version.hpp"), "w", encoding="utf-8") as fh:
        fh.write(hpp_body)
    with open(os.path.join(root, "CHANGELOG.md"), "w", encoding="utf-8") as fh:
        fh.write(changelog)


STD_CMAKE = "cmake_minimum_required(VERSION 3.16)\nproject(bbtools-infra VERSION 0.1.0 LANGUAGES CXX)\n"
STD_HPP = (
    "#pragma once\n"
    "#define BBT_INFRA_VERSION_MAJOR 0\n"
    "#define BBT_INFRA_VERSION_MINOR 1\n"
    "#define BBT_INFRA_VERSION_PATCH 0\n"
    '#define BBT_INFRA_VERSION_STRING "0.1.0"\n'
)
STD_LOG = "# Changelog\n\n## [Unreleased]\n\n## [0.1.0] - Unreleased\n\n### Added\n- init\n"


class VersionSyncTests(unittest.TestCase):
    def _run(self, *args: str) -> subprocess.CompletedProcess:
        return subprocess.run(
            [sys.executable, "-I", SCRIPT, *args],
            capture_output=True, text=True, check=False,
        )

    def test_repo_root_is_in_sync_for_rc_and_stable_same_sha(self):
        proc = self._run("--root", REPO_ROOT)
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        self.assertIn("version-sync: OK", proc.stdout)
        # 同 SHA 上 RC 与 Stable 均应满足三段版本一致
        ver = proc.stdout.strip().split("(")[1].rstrip(")")
        self.assertEqual(self._run("--root", REPO_ROOT, "--expect-tag", f"v{ver}-rc.1").returncode, 0)
        self.assertEqual(self._run("--root", REPO_ROOT, "--expect-tag", f"v{ver}").returncode, 0)

    def test_rejects_fourth_cmake_version_component(self):
        with tempfile.TemporaryDirectory() as td:
            write_tree(
                td,
                "project(bbtools-infra VERSION 0.1.0.7 LANGUAGES CXX)\n",
                STD_HPP,
                STD_LOG,
            )
            p = self._run("--root", td)
            self.assertEqual(p.returncode, 1)

    def test_rejects_commented_duplicate_and_leading_zero(self):
        with tempfile.TemporaryDirectory() as td:
            # 注释中的旧声明不影响，但真实重复定义必须失败
            write_tree(
                td,
                "# project(bbtools-infra VERSION 9.9.9 LANGUAGES CXX)\n" + STD_CMAKE,
                STD_HPP,
                STD_LOG,
            )
            self.assertEqual(self._run("--root", td).returncode, 0)

            write_tree(
                td,
                STD_CMAKE,
                STD_HPP.replace("MINOR 1", "MINOR 01"),
                STD_LOG,
            )
            self.assertEqual(self._run("--root", td).returncode, 1)

            write_tree(
                td,
                STD_CMAKE,
                STD_HPP + "#define BBT_INFRA_VERSION_PATCH 0\n",
                STD_LOG,
            )
            self.assertEqual(self._run("--root", td).returncode, 1)

            write_tree(
                td,
                STD_CMAKE,
                "#ifdef FOO\n" + STD_HPP + "#endif\n",
                STD_LOG,
            )
            self.assertEqual(self._run("--root", td).returncode, 1)

    def test_rejects_minor_or_patch_ge_100(self):
        with tempfile.TemporaryDirectory() as td:
            write_tree(
                td,
                "project(bbtools-infra VERSION 0.1.100 LANGUAGES CXX)\n",
                "#define BBT_INFRA_VERSION_MAJOR 0\n"
                "#define BBT_INFRA_VERSION_MINOR 1\n"
                "#define BBT_INFRA_VERSION_PATCH 100\n"
                '#define BBT_INFRA_VERSION_STRING "0.1.100"\n',
                "# Changelog\n\n## [0.1.100]\n",
            )
            self.assertEqual(self._run("--root", td).returncode, 1)

    def test_rejects_header_and_changelog_drift_and_bad_tags(self):
        with tempfile.TemporaryDirectory() as td:
            write_tree(td, STD_CMAKE, STD_HPP.replace("0.1.0", "0.2.0").replace("MINOR 1", "MINOR 2"), STD_LOG)
            self.assertEqual(self._run("--root", td).returncode, 1)

            write_tree(td, STD_CMAKE, STD_HPP, "# Changelog\n\n## [0.2.0]\n")
            self.assertEqual(self._run("--root", td).returncode, 1)

            write_tree(td, STD_CMAKE, STD_HPP, STD_LOG)
            for bad_tag in ("0.1.0", "v0.1.0-rc.0", "v0.1.0-rc1", "v0.2.0"):
                self.assertEqual(self._run("--root", td, "--expect-tag", bad_tag).returncode, 1, bad_tag)


if __name__ == "__main__":
    unittest.main()
