#!/usr/bin/env python3
"""changed_files.py 的分类规则与 result.py 的结果契约单元测试（仅标准库）。

分类用例集按 CI 骨架验收要求覆盖：CMakeLists.txt、*.cmake、*.py、
.github/workflows/** 判 code；纯 md/docs 判 docs-only；混合判 code；
空集/非 ok 状态判 unknown。

运行：
  PYTHONDONTWRITEBYTECODE=1 python3 -m unittest -v scripts/ci/test_changed_files.py
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import changed_files  # noqa: E402
import result as result_mod  # noqa: E402

ENV = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
ALL_STABLE = ["config", "http", "mongo", "net", "redis", "rpc"]
NET_SMOKE = [
    "http.net.get_post_reuse", "http_net.tls_roundtrip",
    "rpc.net.v2s_roundtrip", "rpc_net.tls_roundtrip",
    "redis.net.fragmented_reply", "redis.net.tls_roundtrip",
]


class ClassifyPathTests(unittest.TestCase):
    """单路径分类：doc | code。"""

    def test_cmake_lists_txt_is_code(self):
        # 构建入口绝不允许被 .txt 后缀带成 docs-only。
        for path in ("CMakeLists.txt", "tests/CMakeLists.txt",
                     "bbt/infra/CMakeLists.txt", "examples/co_net_service/CMakeLists.txt"):
            with self.subTest(path=path):
                self.assertEqual(changed_files.classify_path(path), "code")

    def test_cmake_suffix_is_code(self):
        for path in ("cmake/NetworkOnly.cmake", "cmake/x.CMAKE"):
            with self.subTest(path=path):
                self.assertEqual(changed_files.classify_path(path), "code")

    def test_python_is_code(self):
        for path in ("scripts/ci/changed_files.py", "scripts/ci/tests/run_tests.py",
                     "examples/config_consumer/consumer.py"):
            with self.subTest(path=path):
                self.assertEqual(changed_files.classify_path(path), "code")

    def test_workflows_are_code(self):
        for path in (".github/workflows/ci.yml", ".github/workflows/x.yaml"):
            with self.subTest(path=path):
                self.assertEqual(changed_files.classify_path(path), "code")

    def test_markdown_and_docs_are_doc(self):
        for path in ("README.md", "docs/guides/ci.md", "docs/architecture/x.md",
                     "AGENTS.md", "CHANGELOG.txt", "docs/pic.png", "LICENSE"):
            with self.subTest(path=path):
                self.assertEqual(changed_files.classify_path(path), "doc")

    def test_source_and_unknown_suffix_are_code(self):
        for path in ("bbt/infra/net/Engine.cc", "bbt/infra/x.hpp",
                     "scripts/ci/release_gate.sh", "deps.lock", "docker/Dockerfile",
                     "tests/Test_net_tcp.cc"):
            with self.subTest(path=path):
                self.assertEqual(changed_files.classify_path(path), "code")

    def test_ci_gate_inputs_are_code_not_doc(self):
        # scripts/ci/ 下的 .txt 门禁清单是测试选集输入，绝不允许落入 docs-only。
        for path in ("scripts/ci/required_smoke.txt",
                     "scripts/ci/required_rpc_http_net.txt",
                     "scripts/ci/required_debug.txt",
                     "scripts/ci/required_network_tests.txt",
                     "scripts/ci/notes.txt"):
            with self.subTest(path=path):
                self.assertEqual(changed_files.classify_path(path), "code")
        # 仅改 required_smoke.txt 的变更集必须是 code，不是 docs-only。
        self.assertEqual(
            changed_files.classify_changes(["scripts/ci/required_smoke.txt"]),
            "code")

    def test_scripts_docs_are_code_not_doc(self):
        for path in ("scripts/docs/Doxyfile", "scripts/docs/modules.json", "scripts/docs/build_docs.sh"):
            with self.subTest(path=path):
                self.assertEqual(changed_files.classify_path(path), "code")


class ClassifyChangesTests(unittest.TestCase):
    """变更集分类：docs-only | code | unknown。"""

    def test_pure_docs_set_is_docs_only(self):
        self.assertEqual(
            changed_files.classify_changes(["docs/guides/ci.md", "README.md"]),
            "docs-only",
        )

    def test_empty_set_is_unknown(self):
        self.assertEqual(changed_files.classify_changes([]), "unknown")

    def test_mixed_set_is_code(self):
        # md + CMakeLists.txt 混合必须判 code（防止构建入口改动被文档带偏）。
        self.assertEqual(
            changed_files.classify_changes(["docs/a.md", "CMakeLists.txt"]),
            "code",
        )
        self.assertEqual(
            changed_files.classify_changes(["README.md", "scripts/ci/result.py"]),
            "code",
        )

    def test_status_not_ok_is_unknown(self):
        for status in ("failed", "unknown", "over-budget", ""):
            with self.subTest(status=status):
                self.assertEqual(
                    changed_files.classify_status(status, ["README.md"]), "unknown"
                )
        self.assertEqual(
            changed_files.classify_status("ok", ["README.md"]), "docs-only"
        )


class ChangedFilesRoutingTests(unittest.TestCase):
    """真实 git diff → GITHUB_OUTPUT 的路由（沿用既有口径，新增 classification 输出）。"""

    PERFORMANCE_DOC = "docs/performance.md"
    PERFORMANCE_BASE = (
        "# 性能基线与历史\n\n"
        "## 生效基线\n\n"
        "<!-- bbt-performance-baseline: disabled -->\n\n"
        "## 比较口径\n\n"
        "- 使用配对样本。\n\n"
        "## 已审核记录\n\n"
        "| 候选与基线 SHA | 模块、场景及口径 | 已证实变化 | 结论或基线变更理由 | 运行证据 |\n"
        "|---|---|---|---|---|\n"
    )
    FIRST_ROW = "| candidate-a / baseline | net TCP | +1% | 已审核 | run-a |\n"
    NEXT_ROW = "| candidate-b / baseline | net TCP | +2% | 已审核 | run-b |\n"

    def _git(self, repo, *args):
        return subprocess.run(["git", "-C", repo, *args], env=ENV,
                              capture_output=True, text=True, check=False)

    def _git_checked(self, repo, *args):
        proc = self._git(repo, *args)
        self.assertEqual(proc.returncode, 0, f"git {args}: {proc.stderr}")
        return proc.stdout.strip()

    def _init_repo(self, repo):
        self._git_checked(repo, "init", "-q", "-b", "main")
        self._git_checked(repo, "config", "user.email", "ci@test")
        self._git_checked(repo, "config", "user.name", "ci")
        self._git_checked(repo, "config", "commit.gpgsign", "false")

    def _commit(self, repo, relpath, content, message):
        full = os.path.join(repo, relpath)
        os.makedirs(os.path.dirname(full), exist_ok=True)
        with open(full, "w", encoding="utf-8") as handle:
            handle.write(content)
        self._git_checked(repo, "add", relpath)
        self._git_checked(repo, "commit", "-q", "-m", message)
        return self._git_checked(repo, "rev-parse", "HEAD")

    def _run(self, repo, env_extra):
        out_path = os.path.join(repo, ".ci-output")
        env = dict(ENV, GITHUB_OUTPUT=out_path, **env_extra)
        proc = subprocess.run([sys.executable,
                               os.path.join(HERE, "changed_files.py")],
                              env=env, cwd=repo, capture_output=True, text=True)
        with open(out_path, encoding="utf-8") as handle:
            values = dict(line.split("=", 1)
                          for line in handle.read().splitlines() if "=" in line)
        return proc, values

    def _assert_performance_route(self, repo, env, classification, scope, *, extra_paths=()):
        proc, values = self._run(repo, env)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertEqual(values["classifier_status"], "ok")
        self.assertCountEqual(json.loads(values["changed_files_json"]),
                              [self.PERFORMANCE_DOC, *extra_paths])
        self.assertEqual(values["classification"], classification)
        impact = json.loads(values["stable_impact"])
        self.assertCountEqual(impact["direct"], scope)
        self.assertCountEqual(impact["build"], scope)
        self.assertIs(impact["conservative"], scope == ALL_STABLE)
        if scope != ALL_STABLE:
            self.assertEqual(impact["dependencies"], ["boost"] if scope else [])

    def test_push_performance_history_append_is_docs_only(self):
        with tempfile.TemporaryDirectory() as repo:
            self._init_repo(repo)
            before = self._commit(repo, self.PERFORMANCE_DOC, self.PERFORMANCE_BASE, "base")
            head = self._commit(repo, self.PERFORMANCE_DOC,
                                self.PERFORMANCE_BASE + self.FIRST_ROW + self.NEXT_ROW, "append rows")
            self._assert_performance_route(
                repo, {"EVENT_NAME": "push", "BEFORE": before, "SHA": head}, "docs-only", [])

    def test_push_performance_append_with_config_change_keeps_config_scope(self):
        with tempfile.TemporaryDirectory() as repo:
            self._init_repo(repo)
            old = self.PERFORMANCE_BASE + self.FIRST_ROW
            before = self._commit(repo, self.PERFORMANCE_DOC, old, "base with history")
            self._commit(repo, self.PERFORMANCE_DOC, old + self.NEXT_ROW, "append a row")
            config_path = "bbt/infra/config/Watch.cc"
            head = self._commit(repo, config_path, "int watch = 1;\n", "config")
            # The append is in the push range, not in the final commit's diff.
            self._assert_performance_route(
                repo, {"EVENT_NAME": "push", "BEFORE": before, "SHA": head},
                "code", ["config"], extra_paths=[config_path])

    def test_push_performance_append_with_ignored_gitlink_change_is_full_code(self):
        with tempfile.TemporaryDirectory() as repo:
            self._init_repo(repo)
            gitlink = "third-party/synthetic-dependency"
            old_oid = self._commit(
                repo, ".gitmodules",
                f'[submodule "fixture"]\n\tpath = {gitlink}\n\turl = ./synthetic-dependency\n',
                "declare submodule")
            new_oid = self._commit(repo, self.PERFORMANCE_DOC, self.PERFORMANCE_BASE, "base document")
            self._git_checked(repo, "config", "--local", "submodule.fixture.ignore", "all")
            self._git_checked(repo, "update-index", "--add", "--cacheinfo", f"160000,{old_oid},{gitlink}")
            self._git_checked(repo, "commit", "-qm", "pin old gitlink")
            before = self._git_checked(repo, "rev-parse", "HEAD")
            self._git_checked(repo, "update-index", "--cacheinfo", f"160000,{new_oid},{gitlink}")
            head = self._commit(repo, self.PERFORMANCE_DOC,
                                self.PERFORMANCE_BASE + self.FIRST_ROW, "append row and update gitlink")

            # Without an explicit override, the local config hides the committed gitlink change.
            self.assertEqual(self._git_checked(repo, "diff", "--name-only", before, head),
                             self.PERFORMANCE_DOC)
            self._assert_performance_route(
                repo, {"EVENT_NAME": "push", "BEFORE": before, "SHA": head},
                "code", ALL_STABLE, extra_paths=[gitlink])

    def test_push_performance_edits_do_not_get_append_exception(self):
        old = self.PERFORMANCE_BASE + self.FIRST_ROW
        for case, new in (
            ("change active marker and append", old.replace("disabled", f"{'a' * 40} v1") + self.NEXT_ROW),
            ("edit comparison rules", old.replace("使用配对样本", "使用独立样本")),
            ("edit old row", old.replace("+1%", "+9%")),
            ("delete old row", self.PERFORMANCE_BASE),
        ):
            with self.subTest(case=case), tempfile.TemporaryDirectory() as repo:
                self._init_repo(repo)
                before = self._commit(repo, self.PERFORMANCE_DOC, old, "base")
                head = self._commit(repo, self.PERFORMANCE_DOC, new, case)
                self._assert_performance_route(
                    repo, {"EVENT_NAME": "push", "BEFORE": before, "SHA": head}, "code", ALL_STABLE)

    def test_push_performance_append_requires_valid_rows_in_final_unique_history(self):
        base = self.PERFORMANCE_BASE
        for case, old, suffix in (
            ("four cells", base, "| a | net TCP | +1% | run-a |\n"),
            ("heading after Unicode line separator", base,
             self.NEXT_ROW.replace("已审核", "已审核\u2028## 生效基线")),
            ("history not final", base + "\n## 其他\n" + self.FIRST_ROW, self.NEXT_ROW),
            ("duplicate history", base.replace("## 比较口径", "## 已审核记录"), self.NEXT_ROW),
            ("oversized blob", base, f"| {'a' * changed_files.MAX_JSON_BYTES} | b | c | d | e |\n"),
        ):
            with self.subTest(case=case), tempfile.TemporaryDirectory() as repo:
                self._init_repo(repo)
                before = self._commit(repo, self.PERFORMANCE_DOC, old, "base")
                head = self._commit(repo, self.PERFORMANCE_DOC, old + suffix, case)
                self._assert_performance_route(
                    repo, {"EVENT_NAME": "push", "BEFORE": before, "SHA": head}, "code", ALL_STABLE)

    def test_push_performance_file_lifecycle_changes_are_code(self):
        for case in ("first addition", "deletion", "append and executable mode"):
            with self.subTest(case=case), tempfile.TemporaryDirectory() as repo:
                self._init_repo(repo)
                content = self.PERFORMANCE_BASE + self.FIRST_ROW
                if case == "first addition":
                    before = self._commit(repo, "README.md", "# Base\n", "base without performance doc")
                    head = self._commit(repo, self.PERFORMANCE_DOC, content, case)
                else:
                    before = self._commit(repo, self.PERFORMANCE_DOC, content, "base")
                    if case == "deletion":
                        self._git_checked(repo, "rm", "--", self.PERFORMANCE_DOC)
                    else:
                        self._commit(repo, self.PERFORMANCE_DOC, content + self.NEXT_ROW, "append a row")
                        self._git_checked(repo, "update-index", "--chmod=+x", "--", self.PERFORMANCE_DOC)
                    self._git_checked(repo, "commit", "-qm", case)
                    head = self._git_checked(repo, "rev-parse", "HEAD")
                self._assert_performance_route(
                    repo, {"EVENT_NAME": "push", "BEFORE": before, "SHA": head}, "code", ALL_STABLE)

    def test_pr_performance_append_compares_against_merge_base(self):
        with tempfile.TemporaryDirectory() as repo:
            self._init_repo(repo)
            base = self.PERFORMANCE_BASE
            fork = self._commit(repo, self.PERFORMANCE_DOC, base, "fork point")
            # The base tip adds a different row; only the merge base is a byte prefix of the PR blob.
            self._commit(repo, self.PERFORMANCE_DOC, base + self.FIRST_ROW, "main history")
            # A two-dot path diff would also include this base-only code change.
            main = self._commit(repo, "bbt/infra/config/Watch.cc", "int watch = 1;\n", "main code")
            self._git_checked(repo, "update-ref", "refs/remotes/origin/main", main)
            self._git_checked(repo, "checkout", "-qb", "feat", fork)
            head = self._commit(repo, self.PERFORMANCE_DOC, base + self.NEXT_ROW, "PR history")
            self._assert_performance_route(
                repo, {"EVENT_NAME": "pull_request", "BASE_REF": "main", "SHA": head}, "docs-only", [])

    def test_push_code_change_classified_code(self):
        with tempfile.TemporaryDirectory() as repo:
            self._init_repo(repo)
            first = self._commit(repo, "docs/a.md", "a", "docs")
            second = self._commit(repo, "bbt/infra/x.cc", "x", "code")
            proc, values = self._run(
                repo, {"EVENT_NAME": "push", "BEFORE": first, "SHA": second,
                       "REF_NAME": "main"})
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertEqual(values["classifier_status"], "ok")
            self.assertEqual(values["classification"], "code")
            self.assertEqual(json.loads(values["changed_files_json"]),
                             ["bbt/infra/x.cc"])

    def test_push_docs_change_classified_docs_only(self):
        with tempfile.TemporaryDirectory() as repo:
            self._init_repo(repo)
            first = self._commit(repo, "x.cc", "x", "code")
            second = self._commit(repo, "docs/guides/ci.md", "d", "docs")
            proc, values = self._run(
                repo, {"EVENT_NAME": "push", "BEFORE": first, "SHA": second,
                       "REF_NAME": "main"})
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertEqual(values["classification"], "docs-only")
            impact = json.loads(values["stable_impact"])
            self.assertEqual(impact["build"], [])
            self.assertIs(impact["conservative"], False)

    @unittest.skipUnless(os.name == "posix", "requires arbitrary Git path bytes")
    def test_push_undecodable_path_is_not_dropped_from_docs_change(self):
        with tempfile.TemporaryDirectory() as repo:
            self._init_repo(repo)
            before = self._commit(repo, "x.cc", "x", "base")
            self._commit(repo, "README.md", "docs", "docs")
            invalid_path = b"docs/invalid-\xff.md"
            head = self._commit(repo, os.fsdecode(invalid_path), "invalid path", "non-UTF-8 path")
            diff = subprocess.run(["git", "-C", repo, "diff", "--name-only", "-z", before, head],
                                  env=ENV, capture_output=True, check=True)
            self.assertCountEqual(diff.stdout.split(b"\0"), [b"README.md", invalid_path, b""])
            proc, values = self._run(repo, {"EVENT_NAME": "push", "BEFORE": before, "SHA": head})
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertEqual(values["classifier_status"], "unknown")
            self.assertEqual(values["classification"], "unknown")
            impact = json.loads(values["stable_impact"])
            self.assertIs(impact["conservative"], True)
            self.assertCountEqual(impact["build"], ALL_STABLE)

    def test_pr_cmake_change_is_code(self):
        with tempfile.TemporaryDirectory() as repo:
            self._init_repo(repo)
            base = self._commit(repo, "docs/a.md", "a", "base")
            self._git(repo, "update-ref", "refs/remotes/origin/main", base)
            self._git(repo, "checkout", "-q", "-b", "feat")
            head = self._commit(repo, "CMakeLists.txt", "c", "cmake")
            proc, values = self._run(
                repo, {"EVENT_NAME": "pull_request", "BASE_REF": "main", "SHA": head})
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertEqual(json.loads(values["changed_files_json"]),
                             ["CMakeLists.txt"])
            self.assertEqual(values["classification"], "code")

    def test_unknown_range_is_conservative_unknown(self):
        with tempfile.TemporaryDirectory() as repo:
            self._init_repo(repo)
            first = self._commit(repo, "bbt/infra/x.cc", "x", "one")
            for before, head in (("f" * 40, first), (first, "malformed-sha")):
                with self.subTest(before=before, head=head):
                    proc, values = self._run(
                        repo, {"EVENT_NAME": "push", "BEFORE": before, "SHA": head})
                    self.assertEqual(proc.returncode, 0, proc.stderr)
                    self.assertEqual(values["changed_files_json"], "[]")
                    self.assertEqual(values["classifier_status"], "unknown")
                    self.assertEqual(values["classification"], "unknown")
                    impact = json.loads(values["stable_impact"])
                    self.assertIs(impact["conservative"], True)
                    self.assertCountEqual(impact["direct"], ALL_STABLE)

    def test_rename_and_deletion_preserve_affected_paths(self):
        with tempfile.TemporaryDirectory() as repo:
            self._init_repo(repo)
            source = "bbt/infra/config/Watch.cc"
            dest = "bbt/infra/consul/Watch.cc"
            deleted = "proto/legacy.proto"
            self._commit(repo, source, "watch\n", "config")
            before = self._commit(repo, deleted, "rpc\n", "rpc")
            os.makedirs(os.path.join(repo, os.path.dirname(dest)))
            for args in (("config", "diff.renames", "true"), ("mv", source, dest), ("rm", deleted),
                         ("commit", "-qm", "move config to experimental and drop proto")):
                proc = self._git(repo, *args)
                self.assertEqual(proc.returncode, 0, proc.stderr)
            head = self._git(repo, "rev-parse", "HEAD").stdout.strip()
            proc, values = self._run(repo, {"EVENT_NAME": "push", "BEFORE": before, "SHA": head})
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertEqual(values["classifier_status"], "ok")
            self.assertCountEqual(json.loads(values["changed_files_json"]), [source, dest, deleted])
            impact = json.loads(values["stable_impact"])
            self.assertCountEqual(impact["direct"], ["config", "rpc"])
            self.assertIs(impact["experimental"], True)
            self.assertIs(impact["conservative"], False)


class StableImpactTests(unittest.TestCase):
    def assert_impact(self, paths, *, status="ok", direct=(), build=(), deps=(), smoke=(),
                      conservative=False, experimental=False):
        impact = changed_files.plan_stable_impact(paths, status)
        self.assertCountEqual(impact["direct"], direct)
        self.assertCountEqual(impact["build"], build)
        self.assertCountEqual(impact["dependencies"], deps)
        self.assertCountEqual(impact["downstream_smoke"], smoke)
        self.assertIs(impact["conservative"], conservative)
        self.assertIs(impact["experimental"], experimental)

    def test_config_needs_only_boost(self):
        self.assert_impact(["bbt/infra/config/Watch.cc"], direct=["config"], build=["config"],
                           deps=["boost"])

    def test_net_selects_exact_consumer_smokes_and_dependencies(self):
        self.assert_impact(["bbt/infra/net/Connection.cc"], direct=["net"],
                           build=["net", "http", "rpc", "redis"],
                           deps=["boost", "protobuf", "hiredis"], smoke=NET_SMOKE)

    def test_http_and_rpc_require_net_without_selecting_its_consumers(self):
        for module, path, deps in (
            ("http", "bbt/infra/http/Client.cc", ["boost"]),
            ("rpc", "tests/rpc_net/Test_rpc_net.cc", ["boost", "protobuf"]),
        ):
            with self.subTest(module=module):
                self.assert_impact([path], direct=[module], build=[module, "net"], deps=deps)

    def test_overlapping_changes_deduplicate_and_direct_wins(self):
        self.assert_impact(
            ["bbt/infra/net/Engine.cc", "bbt/infra/net/Connection.cc", "bbt/infra/http/Client.cc",
             "bbt/infra/config/Watch.cc"],
            direct=["config", "http", "net"], build=["config", "http", "net", "redis", "rpc"],
            deps=["boost", "protobuf", "hiredis"],
            smoke=["rpc.net.v2s_roundtrip", "rpc_net.tls_roundtrip",
                   "redis.net.fragmented_reply", "redis.net.tls_roundtrip"],
        )

    def test_docs_and_experimental_have_no_stable_scope(self):
        self.assert_impact(["docs/guides/ci.md", "README.md"])
        self.assert_impact(["bbt/infra/mcp/Server.cc", "tests/consul/Test_consul.cc"],
                           experimental=True)

    def test_shared_protected_or_unknown_input_routes_all_stable(self):
        for status, paths in (
            ("ok", ["CMakeLists.txt"]),
            ("ok", ["bbt/infra/rpc/codec/PositionalCodec.cc"]),
            ("ok", ["bbt/infra/unmapped.cc"]),
            ("ok", ["docs/performance.md"]),
            ("ok", ["examples/http_net/main.cc"]),
            ("ok", ["examples/co_net_service/main.cc"]),
            ("ok", ["examples/ico_connection/main.cc"]),
            ("ok", ["examples/rpc_net/session_main.cc"]),
            ("ok", ["examples/redis_net/main.cc"]),
            ("ok", []),
            ("unknown", ["docs/guides/ci.md"]),
            ("over-budget", ["bbt/infra/config/Watch.cc"]),
        ):
            with self.subTest(status=status, paths=paths):
                self.assert_impact(paths, status=status, direct=ALL_STABLE, build=ALL_STABLE,
                                   deps=["boost", "protobuf", "hiredis", "mongo"], conservative=True)
        self.assertEqual(changed_files.classify_changes(["docs/performance.md"]), "code")


class FocusedRegexTests(unittest.TestCase):
    """FOCUS_MAP：变更路径前缀 → ctest 测试名正则。"""

    def test_module_paths_map_to_test_prefixes(self):
        cases = {'bbt/infra/config/Watch.cc': '^config\\.', 'bbt/infra/mongo/detail/MongoSupport.hpp': '^mongo\\.', 'bbt/infra/mongo/MongoClient.hpp': '^mongo\\.', 'bbt/infra/net/Engine.cc': '^net\\.|^http\\.net\\.|^redis\\.net\\.|^rpc\\.net\\.', 'bbt/infra/http/Client.cc': '^http\\.net\\.|^rpc\\.net\\.', 'bbt/infra/redis/CoRedisCli.cc': '^redis\\.net\\.', 'bbt/infra/debug/InfraDebug.hpp': '^mongo\\.', 'tests/Test_config_watch.cc': '^config\\.', 'tests/Test_mongo_unit.cc': '^mongo\\.', 'tests/Test_rpc_payload.cc': '^rpc\\.payload', 'tests/http_net/Test_x.cc': '^http\\.net\\.', 'tests/redis_net/Test_x.cc': '^redis\\.net\\.', 'tests/rpc_net/Test_x.cc': '^rpc\\.net\\.', 'cmake/RpcNet.cmake': '^contract\\.|^net\\.|^http\\.net\\.|^redis\\.net\\.|^rpc\\.', 'CMakeLists.txt': '^contract\\.|^net\\.|^http\\.net\\.|^redis\\.net\\.|^rpc\\.'}
        for path, expected in cases.items():
            with self.subTest(path=path):
                self.assertEqual(
                    changed_files.focused_regex([path], "ok"), expected)

    def test_experimental_paths_do_not_select_or_suppress_stable_focus(self):
        experimental = ["bbt/infra/mcp/Server.cc", "tests/mcp/Test_mcp_server.cc",
                        "bbt/infra/consul/Client.cc", "tests/consul/Test_infra_consul.cc"]
        for paths, expected in (
            (experimental, ""),
            (experimental + ["bbt/infra/http/Client.cc"], r"^http\.net\.|^rpc\.net\."),
        ):
            with self.subTest(paths=paths):
                self.assertEqual(changed_files.focused_regex(paths, "ok"), expected)

    def test_unmatched_and_non_ok_status_yield_empty(self):
        self.assertEqual(changed_files.focused_regex(["docs/a.md"], "ok"), "")
        self.assertEqual(changed_files.focused_regex(["README.md"], "ok"), "")
        self.assertEqual(changed_files.focused_regex([], "ok"), "")
        self.assertEqual(
            changed_files.focused_regex(["bbt/infra/http/Client.cc"], "over-budget"), "")
        self.assertEqual(
            changed_files.focused_regex(["bbt/infra/http/Client.cc"], "unknown"), "")

    def test_union_dedup_preserves_order(self):
        out = changed_files.focused_regex(
            ["bbt/infra/net/Engine.cc", "bbt/infra/http/Client.cc", "bbt/infra/net/Server.cc"], "ok")
        parts = out.split("|")
        self.assertEqual(len(parts), len(set(parts)))
        self.assertIn(r"^net\.", out)
        self.assertIn(r"^http\.net\.", out)
        self.assertIn(r"^redis\.net\.", out)
        self.assertLess(out.index(r"^net\."), out.index(r"^http\.net\."))



class ResultContractTests(unittest.TestCase):
    """result.py：必跑集失败闭合、docs-only 放行 optional 跳过、防全跳过变绿。"""

    def _eval(self, results, required, optional=(), classification="code"):
        return result_mod.evaluate(results, required, optional, classification)

    def test_all_success_is_success(self):
        out = self._eval({"changes": "success", "build": "success", "test": "success"},
                         ["changes"], ["build", "test"])
        self.assertEqual(out["verdict"], "success")
        self.assertEqual(out["failed"], [])

    def test_docs_only_optional_skipped_is_success(self):
        out = self._eval({"changes": "success", "build": "skipped", "test": "skipped"},
                         ["changes"], ["build", "test"], "docs-only")
        self.assertEqual(out["verdict"], "success")
        self.assertEqual(sorted(out["skipped"]), ["build", "test"])

    def test_expected_skip_missing_result_key_is_failure(self):
        # expected_skips 只放行显式 skipped；结果键缺失必须判失败。
        out = result_mod.evaluate(
            {"changes": "success", "docs-check": "success",
             "build-and-gates": "success"},
            ["changes", "docs-check"], ["build-and-gates", "live"],
            "code", ["live"])
        self.assertEqual(out["verdict"], "failure")
        self.assertEqual(out["failed"], ["live"])
        self.assertEqual(out["skipped"], [])

    def test_docs_only_missing_result_key_is_failure(self):
        # docs-only 同样不放行缺失键：optional skipped 显式才放行。
        out = result_mod.evaluate(
            {"changes": "success"}, ["changes"], ["build"], "docs-only")
        self.assertEqual(out["verdict"], "failure")
        self.assertEqual(out["failed"], ["build"])

    def test_code_optional_skipped_is_failure(self):
        out = self._eval({"changes": "success", "build": "skipped", "test": "success"},
                         ["changes"], ["build", "test"], "code")
        self.assertEqual(out["verdict"], "failure")
        self.assertEqual(out["failed"], ["build"])

    def test_unknown_classification_forbids_skip(self):
        out = self._eval({"changes": "success", "build": "skipped"},
                         ["changes"], ["build"], "unknown")
        self.assertEqual(out["verdict"], "failure")

    def test_required_non_success_is_failure(self):
        for status in ("failure", "cancelled", "skipped"):
            with self.subTest(status=status):
                out = self._eval({"changes": status, "build": "success"},
                                 ["changes"], ["build"])
                self.assertEqual(out["verdict"], "failure")

    def test_required_missing_is_failure(self):
        out = self._eval({"build": "success"}, ["changes"], ["build"])
        self.assertEqual(out["verdict"], "failure")
        self.assertEqual(out["failed"], ["changes"])

    def test_rejects(self):
        with self.assertRaises(result_mod.ContractError):
            self._eval({}, ["changes"], [])
        with self.assertRaises(result_mod.ContractError):
            self._eval({"changes": "success"}, [], [])  # 空 required 拒绝
        with self.assertRaises(result_mod.ContractError):
            self._eval({"changes": "success", "other": "success"},
                       ["changes"], [])  # 集合外 job 拒绝
        with self.assertRaises(result_mod.ContractError):
            self._eval({"changes": "bogus"}, ["changes"], [])  # 非法状态拒绝
        with self.assertRaises(result_mod.ContractError):
            self._eval({"a": "success"}, ["a"], ["a"])  # required/optional 重叠

    def test_cli_exit_codes(self):
        script = os.path.join(HERE, "result.py")

        def run(payload):
            return subprocess.run([sys.executable, script], input=payload,
                                  capture_output=True, text=True, env=ENV)

        ok = run(json.dumps({"results": {"changes": "success"},
                             "required": ["changes"], "classification": "code"}))
        self.assertEqual(ok.returncode, 0, ok.stdout + ok.stderr)
        self.assertEqual(json.loads(ok.stdout)["verdict"], "success")

        bad = run(json.dumps({"results": {"changes": "failure"},
                              "required": ["changes"], "classification": "code"}))
        self.assertEqual(bad.returncode, 1)
        self.assertEqual(json.loads(bad.stdout)["verdict"], "failure")

        rejected = run("not json")
        self.assertEqual(rejected.returncode, 3)
        self.assertFalse(json.loads(rejected.stdout)["ok"])

        missing = run(json.dumps({"results": {}}))
        self.assertEqual(missing.returncode, 3)


if __name__ == "__main__":
    unittest.main()
