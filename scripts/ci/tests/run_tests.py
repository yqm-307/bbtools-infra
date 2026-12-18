#!/usr/bin/env python3
"""bbtools-infra CI 脚本的离线冒烟与契约测试（仅标准库）。

覆盖：
- 配方守卫：scripts/ci/*.sh 的 bash -n、prepare_boost --print-plan 与
  fail-closed 拒绝已存在前缀、Boost 源码归档缓存命中/缺失/损坏/symlink/SHA
  拒绝、deps_bundle 未知子命令/篡改归档/错 expected sha 拒绝、影子/被取代脚本已移除；
- changed_files 路由：push/PR 真实 diff 归一、未知保守回退、超预算整集回退、
  classification 输出（本仓内联，替代已删除的 shared callee）；
- result.py 契约：required 非空/失败闭合、docs-only 放行 optional 跳过、
  非法输入拒绝、CLI 退出码；
- prepared deps 闭包：pack→unpack 往返（含 boost-prefix/protobuf-prefix
  成员与 loader）、篡改归档 fail-closed；
- network-only 报告门禁：check_network_tests.py 拒绝缺项/重复/失败/跳过；
- 新增 gate 脚本 bash -n 与 pin 文件校验。

运行：
  PYTHONDONTWRITEBYTECODE=1 python3 scripts/ci/tests/run_tests.py
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
CI_DIR = os.path.normpath(os.path.join(HERE, ".."))
WORKTREE = os.path.normpath(os.path.join(CI_DIR, "..", ".."))
PREPARE_BOOST = os.path.join(CI_DIR, "prepare_boost.sh")
DEPS_BUNDLE = os.path.join(CI_DIR, "deps_bundle.sh")
CHANGED = os.path.join(CI_DIR, "changed_files.py")
RESULT = os.path.join(CI_DIR, "result.py")
RES_DEPS = os.path.join(WORKTREE, "scripts", "prepare_resource_deps.sh")
REDIS_LIVE = os.path.join(WORKTREE, "tests", "redis", "live", "run.sh")
MONGO_LIVE = os.path.join(WORKTREE, "tests", "mongo", "live", "run.sh")

GATE_SCRIPTS = [
    "verify_coroutine_pin.sh", "prepare_deps.sh", "resolve_ccache.sh",
    "run_ctest_label.sh", "run_test_profile.sh", "release_gate.sh", "debug_gate.sh",
    "live_redis_gate.sh", "live_mongo_gate.sh", "network_gate.sh",
    "redis_net_gate.sh", "experimental_gate.sh",
]

ENV = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")


def raw(path: str) -> str:
    with open(path, encoding="utf-8") as handle:
        return handle.read()


def run(cmd, **kwargs):
    return subprocess.run(cmd, capture_output=True, text=True, check=False, **kwargs)


# --------------------------------------------------------------------------- #
# 配方守卫
# --------------------------------------------------------------------------- #
class RecipeGuardTests(unittest.TestCase):
    def test_shell_scripts_parse(self):
        for path in [PREPARE_BOOST, DEPS_BUNDLE, RES_DEPS, REDIS_LIVE, MONGO_LIVE] + \
                    [os.path.join(CI_DIR, s) for s in GATE_SCRIPTS]:
            with self.subTest(path=os.path.basename(path)):
                proc = run(["bash", "-n", path], env=ENV)
                self.assertEqual(proc.returncode, 0, proc.stderr)

    def test_python_scripts_compile(self):
        for path in (CHANGED, RESULT,
                     os.path.join(CI_DIR, "check_network_tests.py"),
                     os.path.join(CI_DIR, "check_version_sync.py"),
                     os.path.join(CI_DIR, "api_surface.py"),
                     os.path.join(CI_DIR, "release_gate.py"),
                     os.path.abspath(__file__)):
            with self.subTest(path=os.path.basename(path)):
                compile(raw(path), path, "exec")

    def test_prepare_boost_print_plan_is_side_effect_free_and_pinned(self):
        proc = run(["bash", PREPARE_BOOST, "--print-plan"], env=ENV)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        plan = dict(
            line.split("=", 1) for line in proc.stdout.splitlines() if "=" in line
        )
        self.assertEqual(plan["boost_version"], "1.90.0")
        self.assertEqual(
            plan["boost_sha256"],
            "5e93d582aff26868d581a52ae78c7d8edf3f3064742c6e77901a1f18a437eea9",
        )
        self.assertEqual(plan["boost_libs"], "context")
        self.assertEqual(plan["boost_version_num"], "109000")
        self.assertEqual(
            plan["archive_url"],
            "https://archives.boost.io/release/1.90.0/source/boost_1_90_0.tar.gz",
        )

    def test_prepare_boost_refuses_existing_prefix(self):
        with tempfile.TemporaryDirectory() as td:
            existing = os.path.join(td, "prefix")
            os.makedirs(existing)
            proc = run(["bash", PREPARE_BOOST, existing], env=ENV)
            self.assertEqual(proc.returncode, 2, proc.stdout + proc.stderr)
            self.assertTrue(os.path.isdir(existing), "拒绝时不得改动已存在前缀")

    def test_prepare_boost_refuses_dangling_symlink(self):
        with tempfile.TemporaryDirectory() as td:
            link = os.path.join(td, "dangling")
            os.symlink(os.path.join(td, "never-created"), link)
            proc = run(["bash", PREPARE_BOOST, link], env=ENV)
            self.assertEqual(proc.returncode, 2, proc.stdout + proc.stderr)
            self.assertTrue(os.path.islink(link))

    # ---- Boost 源码归档缓存：只复用已完整 SHA256 校验的归档 ----
    def _acquire_boost_archive(self, state, payload, expected_sha):
        """直接调用真实脚本里的 acquire_boost_archive()（无网络、无 b2）。

        curl 由桩替代并记录调用次数；锁定 SHA256 只在调用方 shell 里覆盖，
        脚本自身从不从环境读取期望值（生产无法被环境变量绕过校验）。
        """
        with tempfile.TemporaryDirectory() as td:
            work = os.path.join(td, "work")
            cache = os.path.join(td, "cache")
            bindir = os.path.join(td, "bin")
            for path in (work, cache, bindir):
                os.makedirs(path)
            payload_path = os.path.join(td, "payload")
            with open(payload_path, "wb") as handle:
                handle.write(payload)
            curl_log = os.path.join(td, "curl.log")
            curl = os.path.join(bindir, "curl")
            with open(curl, "w", encoding="utf-8") as handle:
                handle.write(
                    "#!/usr/bin/env bash\n"
                    "set -eu\n"
                    "printf '%s\\n' \"$*\" >> \"$FAKE_CURL_LOG\"\n"
                    "out=''\n"
                    "while [ $# -gt 0 ]; do [ \"$1\" = '-o' ] && out=\"$2\"; shift; done\n"
                    "[ -n \"$out\" ] || exit 2\n"
                    "cp -- \"$FAKE_CURL_PAYLOAD\" \"$out\"\n"
                )
            os.chmod(curl, 0o755)
            archive = os.path.join(cache, "boost_1_90_0.tar.gz")
            if state == "hit":
                with open(archive, "wb") as handle:
                    handle.write(payload)
            elif state == "corrupt":
                with open(archive, "wb") as handle:
                    handle.write(b"corrupt")
            elif state == "symlink":
                os.symlink(payload_path, archive)
            script = (
                "set -euo pipefail\n"
                f"source {PREPARE_BOOST!r}\n"
                f"BOOST_SHA256={expected_sha!r}\n"
                "V_US=1_90_0\n"
                "ARCHIVE_URL=https://example.invalid/boost.tar.gz\n"
                f"BOOST_SOURCE_CACHE={cache!r}\n"
                f"WORK={work!r}\n"
                "acquire_boost_archive \"$WORK\"\n"
            )
            env = dict(
                ENV,
                PATH=bindir + os.pathsep + ENV.get("PATH", ""),
                FAKE_CURL_LOG=curl_log,
                FAKE_CURL_PAYLOAD=payload_path,
            )
            proc = run(["bash", "-c", script], env=env)
            calls = 0
            if os.path.exists(curl_log):
                with open(curl_log, encoding="utf-8") as handle:
                    calls = len([line for line in handle if line.strip()])
            cached = None
            if os.path.isfile(archive) and not os.path.islink(archive):
                with open(archive, "rb") as handle:
                    cached = handle.read()
            return proc, calls, cached

    def test_boost_source_cache_hit_skips_download(self):
        payload = b"locked-boost-archive"
        sha = hashlib.sha256(payload).hexdigest()
        proc, calls, cached = self._acquire_boost_archive("hit", payload, sha)
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        self.assertIn("命中源码缓存", proc.stdout)
        self.assertEqual(calls, 0, "命中时不得再访问网络")
        self.assertEqual(cached, payload)

    def test_boost_source_cache_miss_downloads_and_writes_back(self):
        payload = b"downloaded-boost-archive"
        sha = hashlib.sha256(payload).hexdigest()
        proc, calls, cached = self._acquire_boost_archive("missing", payload, sha)
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        self.assertIn("回写源码缓存", proc.stdout)
        self.assertEqual(calls, 1)
        self.assertEqual(cached, payload)

    def test_boost_source_cache_corrupt_redownloads_and_replaces(self):
        payload = b"re-downloaded-boost-archive"
        sha = hashlib.sha256(payload).hexdigest()
        proc, calls, cached = self._acquire_boost_archive("corrupt", payload, sha)
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        self.assertIn("损坏", proc.stdout)
        self.assertIn("重新下载", proc.stdout)
        self.assertEqual(calls, 1)
        self.assertEqual(cached, payload, "损坏条目必须被校验后的下载结果替换")

    def test_boost_source_cache_symlink_is_rejected(self):
        payload = b"symlinked-boost-archive"
        sha = hashlib.sha256(payload).hexdigest()
        proc, calls, cached = self._acquire_boost_archive("symlink", payload, sha)
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        self.assertIn("symlink", proc.stdout)
        self.assertEqual(calls, 1)
        self.assertEqual(cached, payload)

    def test_boost_source_cache_download_sha_mismatch_is_fatal(self):
        payload = b"tampered-download"
        sha = hashlib.sha256(b"expected-bytes").hexdigest()
        proc, calls, cached = self._acquire_boost_archive("missing", payload, sha)
        self.assertNotEqual(proc.returncode, 0)
        self.assertIn("sha256 不符", proc.stderr)
        self.assertEqual(calls, 1)
        self.assertIsNone(cached, "未通过校验的下载不得进入缓存")

    def test_deps_bundle_rejects_unknown_subcommand(self):
        proc = run(["bash", DEPS_BUNDLE, "bogus"], env=ENV)
        self.assertEqual(proc.returncode, 2, proc.stdout + proc.stderr)

    def test_shadow_entry_and_superseded_scripts_removed(self):
        workflows = os.path.join(WORKTREE, ".github", "workflows")
        self.assertFalse(
            os.path.exists(os.path.join(workflows, "ci-shadow-v1.yml")),
            "影子 workflow 应已删除",
        )
        for name in ("run_infra_gate.sh", "required_result_gate.sh"):
            self.assertFalse(
                os.path.exists(os.path.join(CI_DIR, name)), f"{name} 应已删除"
            )
        # shared callee 已删除（D3 本仓内联）。
        self.assertFalse(
            os.path.isdir(os.path.join(CI_DIR, "shared")),
            "scripts/ci/shared 应已删除",
        )

    def test_verify_coroutine_pin_rejects_bad_format(self):
        script = os.path.join(CI_DIR, "verify_coroutine_pin.sh")
        with tempfile.TemporaryDirectory() as td:
            for content, ok in (
                (b"a" * 40 + b"\n", True),
                (b"A" * 40 + b"\n", False),
                (b"a" * 39 + b"\n", False),
                (b"a" * 41 + b"\n", False),
                (b"", False),
            ):
                pin = os.path.join(td, "coroutine.sha")
                with open(pin, "wb") as handle:
                    handle.write(content)
                proc = run(["bash", script, pin], env=ENV)
                self.assertEqual(proc.returncode == 0, ok,
                                 f"content={content!r}: {proc.stdout + proc.stderr}")


# --------------------------------------------------------------------------- #
# changed_files 路由 + 本仓内联分类
# --------------------------------------------------------------------------- #
def _git(repo, *args):
    return run(["git", "-C", repo, *args], env=ENV)


def _init_repo(repo):
    _git(repo, "init", "-q", "-b", "main")
    _git(repo, "config", "user.email", "ci@test")
    _git(repo, "config", "user.name", "ci")
    _git(repo, "config", "commit.gpgsign", "false")


def _commit(repo, relpath, content, message):
    full = os.path.join(repo, relpath)
    os.makedirs(os.path.dirname(full), exist_ok=True)
    with open(full, "w", encoding="utf-8") as handle:
        handle.write(content)
    _git(repo, "add", relpath)
    _git(repo, "commit", "-q", "-m", message)
    return _git(repo, "rev-parse", "HEAD").stdout.strip()


def _changed_files(repo, env_extra):
    out_path = os.path.join(repo, ".ci-output")
    env = dict(ENV, GITHUB_OUTPUT=out_path, **env_extra)
    proc = run([sys.executable, CHANGED], env=env, cwd=repo)
    with open(out_path, encoding="utf-8") as handle:
        values = dict(
            line.split("=", 1) for line in handle.read().splitlines() if "=" in line
        )
    return proc, values


class ChangedFilesRoutingTests(unittest.TestCase):
    def test_push_range_yields_real_paths(self):
        with tempfile.TemporaryDirectory() as repo:
            _init_repo(repo)
            first = _commit(repo, "docs/a.md", "a", "docs")
            second = _commit(repo, "src/x.cc", "x", "code")
            proc, values = _changed_files(
                repo,
                {"EVENT_NAME": "push", "BEFORE": first, "SHA": second,
                 "REF_NAME": "main"},
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertEqual(values["classifier_status"], "ok")
            self.assertEqual(json.loads(values["changed_files_json"]), ["src/x.cc"])
            self.assertEqual(values["classification"], "code")
            self.assertEqual(
                json.loads(values["event_json"]),
                {"name": "push", "head_ref": "main"},
            )

    def test_pull_request_three_dot(self):
        with tempfile.TemporaryDirectory() as repo:
            _init_repo(repo)
            base = _commit(repo, "docs/a.md", "a", "base")
            _git(repo, "update-ref", "refs/remotes/origin/main", base)
            _git(repo, "checkout", "-q", "-b", "feat")
            head = _commit(repo, "docs/ci/note.md", "n", "note")
            proc, values = _changed_files(
                repo,
                {"EVENT_NAME": "pull_request", "BASE_REF": "main", "SHA": head},
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertEqual(json.loads(values["changed_files_json"]),
                             ["docs/ci/note.md"])
            self.assertEqual(values["classification"], "docs-only")
            self.assertEqual(
                json.loads(values["event_json"]),
                {"name": "pull_request", "base_ref": "main"},
            )

    def test_unknown_range_falls_back_conservative(self):
        with tempfile.TemporaryDirectory() as repo:
            _init_repo(repo)
            first = _commit(repo, "src/x.cc", "x", "one")
            proc, values = _changed_files(
                repo,
                {"EVENT_NAME": "push", "BEFORE": "f" * 40, "SHA": first},
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertEqual(values["changed_files_json"], "[]")
            self.assertEqual(values["classifier_status"], "unknown")
            self.assertEqual(values["classification"], "unknown")

    def test_push_src_change_emits_focused_regex(self):
        with tempfile.TemporaryDirectory() as repo:
            _init_repo(repo)
            first = _commit(repo, "bbt/infra/http/Client.cc", "x", "base")
            head = _commit(repo, "bbt/infra/http/Server.cc", "y", "feat")
            proc, values = _changed_files(
                repo,
                {"EVENT_NAME": "push", "BEFORE": first, "SHA": head},
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertEqual(values["classification"], "code")
            self.assertEqual(values["focused"], r"^http\.net\.|^rpc\.net\.")

    def test_docs_only_change_emits_empty_focused(self):
        with tempfile.TemporaryDirectory() as repo:
            _init_repo(repo)
            first = _commit(repo, "src/x.cc", "x", "base")
            head = _commit(repo, "docs/a.md", "d", "docs")
            proc, values = _changed_files(
                repo,
                {"EVENT_NAME": "push", "BEFORE": first, "SHA": head},
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertEqual(values["classification"], "docs-only")
            self.assertEqual(values["focused"], "")

    def test_oversized_change_set_falls_back_to_empty(self):
        with tempfile.TemporaryDirectory() as repo:
            _init_repo(repo)
            first = _commit(repo, "src/gen0.cc", "0", "base")
            for i in range(1, 6):
                _commit(repo, f"src/gen{i}.cc", "x", f"c{i}")
            head = _git(repo, "rev-parse", "HEAD").stdout.strip()
            out_path = os.path.join(repo, ".o2")
            env = dict(ENV, GITHUB_OUTPUT=out_path, EVENT_NAME="push",
                       BEFORE=first, SHA=head)
            script = (
                "import sys; sys.path.insert(0, %r); "
                "import changed_files as m; m.MAX_FILES = 2; sys.exit(m.main())" % CI_DIR
            )
            proc = run([sys.executable, "-c", script], env=env, cwd=repo)
            with open(out_path, encoding="utf-8") as handle:
                values = dict(
                    line.split("=", 1)
                    for line in handle.read().splitlines() if "=" in line
                )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertEqual(values["changed_files_json"], "[]")
            self.assertEqual(values["classification"], "unknown")


# --------------------------------------------------------------------------- #
# result.py 契约（本仓内联，替代 shared result_contract）
# --------------------------------------------------------------------------- #
class ResultContractTests(unittest.TestCase):
    def _cli(self, payload):
        with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as handle:
            json.dump(payload, handle)
            path = handle.name
        proc = run([sys.executable, RESULT, "--file", path], env=ENV)
        os.unlink(path)
        return proc

    def _ok(self, results, required, optional=(), classification="code"):
        return self._cli({
            "results": results, "required": required,
            "optional": list(optional), "classification": classification,
        })

    def test_all_success_is_success(self):
        proc = self._ok({"changes": "success", "build": "success"},
                        ["changes"], ["build"])
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        self.assertEqual(json.loads(proc.stdout)["verdict"], "success")

    def test_docs_only_allows_optional_skip(self):
        proc = self._ok({"changes": "success", "build": "skipped", "test": "skipped"},
                        ["changes"], ["build", "test"], "docs-only")
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)

    def test_code_forbids_optional_skip(self):
        proc = self._ok({"changes": "success", "build": "skipped"},
                        ["changes"], ["build"], "code")
        self.assertEqual(proc.returncode, 1)

    def test_expected_skips_allows_optional_skip(self):
        proc = self._cli({
            "results": {"changes": "success", "docs-check": "success",
                        "build-and-gates": "success", "live": "skipped"},
            "required": ["changes", "docs-check"],
            "optional": ["build-and-gates", "live"],
            "expected_skips": ["live"],
            "classification": "code",
        })
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)

    def test_expected_skip_missing_result_key_fails(self):
        # expected_skips 只放行显式 skipped：live 结果键整体缺失时，
        # 「计划跳过」不得把未观察到的结果判成 success（fail-closed）。
        proc = self._cli({
            "results": {"changes": "success", "docs-check": "success",
                        "build-and-gates": "success"},
            "required": ["changes", "docs-check"],
            "optional": ["build-and-gates", "live"],
            "expected_skips": ["live"],
            "classification": "code",
        })
        self.assertEqual(proc.returncode, 1, proc.stdout + proc.stderr)
        out = json.loads(proc.stdout)
        self.assertEqual(out["verdict"], "failure")
        self.assertEqual(out["failed"], ["live"])

    def test_expected_skips_rejects_non_optional_members(self):
        proc = self._cli({
            "results": {"changes": "success", "live": "skipped"},
            "required": ["changes"], "optional": ["build"],
            "expected_skips": ["live"], "classification": "code",
        })
        self.assertEqual(proc.returncode, 3, proc.stdout + proc.stderr)

    def test_expected_skips_does_not_forgive_unlisted_optional(self):
        proc = self._cli({
            "results": {"changes": "success", "build": "skipped", "live": "skipped"},
            "required": ["changes"], "optional": ["build", "live"],
            "expected_skips": ["live"], "classification": "code",
        })
        self.assertEqual(proc.returncode, 1, proc.stdout + proc.stderr)
        self.assertEqual(json.loads(proc.stdout)["failed"], ["build"])

    def test_required_failure_is_failure(self):
        proc = self._ok({"changes": "failure", "build": "success"},
                        ["changes"], ["build"])
        self.assertEqual(proc.returncode, 1)

    def test_rejects_contract_violations(self):
        for payload, code in (
            ({"results": {}, "required": ["x"]}, "E_RESULT_EMPTY"),
            ({"results": {"x": "success"}, "required": []}, "E_REQUIRED_EMPTY"),
            ({"results": {"x": "success", "y": "success"}, "required": ["x"]},
             "E_RESULT_UNKNOWN_JOB"),
            ({"results": {"x": "bogus"}, "required": ["x"]}, "E_RESULT_STATUS"),
        ):
            proc = self._cli(payload)
            self.assertEqual(proc.returncode, 3, proc.stdout + proc.stderr)
            self.assertEqual(json.loads(proc.stdout)["code"], code)


# --------------------------------------------------------------------------- #
# prepared deps 闭包新行为（含 boost-prefix / protobuf-prefix 成员；负向 fail-closed）
# --------------------------------------------------------------------------- #
class PreparedDepsClosureTests(unittest.TestCase):
    def _fixture(self, root):
        for member in ("coroutine", "bbtools-core", "deps-prefix", "boost-prefix",
                       "protobuf-prefix"):
            os.makedirs(os.path.join(root, member), exist_ok=True)
        os.makedirs(os.path.join(root, "coroutine", "src"), exist_ok=True)
        with open(os.path.join(root, "coroutine", "src", "a.cc"), "w", encoding="utf-8") as fh:
            fh.write("int a;\n")
        os.symlink("a.cc", os.path.join(root, "coroutine", "src", "link.cc"))
        for module in ("hiredis", "mongoc", "mongocxx"):
            libdir = os.path.join(root, "deps-prefix", module, "lib")
            os.makedirs(libdir, exist_ok=True)
            with open(os.path.join(libdir, f"lib{module}.so"), "w", encoding="utf-8") as fh:
                fh.write("x")
        os.makedirs(os.path.join(root, "boost-prefix", "lib"), exist_ok=True)
        with open(os.path.join(root, "boost-prefix", "lib", "libboost_context.so"),
                  "w", encoding="utf-8") as fh:
            fh.write("b")
        pb_libdir = os.path.join(root, "protobuf-prefix", "usr", "lib", "x86_64-linux-gnu")
        os.makedirs(pb_libdir, exist_ok=True)
        with open(os.path.join(pb_libdir, "libprotobuf.so.32.0.12"),
                  "w", encoding="utf-8") as fh:
            fh.write("p")
        os.symlink("libprotobuf.so.32.0.12", os.path.join(pb_libdir, "libprotobuf.so"))

    def test_pack_unpack_roundtrip_includes_boost_prefix(self):
        with tempfile.TemporaryDirectory() as td:
            root = os.path.join(td, "ws")
            os.mkdir(root)
            self._fixture(root)
            tar = os.path.join(root, "deps-bundle.tar")
            meta = os.path.join(root, "deps-bundle.meta")
            pack = run(["bash", DEPS_BUNDLE, "pack", "--root", root,
                        "--out", tar, "--meta", meta], env=ENV)
            self.assertEqual(pack.returncode, 0, pack.stdout + pack.stderr)
            meta_text = raw(meta)
            self.assertIn("boost-prefix", meta_text)
            self.assertIn("protobuf-prefix", meta_text)
            m = re.search(r"^sha256=([0-9a-f]{64})$", meta_text, re.M)
            self.assertIsNotNone(m, meta_text)
            self.assertIn("symlinks=2", meta_text)

            env_file = os.path.join(td, "gh_env")
            env = dict(ENV, GITHUB_ENV=env_file)
            unpack = run(["bash", DEPS_BUNDLE, "unpack", "--tar", tar, "--meta", meta,
                          "--expect-sha", m.group(1), "--dest", root], env=env)
            self.assertEqual(unpack.returncode, 0, unpack.stdout + unpack.stderr)
            loader = raw(env_file)
            self.assertIn("boost-prefix/lib", loader)
            self.assertIn("deps-prefix/hiredis/lib", loader)
            self.assertIn("protobuf-prefix/usr/lib/x86_64-linux-gnu", loader)

    def test_unpack_rejects_wrong_expected_sha(self):
        with tempfile.TemporaryDirectory() as td:
            root = os.path.join(td, "ws")
            os.mkdir(root)
            self._fixture(root)
            tar = os.path.join(root, "deps-bundle.tar")
            meta = os.path.join(root, "deps-bundle.meta")
            run(["bash", DEPS_BUNDLE, "pack", "--root", root, "--out", tar,
                 "--meta", meta], env=ENV)
            proc = run(["bash", DEPS_BUNDLE, "unpack", "--tar", tar, "--meta", meta,
                        "--expect-sha", "0" * 64, "--dest", root], env=ENV)
            self.assertNotEqual(proc.returncode, 0)
            self.assertIn("expected sha", proc.stderr)

    def test_unpack_rejects_tampered_archive(self):
        with tempfile.TemporaryDirectory() as td:
            root = os.path.join(td, "ws")
            os.mkdir(root)
            self._fixture(root)
            tar = os.path.join(root, "deps-bundle.tar")
            meta = os.path.join(root, "deps-bundle.meta")
            pack = run(["bash", DEPS_BUNDLE, "pack", "--root", root, "--out", tar,
                        "--meta", meta], env=ENV)
            self.assertEqual(pack.returncode, 0, pack.stderr)
            m = re.search(r"^sha256=([0-9a-f]{64})$", raw(meta), re.M)
            with open(tar, "ab") as fh:
                fh.write(b"tamper")
            proc = run(["bash", DEPS_BUNDLE, "unpack", "--tar", tar, "--meta", meta,
                        "--expect-sha", m.group(1), "--dest", root], env=ENV)
            self.assertNotEqual(proc.returncode, 0)
            self.assertIn("sha256 不匹配", proc.stderr)


# --------------------------------------------------------------------------- #
# network-only 报告门禁：测试夹具不是构建/运行证据。
# --------------------------------------------------------------------------- #
class NetworkReportTests(unittest.TestCase):
    def setUp(self):
        import runpy
        import xml.etree.ElementTree as ET
        module = runpy.run_path(os.path.join(CI_DIR, 'check_network_tests.py'))
        self.check = module['check']
        names = sorted(module['REQUIRED'])
        names += [f'net.fixture_{i}' for i in range(111 - len(names))]
        self.registration = {'tests': [{'name': name} for name in names]}
        self.report = ET.Element('testsuite')
        for name in names:
            ET.SubElement(self.report, 'testcase', name=name)

    def test_complete_report(self):
        self.check(self.registration, self.report)

    def test_empty_or_incomplete_registration_rejected(self):
        for registration in ({'tests': []}, {'tests': self.registration['tests'][:-1]}):
            with self.assertRaises(ValueError):
                self.check(registration, self.report)

    def test_missing_or_duplicate_result_rejected(self):
        import copy
        for replacement in (None, self.report[0]):
            report = copy.deepcopy(self.report)
            report.remove(report[-1])
            if replacement is not None:
                report.append(copy.deepcopy(replacement))
            with self.assertRaises(ValueError):
                self.check(self.registration, report)

    def test_failed_error_or_skipped_rejected(self):
        import copy
        import xml.etree.ElementTree as ET
        for tag in ('failure', 'error', 'skipped'):
            report = copy.deepcopy(self.report)
            ET.SubElement(report[0], tag)
            with self.assertRaises(ValueError):
                self.check(self.registration, report)


# --------------------------------------------------------------------------- #
# Stable smoke profile：required_smoke.txt 必须与 Stable CMake 注册中的 smoke
# 标签集一致。MCP/Consul 的 smoke 标签保留给本地显式启用的构建。
# --------------------------------------------------------------------------- #
class SmokeSelectionTests(unittest.TestCase):
    REQUIRED_SMOKE = os.path.join(CI_DIR, "required_smoke.txt")
    TESTS_CMAKE = os.path.join(WORKTREE, "tests", "CMakeLists.txt")

    def _labels(self):
        labels = {}
        for module in ("common", "config", "mongo", "net", "http", "redis"):
            text = raw(os.path.join(WORKTREE, "tests", module, "CMakeLists.txt"))
            # Expand the actual flat foreach case lists before parsing properties.
            def expand(match):
                variable, values, body = match.groups()
                return "\n".join(body.replace("${" + variable + "}", value)
                                 for value in values.split())
            text = re.sub(r'foreach\((\w+)\s+([^)]*)\)(.*?)endforeach\(\)',
                          expand, text, flags=re.S)
            for match in re.finditer(
                    r'set_tests_properties\((.*?)\s+PROPERTIES\s+([^)]*)\)', text, re.S):
                names, properties = match.groups()
                value = re.search(r'LABELS\s+"([^"]*)"', properties)
                if value:
                    for name in names.split():
                        labels[name] = set(value.group(1).split(";"))
        return labels

    def _smoke_labeled(self):
        return {name for name, labels in self._labels().items() if "smoke" in labels}

    def _required(self):
        return {line.strip() for line in raw(self.REQUIRED_SMOKE).splitlines()
                if line.strip() and not line.lstrip().startswith("#")}

    def test_required_smoke_matches_cmake_labels(self):
        labeled = self._smoke_labeled()
        required = self._required()
        self.assertTrue(required, "required_smoke.txt 为空")
        self.assertEqual(labeled, required,
                         f"smoke label 集与必选清单不一致: {sorted(labeled ^ required)}")

    def test_required_smoke_subset_of_unit_labels(self):
        # smoke 是 unit 的选集子集（每项 smoke 必须同为 unit），防止打错 label 轴。
        labels = self._labels()
        for name in self._required():
            self.assertIn(name, labels, f"{name} 未注册")
            self.assertIn("unit", labels[name], f"{name} 缺 unit label")



# --------------------------------------------------------------------------- #
# workflow 编排契约：ci.yml 的 PR 路径不跑深度门禁/live，调度入口由
# test-depth 显式打开（防止把深度门禁塞回默认路径的回归）。
# --------------------------------------------------------------------------- #
class WorkflowOrchestrationTests(unittest.TestCase):
    WORKFLOW = os.path.join(WORKTREE, ".github", "workflows", "ci.yml")

    def _build_job(self):
        text = raw(self.WORKFLOW)
        return text[text.index("\n  build-and-gates:\n"):text.index("\n  live:\n")]

    def _build_step(self, marker):
        job = self._build_job()
        blocks = [b for b in self._step_blocks() if b in job and marker in b]
        self.assertEqual(len(blocks), 1, f"build-and-gates: {marker}")
        return blocks[0]

    def test_fast_requires_auto_event_and_exact_single_module_impact(self):
        text = raw(self.WORKFLOW)
        changes = text[text.index("\n  changes:\n"):text.index("\n  docs-check:\n")]
        self.assertIn("      stable_impact: ${{ steps.diff.outputs.stable_impact }}", changes.splitlines())
        job = self._build_job().splitlines()
        impact = "needs.changes.outputs.stable_impact"
        direct = f"join(fromJSON({impact}).direct, ',')"
        self.assertIn(f"      STABLE_IMPACT: ${{{{ {impact} }}}}", job)
        # 数组精确匹配，混合模块不会因包含一个可 Fast 模块而进入 Fast。
        self.assertEqual(
            [line for line in job if line.startswith("      FAST_MODULE:")],
            ["      FAST_MODULE: ${{ github.event_name != 'workflow_dispatch'"
            f" && !fromJSON({impact}).experimental"
            f" && contains(fromJSON('[\"config\",\"net\",\"http\",\"rpc\",\"redis\",\"mongo\"]'), {direct})"
            f" && {direct} || '' }}}}"],
        )
        fast = self._build_step("infra/scripts/ci/fast_gate.py")
        self.assertIn("        if: ${{ env.FAST_MODULE != '' }}", fast.splitlines())
        self.assertIn('--impact "$STABLE_IMPACT"', fast)
        self.assertIn('--build-dir "$BUILD_DIR"', fast)
        self.assertIn('--boost-prefix "$BOOST_PREFIX" "${args[@]}"', fast)
        self.assertIn(
            '          case "$FAST_MODULE" in\n'
            '            net) args+=(--deps-prefix "$DEPS_PREFIX" --protobuf-prefix "$PROTOBUF_PREFIX") ;;\n'
            '            rpc) args+=(--protobuf-prefix "$PROTOBUF_PREFIX") ;;\n'
            '            redis|mongo) args+=(--deps-prefix "$DEPS_PREFIX") ;;\n'
            '          esac\n', fast,
        )

    def test_pr_path_runs_smoke_release_gate(self):
        # 未命中 Fast（包括混合、Experimental、手动）的路径保留 smoke/full 分流。
        release = self._build_step("run: bash infra/scripts/ci/release_gate.sh").splitlines()
        self.assertIn("        if: ${{ env.FAST_MODULE == '' }}", release)
        self.assertIn(
            "          RELEASE_GATE_MODE: ${{ (env.TEST_DEPTH == 'extended' || "
            "env.TEST_DEPTH == 'full') && 'full' || 'smoke' }}", release,
        )

    def test_live_gated_to_dispatch_depth(self):
        text = raw(self.WORKFLOW)
        self.assertIn("test-depth", text)
        self.assertIn("expected_skips", text)
        # live job 必须带深度条件，PR 默认路径不跑（job if 不支持 env
        # context，直接钉 inputs.test-depth 表达式）
        self.assertRegex(
            text,
            r"(?s)live:\s*\n\s*needs:.*?github\.event_name == 'workflow_dispatch'"
            r".*?inputs\.test-depth == 'full'")

    def test_deep_gates_gated_to_extended_full(self):
        text = raw(self.WORKFLOW)
        for gate in ("debug_gate.sh", "network_gate.sh", "redis_net_gate.sh"):
            self.assertIn(gate, text)
        # 深度 step 的 if 条件必须指向 extended|full
        self.assertIn("TEST_DEPTH == 'extended'", text)

    def test_pr_path_appends_focused_run_when_mapped(self):
        # 必要 focused 入口：changes 输出 focused 正则，build-and-gates 在同一
        # 构建树按非空条件追加 run_test_profile.sh --profile focused。
        text = raw(self.WORKFLOW)
        self.assertIn("focused: ${{ steps.diff.outputs.focused }}", text)
        focused = self._build_step("--profile focused")
        self.assertIn(
            "        if: ${{ env.FAST_MODULE == '' && needs.changes.outputs.focused != '' }}",
            focused.splitlines(),
        )
        self.assertIn('bash infra/scripts/ci/run_test_profile.sh --build-dir "$BUILD_DIR"', focused)
        self.assertIn('--regex "${{ needs.changes.outputs.focused }}"', focused)
        self.assertIn('--junit "$BUILD_DIR/junit-focused.xml"', focused)

    def test_experimental_gate_is_independent_of_ci_and_release(self):
        workflows = os.path.dirname(self.WORKFLOW)
        experimental = raw(os.path.join(workflows, "experimental.yml"))
        self.assertRegex(experimental, r"(?m)^        run: bash infra/scripts/ci/experimental_gate\.sh$")
        for name in ("ci.yml", "release.yml"):
            with self.subTest(workflow=name):
                self.assertNotRegex(raw(os.path.join(workflows, name)),
                                    r"experimental_gate\.sh|experimental\.ya?ml")

    def test_release_requires_both_sanitizers_before_publish(self):
        release = raw(os.path.join(os.path.dirname(self.WORKFLOW), "release.yml"))
        sanitizer = release[release.index("\n  sanitizer:\n"):release.index("\n  publish:\n")]
        job = sanitizer.split("\n    steps:\n", 1)[0]
        self.assertIn("    if: github.ref == 'refs/heads/main'", job.splitlines())
        self.assertRegex(job, r"(?m)^    permissions:\n      contents: read\n    \S")
        # 钉住整个 strategy，避免 include/exclude 或输入表达式悄悄少跑一档。
        self.assertRegex(job, r"(?m)^    strategy:\n      fail-fast: false\n"
                         r"      matrix:\n        mode: \[asan-ubsan, tsan\]\n    \S")
        for setting in (
            "BUILD_DIR: ${{ github.workspace }}/build-sanitizer-${{ matrix.mode }}",
            "SANITIZER_SOURCE_DIR: ${{ github.workspace }}/infra",
            "SANITIZER_MODE: ${{ matrix.mode }}",
        ):
            self.assertIn("      " + setting, job.splitlines())
        self.assertIn("  SOURCE_SHA: ${{ inputs.source_sha }}", release.splitlines())
        self.assertNotRegex(sanitizer, r"(?m)^ +(?:- )?continue-on-error\s*:")

        steps = self._step_blocks(sanitizer)
        for step in steps:
            # 仅上传证据可在失败后条件执行；检出、校验、实跑步骤均不可跳过。
            if "uses: actions/upload-artifact@" not in step:
                self.assertNotRegex(step, r"(?m)^ {6}(?:- |  )if\s*:")
            if "uses: actions/checkout@" in step:
                self.assertIn("          persist-credentials: false", step.splitlines())
        for path, ref in (("trusted", "github.sha"), ("infra", "inputs.source_sha")):
            with self.subTest(checkout=path):
                checkouts = [s for s in steps if f"          path: {path}" in s.splitlines()]
                self.assertEqual(len(checkouts), 1)
                self.assertRegex(checkouts[0], r"(?m)^        uses: actions/checkout@[0-9a-f]{40}$")
                self.assertIn("          ref: ${{ " + ref + " }}", checkouts[0].splitlines())
                self.assertNotRegex(checkouts[0], r"(?m)^          repository:")

        identity = [s for s in steps if "        id: pin" in s.splitlines()]
        self.assertEqual(len(identity), 1)
        for path, sha in (("infra", "SOURCE_SHA"), ("trusted", "GITHUB_SHA")):
            self.assertIn(f'          test "$(git -C {path} rev-parse HEAD)" = "${sha}"',
                          identity[0].splitlines())
        self.assertIn('          [[ "$SOURCE_SHA" =~ ^[0-9a-f]{40}$ ]]', identity[0].splitlines())

        gates = [s for s in steps if "sanitizer_gate.sh" in s]
        self.assertEqual(len(gates), 1)
        self.assertLess(steps.index(identity[0]), steps.index(gates[0]))
        for step in (identity[0], gates[0]):
            self.assertIn("        run: |\n          set -euo pipefail\n", step)
        # tee 成功不能掩盖插桩失败；只允许受信副本的脚本接收本档 mode。
        self.assertEqual(gates[0].splitlines()[-2:], [
            '          bash trusted/scripts/ci/sanitizer_gate.sh "$SANITIZER_MODE" 2>&1 \\',
            '            | tee "$RUNNER_TEMP/sanitizer.log"',
        ])

        dispatch = release[release.index("\n    inputs:\n"):release.index("\npermissions:")]
        self.assertRegex(dispatch, r"(?m)^      dry_run:\n(?:        [^\n]*\n)*"
                         r"        type: boolean\n        default: false$")
        publish = release[release.index("\n  publish:\n"):].split("\n    steps:\n", 1)[0]
        self.assertIn("    needs: [gate, sanitizer]", publish.splitlines())
        self.assertIn(
            "    if: ${{ github.ref == 'refs/heads/main' && inputs.dry_run != true"
            " && needs.gate.result == 'success' && needs.sanitizer.result == 'success' }}",
            publish.splitlines(),
        )
        self.assertIn("    environment:\n      name: ${{ inputs.release_kind == 'stable'"
                      " && 'release-stable' || 'release-rc' }}\n", publish)
        self.assertNotRegex(raw(self.WORKFLOW), r"(?m)^  sanitizer:|sanitizer_gate\.sh|asan-ubsan|\btsan\b")

    def test_fast_junit_is_uploaded_with_smoke_artifact(self):
        self.assertIn("  BUILD_DIR: ${{ github.workspace }}/build", raw(self.WORKFLOW).splitlines())
        artifact = self._build_step("name: smoke-test-results")
        self.assertIn("uses: actions/upload-artifact@", artifact)
        lines = artifact.splitlines()
        self.assertIn("        if: ${{ always() && env.TEST_DEPTH == 'smoke' }}", lines)
        for profile in ("smoke", "focused", "fast"):
            self.assertIn(f"            ${{{{ github.workspace }}}}/build/junit-{profile}.xml", lines)
        self.assertRegex(raw(os.path.join(CI_DIR, "fast_gate.py")),
                         r'"--junit",\s*str\(out / "junit-fast\.xml"\)')

    def test_deps_fast_routes_use_minimal_module_scopes(self):
        deps = self._build_step("id: deps")
        self.assertNotRegex(deps, r"(?m)^        if:")
        self.assertIn(
            '          scope=all\n'
            '          components=all\n'
            '          case "$FAST_MODULE" in\n'
            '            config|http) scope=boost ;;\n'
            '            net) components=hiredis ;;\n'
            '            rpc) scope=boost-protobuf ;;\n'
            '            redis) scope=boost-resources; components=hiredis ;;\n'
            '            mongo) scope=boost-resources; components=mongo ;;\n'
            '          esac\n'
            '          bash infra/scripts/ci/prepare_deps.sh \\\n'
            '            --dependency-scope "$scope" --resource-components "$components" \\\n', deps,
        )
        self.assertIn('            --protobuf-prefix "$PROTOBUF_PREFIX" \\', deps.splitlines())

    def test_required_gate_inputs_classified_code(self):
        # F-02：仅改 scripts/ci/required_*.txt 不得落入 docs-only。
        import changed_files
        for name in ("required_smoke.txt", "required_rpc_http_net.txt",
                     "required_debug_legacy.txt", "required_network_tests.txt"):
            self.assertEqual(
                changed_files.classify_path(f"scripts/ci/{name}"), "code")

    # ---- 跨 run 缓存契约：pinned action、受限 path、先于 deps、fork/bypass 禁用 ----
    def _step_blocks(self, text=None):
        if text is None:
            text = raw(self.WORKFLOW)
        markers = [m.start() for m in re.finditer(
            r"(?m)^      - |^  [A-Za-z][A-Za-z0-9_-]*:$", text)]
        markers.append(len(text))
        return [text[markers[i]:markers[i + 1]]
                for i in range(len(markers) - 1)
                if text.startswith("      - ", markers[i])]

    def _cache_blocks(self):
        return [block for block in self._step_blocks() if "actions/cache" in block]

    def test_cache_steps_pinned_and_scoped(self):
        blocks = self._cache_blocks()
        self.assertEqual(len(blocks), 4, "只允许 ccache/Boost 各一对 restore/save")
        # job 级 env 不允许 runner context，path 用步骤级 runner.temp；目录名由
        # 初始化步骤写进 $GITHUB_ENV 供 run 步骤使用。
        allowed_paths = {"${{ runner.temp }}/ccache", "${{ runner.temp }}/src-cache"}
        for block in blocks:
            with self.subTest(step=block.splitlines()[1]):
                match = re.search(
                    r"(?m)^\s*uses: (actions/cache/(?:restore|save))@([0-9a-f]{40})$",
                    block)
                self.assertIsNotNone(
                    match, f"缓存 action 必须是 pinned restore/save: {block[:200]}")
                path = re.search(r"(?m)^\s*path: (.+)$", block)
                self.assertIsNotNone(path, block)
                path_value = path.group(1).strip() if path else ""
                self.assertIn(path_value, allowed_paths)
                for forbidden in ("build", ".ci-work", "-prefix", "deps-bundle"):
                    self.assertNotIn(forbidden, path_value, "缓存不得覆盖构建树/前缀")
                # 缓存服务/配额故障只降级，不阻断构建与门禁。
                self.assertIn("continue-on-error: true", block)
        text = raw(self.WORKFLOW)
        self.assertNotIn("actions/cache@", text, "禁用浮动 actions/cache 与 cache: 简写")
        self.assertNotRegex(text, r"(?m)^\s*cache:\s")

    def test_cache_steps_order_and_bypass_disable(self):
        text = raw(self.WORKFLOW)

        def pos(needle):
            self.assertIn(needle, text)
            return text.index(needle)

        install = pos('name: "安装 ccache')
        restore_ccache = pos('name: "恢复 ccache 对象缓存')
        restore_boost = pos('name: "恢复 Boost 源码归档缓存')
        reconfigure = pos('name: "恢复后固化 ccache 配置')
        deps = pos('name: "复现锁定依赖前缀')
        boost_save = pos('name: "保存 Boost 源码归档缓存')
        release = pos('name: "Release 构建 + smoke')
        ccache_save = pos('name: "保存 ccache 对象缓存')
        self.assertLess(install, restore_ccache)
        self.assertLess(restore_ccache, deps, "ccache 必须先于 deps 恢复")
        self.assertLess(restore_boost, deps)
        # 恢复的归档带旧 ccache.conf：配置在恢复之后重新固化，并在 deps/编译前归零统计。
        self.assertLess(restore_ccache, reconfigure)
        self.assertLess(restore_boost, reconfigure)
        self.assertLess(reconfigure, deps, "固化配置必须早于 deps（其 launcher 依赖它）")
        self.assertIn("ccache --zero-stats", text)
        self.assertLess(deps, boost_save)
        self.assertLess(release, ccache_save)
        # cache-bypass / cache-enabled=false 连安装都跳过：否则 deps recipe 见到
        # ccache 会自动加 launcher，绕过“完整禁用”。
        install_block = [b for b in self._step_blocks() if "安装 ccache" in b][0]
        self.assertIn("env.CACHE_ENABLED == 'true'", install_block)
        self.assertIn("env.CACHE_ALLOWED == 'true'", install_block)
        # 缓存步骤只在 build-and-gates job 内。
        start = pos("\n  build-and-gates:")
        end = pos("\n  live:")
        for needle in ('name: "安装 ccache', 'name: "恢复 ccache 对象缓存',
                       'name: "恢复 Boost 源码归档缓存', 'name: "保存 Boost 源码归档缓存',
                       'name: "保存 ccache 对象缓存'):
            self.assertTrue(start < pos(needle) < end, needle)
        # 未声明 secret / 权限变化。
        self.assertNotIn("secrets.", text)

    def test_boost_source_cache_is_push_only_and_content_addressed(self):
        text = raw(self.WORKFLOW)
        key = "boost-src-1.90.0-5e93d582aff2"
        self.assertIn(f"key: {key}", text)
        save_block = [b for b in self._step_blocks()
                      if "保存 Boost 源码归档缓存" in b][0]
        self.assertIn("github.event_name == 'push'", save_block,
                      "共享源码归档只由 main push 建立")
        self.assertIn("env.CACHE_ENABLED == 'true'", save_block)
        # 依赖步骤把缓存目录交给 prepare_boost.sh（不加命令行参数）。
        deps_block = [b for b in self._step_blocks()
                      if "复现锁定依赖前缀" in b][0]
        # 目录经初始化步骤进入 $GITHUB_ENV，job 级 env 不再出现 runner context。
        self.assertIn('echo "BOOST_SOURCE_CACHE=$RUNNER_TEMP/src-cache"', raw(self.WORKFLOW))
        self.assertNotIn("BOOST_SOURCE_CACHE", deps_block,
                         "缓存目录经 job env 继承，不改被断言的字面量调用")

    def test_fork_pr_keeps_object_cache_disabled(self):
        text = raw(self.WORKFLOW)
        self.assertIn("CACHE_ALLOWED", text)
        resolve = raw(os.path.join(CI_DIR, "resolve_ccache.sh"))
        self.assertIn("fork PR", resolve)
        self.assertIn('"${HEAD_REPO:-}" != "${REPO:-}"', resolve)

        with tempfile.TemporaryDirectory() as td:
            # 让 `command -v ccache` 恒成立，隔离出 fork/bypass 两个条件本身。
            bindir = os.path.join(td, "bin")
            os.makedirs(bindir)
            fake = os.path.join(bindir, "ccache")
            with open(fake, "w", encoding="utf-8") as handle:
                handle.write("#!/bin/sh\nexit 0\n")
            os.chmod(fake, 0o755)
            for extra, expected in (
                ({"EVENT_NAME": "pull_request", "HEAD_REPO": "fork/repo",
                  "REPO": "yqm-307/bbtools-infra", "CACHE_ENABLED": "true"}, "false"),
                ({"EVENT_NAME": "pull_request", "HEAD_REPO": "yqm-307/bbtools-infra",
                  "REPO": "yqm-307/bbtools-infra", "CACHE_ENABLED": "true"}, "true"),
                ({"EVENT_NAME": "workflow_dispatch", "CACHE_ENABLED": "false"}, "false"),
                ({"EVENT_NAME": "push", "CACHE_ENABLED": "true"}, "true"),
            ):
                out = os.path.join(td, "out")
                env = dict(ENV, PATH=bindir + os.pathsep + ENV.get("PATH", ""),
                           GITHUB_OUTPUT=out, **extra)
                proc = run(["bash", os.path.join(CI_DIR, "resolve_ccache.sh")], env=env)
                self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
                with open(out, encoding="utf-8") as handle:
                    values = dict(
                        line.split("=", 1)
                        for line in handle.read().splitlines() if "=" in line)
                self.assertEqual(values["enabled"], expected, extra)

    def test_api_contract_parallel_and_pr_skips_deps_bundle_pack(self):
        text = raw(self.WORKFLOW)
        self.assertIn("check_version_sync.py", text)
        result = text[text.index("\n  result:"):]
        self.assertIn("    needs: [changes, docs-check, api-contract, build-and-gates, live]",
                      result.splitlines())
        self.assertIn('"required":["changes","docs-check","api-contract"]', result)
        pack_blocks = [b for b in self._step_blocks() if "打包 prepared deps" in b]
        self.assertEqual(len(pack_blocks), 1)
        self.assertIn("inputs.test-depth == 'full' || inputs.test-depth == 'live'", pack_blocks[0])

    def test_stable_api_docs_and_full_docs_use_separate_gates(self):
        ci = raw(self.WORKFLOW)
        api_job = ci[ci.index("\n  api-contract:\n"):ci.index("\n  build-and-gates:\n")]
        docs = raw(os.path.join(WORKTREE, ".github", "workflows", "docs.yml"))
        docs_job = docs[docs.index("\n  build:\n"):docs.index("\n  deploy:\n")]

        def docs_step(job, scope):
            steps = [b.splitlines() for b in self._step_blocks(job)]
            builds = [lines for lines in steps if "          bash scripts/docs/build_docs.sh" in lines]
            self.assertEqual(len(builds), 1, f"{scope} docs build step")
            lines = builds[0]
            self.assertIn(f"          DOCS_SCOPE: {scope}", lines)
            self.assertIn('          DOCS_WERROR: "1"', lines)
            return lines

        stable = docs_step(api_job, "stable")
        full = docs_step(docs_job, "full")
        run = re.sub(r" +\\\n +", " ", "\n".join(stable)).splitlines()
        check = "python3 -I scripts/ci/api_surface.py --check"
        inputs = '--xml-dir "$DOCS_OUT/xml" --modules scripts/docs/modules.json'
        self.assertIn(f"          {check} {inputs} --baseline docs/api-surface.json", run)
        self.assertIn('              git show "${base_rev}:docs/api-surface.json" > '
                      '"$RUNNER_TEMP/base-api-surface.json"', run)
        self.assertIn(f"              {check} --allow-compatible-additions $extra_flag {inputs} "
                      '--baseline "$RUNNER_TEMP/base-api-surface.json"', run)

        pages = "classbbt_1_1infra_1_1mcp_1_1McpServer.html classbbt_1_1infra_1_1consul_1_1Client.html"
        self.assertRegex("\n".join(full),
                         rf"(?m)^          for page in {re.escape(pages)}; do\n"
                         r'            grep -q "Experimental" "\$DOCS_OUT/html/\$page" \\\n'
                         r"              \|\| \{ .+; exit 1; \}\n          done$")
        for page in pages.split():
            self.assertFalse(any(page in line for line in run if not line.lstrip().startswith("#")), page)

    def test_docs_and_release_workflows_exist_with_guards(self):
        docs_wf = raw(os.path.join(WORKTREE, ".github", "workflows", "docs.yml"))
        self.assertIn("workflow_run:", docs_wf)
        self.assertIn("actions/deploy-pages@", docs_wf)

        rel_wf = raw(os.path.join(WORKTREE, ".github", "workflows", "release.yml"))
        self.assertIn("workflow_dispatch:", rel_wf)
        self.assertIn("release_gate.py validate", rel_wf)
        self.assertIn("release_gate.py publish", rel_wf)
        self.assertIn("RELEASE_GATE_MODE: full", rel_wf)
        self.assertIn("live_mongo_gate.sh", rel_wf)
        self.assertIn("run_stress_gate", rel_wf)
        self.assertIn("release-stable", rel_wf)
        self.assertIn("release-rc", rel_wf)
        self.assertIn("LD_LIBRARY_PATH=%s", rel_wf)
        gate_start = rel_wf.index("\n  gate:")
        publish_start = rel_wf.index("\n  publish:")
        gate_job = rel_wf[gate_start:publish_start]
        self.assertEqual(gate_job.count("redis-server redis-tools"), 1)
        self.assertLess(
            gate_job.index("redis-server redis-tools"),
            gate_job.index("release_gate.sh"),
            "release.yml gate job 须在 release_gate.sh 之前安装 redis-server/redis-tools",
        )
        self.assertLess(
            gate_job.index("redis-server redis-tools"),
            gate_job.index("redis_net_gate.sh"),
            "release.yml gate job 须在 redis_net_gate.sh 之前安装 redis-server/redis-tools",
        )

        rel_sh = raw(os.path.join(CI_DIR, "release_gate.sh"))
        self.assertIn('export CMAKE_PREFIX_PATH="$BOOST_PREFIX"', rel_sh)
        self.assertIn('export BOOST_ROOT="$BOOST_PREFIX"', rel_sh)

        # Redis live（sentinel/tls_live 夹具）需宿主机 redis-server/redis-cli：
        # 按 job 分块验证归属、门控条件与执行顺序，确保日常 PR smoke 无安装步骤。
        ci_wf = raw(self.WORKFLOW)
        build_start = ci_wf.index("\n  build-and-gates:")
        live_start = ci_wf.index("\n  live:")
        result_start = ci_wf.index("\n  result:")
        build_job = ci_wf[build_start:live_start]
        live_job = ci_wf[live_start:result_start]

        all_redis_steps = [b for b in self._step_blocks() if "redis-server redis-tools" in b]
        self.assertEqual(len(all_redis_steps), 2, "ci.yml 仅允许在 extended|full 与 live 两处安装 redis-server/redis-tools")
        self.assertEqual(build_job.count("redis-server redis-tools"), 1)
        self.assertEqual(live_job.count("redis-server redis-tools"), 1)
        self.assertIn("env.TEST_DEPTH == 'extended' || env.TEST_DEPTH == 'full'", all_redis_steps[0])
        self.assertIn(all_redis_steps[0], build_job)
        self.assertIn(all_redis_steps[1], live_job)
        self.assertLess(
            build_job.index("redis-server redis-tools"),
            build_job.index("release_gate.sh"),
            "build-and-gates 须在 release_gate.sh 之前安装 redis-server/redis-tools",
        )
        self.assertLess(
            build_job.index("redis-server redis-tools"),
            build_job.index("redis_net_gate.sh"),
            "build-and-gates 须在 redis_net_gate.sh 之前安装 redis-server/redis-tools",
        )
        self.assertLess(
            live_job.index("redis-server redis-tools"),
            live_job.index("live_redis_gate.sh"),
            "live job 须在 live_redis_gate.sh 之前安装 redis-server/redis-tools",
        )

        # tests/redis/live/run.sh 前置检查与短 TMPDIR（防止 AF_UNIX socket 路径超 107 字节）
        redis_live_sh = raw(REDIS_LIVE)
        self.assertIn("command -v redis-server", redis_live_sh)
        self.assertIn("command -v redis-cli", redis_live_sh)
        self.assertIn("_select_short_tmpdir", redis_live_sh)
        self.assertIn("export TMPDIR", redis_live_sh)

        # 验证 _select_short_tmpdir 在未设置 TMPDIR / 长 ASCII / 多字节 UTF-8 路径下
        # 均按字节数返回 <=60 字节目录（留足 40 字节给 /bbt-sentinel.XXXXXX/sentinel/redis.sock）；
        # 用工作目录内相对路径构造反例，避免受宿主机 TMPDIR 前缀长度影响。
        func_match = re.search(r"(?ms)^_select_short_tmpdir\(\) \{.*?^\}", redis_live_sh)
        self.assertIsNotNone(func_match)
        func_def = func_match.group(0)
        with tempfile.TemporaryDirectory() as td:
            long_ascii_rel = "x" * 65
            utf8_long_rel = "中" * 22
            os.makedirs(os.path.join(td, long_ascii_rel))
            os.makedirs(os.path.join(td, utf8_long_rel))
            self.assertLessEqual(len(utf8_long_rel), 60, "UTF-8 反例字符数应 <=60")
            self.assertGreater(len(os.fsencode(utf8_long_rel)), 60, "UTF-8 反例字节数应 >60")
            for extra_env in (
                {"TMPDIR": "", "RUNNER_TEMP": "", "LC_ALL": "C.UTF-8"},
                {"TMPDIR": long_ascii_rel, "RUNNER_TEMP": "", "LC_ALL": "C.UTF-8"},
                {"TMPDIR": utf8_long_rel, "RUNNER_TEMP": "", "LC_ALL": "C.UTF-8"},
                {"TMPDIR": "", "RUNNER_TEMP": "/tmp", "LC_ALL": "C.UTF-8"},
            ):
                env = dict(ENV, **extra_env)
                proc = run(["bash", "-c", f"{func_def}\n_select_short_tmpdir"], env=env, cwd=td)
                self.assertEqual(proc.returncode, 0, proc.stderr)
                chosen = proc.stdout.strip()
                self.assertLessEqual(len(os.fsencode(chosen)), 60, f"chosen={chosen!r}")
                self.assertLessEqual(
                    len(os.fsencode(f"{chosen}/bbt-sentinel.XXXXXX/sentinel/redis.sock")),
                    107,
                    f"AF_UNIX socket 路径仍超限: {chosen!r}",
                )


# --------------------------------------------------------------------------- #
# 门禁构建目标覆盖守卫：
# 1) network_gate.sh 与 release_gate.sh 主构建不得使用手工 --target 白名单，
#    避免 tests/ 新增可执行目标后遗漏编译、直到深层 ctest 才报 Not Run；
# 2) 所有仍使用 --target 子集构建的门禁脚本（redis_net_gate / live_redis_gate /
#    debug_gate / release_gate 子构建 / ci.yml live），必须完整覆盖其 CTest
#    选集所依赖的每一个测试可执行目标。
# --------------------------------------------------------------------------- #
class GateTargetCoverageTests(unittest.TestCase):
    @staticmethod
    def _strip_cmake_comments(text: str) -> str:
        return re.sub(r"#[^\n]*", "", text)

    @staticmethod
    def _strip_optional_off_blocks(text: str) -> str:
        # 仅忽略已知的 opt-in 平坦分支，且同一文件中的 option 必须声明为 OFF。
        for option, suffix in (
            ("BBT_INFRA_PERF_BENCH", ""),
            ("BBT_INFRA_NET_SANITIZER_PROBE", ""),
            ("BBT_INFRA_NET_STATEFUL", r'\s+AND\s+CMAKE_SYSTEM_NAME\s+STREQUAL\s+"Linux"'),
            ("BBT_INFRA_NET_MIXED_WORKLOAD", r'\s+AND\s+CMAKE_SYSTEM_NAME\s+STREQUAL\s+"Linux"'),
        ):
            if re.search(rf'(?m)^\s*option\(\s*{option}\s+"[^"]*"\s+OFF\s*\)', text):
                text = re.sub(
                    rf"^\s*if\(\s*{option}{suffix}\s*\)"
                    rf"(?:(?!^\s*(?:if|elseif|else|endif)\s*\().)*^\s*endif\(\s*\)",
                    "\n",
                    text,
                    flags=re.M | re.S,
                )
        return text

    @staticmethod
    def _unwrap_continuations(text: str) -> str:
        unwrapped = re.sub(r"\\\r?\n[ \t]*", " ", text)
        return re.sub(r"(?m)^\s*#[^\n]*", "", unwrapped)

    @classmethod
    def _expand_foreach(cls, text: str) -> str:
        inner = re.compile(
            r"foreach\(\s*(\w+)\s+([^)]*)\)((?:(?!foreach\().)*?)endforeach\(\)",
            re.S,
        )
        while True:
            match = inner.search(text)
            if not match:
                break
            var, values, body = match.groups()
            expanded = "\n".join(
                body.replace("${" + var + "}", val) for val in values.split()
            )
            text = text[:match.start()] + expanded + text[match.end():]
        return text

    @classmethod
    def _collect_cmake_inventory(cls, extra_texts: dict[str, str] | None = None):
        """收集 tests/ 与 examples/ 的可执行目标、EXCLUDE_FROM_ALL 标记与 test->{exe...} 映射。"""
        all_exes: dict[str, tuple[str, bool]] = {}
        test_to_exes: dict[str, set[str]] = {}
        raw_tests: list[tuple[str, str, str]] = []
        overrides = extra_texts or {}
        for root_name in ("tests", "examples"):
            base_dir = os.path.join(WORKTREE, root_name)
            for dirpath, dirnames, filenames in os.walk(base_dir):
                dirnames[:] = sorted(d for d in dirnames if d not in ("consumers", "perf"))
                if "CMakeLists.txt" not in filenames:
                    continue
                path = os.path.join(dirpath, "CMakeLists.txt")
                rel = os.path.relpath(path, WORKTREE).replace("\\", "/")
                source_txt = overrides.get(rel, raw(path))
                cleaned = cls._expand_foreach(
                    cls._strip_optional_off_blocks(cls._strip_cmake_comments(source_txt))
                )
                for match in re.finditer(r"add_executable\((.*?)\)", cleaned, re.S):
                    tokens = match.group(1).split()
                    if tokens:
                        all_exes[tokens[0]] = (rel, "EXCLUDE_FROM_ALL" in tokens[1:])
                for match in re.finditer(
                    r"add_test\(\s*NAME\s+([^\s)]+)\s+COMMAND\s+(.*?)\)", cleaned, re.S
                ):
                    raw_tests.append((rel, match.group(1), match.group(2)))

        for _, test_name, cmd_args in raw_tests:
            exes = test_to_exes.setdefault(test_name, set())
            tokens = cmd_args.split()
            if tokens:
                first = tokens[0].strip('"')
                if first in all_exes:
                    exes.add(first)
            for tf in re.finditer(r"\$<TARGET_FILE:([A-Za-z0-9_]+)>", cmd_args):
                if tf.group(1) in all_exes:
                    exes.add(tf.group(1))
        return all_exes, test_to_exes

    @classmethod
    def _collect_net_opt_in_inventory(cls, option: str):
        rel = "tests/net/CMakeLists.txt"
        # 仅在内存中启用指定选项，其他 opt-in 分支仍按默认 OFF 处理。
        enabled, changes = re.subn(
            rf'(option\(\s*{re.escape(option)}\s+"[^"]*"\s+)OFF(\s*\))',
            r"\g<1>ON\2",
            cls._strip_cmake_comments(raw(os.path.join(WORKTREE, rel))),
        )
        if changes != 1:
            raise AssertionError(f"{option} must be explicitly opt-in")
        return cls._collect_cmake_inventory(extra_texts={rel: enabled})

    @classmethod
    def _build_invocations(cls, script_text: str, build_dir_token: str) -> list[list[str]]:
        normalized = cls._unwrap_continuations(script_text)
        pattern = re.compile(
            r"cmake\s+--build\s+" + re.escape(build_dir_token) + r"(?=\s|$)([^\n]*)"
        )
        matches = list(pattern.finditer(normalized))
        if not matches:
            raise AssertionError(f"未找到 cmake --build {build_dir_token}")
        return [m.group(1).split() for m in matches]

    def _assert_no_target_filter(self, script_text: str, build_dir_token: str, label: str) -> None:
        invocations = self._build_invocations(script_text, build_dir_token)
        self.assertEqual(len(invocations), 1, f"{label}: 期望恰有 1 条主构建命令")
        for tok in invocations[0]:
            if tok in ("&&", "||", ";", "|"):
                break
            if tok in ("--target", "-t") or tok.startswith(("--target=", "-t")):
                raise AssertionError(f"{label} 不得使用 {tok} 目标白名单")

    @classmethod
    def _extract_build_targets(cls, script_text: str, build_dir_token: str) -> list[str]:
        targets: list[str] = []
        for tokens in cls._build_invocations(script_text, build_dir_token):
            idx = 0
            while idx < len(tokens):
                tok = tokens[idx]
                if tok in ("--target", "-t"):
                    idx += 1
                    while idx < len(tokens):
                        nxt = tokens[idx]
                        if nxt.startswith("-") or nxt in ("&&", "||", ";", "|"):
                            break
                        targets.append(nxt)
                        idx += 1
                    continue
                if tok.startswith("--target="):
                    targets.extend(t for t in tok.split("=", 1)[1].split(",") if t)
                elif tok.startswith("-t") and len(tok) > 2:
                    targets.extend(t for t in tok[2:].split(",") if t)
                idx += 1
        return targets

    def _verify_targets_cover_tests(
        self, built_targets: set[str], test_names: list[str], test_to_exes: dict[str, set[str]], label: str
    ) -> None:
        self.assertTrue(test_names, f"{label}: 匹配到的 CTest 集合为空")
        for test_name in test_names:
            self.assertIn(test_name, test_to_exes, f"{label}: 用例 {test_name} 未在 CMakeLists 注册")
            for exe in sorted(test_to_exes[test_name]):
                self.assertIn(
                    exe,
                    built_targets,
                    f"{label}: 测试 {test_name} 依赖目标 {exe}，但构建列表缺失",
                )

    def _assert_network_default_all_targets(self, extra_texts: dict[str, str] | None = None) -> dict[str, set[str]]:
        all_exes, test_to_exes = self._collect_cmake_inventory(extra_texts=extra_texts)
        for exe, (rel, excluded) in all_exes.items():
            if rel in (
                "tests/net/CMakeLists.txt",
                "examples/net/co_service/CMakeLists.txt",
                "examples/net/ico_connection/CMakeLists.txt",
            ):
                self.assertFalse(excluded, f"{rel} 中的 {exe} 不得标记 EXCLUDE_FROM_ALL")
        return test_to_exes

    def test_network_gate_builds_all_without_target_whitelist(self):
        network_sh = raw(os.path.join(CI_DIR, "network_gate.sh"))
        self._assert_no_target_filter(network_sh, '"$BUILD_DIR"', "network_gate.sh")
        self.assertIn("libbbt_infra_net_header_selfcheck.a", network_sh)

        # 确保 NETWORK_ONLY 默认 ALL 目标确实包含头文件自检与全部默认 net 测试/示例（256 项）
        net_cmake = self._strip_cmake_comments(raw(os.path.join(WORKTREE, "bbt", "infra", "net", "CMakeLists.txt")))
        self.assertNotRegex(net_cmake, r"add_library\(\s*bbt_infra_net_header_selfcheck\b[^)]*EXCLUDE_FROM_ALL")
        test_to_exes = self._assert_network_default_all_targets()
        self.assertEqual(
            sum(1 for name in test_to_exes if name.startswith(("net.", "example_co_net_", "example_ico_"))),
            256,
        )

    def test_network_opt_in_targets_enter_inventory_if_default_is_on(self):
        rel = "tests/net/CMakeLists.txt"
        default_exes, default_tests = self._collect_cmake_inventory()
        for option, target, test in (
            ("BBT_INFRA_NET_SANITIZER_PROBE", "Test_net_sanitizer_probe", "net.sanitizer_probe_clean"),
            ("BBT_INFRA_NET_STATEFUL", "Test_net_stateful", "net.stateful_seed"),
            ("BBT_INFRA_NET_MIXED_WORKLOAD", "Test_net_mixed_workload", "net.mixed_workload_fast"),
        ):
            with self.subTest(option=option):
                self.assertNotIn(target, default_exes)
                self.assertNotIn(test, default_tests)
                exes, tests = self._collect_net_opt_in_inventory(option)
                self.assertEqual(exes[target], (rel, False))
                self.assertEqual(tests[test], {target})
                if option == "BBT_INFRA_NET_MIXED_WORKLOAD":
                    tls_test = "net.tls.mixed_workload_fast"
                    self.assertEqual(default_exes["Test_net_tls"], (rel, False))
                    self.assertNotIn(tls_test, default_tests)
                    self.assertEqual(tests[tls_test], {"Test_net_tls"})

    def test_release_gate_main_build_has_no_target_whitelist(self):
        rel_sh = raw(os.path.join(CI_DIR, "release_gate.sh"))
        self._assert_no_target_filter(rel_sh, ".", "release_gate.sh 主构建")
        configure = next((line.split() for line in self._unwrap_continuations(rel_sh).splitlines()
                          if line.startswith('cmake "$REPO_DIR" ')), [])
        for module in ("MCP", "MCP_HTTP", "MCP_SCHEMA", "CONSUL"):
            with self.subTest(module=module):
                flag = f"-DBBT_INFRA_{module}="
                self.assertEqual([arg for arg in configure if arg.startswith(flag)], [flag + "OFF"])

    def test_targeted_gate_builds_cover_all_selected_tests(self):
        _, test_to_exes = self._collect_cmake_inventory()
        all_test_names = sorted(test_to_exes)

        # 1) redis_net_gate.sh / live_redis_gate.sh / ci.yml live job / live_mongo_gate.sh
        redis_tests = [
            n for n in all_test_names
            if n.startswith("redis.net.") or n == "example_redis_net_consumer"
        ]
        redis_gate_sh = raw(os.path.join(CI_DIR, "redis_net_gate.sh"))
        redis_targets = set(self._extract_build_targets(redis_gate_sh, '"$BUILD_DIR"'))
        self.assertIn("bbt_infra_redis_net_header_selfcheck", redis_targets)
        self._verify_targets_cover_tests(redis_targets, redis_tests, test_to_exes, "redis_net_gate.sh")

        live_redis_sh = raw(os.path.join(CI_DIR, "live_redis_gate.sh"))
        live_list_match = re.search(r"for\s+name\s+in\s+([^;]+);", live_redis_sh)
        self.assertIsNotNone(live_list_match)
        live_redis_checked = set(live_list_match.group(1).split())
        self._verify_targets_cover_tests(live_redis_checked, redis_tests, test_to_exes, "live_redis_gate.sh")

        ci_wf = raw(os.path.join(WORKTREE, ".github", "workflows", "ci.yml"))
        live_job = ci_wf[ci_wf.index("\n  live:"):ci_wf.index("\n  result:")]
        ci_live_targets = set(self._extract_build_targets(live_job, '"$BUILD_DIR"'))
        self._verify_targets_cover_tests(ci_live_targets, redis_tests, test_to_exes, "ci.yml live")
        self.assertIn("Test_mongo_live", ci_live_targets)
        live_mongo_sh = raw(os.path.join(CI_DIR, "live_mongo_gate.sh"))
        self.assertIn("Test_mongo_live", live_mongo_sh)

        # 2) release_gate.sh & debug_gate.sh 的 RPC/HTTP 子构建
        rpc_http_tests = [n for n in all_test_names if re.match(r"^(rpc|http)\.net\.", n)]
        req_rpc_http = [
            line.strip()
            for line in raw(os.path.join(CI_DIR, "required_rpc_http_net.txt")).splitlines()
            if line.strip() and not line.lstrip().startswith("#")
        ]
        for script_name, var_name in (
            ("release_gate.sh", '"$RPC_BUILD_DIR"'),
            ("debug_gate.sh", '"$RPC_BUILD_DIR"'),
        ):
            script_txt = raw(os.path.join(CI_DIR, script_name))
            targets = set(self._extract_build_targets(script_txt, var_name))
            self.assertIn("bbt_infra_rpc_net_header_selfcheck", targets)
            self.assertIn("bbt_infra_http_net_header_selfcheck", targets)
            self._verify_targets_cover_tests(targets, rpc_http_tests, test_to_exes, f"{script_name} RPC_BUILD_DIR")
            self._verify_targets_cover_tests(targets, req_rpc_http, test_to_exes, f"{script_name} required_rpc_http")

        # 3) debug_gate.sh DEBUG_BUILD_DIR 必须覆盖 required_debug.txt 全部测试
        debug_txt = raw(os.path.join(CI_DIR, "debug_gate.sh"))
        debug_targets = set(self._extract_build_targets(debug_txt, '"$DEBUG_BUILD_DIR"'))
        req_debug = [
            line.strip()
            for line in raw(os.path.join(CI_DIR, "required_debug.txt")).splitlines()
            if line.strip() and not line.lstrip().startswith("#")
        ]
        self._verify_targets_cover_tests(debug_targets, req_debug, test_to_exes, "debug_gate.sh DEBUG_BUILD_DIR")

        rel_txt = raw(os.path.join(CI_DIR, "release_gate.sh"))
        no_wire_targets = set(self._extract_build_targets(rel_txt, '"$NO_WIRE_BUILD_DIR"'))
        self._verify_targets_cover_tests(
            no_wire_targets, ["http.net.get_post_reuse"], test_to_exes, "release_gate.sh NO_WIRE_BUILD_DIR"
        )

        exp_sh = raw(os.path.join(CI_DIR, "experimental_gate.sh"))
        self.assertIn('--require-file "$script_dir/required_experimental.txt"',
                      self._unwrap_continuations(exp_sh))
        exp_targets = set(self._extract_build_targets(exp_sh, '"$BUILD_DIR"'))
        for target in (
            "bbt_infra_consul_header_selfcheck", "bbt_infra_mcp_header_selfcheck",
            "bbt_infra_mcp_http_header_selfcheck", "Example_mcp_stdio_server", "Example_mcp_http_server",
        ):
            self.assertIn(target, exp_targets, "experimental_gate.sh BUILD_DIR")
        exp_tests = [
            name for name in all_test_names
            if name == "infra.consul.protocol" or (
                name.startswith("mcp.") and name not in ("mcp.tools", "mcp.schema"))
        ]
        req_exp = [
            line.strip()
            for line in raw(os.path.join(CI_DIR, "required_experimental.txt")).splitlines()
            if line.strip() and not line.lstrip().startswith("#")
        ]
        self.assertEqual(len(exp_tests), 18)
        self.assertCountEqual(req_exp, exp_tests)
        for name in exp_tests:
            self.assertTrue(test_to_exes[name], f"Experimental 用例 {name} 未解析出 CMake 可执行目标")
        self._verify_targets_cover_tests(exp_targets, req_exp, test_to_exes, "experimental_gate.sh BUILD_DIR")

    def test_negative_and_boundary_probes(self):
        _, test_to_exes = self._collect_cmake_inventory()
        # 1) 精确校验缺项拒绝（先核真实映射，再匹配专属缺失报错）
        self.assertEqual(test_to_exes["redis.net.resp2_decode"], {"Test_redis_resp2"})
        incomplete = {"Test_redis_net_contract", "Test_redis_net_tls", "redis_net_example"}
        with self.assertRaisesRegex(AssertionError, r"依赖目标 Test_redis_resp2，但构建列表缺失"):
            self._verify_targets_cover_tests(
                incomplete, ["redis.net.resp2_decode"], test_to_exes, "negative-probe"
            )

        # 2) 多目标测试反例：直接执行 Test_a 且参数带 $<TARGET_FILE:Test_helper> 时，缺后者必报错
        multi_probe = raw(os.path.join(WORKTREE, "tests", "redis", "CMakeLists.txt")) + (
            "\nadd_executable(Test_helper Test_helper.cc)\n"
            "add_test(NAME redis.net.multi_probe COMMAND Test_redis_resp2 $<TARGET_FILE:Test_helper>)\n"
        )
        _, multi_map = self._collect_cmake_inventory({"tests/redis/CMakeLists.txt": multi_probe})
        self.assertEqual(multi_map["redis.net.multi_probe"], {"Test_redis_resp2", "Test_helper"})
        with self.assertRaisesRegex(AssertionError, r"依赖目标 Test_helper，但构建列表缺失"):
            self._verify_targets_cover_tests(
                {"Test_redis_resp2"}, ["redis.net.multi_probe"], multi_map, "multi-probe"
            )

        # 3) 短参数 -t / --target= 白名单回退必须被拦截
        for bad_build in (
            'cmake --build "$BUILD_DIR" --parallel "$JOBS" -t Test_net_tcp\n',
            'cmake --build "$BUILD_DIR" -tTest_net_tcp --parallel "$JOBS"\n',
            'cmake --build . --parallel "$JOBS" --target=Test_contract_basics\n',
        ):
            tok = '"$BUILD_DIR"' if '"$BUILD_DIR"' in bad_build else "."
            with self.assertRaisesRegex(AssertionError, r"目标白名单"):
                self._assert_no_target_filter(bad_build, tok, "probe")

        # 4) 默认 OFF 的 PERF_BENCH 可选分支加 EXCLUDE_FROM_ALL 不误报，默认目标加则必报
        net_cmake = raw(os.path.join(WORKTREE, "tests", "net", "CMakeLists.txt"))
        self._assert_network_default_all_targets({
            "tests/net/CMakeLists.txt": net_cmake.replace(
                "add_executable(bbt_net_tcp_loadgen ",
                "add_executable(bbt_net_tcp_loadgen EXCLUDE_FROM_ALL ",
            )
        })
        with self.assertRaisesRegex(AssertionError, r"EXCLUDE_FROM_ALL"):
            self._assert_network_default_all_targets({
                "tests/net/CMakeLists.txt": net_cmake.replace(
                    "add_executable(Test_net_tls ",
                    "add_executable(Test_net_tls EXCLUDE_FROM_ALL ",
                )
            })


class FastGateTargetCoverage(unittest.TestCase):
    def test_exact_targets_cover_selected_ctest_cases(self):
        from changed_files import STABLE_PATHS, plan_stable_impact
        from fast_gate import selection

        _, default_inventory = GateTargetCoverageTests._collect_cmake_inventory()
        _, fast_net_inventory = GateTargetCoverageTests._collect_net_opt_in_inventory(
            "BBT_INFRA_NET_MIXED_WORKLOAD",
        )
        mixed_case = "net.mixed_workload_fast"
        mixed_target = "Test_net_mixed_workload"
        root_cases = {"contract.basics", "contract.version"}
        command_only_cases = {"mongo.async_compile"}
        scopes = [{module} for module in STABLE_PATHS] + [{"net", "http"}, set(STABLE_PATHS)]
        for direct in scopes:
            with self.subTest(direct=sorted(direct)):
                paths = [STABLE_PATHS[module][0] + "FastGateProbe.cc" for module in sorted(direct)]
                impact = plan_stable_impact(paths, "ok")
                self.assertEqual(set(impact["direct"]), direct)
                build, names, targets = selection(impact)
                owns_net = "net" in direct
                if direct == {"http"}:
                    self.assertIn("net", build, "HTTP must exercise net as a build-only dependency")
                self.assertEqual(mixed_case in names, owns_net, mixed_case)
                self.assertEqual(mixed_target in targets, owns_net, mixed_target)
                test_to_exes = fast_net_inventory if owns_net else default_inventory
                self.assertLess(root_cases, set(names), "Fast must also select module cases")
                self.assertLessEqual(set(impact["downstream_smoke"]), set(names))
                if direct == {"config"}:
                    self.assertCountEqual(names, root_cases | {
                        "config.unit", "config.watch", "example_config_consume", "close.public_surface",
                    })
                elif direct == set(STABLE_PATHS):
                    self.assertIn("close.public_surface", names)
                built_targets = set(targets)
                expected_targets = set()
                for name in names:
                    self.assertIn(name, test_to_exes, f"未注册 Fast 用例: {name}")
                    exes = test_to_exes[name]
                    if name in command_only_cases:
                        self.assertFalse(exes, f"命令型 Fast 用例 {name} 不应伪造可执行目标")
                        continue
                    self.assertTrue(exes, f"Fast 用例 {name} 未解析出 CMake 可执行目标")
                    self.assertLessEqual(exes, built_targets, f"Fast 用例 {name} 缺构建目标")
                    expected_targets.update(exes)
                self.assertCountEqual(targets, expected_targets)

    def test_rejects_mismatched_stable_build_closure(self):
        from changed_files import plan_stable_impact
        from fast_gate import selection

        impact = plan_stable_impact(["bbt/infra/net/Connection.cc"], "ok")
        for build in (["net"], impact["build"] + ["config"]):
            with self.subTest(build=build):
                with self.assertRaisesRegex(ValueError, "incomplete or unexpected Stable build closure"):
                    selection(dict(impact, build=build))


# --------------------------------------------------------------------------- #
# run_test_profile.sh 契约：复用 test_test_profile.py 的假 ctest 桩测试类，
# 保证 `python3 scripts/ci/tests/run_tests.py` 单入口覆盖 profile 选集、
# 注册集=实跑集、零跳过判定。
# --------------------------------------------------------------------------- #
sys.path.insert(0, CI_DIR)
import test_test_profile as _ttp  # noqa: E402

TestProfileArgContractTests = _ttp.ArgContractTests
TestProfileSelectionContractTests = _ttp.SelectionContractTests
TestProfileContractEnforcementTests = _ttp.ContractEnforcementTests


if __name__ == "__main__":
    unittest.main(verbosity=2)
