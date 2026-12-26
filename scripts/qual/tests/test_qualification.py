#!/usr/bin/env python3
"""Fail-closed unit tests for scripts/qual Qualification Runner."""
from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
import xml.etree.ElementTree as ET

QUAL_DIR = Path(__file__).resolve().parents[1]
if str(QUAL_DIR) not in sys.path:
    sys.path.insert(0, str(QUAL_DIR))

from common import (  # noqa: E402
    BlindSpot,
    CheckRecord,
    EnvConfig,
    analyze_soak_samples,
    build_sarif,
    discover_env,
    parse_clang_tidy_output,
    reconcile_junit,
    run_cmd,
)
from reporting import compute_scorecard, write_evidence_bundle  # noqa: E402
from run_qualification import main as qual_main, resolve_stages  # noqa: E402
from stages import _run_external_peer_interop, classify_mutation_junit  # noqa: E402


def _git(repo: Path, *args: str) -> str:
    res = subprocess.run(
        ["git", "-C", str(repo), *args],
        check=True,
        capture_output=True,
        text=True,
        env={
            **os.environ,
            "GIT_AUTHOR_NAME": "test",
            "GIT_AUTHOR_EMAIL": "test@example.com",
            "GIT_COMMITTER_NAME": "test",
            "GIT_COMMITTER_EMAIL": "test@example.com",
        },
    )
    return res.stdout.strip()


def _init_git_repo(path: Path, files: dict[str, str]) -> str:
    path.mkdir(parents=True, exist_ok=True)
    _git(path, "init", "-q")
    for rel, content in files.items():
        fp = path / rel
        fp.parent.mkdir(parents=True, exist_ok=True)
        fp.write_text(content, encoding="utf-8")
    _git(path, "add", ".")
    _git(path, "commit", "-q", "-m", "init")
    return _git(path, "rev-parse", "HEAD")


def _make_fake_prefixes(root: Path) -> tuple[Path, Path, Path]:
    boost = root / "boost"
    (boost / "include" / "boost").mkdir(parents=True)
    (boost / "include" / "boost" / "version.hpp").write_text("#define BOOST_VERSION 109000\n", encoding="utf-8")

    deps = root / "deps"
    for sub in ("hiredis", "mongoc", "mongocxx"):
        (deps / sub).mkdir(parents=True)

    pb = root / "protobuf"
    (pb / "bin").mkdir(parents=True)
    (pb / "bin" / "protoc").write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    return boost, deps, pb


class TestQualificationRunner(unittest.TestCase):
    def test_resolve_stages_valid_and_unknown(self) -> None:
        self.assertEqual(resolve_stages("quick", ""), ["static", "hardening", "sanitizers", "fuzz", "adversarial"])
        self.assertEqual(resolve_stages("standard", "static,fuzz"), ["static", "fuzz"])
        with self.assertRaises(ValueError):
            resolve_stages("quick", "static,nonexistent")
        with self.assertRaises(ValueError):
            resolve_stages("quick", " , ")

    def test_discover_env_fail_closed_pins_and_deps(self) -> None:
        with tempfile.TemporaryDirectory(prefix="bbt-qual-ut-") as tmp_s:
            tmp = Path(tmp_s)
            boost, deps, pb = _make_fake_prefixes(tmp)
            co_dir = tmp / "bbtools-coroutine"
            co_sha = _init_git_repo(co_dir, {"README.md": "co\n"})

            # 1) Missing coroutine.sha
            repo = tmp / "repo_missing_pin"
            _init_git_repo(repo, {"README.md": "infra\n"})
            with self.assertRaisesRegex(ValueError, "missing coroutine pin"):
                discover_env(repo, coroutine_dir=co_dir, boost_prefix=boost, deps_prefix=deps, protobuf_prefix=pb)

            # 2) Invalid coroutine.sha format
            (repo / "cmake").mkdir()
            (repo / "cmake" / "coroutine.sha").write_text("not-a-sha\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "invalid coroutine.sha"):
                discover_env(repo, coroutine_dir=co_dir, boost_prefix=boost, deps_prefix=deps, protobuf_prefix=pb)

            # 3) Mismatched coroutine HEAD vs pin
            (repo / "cmake" / "coroutine.sha").write_text("0" * 40 + "\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "HEAD mismatch"):
                discover_env(repo, coroutine_dir=co_dir, boost_prefix=boost, deps_prefix=deps, protobuf_prefix=pb)

            # 4) Exact pin passes when clean, fails when require_clean=True and repo is dirty
            (repo / "cmake" / "coroutine.sha").write_text(co_sha + "\n", encoding="utf-8")
            env = discover_env(repo, coroutine_dir=co_dir, boost_prefix=boost, deps_prefix=deps, protobuf_prefix=pb)
            self.assertEqual(env.coroutine_pin, co_sha)
            self.assertTrue(env.repo_dirty)
            with self.assertRaisesRegex(ValueError, "working tree is dirty"):
                discover_env(
                    repo,
                    coroutine_dir=co_dir,
                    boost_prefix=boost,
                    deps_prefix=deps,
                    protobuf_prefix=pb,
                    require_clean=True,
                )

            # 5) Dirty coroutine checkout fails closed
            (co_dir / "dirty.txt").write_text("oops\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "coroutine checkout is dirty"):
                discover_env(repo, coroutine_dir=co_dir, boost_prefix=boost, deps_prefix=deps, protobuf_prefix=pb)
            (co_dir / "dirty.txt").unlink()

            # 6) Missing mongocxx/ or protoc fails closed
            bad_deps = tmp / "bad_deps"
            (bad_deps / "hiredis").mkdir(parents=True)
            (bad_deps / "mongoc").mkdir(parents=True)
            with self.assertRaisesRegex(ValueError, "missing mongocxx/"):
                discover_env(repo, coroutine_dir=co_dir, boost_prefix=boost, deps_prefix=bad_deps, protobuf_prefix=pb)

            bad_pb = tmp / "bad_pb"
            bad_pb.mkdir()
            with self.assertRaisesRegex(ValueError, "missing protoc"):
                discover_env(repo, coroutine_dir=co_dir, boost_prefix=boost, deps_prefix=deps, protobuf_prefix=bad_pb)

    def test_run_cmd_timeout_cleans_process_group(self) -> None:
        with tempfile.TemporaryDirectory(prefix="bbt-qual-pg-") as tmp_s:
            pid_file = Path(tmp_s) / "child.pid"
            log_file = Path(tmp_s) / "cmd.log"
            script = (
                "import subprocess, time, pathlib; "
                f"p = subprocess.Popen(['sleep', '30']); "
                f"pathlib.Path({str(pid_file)!r}).write_text(str(p.pid)); "
                "time.sleep(30)"
            )
            res = run_cmd([sys.executable, "-c", script], timeout=0.4, grace_s=0.3, log_path=log_file)
            self.assertTrue(res.timed_out)
            self.assertIsNone(res.returncode)
            self.assertTrue(log_file.is_file())
            if pid_file.is_file():
                child_pid = int(pid_file.read_text(encoding="utf-8").strip())
                # Wait briefly for kernel reaping, then confirm process group killed grandchild.
                time.sleep(0.1)
                alive = True
                try:
                    os.kill(child_pid, 0)
                except ProcessLookupError:
                    alive = False
                self.assertFalse(alive, f"grandchild pid {child_pid} survived process-group kill")

    def test_reconcile_junit_fail_closed(self) -> None:
        with tempfile.TemporaryDirectory(prefix="bbt-qual-junit-") as tmp_s:
            j = Path(tmp_s) / "report.xml"

            # Missing file
            ok, msg, _ = reconcile_junit(["a"], ["a"], j)
            self.assertFalse(ok)
            self.assertIn("missing JUnit", msg)

            # Empty expected
            ok, _, _ = reconcile_junit([], ["a"], j)
            self.assertFalse(ok)

            # Valid pass
            j.write_text(
                '<testsuite tests="2">'
                '<testcase name="a" status="run"/>'
                '<testcase name="b" status="run"/>'
                "</testsuite>",
                encoding="utf-8",
            )
            ok, _, m = reconcile_junit(["a", "b"], ["a", "b"], j)
            self.assertTrue(ok)
            self.assertEqual(m["executed"], 2)

            # Expected missing from registration
            ok, msg, _ = reconcile_junit(["a", "b", "c"], ["a", "b"], j)
            self.assertFalse(ok)
            self.assertIn("missing from registration", msg)

            # Tampered XML: executed fewer than registered
            ok, msg, _ = reconcile_junit(["a", "b"], ["a", "b", "c"], j)
            self.assertFalse(ok)
            self.assertIn("!=", msg)

            # Silent skip rejected
            j.write_text(
                '<testsuite tests="2">'
                '<testcase name="a" status="run"/>'
                '<testcase name="b" status="notrun"><skipped/></testcase>'
                "</testsuite>",
                encoding="utf-8",
            )
            ok, msg, _ = reconcile_junit(["a", "b"], ["a", "b"], j)
            self.assertFalse(ok)
            self.assertIn("skipped", msg)

            # Failure rejected
            j.write_text(
                '<testsuite tests="1"><testcase name="a"><failure message="boom"/></testcase></testsuite>',
                encoding="utf-8",
            )
            ok, msg, _ = reconcile_junit(["a"], ["a"], j)
            self.assertFalse(ok)
            self.assertIn("failed", msg)

            # Malformed XML rejected
            j.write_text("<testsuite><unclosed>", encoding="utf-8")
            ok, msg, _ = reconcile_junit(["a"], ["a"], j)
            self.assertFalse(ok)
            self.assertIn("malformed", msg)

    def test_analyze_soak_samples_clean_and_leaks(self) -> None:
        base = [
            {"gen": i, "ops": i * 10, "fds": 14, "threads": 4, "vm_rss_kib": 10000 + i * 2, "uordblks_kib": 500 + i,
             "engine_alive": 0, "rpc_cli_alive": 0, "rpc_srv_alive": 0}
            for i in range(6)
        ]
        ok, _, metrics = analyze_soak_samples(base)
        self.assertTrue(ok)
        self.assertEqual(metrics["fd_delta"], 0)

        # Insufficient samples
        ok, _, _ = analyze_soak_samples(base[:2])
        self.assertFalse(ok)

        # FD leak
        fd_leak = [dict(s, fds=14 + s["gen"]) for s in base]
        ok, msg, _ = analyze_soak_samples(fd_leak)
        self.assertFalse(ok)
        self.assertIn("fd_leak", msg)

        # Heap uordblks leak (1024 KiB/gen)
        heap_leak = [dict(s, uordblks_kib=500 + s["gen"] * 1024) for s in base]
        ok, msg, _ = analyze_soak_samples(heap_leak)
        self.assertFalse(ok)
        self.assertIn("heap_uordblks_slope", msg)

        # Lifecycle object residue
        residue = [dict(s) for s in base]
        residue[-1]["engine_alive"] = 1
        ok, msg, _ = analyze_soak_samples(residue)
        self.assertFalse(ok)
        self.assertIn("lifecycle_alive_residue", msg)

    def test_clang_tidy_parser_and_sarif(self) -> None:
        with tempfile.TemporaryDirectory(prefix="bbt-qual-tidy-") as tmp_s:
            repo = Path(tmp_s)
            raw = "\n".join([
                f"{repo}/bbt/infra/http/Server.cc:42:7: warning: suspicious cast [bugprone-narrowing-conversions]",
                f"{repo}/bbt/infra/http/Server.cc:42:7: warning: suspicious cast [bugprone-narrowing-conversions]",
                f"{repo}/third-party/bbtools-pub/foo.cc:1:1: warning: ignored [bugprone-foo]",
                "/usr/include/bits/types.h:10:1: warning: outside repo [bugprone-bar]",
            ])
            parsed = parse_clang_tidy_output(raw, repo)
            self.assertEqual(len(parsed), 1)
            self.assertEqual(parsed[0]["file"], "bbt/infra/http/Server.cc")
            self.assertEqual(parsed[0]["rule"], "bugprone-narrowing-conversions")

            sarif = build_sarif(parsed, "clang-tidy 23.1.6")
            self.assertEqual(sarif["version"], "2.1.0")
            self.assertEqual(len(sarif["runs"][0]["results"]), 1)
            self.assertEqual(
                sarif["runs"][0]["results"][0]["locations"][0]["physicalLocation"]["artifactLocation"]["uri"],
                "bbt/infra/http/Server.cc",
            )

    def test_scorecard_isolation_and_invalid_propagation(self) -> None:
        # 1) Experimental blocker failure must NOT pollute Stable verdict
        checks = [
            CheckRecord("stable.ok", "sanitizers", "stable", "blocker", "PASS"),
            CheckRecord("exp.bug", "adversarial", "experimental", "blocker", "FAIL", detail="host bypass"),
        ]
        sc = compute_scorecard(checks, [], profile="quick", seed=1)
        self.assertEqual(sc["stable"]["verdict"], "PASS")
        self.assertEqual(sc["experimental"]["verdict"], "FAIL")

        # 2) Stable high advisory only -> PASS_WITH_HIGH_ADVISORIES
        checks2 = [
            CheckRecord("stable.ok", "sanitizers", "stable", "blocker", "PASS"),
            CheckRecord("hardening.elf.lite", "hardening", "stable", "high_advisory", "FAIL", detail="partial RELRO"),
        ]
        sc2 = compute_scorecard(checks2, [], profile="quick", seed=1)
        self.assertEqual(sc2["stable"]["verdict"], "PASS_WITH_HIGH_ADVISORIES")

        # 3) Infra calibration INVALID forces Stable INVALID
        checks3 = [
            CheckRecord("stable.ok", "sanitizers", "stable", "blocker", "PASS"),
            CheckRecord("sanitizers.calibration.address", "sanitizers", "infra", "blocker", "INVALID"),
        ]
        sc3 = compute_scorecard(checks3, [], profile="quick", seed=1)
        self.assertEqual(sc3["stable"]["verdict"], "INVALID")

        # 4) Empty Stable check set (e.g. experimental-only checks) MUST fail closed as INVALID
        sc4 = compute_scorecard(
            [CheckRecord("exp.only", "fuzz", "experimental", "blocker", "PASS")],
            [],
            profile="quick",
            seed=1,
        )
        self.assertEqual(sc4["stable"]["verdict"], "INVALID")

        # 5) Partial --only stage subset MUST NOT report full Stable PASS
        sc5 = compute_scorecard(
            [CheckRecord("stable.ok", "fuzz", "stable", "blocker", "PASS")],
            [],
            profile="standard",
            seed=1,
            partial_run=True,
        )
        self.assertEqual(sc5["stable"]["verdict"], "PARTIAL_PASS")
        self.assertTrue(sc5["partial_run"])

    def test_write_evidence_bundle_and_cli_immutable_out(self) -> None:
        with tempfile.TemporaryDirectory(prefix="bbt-qual-ev-") as tmp_s:
            tmp = Path(tmp_s)
            out_dir = tmp / "bundle"
            env = EnvConfig(
                repo_dir=tmp,
                repo_head="a" * 40,
                repo_dirty=False,
                tracked_diff_sha256="b" * 64,
                coroutine_pin="c" * 40,
                coroutine_dir=tmp / "co",
                boost_prefix=Path("/usr"),
                deps_prefix=tmp / "deps",
                protobuf_prefix=tmp / "pb",
                toolchain={"g++": "g++ 15.2"},
                dep_digests={},
                docker_available=False,
                docker_images={},
                has_ccache=True,
            )
            checks = [
                CheckRecord("c1", "static", "stable", "blocker", "PASS", duration_s=1.2, detail="ok"),
                CheckRecord("c2", "adversarial", "experimental", "blocker", "FAIL", duration_s=0.5, detail="repro"),
            ]
            bs = [BlindSpot("BS-1", "scope", "reason", "mitigation")]
            write_evidence_bundle(
                out_dir,
                env,
                checks,
                bs,
                profile="quick",
                seed=7,
                selected_stages=["static"],
                started_at_utc="2026-12-26T00:00:00Z",
                finished_at_utc="2026-12-26T00:00:05Z",
            )
            for fname in ("manifest.json", "scorecard.json", "junit-qualification.xml", "verdict.md"):
                self.assertTrue((out_dir / fname).is_file(), f"missing {fname}")

            manifest = json.loads((out_dir / "manifest.json").read_text(encoding="utf-8"))
            self.assertEqual(manifest["verdict_summary"]["stable"], "PASS")
            self.assertEqual(manifest["verdict_summary"]["experimental"], "FAIL")

            root = ET.parse(out_dir / "junit-qualification.xml").getroot()
            self.assertEqual(root.attrib["tests"], "2")
            self.assertEqual(root.attrib["failures"], "1")

            # CLI refuses pre-existing --out directory (fail-closed exit 2)
            rc = qual_main(["--profile", "quick", "--only", "static", "--out", str(out_dir)])
            self.assertEqual(rc, 2)
            # CLI refuses unknown stage (exit 2)
            rc2 = qual_main(["--profile", "quick", "--only", "bogus_stage"])
            self.assertEqual(rc2, 2)
            # Invalid override must fail BEFORE creating build_root or --out directory
            uncreated_build = tmp / "never_created_build"
            uncreated_out = tmp / "never_created_out"
            rc3 = qual_main([
                "--profile", "quick", "--fuzz-seconds", "0",
                "--build-root", str(uncreated_build), "--out", str(uncreated_out),
            ])
            self.assertEqual(rc3, 2)
            self.assertFalse(uncreated_build.exists())
            self.assertFalse(uncreated_out.exists())

    def test_classify_mutation_junit_rejects_errors_and_skips(self) -> None:
        with tempfile.TemporaryDirectory(prefix="bbt-qual-mutj-") as tmp_s:
            j = Path(tmp_s) / "mut.xml"
            reg = ["t1", "t2"]

            # Clean assertion failure -> KILLED (PASS)
            j.write_text(
                '<testsuite tests="2">'
                '<testcase name="t1" status="run"/>'
                '<testcase name="t2" status="fail"><failure message="assert"/></testcase>'
                "</testsuite>",
                encoding="utf-8",
            )
            st, det = classify_mutation_junit(reg, j, returncode=8, timed_out=False, regex="t[12]")
            self.assertEqual(st, "PASS")
            self.assertIn("KILLED", det)

            # All passed -> SURVIVED (FAIL)
            j.write_text(
                '<testsuite tests="2"><testcase name="t1" status="run"/><testcase name="t2" status="run"/></testsuite>',
                encoding="utf-8",
            )
            st, det = classify_mutation_junit(reg, j, returncode=0, timed_out=False, regex="t[12]")
            self.assertEqual(st, "FAIL")
            self.assertIn("SURVIVED", det)

            # Error-only testcase MUST be INVALID (never KILLED)
            j.write_text(
                '<testsuite tests="2">'
                '<testcase name="t1" status="run"/>'
                '<testcase name="t2" status="error"><error message="runner crash"/></testcase>'
                "</testsuite>",
                encoding="utf-8",
            )
            st, _ = classify_mutation_junit(reg, j, returncode=8, timed_out=False, regex="t[12]")
            self.assertEqual(st, "INVALID")

            # Mixed failure + error MUST still be INVALID
            j.write_text(
                '<testsuite tests="2">'
                '<testcase name="t1" status="fail"><failure message="assert"/></testcase>'
                '<testcase name="t2" status="error"><error message="crash"/></testcase>'
                "</testsuite>",
                encoding="utf-8",
            )
            st, _ = classify_mutation_junit(reg, j, returncode=8, timed_out=False, regex="t[12]")
            self.assertEqual(st, "INVALID")

            # CTest-level --timeout emits <failure message="Timeout" /> -> MUST be INVALID
            j.write_text(
                '<testsuite tests="2">'
                '<testcase name="t1" status="run"/>'
                '<testcase name="t2" status="fail"><failure message="Timeout" /></testcase>'
                "</testsuite>",
                encoding="utf-8",
            )
            st_to, _ = classify_mutation_junit(reg, j, returncode=8, timed_out=False, regex="t[12]")
            self.assertEqual(st_to, "INVALID")

            # Mixed real assertion failure + CTest-level Timeout -> MUST still be INVALID
            j.write_text(
                '<testsuite tests="2">'
                '<testcase name="t1" status="fail"><failure message="assert"/></testcase>'
                '<testcase name="t2" status="fail"><failure message="Timeout" /></testcase>'
                "</testsuite>",
                encoding="utf-8",
            )
            st_mix, _ = classify_mutation_junit(reg, j, returncode=8, timed_out=False, regex="t[12]")
            self.assertEqual(st_mix, "INVALID")

            # Skipped testcase or outer timeout -> INVALID
            j.write_text(
                '<testsuite tests="2"><testcase name="t1" status="fail"><failure/></testcase>'
                '<testcase name="t2"><skipped/></testcase></testsuite>',
                encoding="utf-8",
            )
            st, _ = classify_mutation_junit(reg, j, returncode=8, timed_out=False, regex="t[12]")
            self.assertEqual(st, "INVALID")
            st2, _ = classify_mutation_junit(reg, j, returncode=None, timed_out=True, regex="t[12]")
            self.assertEqual(st2, "INVALID")

    def test_interop_server_nonzero_teardown_propagates_fail(self) -> None:
        with tempfile.TemporaryDirectory(prefix="bbt-qual-interop-") as tmp_s:
            tmp = Path(tmp_s)
            fake_srv = tmp / "fake_interop.sh"
            fake_srv.write_text(
                "#!/usr/bin/env python3\n"
                "import sys\n"
                "print('INTEROP_READY 1 1', flush=True)\n"
                "sys.stdin.read()\n"
                "print('DETAIL interop_tls_task_did_not_settle', file=sys.stderr, flush=True)\n"
                "raise SystemExit(1)\n",
                encoding="utf-8",
            )
            fake_srv.chmod(0o755)
            checks: list[CheckRecord] = []
            _run_external_peer_interop(fake_srv, tmp / "logs", checks)
            td = [c for c in checks if c.name == "interop.external_peer_server_teardown"]
            self.assertEqual(len(td), 1)
            self.assertEqual(td[0].status, "FAIL")
            self.assertIn("rc=1", td[0].detail)


if __name__ == "__main__":
    unittest.main()
