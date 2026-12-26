"""Core fail-closed primitives, environment discovery, reconciliation, and metrics."""
from __future__ import annotations

from dataclasses import asdict, dataclass, field
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import time
from typing import Any
import xml.etree.ElementTree as ET

REPO_ROOT = Path(__file__).resolve().parents[2]
BUILD_LOCK_PATH = Path("/tmp/bbt-build.lock")
REQUIRED_DOCKER_IMAGES = ("redis:7-alpine", "mongo:7.0")


@dataclass
class CheckRecord:
    name: str
    stage: str
    track: str  # "stable" | "experimental" | "infra"
    severity: str  # "blocker" | "high_advisory" | "advisory"
    status: str  # "PASS" | "FAIL" | "INVALID" | "UNCONFIGURED_EXPLICIT"
    duration_s: float = 0.0
    detail: str = ""
    log_file: str = ""
    metrics: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class BlindSpot:
    id: str
    scope: str
    reason: str
    mitigation: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class EnvConfig:
    repo_dir: Path
    repo_head: str
    repo_dirty: bool
    tracked_diff_sha256: str
    coroutine_pin: str
    coroutine_dir: Path
    boost_prefix: Path
    deps_prefix: Path
    protobuf_prefix: Path
    toolchain: dict[str, str]
    dep_digests: dict[str, str]
    docker_available: bool
    docker_images: dict[str, str]
    has_ccache: bool

    def to_manifest_dict(self) -> dict[str, Any]:
        return {
            "repo_dir": str(self.repo_dir),
            "repo_head": self.repo_head,
            "repo_dirty": self.repo_dirty,
            "tracked_diff_sha256": self.tracked_diff_sha256,
            "coroutine_pin": self.coroutine_pin,
            "coroutine_dir": str(self.coroutine_dir),
            "boost_prefix": str(self.boost_prefix),
            "deps_prefix": str(self.deps_prefix),
            "protobuf_prefix": str(self.protobuf_prefix),
            "toolchain": self.toolchain,
            "dep_digests": self.dep_digests,
            "docker_available": self.docker_available,
            "docker_images": self.docker_images,
            "has_ccache": self.has_ccache,
        }


@dataclass
class CmdResult:
    argv: list[str]
    returncode: int | None
    timed_out: bool
    duration_s: float
    stdout: str
    stderr: str


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def run_cmd(
    argv: list[str],
    *,
    cwd: Path | None = None,
    env: dict[str, str] | None = None,
    timeout: float = 120.0,
    log_path: Path | None = None,
    grace_s: float = 5.0,
) -> CmdResult:
    """Run command in its own process group with bounded timeout and guaranteed group cleanup."""
    t0 = time.monotonic()
    merged_env = os.environ.copy()
    if env:
        merged_env.update(env)
    proc = subprocess.Popen(
        argv,
        cwd=str(cwd) if cwd else None,
        env=merged_env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        errors="replace",
        start_new_session=True,
    )
    timed_out = False
    stdout = ""
    stderr = ""
    try:
        stdout, stderr = proc.communicate(timeout=timeout)
        rc: int | None = proc.returncode
    except subprocess.TimeoutExpired:
        timed_out = True
        try:
            os.killpg(proc.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        try:
            stdout, stderr = proc.communicate(timeout=grace_s)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            stdout, stderr = proc.communicate()
        rc = None
    finally:
        # Ensure no lingering process-group children remain.
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        except PermissionError:
            pass

    dur = time.monotonic() - t0
    if log_path is not None:
        log_path.parent.mkdir(parents=True, exist_ok=True)
        with log_path.open("w", encoding="utf-8") as f:
            f.write(f"$ {' '.join(argv)}\n")
            f.write(f"[rc={rc} timed_out={timed_out} duration_s={dur:.3f}]\n")
            if stdout:
                f.write("=== STDOUT ===\n")
                f.write(stdout)
                if not stdout.endswith("\n"):
                    f.write("\n")
            if stderr:
                f.write("=== STDERR ===\n")
                f.write(stderr)
                if not stderr.endswith("\n"):
                    f.write("\n")
    return CmdResult(argv=argv, returncode=rc, timed_out=timed_out, duration_s=dur, stdout=stdout, stderr=stderr)


def locked_cmake_build(
    build_dir: Path,
    targets: list[str] | None = None,
    *,
    timeout: float = 900.0,
    log_path: Path | None = None,
) -> CmdResult:
    """Build with repository-mandated flock /tmp/bbt-build.lock and --parallel 2."""
    argv = [
        "flock",
        str(BUILD_LOCK_PATH),
        "cmake",
        "--build",
        str(build_dir),
        "--parallel",
        "2",
    ]
    if targets:
        argv.append("--target")
        argv.extend(targets)
    return run_cmd(argv, timeout=timeout, log_path=log_path)


def _first_existing(candidates: list[Path | None]) -> Path | None:
    for c in candidates:
        if c is not None and c.exists():
            return c.resolve()
    return None


def _probe_version(cmd: list[str]) -> str:
    if shutil.which(cmd[0]) is None:
        return "MISSING"
    res = run_cmd(cmd, timeout=10.0)
    if res.returncode != 0:
        return f"ERR({res.returncode})"
    lines = [ln.strip() for ln in (res.stdout or res.stderr).splitlines() if ln.strip()]
    if not lines:
        return "OK"
    if lines[0].endswith(":") and len(lines) > 1:
        return lines[1]
    return lines[0]


def discover_env(
    repo_dir: Path,
    *,
    coroutine_dir: Path | None = None,
    boost_prefix: Path | None = None,
    deps_prefix: Path | None = None,
    protobuf_prefix: Path | None = None,
    require_clean: bool = False,
) -> EnvConfig:
    """Discover and fail-closed verify repository pin, dependencies, and toolchain."""
    repo_dir = repo_dir.resolve()
    pin_file = repo_dir / "cmake" / "coroutine.sha"
    if not pin_file.is_file():
        raise ValueError(f"missing coroutine pin file: {pin_file}")
    coroutine_pin = pin_file.read_text(encoding="utf-8").strip()
    if not re.fullmatch(r"[0-9a-f]{40}", coroutine_pin):
        raise ValueError(f"invalid coroutine.sha format: {coroutine_pin!r}")

    head_res = run_cmd(["git", "-C", str(repo_dir), "rev-parse", "HEAD"], timeout=10.0)
    if head_res.returncode != 0:
        raise ValueError(f"cannot resolve git HEAD in {repo_dir}")
    repo_head = head_res.stdout.strip()

    status_res = run_cmd(["git", "-C", str(repo_dir), "status", "--porcelain=v1"], timeout=10.0)
    repo_dirty = bool(status_res.stdout.strip())
    if require_clean and repo_dirty:
        raise ValueError("repository working tree is dirty (--require-clean)")
    diff_res = run_cmd(["git", "-C", str(repo_dir), "diff", "--binary", "HEAD"], timeout=15.0)
    tracked_diff_sha256 = hashlib.sha256(diff_res.stdout.encode("utf-8", errors="replace")).hexdigest()

    parent = repo_dir.parent
    home = Path.home()

    co_path = _first_existing([
        coroutine_dir,
        Path(os.environ["BBT_COROUTINE_SOURCE_DIR"]) if os.environ.get("BBT_COROUTINE_SOURCE_DIR") else None,
        parent / "bbtools-coroutine",
    ])
    if co_path is None:
        raise ValueError("bbtools-coroutine checkout not found; pass --coroutine-dir")
    co_head = run_cmd(["git", "-C", str(co_path), "rev-parse", "HEAD"], timeout=10.0)
    if co_head.returncode != 0 or co_head.stdout.strip() != coroutine_pin:
        raise ValueError(
            f"coroutine HEAD mismatch: expected pin {coroutine_pin}, got {co_head.stdout.strip()!r} at {co_path}"
        )
    co_dirty = run_cmd(["git", "-C", str(co_path), "status", "--porcelain=v1"], timeout=10.0)
    if co_dirty.stdout.strip():
        raise ValueError(f"coroutine checkout is dirty: {co_path}")

    boost_path = _first_existing([
        boost_prefix,
        Path(os.environ["BOOST_PREFIX"]) if os.environ.get("BOOST_PREFIX") else None,
        Path("/usr"),
    ])
    if boost_path is None or not (boost_path / "include" / "boost" / "version.hpp").is_file():
        raise ValueError(f"valid Boost prefix (>=1.90) not found; got {boost_path}")

    # Resource deps root containing hiredis/, mongoc/, mongocxx/
    opt_root = home / ".local" / "opt" / "bbtools-resource-deps"
    auto_deps = sorted(opt_root.glob("bbt-resource-deps-*")) if opt_root.is_dir() else []
    deps_path = _first_existing([
        deps_prefix,
        Path(os.environ["BBT_DEPS_PREFIX"]) if os.environ.get("BBT_DEPS_PREFIX") else None,
        auto_deps[-1] if auto_deps else None,
    ])
    if deps_path is None:
        raise ValueError("resource deps prefix (hiredis/mongoc/mongocxx) not found; pass --deps-prefix")
    for sub in ("hiredis", "mongoc", "mongocxx"):
        if not (deps_path / sub).is_dir():
            raise ValueError(f"resource deps prefix missing {sub}/: {deps_path}")

    pb_path = _first_existing([
        protobuf_prefix,
        Path(os.environ["BBT_PROTOBUF_PREFIX"]) if os.environ.get("BBT_PROTOBUF_PREFIX") else None,
        parent / "workspace" / "build-hygiene-base-fw" / "protobuf-3.21.12",
        parent / "workspace" / "build-hygiene-fw-p2b" / "protobuf-3.21.12",
    ])
    if pb_path is None:
        raise ValueError("locked protobuf 3.21.12 prefix not found; pass --protobuf-prefix")
    if not ((pb_path / "bin" / "protoc").exists() or (pb_path / "usr" / "bin" / "protoc").exists()):
        raise ValueError(f"protobuf prefix missing protoc binary: {pb_path}")

    toolchain = {
        "g++": _probe_version(["g++", "--version"]),
        "cmake": _probe_version(["cmake", "--version"]),
        "ninja": _probe_version(["ninja", "--version"]),
        "ccache": _probe_version(["ccache", "--version"]),
        "clang-tidy": _probe_version(["clang-tidy", "--version"]),
        "clangd": _probe_version(["clangd", "--version"]),
        "openssl": _probe_version(["openssl", "version"]),
        "readelf": _probe_version(["readelf", "--version"]),
        "redis-server": _probe_version(["redis-server", "--version"]),
        "docker": _probe_version(["docker", "--version"]),
    }

    dep_digests: dict[str, str] = {}
    manifest_file = deps_path / "resource-deps.manifest.json"
    if manifest_file.is_file():
        dep_digests["resource_deps_manifest_sha256"] = sha256_file(manifest_file)
    for lib_glob in ("lib/libhiredis.so*", "usr/lib/x86_64-linux-gnu/libprotobuf.a", "lib/libprotobuf.a"):
        for base in (deps_path / "hiredis", pb_path):
            matches = sorted(base.glob(lib_glob))
            if matches:
                dep_digests[matches[0].name] = sha256_file(matches[0])

    docker_available = shutil.which("docker") is not None
    docker_images: dict[str, str] = {}
    if docker_available:
        for img in REQUIRED_DOCKER_IMAGES:
            insp = run_cmd(["docker", "image", "inspect", img, "--format", "{{.Id}}"], timeout=10.0)
            if insp.returncode == 0 and insp.stdout.strip():
                docker_images[img] = insp.stdout.strip()

    return EnvConfig(
        repo_dir=repo_dir,
        repo_head=repo_head,
        repo_dirty=repo_dirty,
        tracked_diff_sha256=tracked_diff_sha256,
        coroutine_pin=coroutine_pin,
        coroutine_dir=co_path,
        boost_prefix=boost_path,
        deps_prefix=deps_path,
        protobuf_prefix=pb_path,
        toolchain=toolchain,
        dep_digests=dep_digests,
        docker_available=docker_available,
        docker_images=docker_images,
        has_ccache=shutil.which("ccache") is not None,
    )


def reconcile_junit(
    expected_names: list[str],
    registered_names: list[str],
    junit_path: Path,
) -> tuple[bool, str, dict[str, Any]]:
    """Fail-closed three-way reconciliation: expected <= registered == executed, zero skip/fail/error."""
    if not expected_names:
        return False, "expected test list is empty", {}
    if not registered_names:
        return False, "registered test list is empty", {}
    if not junit_path.is_file():
        return False, f"missing JUnit report: {junit_path}", {}

    missing_registered = sorted(set(expected_names) - set(registered_names))
    if missing_registered:
        return False, f"expected tests missing from registration: {missing_registered[:10]}", {}

    try:
        root = ET.parse(junit_path).getroot()
    except ET.ParseError as exc:
        return False, f"malformed JUnit XML {junit_path}: {exc}", {}

    executed: list[str] = []
    failed: list[str] = []
    skipped: list[str] = []
    for tc in root.iter("testcase"):
        name = tc.attrib.get("name", "")
        executed.append(name)
        if tc.find("skipped") is not None or tc.attrib.get("status") == "notrun":
            skipped.append(name)
        elif tc.find("failure") is not None or tc.find("error") is not None or tc.attrib.get("status") == "fail":
            failed.append(name)

    if not executed:
        return False, "JUnit contains zero executed testcases", {}
    if skipped:
        return False, f"unexpected skipped/notrun testcases ({len(skipped)}): {skipped[:8]}", {"skipped": skipped}
    if failed:
        return False, f"failed testcases ({len(failed)}): {failed[:8]}", {"failed": failed}
    if sorted(registered_names) != sorted(executed):
        diff = sorted(set(registered_names) ^ set(executed))
        return (
            False,
            f"registered ({len(registered_names)}) != executed ({len(executed)}); diff={diff[:8]}",
            {"diff": diff},
        )
    return True, f"{len(executed)}/{len(executed)} reconciled, 0 skipped, 0 failed", {"executed": len(executed)}


def linear_slope(xs: list[float], ys: list[float]) -> float:
    """Ordinary least squares slope dy/dx; returns 0.0 when degenerate."""
    n = len(xs)
    if n < 2 or n != len(ys):
        return 0.0
    mx = sum(xs) / n
    my = sum(ys) / n
    denom = sum((x - mx) ** 2 for x in xs)
    if denom <= 1e-12:
        return 0.0
    return sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / denom


def analyze_soak_samples(
    samples: list[dict[str, Any]],
    *,
    max_fd_delta: int = 1,
    max_thread_delta: int = 0,
    max_uordblks_kib_per_gen: float = 256.0,
    max_rss_kib_per_gen: float = 512.0,
) -> tuple[bool, str, dict[str, Any]]:
    """Evaluate multi-generation resource and leak slopes after warmup gen 1."""
    if len(samples) < 4:
        return False, f"insufficient soak samples ({len(samples)} < 4)", {}
    # Use gen >= 1 as steady-state baseline (gen 0 is pre-first-Engine).
    steady = [s for s in samples if s.get("gen", 0) >= 1]
    if len(steady) < 3:
        return False, f"insufficient steady-state samples ({len(steady)} < 3)", {}

    gens = [float(s["gen"]) for s in steady]
    fds = [int(s["fds"]) for s in steady]
    threads = [int(s["threads"]) for s in steady]
    rss = [float(s["vm_rss_kib"]) for s in steady]
    uord = [float(s["uordblks_kib"]) for s in steady]

    fd_delta = fds[-1] - fds[0]
    thread_delta = threads[-1] - threads[0]
    rss_slope = linear_slope(gens, rss)
    uord_slope = linear_slope(gens, uord)
    alive_end = {
        "engine_alive": int(steady[-1].get("engine_alive", 0)),
        "rpc_cli_alive": int(steady[-1].get("rpc_cli_alive", 0)),
        "rpc_srv_alive": int(steady[-1].get("rpc_srv_alive", 0)),
    }
    ops_total = int(steady[-1].get("ops", 0))

    metrics = {
        "samples": len(steady),
        "ops_total": ops_total,
        "fd_start": fds[0],
        "fd_end": fds[-1],
        "fd_delta": fd_delta,
        "thread_start": threads[0],
        "thread_end": threads[-1],
        "thread_delta": thread_delta,
        "rss_start_kib": rss[0],
        "rss_end_kib": rss[-1],
        "rss_slope_kib_per_gen": round(rss_slope, 2),
        "uordblks_start_kib": uord[0],
        "uordblks_end_kib": uord[-1],
        "uordblks_slope_kib_per_gen": round(uord_slope, 2),
        **alive_end,
    }

    issues: list[str] = []
    if ops_total <= 0:
        issues.append("zero_ops_completed")
    if fd_delta > max_fd_delta:
        issues.append(f"fd_leak(delta=+{fd_delta} > {max_fd_delta})")
    if thread_delta > max_thread_delta:
        issues.append(f"thread_leak(delta=+{thread_delta} > {max_thread_delta})")
    if any(v != 0 for v in alive_end.values()):
        issues.append(f"lifecycle_alive_residue({alive_end})")
    if uord_slope > max_uordblks_kib_per_gen:
        issues.append(f"heap_uordblks_slope({uord_slope:.1f} KiB/gen > {max_uordblks_kib_per_gen})")
    if rss_slope > max_rss_kib_per_gen:
        issues.append(f"rss_slope({rss_slope:.1f} KiB/gen > {max_rss_kib_per_gen})")

    if issues:
        return False, "; ".join(issues), metrics
    return (
        True,
        f"steady={len(steady)} gens, ops={ops_total}, fd_delta={fd_delta}, "
        f"uord_slope={uord_slope:.1f} KiB/gen, rss_slope={rss_slope:.1f} KiB/gen",
        metrics,
    )


CLANG_TIDY_LINE_RE = re.compile(
    r"^(?P<file>[^:\n]+):(?P<line>\d+):(?P<col>\d+):\s+(?P<level>warning|error):\s+"
    r"(?P<msg>.+?)\s+\[(?P<rule>[^\]]+)\]$"
)


def parse_clang_tidy_output(output: str, repo_dir: Path) -> list[dict[str, Any]]:
    """Extract deduplicated clang-tidy findings scoped inside repo_dir."""
    repo_str = str(repo_dir.resolve())
    seen: set[tuple[str, int, int, str]] = set()
    items: list[dict[str, Any]] = []
    for raw_line in output.splitlines():
        m = CLANG_TIDY_LINE_RE.match(raw_line.strip())
        if not m:
            continue
        fpath = m.group("file")
        try:
            resolved = str(Path(fpath).resolve())
        except OSError:
            resolved = fpath
        if not resolved.startswith(repo_str + "/"):
            continue
        rel = os.path.relpath(resolved, repo_str).replace("\\", "/")
        if rel.startswith("third-party/"):
            continue
        line = int(m.group("line"))
        col = int(m.group("col"))
        rule = m.group("rule")
        key = (rel, line, col, rule)
        if key in seen:
            continue
        seen.add(key)
        items.append({
            "file": rel,
            "line": line,
            "col": col,
            "level": m.group("level"),
            "rule": rule,
            "message": m.group("msg"),
        })
    return items


def build_sarif(findings: list[dict[str, Any]], tool_version: str) -> dict[str, Any]:
    """Build an OASIS SARIF v2.1.0 report from parsed static-analysis findings."""
    rules_seen: dict[str, dict[str, Any]] = {}
    results: list[dict[str, Any]] = []
    for f in findings:
        rule_id = f["rule"]
        if rule_id not in rules_seen:
            rules_seen[rule_id] = {"id": rule_id, "shortDescription": {"text": rule_id}}
        results.append({
            "ruleId": rule_id,
            "level": "error" if f["level"] == "error" else "warning",
            "message": {"text": f["message"]},
            "locations": [{
                "physicalLocation": {
                    "artifactLocation": {"uri": f["file"]},
                    "region": {"startLine": f["line"], "startColumn": f["col"]},
                }
            }],
        })
    return {
        "$schema": "https://json.schemastore.org/sarif-2.1.0.json",
        "version": "2.1.0",
        "runs": [{
            "tool": {
                "driver": {
                    "name": "bbtools-infra-qual-clang-tidy",
                    "version": tool_version,
                    "rules": list(rules_seen.values()),
                }
            },
            "results": results,
        }],
    }
