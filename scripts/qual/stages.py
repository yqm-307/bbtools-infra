"""Qualification stages for bbtools-infra: static, hardening, sanitizers, fuzz, adversarial, stateful, live, soak, mutation."""
from __future__ import annotations

import http.client
import json
import os
from pathlib import Path
import re
import select
import shutil
import signal
import socket
import ssl
import subprocess
import tempfile
import threading
import time
from typing import Any
import xml.etree.ElementTree as ET

from common import (
    BlindSpot,
    CheckRecord,
    EnvConfig,
    analyze_soak_samples,
    build_sarif,
    locked_cmake_build,
    parse_clang_tidy_output,
    reconcile_junit,
    run_cmd,
)

ALL_STAGES = (
    "static",
    "hardening",
    "sanitizers",
    "fuzz",
    "adversarial",
    "stateful",
    "live",
    "soak",
    "mutation",
)

PROFILE_CONFIG: dict[str, dict[str, Any]] = {
    "quick": {
        "stages": ["static", "hardening", "sanitizers", "fuzz", "adversarial"],
        "clang_tidy_tus": [
            "bbt/infra/http/detail/Http11.cc",
            "bbt/infra/rpc/detail/SessionFrameDecoder.cc",
            "bbt/infra/net/detail/TlsConnectionHandle.cc",
            "bbt/infra/redis/detail/Detail.cc",
        ],
        "bbt_check_tus": [
            "bbt/infra/http/Server.cc",
            "bbt/infra/net/TcpClient.cc",
        ],
        "fuzz_seconds": 3,
        "stateful_count": 4,
        "soak_seconds": 6,
        "soak_generations": 5,
        "mixed_soak_seconds": 3,
        "shared_full": False,
        "sanitizer_regex": (
            r"^(config\.unit|http\.net\.get_post_reuse|http\.router\.matching|"
            r"rpc\.net\.v2_framing|rpc\.net\.v2_malformed|rpc\.net\.v2s_roundtrip|"
            r"redis\.net\.fragmented_reply|redis\.net\.close_pending_command_once|"
            r"mongo\.close_single_worker|net\.co_pingpong_strict|net\.tls\.roundtrip)$"
        ),
        "sanitizer_expected": [
            "config.unit",
            "http.net.get_post_reuse",
            "http.router.matching",
            "rpc.net.v2_framing",
            "rpc.net.v2_malformed",
            "rpc.net.v2s_roundtrip",
            "redis.net.fragmented_reply",
            "redis.net.close_pending_command_once",
            "mongo.close_single_worker",
            "net.co_pingpong_strict",
            "net.tls.roundtrip",
        ],
        "sanitizer_exp_regex": (
            r"^(mcp\.json|mcp\.protocol|infra\.consul\.protocol|"
            r"mcp\.http\.(headers|modern_headers|mcp_name|responses|legacy|bind|lifecycle|close_options))$"
        ),
        "sanitizer_exp_expected": [
            "mcp.json",
            "mcp.protocol",
            "infra.consul.protocol",
            "mcp.http.headers",
            "mcp.http.modern_headers",
            "mcp.http.mcp_name",
            "mcp.http.responses",
            "mcp.http.legacy",
            "mcp.http.bind",
            "mcp.http.lifecycle",
            "mcp.http.close_options",
        ],
    },
    "standard": {
        "stages": ["static", "hardening", "sanitizers", "fuzz", "adversarial", "stateful", "live", "soak"],
        "clang_tidy_tus": [
            "bbt/infra/net/Connection.cc",
            "bbt/infra/net/detail/ReceiveRing.cc",
            "bbt/infra/net/detail/OutboundQueue.cc",
            "bbt/infra/net/detail/TlsConnectionHandle.cc",
            "bbt/infra/http/detail/Http11.cc",
            "bbt/infra/http/detail/Pool.cc",
            "bbt/infra/http/Server.cc",
            "bbt/infra/rpc/SessionCodec.cc",
            "bbt/infra/rpc/detail/SessionFrameDecoder.cc",
            "bbt/infra/rpc/detail/Handshake.cc",
            "bbt/infra/redis/Client.cc",
            "bbt/infra/redis/detail/Detail.cc",
            "bbt/infra/mongo/Client.cc",
            "bbt/infra/config/FileSource.cc",
            "bbt/infra/mcp/JsonValue.cc",
            "bbt/infra/mcp/HttpTransport.cc",
            "bbt/infra/consul/Client.cc",
        ],
        "bbt_check_tus": [
            "bbt/infra/http/Server.cc",
            "bbt/infra/net/TcpClient.cc",
            "bbt/infra/rpc/Client.cc",
            "bbt/infra/redis/Pool.cc",
        ],
        "fuzz_seconds": 15,
        "stateful_count": 12,
        "soak_seconds": 25,
        "soak_generations": 10,
        "mixed_soak_seconds": 15,
        "shared_full": True,
        "sanitizer_regex": (
            r"^(config\.(unit|watch)|"
            r"http\.net\.(get_post_reuse|pool_queue_timeout|close_cancel_race|server_shutdown_drain|client_shutdown_drain|stream_wire)|"
            r"http\.router\.matching|"
            r"rpc\.net\.(v2_framing|v2_malformed|v2s_roundtrip|v2s_overload|v2s_disconnect|v2s_epoch_reconnect|v2s_queue_full_drain_stats)|"
            r"redis\.net\.(fragmented_reply|close_pending_command_once|connect_failure_owned|pool_overloaded|pool_close|session_retire_and_repair)|"
            r"mongo\.close_single_worker|"
            r"net\.(co_pingpong_strict|staged_recv_busy_close|request_close_write_readiness|tls\.roundtrip))$"
        ),
        "sanitizer_expected": [
            "config.unit",
            "config.watch",
            "http.net.get_post_reuse",
            "http.net.pool_queue_timeout",
            "http.net.close_cancel_race",
            "http.net.server_shutdown_drain",
            "http.net.client_shutdown_drain",
            "http.net.stream_wire",
            "http.router.matching",
            "rpc.net.v2_framing",
            "rpc.net.v2_malformed",
            "rpc.net.v2s_roundtrip",
            "rpc.net.v2s_overload",
            "rpc.net.v2s_disconnect",
            "rpc.net.v2s_epoch_reconnect",
            "rpc.net.v2s_queue_full_drain_stats",
            "redis.net.fragmented_reply",
            "redis.net.close_pending_command_once",
            "redis.net.connect_failure_owned",
            "redis.net.pool_overloaded",
            "redis.net.pool_close",
            "redis.net.session_retire_and_repair",
            "mongo.close_single_worker",
            "net.co_pingpong_strict",
            "net.staged_recv_busy_close",
            "net.request_close_write_readiness",
            "net.tls.roundtrip",
        ],
        "sanitizer_exp_regex": (
            r"^(mcp\.(json|protocol|server|registry)|infra\.consul\.protocol|"
            r"mcp\.http\.(headers|modern_headers|mcp_name|responses|legacy|bind|lifecycle|close_options))$"
        ),
        "sanitizer_exp_expected": [
            "mcp.json",
            "mcp.protocol",
            "mcp.server",
            "mcp.registry",
            "infra.consul.protocol",
            "mcp.http.headers",
            "mcp.http.modern_headers",
            "mcp.http.mcp_name",
            "mcp.http.responses",
            "mcp.http.legacy",
            "mcp.http.bind",
            "mcp.http.lifecycle",
            "mcp.http.close_options",
        ],
    },
    "deep": {
        "stages": list(ALL_STAGES),
        "clang_tidy_tus": [
            "bbt/infra/net/Connection.cc",
            "bbt/infra/net/detail/ReceiveRing.cc",
            "bbt/infra/net/detail/OutboundQueue.cc",
            "bbt/infra/net/detail/Reactor.cc",
            "bbt/infra/net/detail/TlsConnectionHandle.cc",
            "bbt/infra/http/detail/Http11.cc",
            "bbt/infra/http/detail/Pool.cc",
            "bbt/infra/http/Server.cc",
            "bbt/infra/http/Client.cc",
            "bbt/infra/rpc/SessionCodec.cc",
            "bbt/infra/rpc/detail/SessionFrameDecoder.cc",
            "bbt/infra/rpc/detail/Handshake.cc",
            "bbt/infra/rpc/detail/Inbound.cc",
            "bbt/infra/rpc/detail/RpcSession.cc",
            "bbt/infra/redis/Client.cc",
            "bbt/infra/redis/Pool.cc",
            "bbt/infra/redis/detail/Detail.cc",
            "bbt/infra/mongo/Client.cc",
            "bbt/infra/mongo/detail/Runtime.cc",
            "bbt/infra/config/FileSource.cc",
            "bbt/infra/config/Watch.cc",
            "bbt/infra/mcp/JsonValue.cc",
            "bbt/infra/mcp/HttpTransport.cc",
            "bbt/infra/mcp/StdioTransport.cc",
            "bbt/infra/consul/Client.cc",
        ],
        "bbt_check_tus": [
            "bbt/infra/http/Server.cc",
            "bbt/infra/net/TcpClient.cc",
            "bbt/infra/rpc/Client.cc",
            "bbt/infra/redis/Pool.cc",
            "bbt/infra/config/Watch.cc",
            "bbt/infra/consul/Client.cc",
        ],
        "fuzz_seconds": 60,
        "stateful_count": 32,
        "soak_seconds": 180,
        "soak_generations": 30,
        "mixed_soak_seconds": 60,
        "shared_full": True,
        "sanitizer_regex": "",  # populated from standard below
        "sanitizer_expected": [],
    },
}
PROFILE_CONFIG["deep"]["sanitizer_regex"] = PROFILE_CONFIG["standard"]["sanitizer_regex"]
PROFILE_CONFIG["deep"]["sanitizer_expected"] = list(PROFILE_CONFIG["standard"]["sanitizer_expected"])
PROFILE_CONFIG["deep"]["sanitizer_exp_regex"] = PROFILE_CONFIG["standard"]["sanitizer_exp_regex"]
PROFILE_CONFIG["deep"]["sanitizer_exp_expected"] = list(PROFILE_CONFIG["standard"]["sanitizer_exp_expected"])

# Targets needed for cross-module sanitizer runs, strictly split by Stable vs Experimental
# so an Experimental build regression never blocks Stable qualification.
SANITIZER_BUILD_TARGETS_STABLE = [
    "Test_net_sanitizer_probe",
    "Test_net_contract_regressions",
    "Test_net_tls",
    "Test_config_unit",
    "Test_config_watch",
    "Test_http_router",
    "Test_http_net_contract",
    "Test_http_net_server",
    "Test_http_net_streaming",
    "Test_rpc_v2_wire",
    "Test_rpc_v2_session",
    "Test_redis_net_contract",
    "Test_mongo_unit",
    "Qual_lsan_probe",
]

SANITIZER_BUILD_TARGETS_EXP = [
    "Test_mcp_json",
    "Test_mcp_protocol",
    "Test_mcp_server",
    "Test_mcp_registry",
    "Test_mcp_http_transport",
    "Test_infra_consul",
]

# Curated clang-tidy checks filtering out repo-convention noise (_Member naming, int*1024 widening).
CLANG_TIDY_CHECKS = (
    "-*,bugprone-*,clang-analyzer-*,concurrency-*,cert-*,"
    "-bugprone-reserved-identifier,-cert-dcl37-c,-cert-dcl51-cpp,"
    "-bugprone-implicit-widening-of-multiplication-result,"
    "-bugprone-easily-swappable-parameters,"
    "-cert-err58-cpp"
)


def _base_cmake_args(
    env: EnvConfig,
    build_dir: Path,
    *,
    build_type: str = "Debug",
    enable_testing: bool = True,
    enable_qual_suite: bool = False,
    enable_mixed_soak: bool = False,
    enable_shared_lite: bool = False,
    enable_shared_full: bool = False,
    enable_net_stateful: bool = False,
    enable_sanitizer_probe: bool = False,
    cxx_flags: str = "",
    linker_flags: str = "",
) -> list[str]:
    lite_only = enable_shared_lite and not enable_shared_full
    opt_flag = "OFF" if lite_only else "ON"
    args = [
        "cmake",
        "-S",
        str(env.repo_dir),
        "-B",
        str(build_dir),
        "-G",
        "Ninja",
        f"-DCMAKE_BUILD_TYPE={build_type}",
        f"-DBUILD_TESTING={'ON' if enable_testing else 'OFF'}",
        "-DCMAKE_EXPORT_COMPILE_COMMANDS=ON",
        f"-DBBT_COROUTINE_SOURCE_DIR={env.coroutine_dir}",
        f"-DBBT_COROUTINE_PINNED_SHA={env.coroutine_pin}",
        f"-DBOOST_ROOT={env.boost_prefix}",
        f"-DCMAKE_PREFIX_PATH={env.boost_prefix}",
        "-DBBT_INFRA_NET=ON",
        "-DBBT_INFRA_HTTP_NET=ON",
        "-DBBT_INFRA_RPC_NET=ON",
        f"-DBBT_INFRA_REDIS_NET={opt_flag}",
        f"-DBBT_INFRA_MONGO={opt_flag}",
        f"-DBBT_INFRA_CONFIG={opt_flag}",
        f"-DBBT_INFRA_MCP={opt_flag}",
        f"-DBBT_INFRA_MCP_HTTP={opt_flag}",
        f"-DBBT_INFRA_CONSUL={opt_flag}",
        "-DBBT_INFRA_MCP_SCHEMA=OFF",
        f"-DBBT_PROTOBUF_PREFIX={env.protobuf_prefix}",
        f"-DBBT_HIREDIS_PREFIX={env.deps_prefix / 'hiredis'}",
        f"-DBBT_MONGOC_PREFIX={env.deps_prefix / 'mongoc'}",
        f"-DBBT_MONGOCXX_PREFIX={env.deps_prefix / 'mongocxx'}",
    ]
    if env.has_ccache:
        args.append("-DCMAKE_CXX_COMPILER_LAUNCHER=ccache")
    if enable_qual_suite:
        args.append("-DBBT_INFRA_QUAL_SUITE=ON")
    if enable_mixed_soak:
        args.append("-DBBT_INFRA_MIXED_SOAK=ON")
    if enable_shared_lite:
        args.append("-DBBT_INFRA_BUILD_LITE=ON")
    if enable_shared_full:
        args.append("-DBBT_INFRA_BUILD_FULL=ON")
    if enable_net_stateful:
        args.append("-DBBT_INFRA_NET_STATEFUL=ON")
    if enable_sanitizer_probe:
        args.append("-DBBT_INFRA_NET_SANITIZER_PROBE=ON")
    if cxx_flags:
        args.append(f"-DCMAKE_CXX_FLAGS={cxx_flags}")
    if linker_flags:
        args.append(f"-DCMAKE_EXE_LINKER_FLAGS={linker_flags}")
        args.append(f"-DCMAKE_SHARED_LINKER_FLAGS={linker_flags}")
    return args


def _ctest_registered_names(build_dir: Path, regex: str) -> list[str]:
    res = run_cmd(["ctest", "--test-dir", str(build_dir), "--show-only=json-v1", "-R", regex], timeout=30.0)
    if res.returncode != 0:
        return []
    try:
        data = json.loads(res.stdout)
    except json.JSONDecodeError:
        return []
    return sorted(t["name"] for t in data.get("tests", []))


# --------------------------------------------------------------------------- #
# Stage 1: static (clang-tidy -> SARIF + bbt_check/bbtco coroutine safety)
# --------------------------------------------------------------------------- #
def run_stage_static(
    env: EnvConfig,
    cfg: dict[str, Any],
    build_root: Path,
    out_dir: Path,
    checks: list[CheckRecord],
    blind_spots: list[BlindSpot],
    extra_artifacts: dict[str, str],
) -> None:
    logs = out_dir / "logs" / "static"
    clean_dir = build_root / "clean-cdb"
    t0 = time.monotonic()
    cfg_res = run_cmd(
        _base_cmake_args(env, clean_dir, build_type="Release", enable_testing=False),
        timeout=120.0,
        log_path=logs / "configure-clean-cdb.log",
    )
    if cfg_res.returncode != 0:
        checks.append(CheckRecord(
            name="static.clean_cdb_configure",
            stage="static",
            track="infra",
            severity="blocker",
            status="FAIL",
            duration_s=time.monotonic() - t0,
            detail="failed to generate clean Release compile_commands.json",
            log_file="logs/static/configure-clean-cdb.log",
        ))
        return

    # Ensure generated protobuf headers (session_frame.pb.h) exist before clang-tidy / bbt_check.
    proto_res = locked_cmake_build(clean_dir, ["bbt_infra_rpc_proto"], timeout=180.0, log_path=logs / "build-proto.log")
    if proto_res.returncode != 0:
        checks.append(CheckRecord(
            name="static.clean_cdb_proto_codegen",
            stage="static",
            track="infra",
            severity="blocker",
            status="FAIL",
            duration_s=time.monotonic() - t0,
            detail="failed to generate bbt_infra_rpc_proto headers for static analysis",
            log_file="logs/static/build-proto.log",
        ))
        return

    # 1) clang-tidy -> SARIF v2.1.0
    if shutil.which("clang-tidy") is None:
        checks.append(CheckRecord(
            name="static.clang_tidy",
            stage="static",
            track="infra",
            severity="high_advisory",
            status="UNCONFIGURED_EXPLICIT",
            detail="clang-tidy not found in PATH",
        ))
    else:
        missing_tus = [tu for tu in cfg["clang_tidy_tus"] if not (env.repo_dir / tu).is_file()]
        tus = [tu for tu in cfg["clang_tidy_tus"] if (env.repo_dir / tu).is_file()]
        if missing_tus or not tus:
            checks.append(CheckRecord(
                name="static.clang_tidy.invocation",
                stage="static",
                track="infra",
                severity="blocker",
                status="INVALID",
                detail=f"missing expected clang-tidy TU(s): {missing_tus[:6]}",
            ))
        else:
            t1 = time.monotonic()
            tidy_res = run_cmd(
                ["clang-tidy", "-p", str(clean_dir), f"--checks={CLANG_TIDY_CHECKS}", "--quiet", *tus],
                cwd=env.repo_dir,
                timeout=600.0,
                log_path=logs / "clang-tidy.log",
            )
            findings = parse_clang_tidy_output(tidy_res.stdout + "\n" + tidy_res.stderr, env.repo_dir)
            sarif = build_sarif(findings, env.toolchain.get("clang-tidy", "unknown"))
            sarif_path = out_dir / "static-clang-tidy.sarif"
            sarif_path.write_text(json.dumps(sarif, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
            extra_artifacts["sarif"] = "static-clang-tidy.sarif"

            # clang-tidy exits 0 on clean/warnings-only and 1 on errors; timeout, unexpected exit code,
            # compiler/parse diagnostic error, or nonzero exit without findings all fail closed as INVALID.
            has_diag_error = any(f.get("level") == "error" or f.get("rule") == "clang-diagnostic-error" for f in findings)
            if (
                tidy_res.timed_out
                or (tidy_res.returncode not in (0, 1))
                or has_diag_error
                or (tidy_res.returncode != 0 and not findings)
            ):
                checks.append(CheckRecord(
                    name="static.clang_tidy.invocation",
                    stage="static",
                    track="infra",
                    severity="blocker",
                    status="INVALID",
                    duration_s=time.monotonic() - t1,
                    detail=(
                        f"clang-tidy invocation/parse error (rc={tidy_res.returncode} "
                        f"timed_out={tidy_res.timed_out} diag_error={has_diag_error})"
                    ),
                    log_file="logs/static/clang-tidy.log",
                ))
            else:
                stable_f = [f for f in findings if not f["file"].startswith(("bbt/infra/mcp/", "bbt/infra/consul/"))]
                exp_f = [f for f in findings if f["file"].startswith(("bbt/infra/mcp/", "bbt/infra/consul/"))]
                checks.append(CheckRecord(
                    name="static.clang_tidy.stable",
                    stage="static",
                    track="stable",
                    severity="high_advisory",
                    status="PASS" if not stable_f else "FAIL",
                    duration_s=time.monotonic() - t1,
                    detail=f"scanned {len(tus)} TUs; {len(stable_f)} stable findings (SARIF written)",
                    log_file="logs/static/clang-tidy.log",
                    metrics={"tus": len(tus), "stable_findings": len(stable_f), "sample": stable_f[:5]},
                ))
                checks.append(CheckRecord(
                    name="static.clang_tidy.experimental",
                    stage="static",
                    track="experimental",
                    severity="high_advisory",
                    status="PASS" if not exp_f else "FAIL",
                    duration_s=0.0,
                    detail=f"{len(exp_f)} experimental findings (SARIF written)",
                    log_file="logs/static/clang-tidy.log",
                    metrics={"experimental_findings": len(exp_f), "sample": exp_f[:5]},
                ))

    # 2) bbt_check.py + bbtco coroutine safety plugin (archived cleanly outside repo)
    toolkit = env.repo_dir / "third-party" / "bbtools-pub" / "third-party" / "bbt-agent-toolkit"
    bbt_check_src = toolkit / "tools" / "lint" / "bbt_check.py"
    plugin_src = env.coroutine_dir / "scripts" / "checks" / "plugin.json"
    if not (bbt_check_src.is_file() and plugin_src.is_file() and shutil.which("clangd")):
        checks.append(CheckRecord(
            name="static.bbt_check_coroutine",
            stage="static",
            track="stable",
            severity="high_advisory",
            status="UNCONFIGURED_EXPLICIT",
            detail="bbt_check.py, bbtco plugin.json, or clangd missing",
        ))
        return

    with tempfile.TemporaryDirectory(prefix="bbt-qual-checkhome-") as check_home_str:
        check_home = Path(check_home_str)
        (check_home / "toolkit").mkdir()
        (check_home / "coroutine").mkdir()
        p1 = subprocess.run(["git", "-C", str(toolkit), "archive", "HEAD", "tools/lint"], stdout=subprocess.PIPE, check=True)
        subprocess.run(["tar", "-x", "-C", str(check_home / "toolkit")], input=p1.stdout, check=True)
        p2 = subprocess.run(
            ["git", "-C", str(env.coroutine_dir), "archive", "HEAD", "scripts/checks/plugin.py", "scripts/checks/plugin.json"],
            stdout=subprocess.PIPE,
            check=True,
        )
        subprocess.run(["tar", "-x", "-C", str(check_home / "coroutine")], input=p2.stdout, check=True)

        bbt_check_py = check_home / "toolkit" / "tools" / "lint" / "bbt_check.py"
        plugin_json = check_home / "coroutine" / "scripts" / "checks" / "plugin.json"

        # 2a) Real TUs on clean Release CDB
        t2 = time.monotonic()
        argv = [
            "python3", "-IB", str(bbt_check_py),
            "--root", str(env.repo_dir),
            "--cdb", str(clean_dir / "compile_commands.json"),
            "--plugin", str(plugin_json),
            "--header-root", f"bbtco={env.coroutine_dir}",
            "--format", "json",
        ]
        for tu in cfg["bbt_check_tus"]:
            argv.extend(["--tu", tu])
        bc_res = run_cmd(argv, timeout=300.0, log_path=logs / "bbt_check.log")
        try:
            payload = json.loads(bc_res.stdout)
        except json.JSONDecodeError:
            checks.append(CheckRecord(
                name="static.bbt_check_coroutine",
                stage="static",
                track="stable",
                severity="blocker",
                status="INVALID",
                duration_s=time.monotonic() - t2,
                detail=f"bbt_check did not emit JSON (rc={bc_res.returncode})",
                log_file="logs/static/bbt_check.log",
            ))
            return

        findings_list = payload.get("findings", [])
        gaps_list = payload.get("gaps", [])
        metrics = payload.get("metrics", {})
        (logs / "bbt_check.json").write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
        tu_ast = int(metrics.get("tu_ast", 0))
        status = "PASS" if (tu_ast == len(cfg["bbt_check_tus"]) and not findings_list) else (
            "INVALID" if tu_ast != len(cfg["bbt_check_tus"]) else "FAIL"
        )
        checks.append(CheckRecord(
            name="static.bbt_check_coroutine",
            stage="static",
            track="stable",
            severity="blocker" if status == "INVALID" else "high_advisory",
            status=status,
            duration_s=time.monotonic() - t2,
            detail=f"tu_ast={tu_ast}/{len(cfg['bbt_check_tus'])}, findings={len(findings_list)}, gaps={len(gaps_list)}",
            log_file="logs/static/bbt_check.json",
            metrics={"tu_ast": tu_ast, "findings": len(findings_list), "gaps": len(gaps_list)},
        ))
        if gaps_list:
            blind_spots.append(BlindSpot(
                id="BS-BBTCHECK-GAPS",
                scope="bbt_check/bbtco 协程静态分析",
                reason=f"共 {len(gaps_list)} 条 A07/D06 覆盖缺口（模板体如 Result.hpp、间接调用 make_shared/虚接口）",
                mitigation="JSON 中硬违约 findings 单独判别；覆盖缺口由动态插桩与运行时断言补位",
            ))

        # 2b) Negative control calibration for bbt_check (must detect A02 missing bbt_co_await)
        neg_root = check_home / "neg_proj"
        neg_root.mkdir()
        shutil.copytree(env.coroutine_dir / "bbt", neg_root / "bbt")
        (neg_root / "bad.cc").write_text(
            '#include <bbt/coroutine/syntax/Async.hpp>\n'
            'bbt_co_async int leaf() { return 1; }\n'
            'bbt_co_async int caller() { return leaf(); }\n',
            encoding="utf-8",
        )
        neg_cdb = [{
            "directory": str(neg_root),
            "command": f"g++ -std=c++17 -I{neg_root} -c {neg_root / 'bad.cc'} -o bad.o",
            "file": str(neg_root / "bad.cc"),
        }]
        (neg_root / "compile_commands.json").write_text(json.dumps(neg_cdb), encoding="utf-8")
        t3 = time.monotonic()
        neg_res = run_cmd(
            [
                "python3", "-IB", str(bbt_check_py),
                "--root", str(neg_root),
                "--cdb", str(neg_root / "compile_commands.json"),
                "--tu", "bad.cc",
                "--plugin", str(plugin_json),
                "--check", "A02",
                "--format", "json",
            ],
            timeout=60.0,
            log_path=logs / "bbt_check_negative.log",
        )
        caught_a02 = False
        try:
            neg_data = json.loads(neg_res.stdout)
            caught_a02 = any(f.get("id") == "A02" for f in neg_data.get("findings", []))
        except json.JSONDecodeError:
            pass
        checks.append(CheckRecord(
            name="static.bbt_check_negative_control",
            stage="static",
            track="infra",
            severity="blocker",
            status="PASS" if (neg_res.returncode == 1 and caught_a02) else "INVALID",
            duration_s=time.monotonic() - t3,
            detail=f"rc={neg_res.returncode} caught_A02={caught_a02}",
            log_file="logs/static/bbt_check_negative.log",
        ))


# --------------------------------------------------------------------------- #
# Stage 2: hardening (Release -fstack-usage + ELF hardening + shared variants)
# --------------------------------------------------------------------------- #
def _inspect_elf_hardening(binary: Path) -> tuple[list[str], dict[str, Any]]:
    l_out = run_cmd(["readelf", "-W", "-l", str(binary)], timeout=15.0).stdout
    d_out = run_cmd(["readelf", "-W", "-d", str(binary)], timeout=15.0).stdout
    nm_out = run_cmd(["nm", "-D", str(binary)], timeout=15.0).stdout

    has_nx = bool(re.search(r"GNU_STACK\s+.*?\bRW\b(?!E)", l_out))
    has_relro = "GNU_RELRO" in l_out
    has_bind_now = ("BIND_NOW" in d_out) or bool(re.search(r"FLAGS_1.*\bNOW\b", d_out))
    has_canary = "__stack_chk_fail" in nm_out
    has_fortify = bool(re.search(r"_chk@GLIBC", nm_out))

    runpath_m = re.search(r"\((?:RUNPATH|RPATH)\)\s+Library (?:runpath|rpath):\s+\[(.*?)\]", d_out)
    runpath = runpath_m.group(1) if runpath_m else ""
    runpath_issues: list[str] = []
    if runpath:
        parts = runpath.split(":")
        if any(p == "" or p == "." or not (p.startswith("/") or p.startswith("$ORIGIN")) for p in parts):
            runpath_issues.append(f"unsafe_runpath({runpath})")

    issues: list[str] = []
    if not has_nx:
        issues.append("missing_NX_GNU_STACK")
    if not has_relro:
        issues.append("missing_GNU_RELRO")
    if not has_bind_now:
        issues.append("partial_RELRO_missing_BIND_NOW")
    if not has_canary:
        issues.append("missing_stack_canary")
    if not has_fortify:
        issues.append("missing_FORTIFY_chk_symbols")
    issues.extend(runpath_issues)

    return issues, {
        "nx": has_nx,
        "relro": has_relro,
        "bind_now": has_bind_now,
        "canary": has_canary,
        "fortify": has_fortify,
        "runpath": runpath,
    }


def run_stage_hardening(
    env: EnvConfig,
    cfg: dict[str, Any],
    build_root: Path,
    out_dir: Path,
    checks: list[CheckRecord],
    blind_spots: list[BlindSpot],
) -> None:
    logs = out_dir / "logs" / "hardening"
    rel_dir = build_root / "release-hardening"
    t0 = time.monotonic()
    want_full = bool(cfg.get("shared_full", False))
    cfg_res = run_cmd(
        _base_cmake_args(
            env,
            rel_dir,
            build_type="Release",
            enable_testing=False,
            enable_shared_lite=True,
            enable_shared_full=want_full,
            cxx_flags="-fstack-usage",
        ),
        timeout=120.0,
        log_path=logs / "configure-release.log",
    )
    if cfg_res.returncode != 0:
        checks.append(CheckRecord(
            name="hardening.release_configure",
            stage="hardening",
            track="stable",
            severity="blocker",
            status="FAIL",
            duration_s=time.monotonic() - t0,
            detail="Release shared-variant configure failed",
            log_file="logs/hardening/configure-release.log",
        ))
        return

    targets = ["bbt_infra_lite"] + (["bbt_infra_full"] if want_full else [])
    b_res = locked_cmake_build(rel_dir, targets, timeout=600.0, log_path=logs / "build-release.log")
    if b_res.returncode != 0:
        checks.append(CheckRecord(
            name="hardening.release_build",
            stage="hardening",
            track="stable",
            severity="blocker",
            status="FAIL",
            duration_s=time.monotonic() - t0,
            detail=f"Release build of {targets} failed (rc={b_res.returncode})",
            log_file="logs/hardening/build-release.log",
        ))
        return

    # 1) ELF hardening scan (High Advisory per decision 4b)
    for tgt in targets:
        so_matches = list(rel_dir.glob(f"lib{tgt}.so"))
        if not so_matches:
            checks.append(CheckRecord(
                name=f"hardening.elf.{tgt}",
                stage="hardening",
                track="stable",
                severity="blocker",
                status="FAIL",
                detail=f"expected shared library lib{tgt}.so not found",
            ))
            continue
        t1 = time.monotonic()
        issues, info = _inspect_elf_hardening(so_matches[0])
        checks.append(CheckRecord(
            name=f"hardening.elf.{tgt}",
            stage="hardening",
            track="stable",
            severity="high_advisory",
            status="PASS" if not issues else "FAIL",
            duration_s=time.monotonic() - t1,
            detail="all checks passed" if not issues else "; ".join(issues),
            metrics=info,
        ))

    # 2) -fstack-usage survey (> 4096 B flagged as High Advisory per decision 4b)
    t2 = time.monotonic()
    frames: list[tuple[int, str, str]] = []
    for su_file in rel_dir.rglob("*.su"):
        for line in su_file.read_text(encoding="utf-8", errors="replace").splitlines():
            parts = line.split("\t")
            if len(parts) >= 3 and parts[1].isdigit():
                frames.append((int(parts[1]), parts[2], parts[0]))
    frames.sort(reverse=True)
    over_4k = [f for f in frames if f[0] > 4096]
    top_summary = [{"bytes": b, "kind": k, "fn": fn[:160]} for b, k, fn in frames[:15]]
    (logs / "stack-usage-top.json").write_text(json.dumps(top_summary, indent=2) + "\n", encoding="utf-8")
    checks.append(CheckRecord(
        name="hardening.stack_usage_4k",
        stage="hardening",
        track="stable",
        severity="high_advisory",
        status="PASS" if not over_4k else "FAIL",
        duration_s=time.monotonic() - t2,
        detail=f"scanned {len(frames)} frames; {len(over_4k)} exceed 4096B (max={frames[0][0] if frames else 0}B)",
        log_file="logs/hardening/stack-usage-top.json",
        metrics={"total_frames": len(frames), "over_4k_count": len(over_4k), "max_bytes": frames[0][0] if frames else 0},
    ))

    # 3) Explicit MCP_SCHEMA unconfigured record (decision 1a)
    checks.append(CheckRecord(
        name="experimental.mcp_schema_deps",
        stage="hardening",
        track="experimental",
        severity="advisory",
        status="UNCONFIGURED_EXPLICIT",
        detail="BBT_INFRA_MCP_SCHEMA=OFF: host lacks jsoncons/ICU private prefixes",
    ))
    blind_spots.append(BlindSpot(
        id="BS-MCP-SCHEMA",
        scope="Experimental mcp/schema (SchemaValidator)",
        reason="宿主机未配置 BBT_JSONCONS_PREFIX 与 BBT_ICU_PREFIX，BBT_INFRA_MCP_SCHEMA 保持 OFF",
        mitigation="按 cmake/mcp-schema/README.md 准备私有前缀后再纳入插桩与 ReDoS 验证",
    ))


# --------------------------------------------------------------------------- #
# Stage 3: sanitizers (cross-module ASan+UBSan+LSan & TSan + calibration probes)
# --------------------------------------------------------------------------- #
def _run_sanitizer_probe(
    binary: Path,
    kind: str,
    pattern: str,
    env_vars: dict[str, str],
    log_path: Path,
) -> tuple[bool, str]:
    res = run_cmd([str(binary), kind], env=env_vars, timeout=20.0, log_path=log_path)
    combined = res.stdout + "\n" + res.stderr
    matched = bool(re.search(pattern, combined, re.M))
    ok = (res.returncode == 86) and matched
    return ok, f"rc={res.returncode} matched={matched}"


def run_stage_sanitizers(
    env: EnvConfig,
    cfg: dict[str, Any],
    build_root: Path,
    out_dir: Path,
    checks: list[CheckRecord],
    blind_spots: list[BlindSpot],
) -> None:
    logs = out_dir / "logs" / "sanitizers"
    regex = cfg["sanitizer_regex"]
    expected = cfg["sanitizer_expected"]

    for mode, san_flag, extra_env in (
        (
            "asan-ubsan",
            "address,undefined",
            {
                # Runtime tests use std::_Exit; detect_leaks=0 avoids LSan ptrace SIGSEGV on live runtime threads.
                "ASAN_OPTIONS": "halt_on_error=1:exitcode=86:detect_leaks=0",
                "UBSAN_OPTIONS": "halt_on_error=1:exitcode=86",
            },
        ),
        (
            "tsan",
            "thread",
            {"TSAN_OPTIONS": "halt_on_error=1:exitcode=86"},
        ),
    ):
        bdir = build_root / f"san-{mode}"
        t0 = time.monotonic()
        flags = f"-fsanitize={san_flag} -fno-omit-frame-pointer -fno-sanitize-recover=all"
        c_res = run_cmd(
            _base_cmake_args(
                env,
                bdir,
                build_type="Debug",
                enable_testing=True,
                enable_qual_suite=True,
                enable_sanitizer_probe=True,
                cxx_flags=flags,
                linker_flags=f"-fsanitize={san_flag}",
            ),
            timeout=120.0,
            log_path=logs / f"{mode}-configure.log",
        )
        if c_res.returncode != 0:
            checks.append(CheckRecord(
                name=f"sanitizers.{mode}.configure",
                stage="sanitizers",
                track="infra",
                severity="blocker",
                status="FAIL",
                duration_s=time.monotonic() - t0,
                detail=f"{mode} configure failed",
                log_file=f"logs/sanitizers/{mode}-configure.log",
            ))
            continue

        b_res = locked_cmake_build(bdir, SANITIZER_BUILD_TARGETS_STABLE, timeout=900.0, log_path=logs / f"{mode}-build.log")
        if b_res.returncode != 0:
            checks.append(CheckRecord(
                name=f"sanitizers.{mode}.build",
                stage="sanitizers",
                track="infra",
                severity="blocker",
                status="FAIL",
                duration_s=time.monotonic() - t0,
                detail=f"{mode} stable build failed (rc={b_res.returncode})",
                log_file=f"logs/sanitizers/{mode}-build.log",
            ))
            continue

        b_exp = locked_cmake_build(bdir, SANITIZER_BUILD_TARGETS_EXP, timeout=600.0, log_path=logs / f"{mode}-build-exp.log")
        exp_build_ok = b_exp.returncode == 0
        if not exp_build_ok:
            checks.append(CheckRecord(
                name=f"sanitizers.{mode}.build_experimental",
                stage="sanitizers",
                track="experimental",
                severity="blocker",
                status="FAIL",
                duration_s=time.monotonic() - t0,
                detail=f"{mode} experimental build failed (rc={b_exp.returncode})",
                log_file=f"logs/sanitizers/{mode}-build-exp.log",
            ))

        # 1) Calibration probes (MUST detect known faults at exit 86; otherwise INVALID!)
        probe_bin = bdir / "bbt_infra_net" / "net_tests" / "Test_net_sanitizer_probe"
        if not probe_bin.exists():
            matches = list(bdir.rglob("Test_net_sanitizer_probe"))
            probe_bin = matches[0] if matches else probe_bin

        if mode == "asan-ubsan":
            for kind, pat in (
                ("address", r"^SUMMARY: AddressSanitizer: heap-use-after-free .*Test_net_sanitizer_probe\.cc:"),
                ("undefined", r"Test_net_sanitizer_probe\.cc:[0-9]+:[0-9]+: runtime error: signed integer overflow"),
            ):
                tp = time.monotonic()
                ok, det = _run_sanitizer_probe(probe_bin, kind, pat, extra_env, logs / f"probe-{kind}.log")
                checks.append(CheckRecord(
                    name=f"sanitizers.calibration.{kind}",
                    stage="sanitizers",
                    track="infra",
                    severity="blocker",
                    status="PASS" if ok else "INVALID",
                    duration_s=time.monotonic() - tp,
                    detail=det,
                    log_file=f"logs/sanitizers/probe-{kind}.log",
                ))

            # Non-runtime LSan calibration probe + non-runtime test suite with detect_leaks=1
            lsan_bin = bdir / "tests" / "qual" / "Qual_lsan_probe"
            lsan_env = {
                "ASAN_OPTIONS": "halt_on_error=1:exitcode=86:detect_leaks=1",
                "UBSAN_OPTIONS": "halt_on_error=1:exitcode=86",
                "LSAN_OPTIONS": "exitcode=86",
            }
            tp = time.monotonic()
            clean_r = run_cmd([str(lsan_bin), "clean"], env=lsan_env, timeout=15.0, log_path=logs / "probe-lsan-clean.log")
            leak_r = run_cmd([str(lsan_bin), "leak"], env=lsan_env, timeout=15.0, log_path=logs / "probe-lsan-leak.log")
            caught_leak = leak_r.returncode == 86 and "LeakSanitizer: detected memory leaks" in (leak_r.stdout + leak_r.stderr)
            checks.append(CheckRecord(
                name="sanitizers.calibration.lsan_non_runtime",
                stage="sanitizers",
                track="infra",
                severity="blocker",
                status="PASS" if (clean_r.returncode == 0 and caught_leak) else "INVALID",
                duration_s=time.monotonic() - tp,
                detail=f"clean_rc={clean_r.returncode} leak_rc={leak_r.returncode} caught={caught_leak}",
                log_file="logs/sanitizers/probe-lsan-leak.log",
            ))

            # Run pure non-runtime tests under LSan (detect_leaks=1), strictly split by track.
            lsan_plans = [
                (
                    "asan_lsan_non_runtime",
                    "stable",
                    r"^(config\.unit|rpc\.net\.v2_framing|rpc\.net\.v2_malformed)$",
                    ["config.unit", "rpc.net.v2_framing", "rpc.net.v2_malformed"],
                ),
            ]
            if exp_build_ok:
                lsan_plans.append((
                    "asan_lsan_non_runtime_exp",
                    "experimental",
                    r"^(mcp\.json|mcp\.protocol)$",
                    ["mcp.json", "mcp.protocol"],
                ))
            for label, track, pure_rx, pure_expected in lsan_plans:
                pure_reg = _ctest_registered_names(bdir, pure_rx)
                pure_junit = logs / f"junit-{label}.xml"
                tp2 = time.monotonic()
                pr = run_cmd(
                    [
                        "ctest", "--test-dir", str(bdir), "-j1", "--no-tests=error",
                        "-R", pure_rx, "--timeout", "90", "--output-on-failure",
                        "--output-junit", str(pure_junit),
                    ],
                    env=lsan_env,
                    timeout=180.0,
                    log_path=logs / f"ctest-{label}.log",
                )
                ok_rec, det_rec, rec_m = reconcile_junit(pure_expected, pure_reg, pure_junit)
                checks.append(CheckRecord(
                    name=f"sanitizers.{label}",
                    stage="sanitizers",
                    track=track,
                    severity="blocker",
                    status="PASS" if (pr.returncode == 0 and ok_rec) else "FAIL",
                    duration_s=time.monotonic() - tp2,
                    detail=det_rec,
                    log_file=f"logs/sanitizers/ctest-{label}.log",
                    metrics=rec_m,
                ))
        else:
            tp = time.monotonic()
            ok, det = _run_sanitizer_probe(
                probe_bin,
                "thread",
                r"^SUMMARY: ThreadSanitizer: data race .*Test_net_sanitizer_probe\.cc:",
                extra_env,
                logs / "probe-thread.log",
            )
            checks.append(CheckRecord(
                name="sanitizers.calibration.thread",
                stage="sanitizers",
                track="infra",
                severity="blocker",
                status="PASS" if ok else "INVALID",
                duration_s=time.monotonic() - tp,
                detail=det,
                log_file="logs/sanitizers/probe-thread.log",
            ))

        # 2) Cross-module Stable + Experimental sanitizer execution with strict JUnit reconciliation
        reg_names = _ctest_registered_names(bdir, regex)
        junit_path = logs / f"junit-{mode}.xml"
        tc = time.monotonic()
        ct_res = run_cmd(
            [
                "ctest", "--test-dir", str(bdir), "-j1", "--no-tests=error",
                "-R", regex, "--timeout", "120", "--output-on-failure",
                "--output-junit", str(junit_path),
            ],
            env=extra_env,
            timeout=600.0,
            log_path=logs / f"ctest-{mode}.log",
        )
        ok_rec, det_rec, rec_m = reconcile_junit(expected, reg_names, junit_path)
        checks.append(CheckRecord(
            name=f"sanitizers.{mode}.cross_module",
            stage="sanitizers",
            track="stable",
            severity="blocker",
            status="PASS" if (ct_res.returncode == 0 and ok_rec) else "FAIL",
            duration_s=time.monotonic() - tc,
            detail=det_rec,
            log_file=f"logs/sanitizers/ctest-{mode}.log",
            metrics=rec_m,
        ))

        # 3) Experimental mcp/consul suite run separately so Experimental never blocks Stable
        if exp_build_ok:
            exp_rx = cfg["sanitizer_exp_regex"]
            exp_expected = cfg["sanitizer_exp_expected"]
            exp_reg = _ctest_registered_names(bdir, exp_rx)
            exp_junit = logs / f"junit-{mode}-experimental.xml"
            te = time.monotonic()
            er = run_cmd(
                [
                    "ctest", "--test-dir", str(bdir), "-j1", "--no-tests=error",
                    "-R", exp_rx, "--timeout", "90", "--output-on-failure",
                    "--output-junit", str(exp_junit),
                ],
                env=extra_env,
                timeout=180.0,
                log_path=logs / f"ctest-{mode}-experimental.log",
            )
            ok_exp, det_exp, rec_exp = reconcile_junit(exp_expected, exp_reg, exp_junit)
            checks.append(CheckRecord(
                name=f"sanitizers.{mode}.experimental",
                stage="sanitizers",
                track="experimental",
                severity="blocker",
                status="PASS" if (er.returncode == 0 and ok_exp) else "FAIL",
                duration_s=time.monotonic() - te,
                detail=det_exp,
                log_file=f"logs/sanitizers/ctest-{mode}-experimental.log",
                metrics=rec_exp,
            ))

    blind_spots.extend([
        BlindSpot(
            id="BS-EXIT-LSAN",
            scope="含协程运行时的进程退出期堆泄漏检测",
            reason="测试进程为避开常驻调度线程静态析构窗口经 std::_Exit 结束，LSan 在退出期被遮蔽；Test_mcp_http_transport.cc 未走 _Exit 导致 detect_leaks=1 崩溃",
            mitigation="无 runtime 单测与全部 fuzz harness 强制 detect_leaks=1；含 runtime 路径改用多代 /proc + mallinfo2 + ObjectLifecycleStats 斜率核验",
        ),
        BlindSpot(
            id="BS-TSAN-FENCE-STACK",
            scope="TSan 对 Boost.Context 切栈与 atomic_thread_fence 的可见性",
            reason="GCC 15 对 Boost.Asio 与 moodycamel::ConcurrentQueue 的 atomic_thread_fence 输出 -Wtsan 覆盖告警，未屏蔽",
            mitigation="已配挂起-恢复跨线程竞态探针校验 TSan 主链路有效，但不能宣称覆盖全部无锁队列内部内存序",
        ),
    ])


# --------------------------------------------------------------------------- #
# Stage 4: fuzz (GCC trace-pc coverage-guided ASan+UBSan+LSan)
# --------------------------------------------------------------------------- #
def run_stage_fuzz(
    env: EnvConfig,
    cfg: dict[str, Any],
    build_root: Path,
    out_dir: Path,
    seed: int,
    checks: list[CheckRecord],
) -> None:
    logs = out_dir / "logs" / "fuzz"
    fdir = build_root / "fuzz-asan-sancov"
    t0 = time.monotonic()
    flags = "-O1 -fsanitize=address,undefined -fno-omit-frame-pointer -fno-sanitize-recover=all"
    cmake_args = _base_cmake_args(
        env,
        fdir,
        build_type="Debug",
        enable_testing=True,
        enable_qual_suite=True,
        cxx_flags=flags,
        linker_flags="-fsanitize=address,undefined",
    )
    cmake_args.append("-DBBT_INFRA_QUAL_FUZZ_COVERAGE=ON")
    c_res = run_cmd(cmake_args, timeout=120.0, log_path=logs / "configure.log")
    if c_res.returncode != 0:
        checks.append(CheckRecord(
            name="fuzz.configure",
            stage="fuzz",
            track="infra",
            severity="blocker",
            status="FAIL",
            duration_s=time.monotonic() - t0,
            detail="fuzz build configure failed",
            log_file="logs/fuzz/configure.log",
        ))
        return

    targets = ["Qual_fuzz_rpc_codec", "Qual_fuzz_http_wire", "Qual_fuzz_redis_resp", "Qual_fuzz_mcp_json"]
    b_res = locked_cmake_build(fdir, targets, timeout=900.0, log_path=logs / "build.log")
    if b_res.returncode != 0:
        checks.append(CheckRecord(
            name="fuzz.build",
            stage="fuzz",
            track="infra",
            severity="blocker",
            status="FAIL",
            duration_s=time.monotonic() - t0,
            detail="fuzz build failed",
            log_file="logs/fuzz/build.log",
        ))
        return

    fuzz_env = {
        "ASAN_OPTIONS": "halt_on_error=1:exitcode=86:detect_leaks=1",
        "UBSAN_OPTIONS": "halt_on_error=1:exitcode=86",
        "LSAN_OPTIONS": "exitcode=86",
    }

    # Calibration negative control: must catch intentional OOB (via ASan or UBSan object-size) at exit 86
    neg_bin = fdir / "tests" / "qual" / "Qual_fuzz_http_wire"
    tn = time.monotonic()
    neg_r = run_cmd([str(neg_bin), "--negative-probe"], env=fuzz_env, timeout=15.0, log_path=logs / "neg-probe.log")
    neg_out = neg_r.stdout + "\n" + neg_r.stderr
    caught = neg_r.returncode == 86 and (
        "heap-buffer-overflow" in neg_out
        or ("QualFuzzMain.cc" in neg_out and "insufficient space for an object" in neg_out)
    )
    checks.append(CheckRecord(
        name="fuzz.calibration.negative_probe",
        stage="fuzz",
        track="infra",
        severity="blocker",
        status="PASS" if caught else "INVALID",
        duration_s=time.monotonic() - tn,
        detail=f"rc={neg_r.returncode} caught_oob={caught}",
        log_file="logs/fuzz/neg-probe.log",
    ))

    fuzz_seconds = int(cfg["fuzz_seconds"])
    fuzz_plan = [
        ("Qual_fuzz_rpc_codec", "stable"),
        ("Qual_fuzz_http_wire", "stable"),
        ("Qual_fuzz_redis_resp", "stable"),
        ("Qual_fuzz_mcp_json", "experimental"),
    ]
    for idx, (tgt, track) in enumerate(fuzz_plan):
        bin_path = fdir / "tests" / "qual" / tgt
        tf = time.monotonic()
        res = run_cmd(
            [str(bin_path), "--seed", str(seed + idx), "--seconds", str(fuzz_seconds)],
            env=fuzz_env,
            timeout=float(fuzz_seconds + 30),
            log_path=logs / f"{tgt}.log",
        )
        m = re.search(r"^FUZZ_SUMMARY\s+(\{.*\})$", res.stdout, re.M)
        summary: dict[str, Any] = {}
        if m:
            try:
                summary = json.loads(m.group(1))
            except json.JSONDecodeError:
                summary = {}
        iters = int(summary.get("iters", 0))
        edges = int(summary.get("unique_edges", 0))
        ok = (res.returncode == 0) and (iters >= 100) and (edges >= 10)
        det = (
            f"iters={iters} exec/s={summary.get('exec_per_sec', 0)} edges={edges} corpus={summary.get('corpus_size', 0)}"
            if summary
            else f"rc={res.returncode} missing FUZZ_SUMMARY"
        )
        checks.append(CheckRecord(
            name=f"fuzz.{tgt}",
            stage="fuzz",
            track=track,
            severity="blocker",
            status="PASS" if ok else "FAIL",
            duration_s=time.monotonic() - tf,
            detail=det,
            log_file=f"logs/fuzz/{tgt}.log",
            metrics=summary,
        ))


# --------------------------------------------------------------------------- #
# Stage 5: adversarial (source-audit reproducers + independent external peers)
# --------------------------------------------------------------------------- #
def _run_external_peer_interop(
    bin_path: Path,
    logs: Path,
    checks: list[CheckRecord],
) -> None:
    """Differential/interop check using independent Python stdlib http.client + OpenSSL s_client peers."""
    logs.mkdir(parents=True, exist_ok=True)
    cert_path = logs / "interop-server.pem"
    t0 = time.monotonic()
    srv_env = os.environ.copy()
    srv_env.update({
        "ASAN_OPTIONS": "halt_on_error=1:exitcode=86:detect_leaks=0",
        "UBSAN_OPTIONS": "halt_on_error=1:exitcode=86",
    })
    proc = subprocess.Popen(
        [str(bin_path), "--interop-server", str(cert_path)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=srv_env,
        start_new_session=True,
    )
    http_port = 0
    tls_port = 0
    server_started = False
    try:
        deadline = time.monotonic() + 10.0
        buf = b""
        stdout_fd = proc.stdout.fileno() if proc.stdout else -1
        while time.monotonic() < deadline and stdout_fd >= 0:
            remaining = max(0.0, deadline - time.monotonic())
            ready, _, _ = select.select([stdout_fd], [], [], min(0.25, remaining))
            if not ready:
                if proc.poll() is not None:
                    break
                continue
            chunk = os.read(stdout_fd, 4096)
            if not chunk:
                break
            buf += chunk
            while b"\n" in buf:
                raw_line, buf = buf.split(b"\n", 1)
                line = raw_line.decode("utf-8", errors="replace").strip()
                if line.startswith("INTEROP_READY "):
                    parts = line.split()
                    if len(parts) == 3:
                        http_port = int(parts[1])
                        tls_port = int(parts[2])
                        server_started = True
                        break
            if server_started:
                break
        if not server_started or http_port <= 0 or tls_port <= 0:
            checks.append(CheckRecord(
                name="interop.external_peer_server",
                stage="adversarial",
                track="stable",
                severity="blocker",
                status="FAIL",
                duration_s=time.monotonic() - t0,
                detail="failed to start Qual_adversarial_probes --interop-server within 10s",
            ))
            return

        # 1) Independent Python stdlib http.client (GET, POST, keep-alive reuse, 404)
        th = time.monotonic()
        http_err = ""
        try:
            conn = http.client.HTTPConnection("127.0.0.1", http_port, timeout=5)
            conn.request("GET", "/ping")
            r1 = conn.getresponse()
            b1 = r1.read()
            if r1.status != 200 or b1 != b"pong":
                http_err = f"GET /ping got {r1.status} {b1!r}"
            else:
                conn.request("POST", "/echo", body=b"external-peer-payload", headers={"Content-Type": "text/plain"})
                r2 = conn.getresponse()
                b2 = r2.read()
                if r2.status != 200 or b2 != b"external-peer-payload" or r2.getheader("X-Echo-Method") != "POST":
                    http_err = f"POST /echo got {r2.status} {b2!r}"
                else:
                    conn.request("GET", "/missing")
                    r3 = conn.getresponse()
                    r3.read()
                    if r3.status != 404:
                        http_err = f"GET /missing got {r3.status}"
            conn.close()
        except Exception as exc:  # noqa: BLE001
            http_err = f"exception: {exc}"
        checks.append(CheckRecord(
            name="interop.http_python_client",
            stage="adversarial",
            track="stable",
            severity="blocker",
            status="PASS" if not http_err else "FAIL",
            duration_s=time.monotonic() - th,
            detail="GET /ping + keep-alive POST /echo + 404 ok" if not http_err else http_err,
        ))

        # 2) Independent Python ssl client (verified CA+SAN handshake + echo + mismatched SAN reject)
        tt = time.monotonic()
        tls_err = ""
        try:
            ctx = ssl.create_default_context(cafile=str(cert_path))
            with socket.create_connection(("127.0.0.1", tls_port), timeout=5) as raw_sock:
                with ctx.wrap_socket(raw_sock, server_hostname="localhost") as ssock:
                    ssock.sendall(b"hello-tls")
                    echoed = ssock.recv(64)
                    if echoed != b"TLS_ECHO:hello-tls":
                        tls_err = f"unexpected TLS echo: {echoed!r}"
            if not tls_err:
                # Negative SAN verification: independent OpenSSL/Python ssl must reject wrong hostname
                bad_rejected = False
                try:
                    with socket.create_connection(("127.0.0.1", tls_port), timeout=5) as raw_sock:
                        with ctx.wrap_socket(raw_sock, server_hostname="wrong.example"):
                            pass
                except ssl.SSLError:
                    bad_rejected = True
                if not bad_rejected:
                    tls_err = "external ssl peer did not reject mismatched SAN"
        except Exception as exc:  # noqa: BLE001
            tls_err = f"exception: {exc}"
        checks.append(CheckRecord(
            name="interop.tls_external_ssl_peer",
            stage="adversarial",
            track="stable",
            severity="blocker",
            status="PASS" if not tls_err else "FAIL",
            duration_s=time.monotonic() - tt,
            detail="verified CA+SAN TLS echo + wrong-SAN reject ok" if not tls_err else tls_err,
        ))
    finally:
        td_t0 = time.monotonic()
        teardown_timed_out = False
        server_stderr = ""
        try:
            if proc.stdin:
                proc.stdin.close()
            # Child allows 5s TLS settlement + 2s HTTP shutdown; grant 10s before hard kill.
            proc.wait(timeout=10.0)
        except Exception:  # noqa: BLE001
            teardown_timed_out = True
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except OSError:
                pass
            proc.wait()
        try:
            if proc.stderr:
                raw_err = proc.stderr.read()
                server_stderr = (raw_err.decode("utf-8", errors="replace") if isinstance(raw_err, bytes) else raw_err).strip()
        except OSError:
            pass
        for pipe in (proc.stdout, proc.stderr):
            if pipe is not None:
                try:
                    pipe.close()
                except OSError:
                    pass
        if server_started:
            server_ok = (not teardown_timed_out) and (proc.returncode == 0)
            detail = (
                "interop server exited cleanly (rc=0)"
                if server_ok
                else f"rc={proc.returncode} timed_out={teardown_timed_out} stderr={server_stderr[:160]}"
            )
            checks.append(CheckRecord(
                name="interop.external_peer_server_teardown",
                stage="adversarial",
                track="stable",
                severity="blocker",
                status="PASS" if server_ok else "FAIL",
                duration_s=time.monotonic() - td_t0,
                detail=detail,
            ))


def run_stage_adversarial(
    env: EnvConfig,
    cfg: dict[str, Any],
    build_root: Path,
    out_dir: Path,
    checks: list[CheckRecord],
    blind_spots: list[BlindSpot],
) -> None:
    logs = out_dir / "logs" / "adversarial"
    bdir = build_root / "san-asan-ubsan"
    # Ensure Qual_adversarial_probes is built (reuses ASan+UBSan tree for maximum bug sensitivity).
    if not (bdir / "CMakeCache.txt").is_file():
        flags = "-fsanitize=address,undefined -fno-omit-frame-pointer -fno-sanitize-recover=all"
        run_cmd(
            _base_cmake_args(
                env, bdir, build_type="Debug", enable_testing=True, enable_qual_suite=True,
                cxx_flags=flags, linker_flags="-fsanitize=address,undefined",
            ),
            timeout=120.0,
            log_path=logs / "configure.log",
        )
    b_res = locked_cmake_build(bdir, ["Qual_adversarial_probes"], timeout=600.0, log_path=logs / "build.log")
    if b_res.returncode != 0:
        checks.append(CheckRecord(
            name="adversarial.build",
            stage="adversarial",
            track="infra",
            severity="blocker",
            status="FAIL",
            detail="failed to build Qual_adversarial_probes",
            log_file="logs/adversarial/build.log",
        ))
        return

    bin_path = bdir / "tests" / "qual" / "Qual_adversarial_probes"
    list_res = run_cmd([str(bin_path), "--list"], timeout=15.0)
    if list_res.returncode != 0 or not list_res.stdout.strip():
        checks.append(CheckRecord(
            name="adversarial.list",
            stage="adversarial",
            track="infra",
            severity="blocker",
            status="INVALID",
            detail="Qual_adversarial_probes --list returned empty or non-zero",
        ))
        return

    expected_cases: dict[str, tuple[str, str]] = {
        "common.positional_utf8_and_bounds": ("stable", "pure"),
        "config.fingerprint_collision": ("stable", "pure"),
        "rpc.metadata_amplification_bound": ("stable", "pure"),
        "rpc.small_frame_coalesced_pipeline": ("stable", "pure"),
        "mongo.bson_from_json_malformed": ("stable", "pure"),
        "consul.url_and_token_bounds": ("experimental", "pure"),
        "http.smuggling_and_malformed": ("stable", "runtime"),
        "http.slowloris_header_timeout": ("stable", "runtime"),
        "http.streaming_lifetime_truncation": ("stable", "runtime"),
        "http.client_over_1mib_tcp_write": ("stable", "runtime"),
        "tls.invalid_cert_and_san_reject": ("stable", "runtime"),
        "rpc.over_1mib_frame_tcp": ("stable", "runtime"),
        "rpc.handshake_nonce_mismatch": ("stable", "runtime"),
        "redis.resp3_attr_push_overflow": ("stable", "runtime"),
        "mcp.http_host_bypass": ("experimental", "runtime"),
        "mcp.stdio_oversized_line_truncation": ("experimental", "runtime"),
        "consul.off_coroutine_dtor_cleanup": ("experimental", "runtime"),
    }

    parsed_cases: list[tuple[str, str, str]] = []
    malformed_lines: list[str] = []
    for raw_line in list_res.stdout.strip().splitlines():
        parts = raw_line.split("\t")
        if len(parts) != 3 or parts[1] not in ("stable", "experimental") or parts[2] not in ("pure", "runtime"):
            malformed_lines.append(raw_line)
            continue
        parsed_cases.append((parts[0], parts[1], parts[2]))

    listed_map = {name: (track, kind) for name, track, kind in parsed_cases}
    missing_cases = sorted(set(expected_cases) - set(listed_map))
    extra_cases = sorted(set(listed_map) - set(expected_cases))
    mismatched_meta = sorted(
        name for name, meta in expected_cases.items() if name in listed_map and listed_map[name] != meta
    )
    if malformed_lines or missing_cases or extra_cases or mismatched_meta or len(listed_map) != len(parsed_cases):
        checks.append(CheckRecord(
            name="adversarial.inventory_reconcile",
            stage="adversarial",
            track="infra",
            severity="blocker",
            status="INVALID",
            detail=(
                f"malformed={len(malformed_lines)} missing={missing_cases[:5]} extra={extra_cases[:5]} "
                f"meta_mismatch={mismatched_meta[:5]} dups={len(parsed_cases) - len(listed_map)}"
            ),
        ))
        return

    for case_name, track, kind in parsed_cases:
        run_env = {
            "ASAN_OPTIONS": f"halt_on_error=1:exitcode=86:detect_leaks={'1' if kind == 'pure' else '0'}",
            "UBSAN_OPTIONS": "halt_on_error=1:exitcode=86",
            "LSAN_OPTIONS": "exitcode=86",
        }
        tc = time.monotonic()
        res = run_cmd([str(bin_path), case_name], env=run_env, timeout=45.0, log_path=logs / f"{case_name}.log")
        detail = ""
        for ln in (res.stdout + "\n" + res.stderr).splitlines():
            if ln.startswith("DETAIL ") or ln.startswith("QUAL_CASE "):
                detail = ln
        if not detail:
            detail = f"rc={res.returncode} timed_out={res.timed_out}"
        checks.append(CheckRecord(
            name=f"adversarial.{case_name}",
            stage="adversarial",
            track=track,
            severity="blocker",
            status="PASS" if res.returncode == 0 else "FAIL",
            duration_s=time.monotonic() - tc,
            detail=detail[:240],
            log_file=f"logs/adversarial/{case_name}.log",
        ))

    # Independent external peer differential/interop checks: Python stdlib http.client + OpenSSL s_client
    _run_external_peer_interop(bin_path, logs, checks)

    # Independent external peer differential check: check Python mcp SDK availability
    py_mcp = run_cmd(["python3", "-c", "import mcp; print(mcp.__version__)"], timeout=10.0)
    if py_mcp.returncode != 0:
        checks.append(CheckRecord(
            name="interop.mcp_official_sdk",
            stage="adversarial",
            track="experimental",
            severity="advisory",
            status="UNCONFIGURED_EXPLICIT",
            detail="Python mcp==2.3.0 SDK not installed in host Python environment",
        ))
        blind_spots.append(BlindSpot(
            id="BS-MCP-SDK",
            scope="Experimental MCP 官方 Python SDK 互操作",
            reason="宿主 Python 未安装 mcp==2.3.0，未运行 tests/interop/mcp_sdk_check.py",
            mitigation="在专用 venv 安装 mcp==2.3.0 后按 tests/interop/README.md 执行",
        ))


# --------------------------------------------------------------------------- #
# Stage 6: stateful (Test_net_stateful + Test_net_tls + Qual_stateful_pools)
# --------------------------------------------------------------------------- #
def run_stage_stateful(
    env: EnvConfig,
    cfg: dict[str, Any],
    build_root: Path,
    out_dir: Path,
    seed: int,
    checks: list[CheckRecord],
) -> None:
    logs = out_dir / "logs" / "stateful"
    sdir = build_root / "debug-stateful"
    t0 = time.monotonic()
    c_res = run_cmd(
        _base_cmake_args(
            env, sdir, build_type="Debug", enable_testing=True,
            enable_qual_suite=True, enable_net_stateful=True,
        ),
        timeout=120.0,
        log_path=logs / "configure.log",
    )
    if c_res.returncode != 0:
        checks.append(CheckRecord(
            name="stateful.configure",
            stage="stateful",
            track="infra",
            severity="blocker",
            status="FAIL",
            duration_s=time.monotonic() - t0,
            detail="stateful configure failed",
            log_file="logs/stateful/configure.log",
        ))
        return

    b_res = locked_cmake_build(
        sdir, ["Test_net_stateful", "Test_net_tls", "Qual_stateful_pools"], timeout=600.0, log_path=logs / "build.log"
    )
    if b_res.returncode != 0:
        checks.append(CheckRecord(
            name="stateful.build",
            stage="stateful",
            track="infra",
            severity="blocker",
            status="FAIL",
            duration_s=time.monotonic() - t0,
            detail="stateful build failed",
            log_file="logs/stateful/build.log",
        ))
        return

    runner_py = env.repo_dir / "scripts" / "ci" / "run_stateful.py"
    count = int(cfg["stateful_count"])

    for label, binary_rel in (
        ("net_tcp", "bbt_infra_net/net_tests/Test_net_stateful"),
        ("net_tls", "bbt_infra_net/net_tests/Test_net_tls"),
        ("pools_http_rpc_redis", "tests/qual/Qual_stateful_pools"),
    ):
        bin_path = sdir / binary_rel
        if not bin_path.exists():
            matches = list(sdir.rglob(Path(binary_rel).name))
            bin_path = matches[0] if matches else bin_path
        ev_dir = logs / f"evidence-{label}"
        ts = time.monotonic()
        r = run_cmd(
            [
                "python3", "-B", str(runner_py),
                "--binary", str(bin_path),
                "--out", str(ev_dir),
                "--seed", str(seed % 10000),
                "--count", str(count),
                "--timeout", "10",
                "--shrink-trials", "12",
            ],
            timeout=float(count * 12 + 60),
            log_path=logs / f"{label}.log",
        )
        checks.append(CheckRecord(
            name=f"stateful.{label}",
            stage="stateful",
            track="stable",
            severity="blocker",
            status="PASS" if r.returncode == 0 else "FAIL",
            duration_s=time.monotonic() - ts,
            detail=r.stdout.strip().splitlines()[-1] if r.stdout.strip() else f"rc={r.returncode}",
            log_file=f"logs/stateful/{label}.log",
        ))

    # Negative-control shrinking proof on Qual_stateful_pools --negative
    pools_bin = sdir / "tests" / "qual" / "Qual_stateful_pools"
    tn = time.monotonic()
    neg_run = run_cmd([str(pools_bin), "--seed", "42", "--negative"], timeout=15.0, log_path=logs / "pools-neg.log")
    trace_m = re.search(r"^STATEFUL_TRACE\s+(.+)$", neg_run.stdout, re.M)
    fail_m = re.search(r"^STATEFUL_FAILURE\s+(\S+)$", neg_run.stdout, re.M)
    shrunk_ok = False
    if neg_run.returncode == 1 and trace_m and fail_m and fail_m.group(1) == "synthetic.pool_invariant_fault":
        # Verify minimal 1-step replay reproduces the exact same signature
        rep = run_cmd(
            [str(pools_bin), "--replay", "inject_synthetic_fault"],
            timeout=15.0,
            log_path=logs / "pools-neg-replay.log",
        )
        shrunk_ok = rep.returncode == 1 and "STATEFUL_FAILURE synthetic.pool_invariant_fault" in rep.stdout
    checks.append(CheckRecord(
        name="stateful.calibration.negative_shrink",
        stage="stateful",
        track="infra",
        severity="blocker",
        status="PASS" if shrunk_ok else "INVALID",
        duration_s=time.monotonic() - tn,
        detail=f"neg_rc={neg_run.returncode} shrunk_replay_ok={shrunk_ok}",
        log_file="logs/stateful/pools-neg.log",
    ))


# --------------------------------------------------------------------------- #
# Stage 7: live (exclusive cached Docker Redis & Mongo fail-closed gates)
# --------------------------------------------------------------------------- #
def run_stage_live(
    env: EnvConfig,
    cfg: dict[str, Any],
    build_root: Path,
    out_dir: Path,
    checks: list[CheckRecord],
) -> None:
    logs = out_dir / "logs" / "live"
    missing_imgs = [img for img in ("redis:7-alpine", "mongo:7.0") if img not in env.docker_images]
    if not env.docker_available or missing_imgs:
        checks.append(CheckRecord(
            name="live.docker_precheck",
            stage="live",
            track="stable",
            severity="blocker",
            status="FAIL",
            detail=f"Docker unavailable or cached images missing (no external pull allowed): {missing_imgs}",
        ))
        return

    ldir = build_root / "release-live"
    t0 = time.monotonic()
    c_res = run_cmd(
        _base_cmake_args(env, ldir, build_type="Release", enable_testing=True),
        timeout=120.0,
        log_path=logs / "configure.log",
    )
    if c_res.returncode != 0:
        checks.append(CheckRecord(
            name="live.configure",
            stage="live",
            track="infra",
            severity="blocker",
            status="FAIL",
            duration_s=time.monotonic() - t0,
            detail="live Release configure failed",
            log_file="logs/live/configure.log",
        ))
        return

    b_res = locked_cmake_build(
        ldir,
        ["Test_redis_net_contract", "Test_redis_resp2", "Test_redis_net_tls", "redis_net_example", "Test_mongo_live"],
        timeout=600.0,
        log_path=logs / "build.log",
    )
    if b_res.returncode != 0:
        checks.append(CheckRecord(
            name="live.build",
            stage="live",
            track="infra",
            severity="blocker",
            status="FAIL",
            duration_s=time.monotonic() - t0,
            detail="live targets build failed",
            log_file="logs/live/build.log",
        ))
        return

    # Redis exclusive live container gate
    tr = time.monotonic()
    rr = run_cmd(
        ["bash", str(env.repo_dir / "tests" / "redis" / "live" / "run.sh"), str(ldir)],
        cwd=env.repo_dir,
        timeout=600.0,
        log_path=logs / "redis-live.log",
    )
    checks.append(CheckRecord(
        name="live.redis_exclusive",
        stage="live",
        track="stable",
        severity="blocker",
        status="PASS" if rr.returncode == 0 else "FAIL",
        duration_s=time.monotonic() - tr,
        detail=f"rc={rr.returncode} (see logs/live/redis-live.log)",
        log_file="logs/live/redis-live.log",
    ))

    # Mongo exclusive live 3-phase (online / stopped / restarted) container gate
    tm = time.monotonic()
    mr = run_cmd(
        ["bash", str(env.repo_dir / "scripts" / "ci" / "live_mongo_gate.sh")],
        cwd=env.repo_dir,
        env={
            "BUILD_DIR": str(ldir),
            "REPO_DIR": str(env.repo_dir),
            "BBT_MONGO_DIAG_DIR": str(logs / "mongo-diag"),
        },
        timeout=600.0,
        log_path=logs / "mongo-live.log",
    )
    checks.append(CheckRecord(
        name="live.mongo_exclusive_abc",
        stage="live",
        track="stable",
        severity="blocker",
        status="PASS" if mr.returncode == 0 else "FAIL",
        duration_s=time.monotonic() - tm,
        detail=f"rc={mr.returncode} (see logs/live/mongo-live.log)",
        log_file="logs/live/mongo-live.log",
    ))


# --------------------------------------------------------------------------- #
# Stage 8: soak (multi-generation leak slope + negative leak controls)
# --------------------------------------------------------------------------- #
def _parse_soak_samples(stdout: str) -> list[dict[str, Any]]:
    samples: list[dict[str, Any]] = []
    for line in stdout.splitlines():
        if line.startswith("SOAK_SAMPLE "):
            try:
                samples.append(json.loads(line[len("SOAK_SAMPLE "):]))
            except json.JSONDecodeError:
                pass
    return samples


def run_stage_soak(
    env: EnvConfig,
    cfg: dict[str, Any],
    build_root: Path,
    out_dir: Path,
    checks: list[CheckRecord],
) -> None:
    logs = out_dir / "logs" / "soak"
    rdir = build_root / "release-soak"
    t0 = time.monotonic()
    c_res = run_cmd(
        _base_cmake_args(env, rdir, build_type="Release", enable_testing=True, enable_qual_suite=True),
        timeout=120.0,
        log_path=logs / "configure.log",
    )
    if c_res.returncode != 0:
        checks.append(CheckRecord(
            name="soak.configure",
            stage="soak",
            track="infra",
            severity="blocker",
            status="FAIL",
            duration_s=time.monotonic() - t0,
            detail="soak configure failed",
            log_file="logs/soak/configure.log",
        ))
        return

    b_res = locked_cmake_build(rdir, ["Qual_runtime_leak_soak"], timeout=600.0, log_path=logs / "build.log")
    if b_res.returncode != 0:
        checks.append(CheckRecord(
            name="soak.build",
            stage="soak",
            track="infra",
            severity="blocker",
            status="FAIL",
            duration_s=time.monotonic() - t0,
            detail="Qual_runtime_leak_soak build failed",
            log_file="logs/soak/build.log",
        ))
        return

    soak_bin = rdir / "tests" / "qual" / "Qual_runtime_leak_soak"

    # 1) Normal multi-generation soak
    ts = time.monotonic()
    soak_secs = int(cfg["soak_seconds"])
    soak_gens = int(cfg["soak_generations"])
    res = run_cmd(
        [str(soak_bin), "--generations", str(soak_gens), "--seconds", str(soak_secs)],
        timeout=float(soak_secs + 60),
        log_path=logs / "runtime-soak.log",
    )
    samples = _parse_soak_samples(res.stdout)
    (logs / "resource.jsonl").write_text(
        "\n".join(json.dumps(s) for s in samples) + ("\n" if samples else ""), encoding="utf-8"
    )
    ok_slope, det_slope, metrics = analyze_soak_samples(samples)
    checks.append(CheckRecord(
        name="soak.runtime_leak_slope",
        stage="soak",
        track="stable",
        severity="blocker",
        status="PASS" if (res.returncode == 0 and ok_slope) else "FAIL",
        duration_s=time.monotonic() - ts,
        detail=det_slope,
        log_file="logs/soak/resource.jsonl",
        metrics=metrics,
    ))

    # 2) Negative control A: intentional 1 FD leak per generation MUST be caught
    tn1 = time.monotonic()
    r_fd = run_cmd(
        [str(soak_bin), "--generations", "6", "--seconds", "1", "--negative-fd-leak"],
        timeout=30.0,
        log_path=logs / "neg-fd-leak.log",
    )
    fd_samples = _parse_soak_samples(r_fd.stdout)
    ok_fd, det_fd, _ = analyze_soak_samples(fd_samples)
    caught_fd = (
        r_fd.returncode == 0
        and not r_fd.timed_out
        and len(fd_samples) >= 6
        and (not ok_fd)
        and ("fd_leak" in det_fd)
    )
    checks.append(CheckRecord(
        name="soak.calibration.negative_fd_leak",
        stage="soak",
        track="infra",
        severity="blocker",
        status="PASS" if caught_fd else "INVALID",
        duration_s=time.monotonic() - tn1,
        detail=f"rc={r_fd.returncode} samples={len(fd_samples)} caught={caught_fd} detector={det_fd}",
        log_file="logs/soak/neg-fd-leak.log",
    ))

    # 3) Negative control B: intentional 1 MiB heap leak per generation MUST be caught
    tn2 = time.monotonic()
    r_heap = run_cmd(
        [str(soak_bin), "--generations", "6", "--seconds", "1", "--negative-heap-leak"],
        timeout=30.0,
        log_path=logs / "neg-heap-leak.log",
    )
    hp_samples = _parse_soak_samples(r_heap.stdout)
    ok_hp, det_hp, _ = analyze_soak_samples(hp_samples)
    caught_hp = (
        r_heap.returncode == 0
        and not r_heap.timed_out
        and len(hp_samples) >= 6
        and (not ok_hp)
        and ("heap_uordblks_slope" in det_hp or "rss_slope" in det_hp)
    )
    checks.append(CheckRecord(
        name="soak.calibration.negative_heap_leak",
        stage="soak",
        track="infra",
        severity="blocker",
        status="PASS" if caught_hp else "INVALID",
        duration_s=time.monotonic() - tn2,
        detail=f"rc={r_heap.returncode} samples={len(hp_samples)} caught={caught_hp} detector={det_hp}",
        log_file="logs/soak/neg-heap-leak.log",
    ))


# --------------------------------------------------------------------------- #
# Stage 9: mutation (isolated temporary worktree single-line mutation spot-check)
# --------------------------------------------------------------------------- #
MUTATION_SPECS = [
    {
        "id": "M1_rpc_oversize_frame_feed",
        "file": "bbt/infra/rpc/detail/SessionFrameDecoder.cc",
        "target": "if (declared > limit) {",
        "replacement": "if (false && declared > limit) {",
        "build_targets": ["Test_rpc_v2_wire"],
        "ctest_regex": r"^rpc\.net\.(v2_framing|v2_malformed)$",
    },
    {
        "id": "M2_redis_resp3_depth",
        "file": "bbt/infra/redis/detail/Detail.cc",
        "target": "if (m_stack.size() == kMaxReplyDepth)",
        "replacement": "if (false && m_stack.size() == kMaxReplyDepth)",
        "build_targets": ["Test_redis_net_contract"],
        "ctest_regex": r"^redis\.net\.resp3_parser_limits$",
    },
    {
        "id": "M3_http_host_validation",
        "file": "bbt/infra/http/Server.cc",
        "target": "|| !ValidHost(request[wire::field::host])",
        "replacement": "|| (false && !ValidHost(request[wire::field::host]))",
        "build_targets": ["Test_http_net_server"],
        "ctest_regex": r"^http\.net\.server_(wire|security)$",
    },
    {
        "id": "M4_tls_verify_peer",
        "file": "bbt/infra/net/detail/TlsConnectionHandle.cc",
        "target": "SSL_CTX_set_verify(ctx.get(), SSL_VERIFY_PEER, nullptr);",
        "replacement": "SSL_CTX_set_verify(ctx.get(), SSL_VERIFY_NONE, nullptr);",
        "build_targets": ["Test_net_tls"],
        "ctest_regex": r"^net\.tls\.trust$",
    },
    {
        "id": "M5_net_receive_ring_closed",
        "file": "bbt/infra/net/detail/ReceiveRing.cc",
        "target": "m_closed.store(true, std::memory_order_release);",
        "replacement": "m_closed.store(false, std::memory_order_release);",
        "build_targets": ["Test_net_contract_regressions"],
        "ctest_regex": r"^net\.(staged_recv_busy_close|request_close_read_terminal_order)$",
    },
]


def classify_mutation_junit(
    reg_names: list[str],
    mut_junit: Path,
    returncode: int | None,
    timed_out: bool,
    regex: str,
) -> tuple[str, str]:
    """Classify a mutated CTest run fail-closed: only genuine testcase <failure> counts as KILLED.

    Any timeout, missing/malformed JUnit, skipped testcase, inventory mismatch, or JUnit <error>
    (even when mixed with <failure>) is rejected as INVALID rather than a mutation kill.
    """
    if not reg_names:
        return "INVALID", "registered test list for mutation is empty"
    if timed_out:
        return "INVALID", f"mutated run timed out (regex={regex})"
    if not mut_junit.is_file():
        return "INVALID", f"mutated_rc={returncode} missing JUnit report"
    try:
        root = ET.parse(mut_junit).getroot()
    except ET.ParseError as exc:
        return "INVALID", f"malformed mutated JUnit XML: {exc}"

    executed: list[str] = []
    failed: list[str] = []
    errored: list[str] = []
    skipped: list[str] = []
    for tc in root.iter("testcase"):
        tname = tc.attrib.get("name", "")
        executed.append(tname)
        status_attr = tc.attrib.get("status", "")
        failure_node = tc.find("failure")
        fail_msg = failure_node.attrib.get("message", "").strip().lower() if failure_node is not None else ""
        fail_type = failure_node.attrib.get("type", "").strip().lower() if failure_node is not None else ""
        is_ctest_timeout = failure_node is not None and (
            fail_msg == "timeout" or fail_type == "timeout" or "timeout" in fail_type
        )
        if tc.find("skipped") is not None or status_attr == "notrun":
            skipped.append(tname)
        elif tc.find("error") is not None or status_attr == "error" or is_ctest_timeout:
            errored.append(tname)
        elif failure_node is not None or status_attr == "fail":
            failed.append(tname)

    if sorted(executed) != sorted(reg_names) or skipped:
        return (
            "INVALID",
            f"reconcile mismatch executed={len(executed)} reg={len(reg_names)} skipped={len(skipped)}",
        )
    if errored:
        return "INVALID", f"execution error testcase(s) {errored} cannot count as mutation kill"
    if returncode != 0 and failed:
        return "PASS", f"KILLED by {failed} ({len(executed)}/{len(reg_names)} ran)"
    if returncode == 0 and not failed:
        return "FAIL", f"SURVIVED ({len(executed)}/{len(reg_names)} passed, regex={regex})"
    return "INVALID", f"inconsistent mutated outcome rc={returncode} failed={failed}"


def run_stage_mutation(
    env: EnvConfig,
    cfg: dict[str, Any],
    build_root: Path,
    out_dir: Path,
    checks: list[CheckRecord],
) -> None:
    """Run targeted single-line source mutations in an isolated temporary clone (never touches user worktree)."""
    logs = out_dir / "logs" / "mutation"
    logs.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="bbt-qual-mut-") as tmp_str:
        iso_repo = Path(tmp_str) / "repo"
        iso_build = Path(tmp_str) / "build"
        t0 = time.monotonic()
        # Export clean snapshot of HEAD into iso_repo
        p_arch = subprocess.run(["git", "-C", str(env.repo_dir), "archive", "HEAD"], stdout=subprocess.PIPE, check=True)
        iso_repo.mkdir()
        subprocess.run(["tar", "-x", "-C", str(iso_repo)], input=p_arch.stdout, check=True)

        iso_env = EnvConfig(**{**env.__dict__, "repo_dir": iso_repo})
        c_res = run_cmd(
            _base_cmake_args(iso_env, iso_build, build_type="Debug", enable_testing=True),
            timeout=120.0,
            log_path=logs / "configure.log",
        )
        if c_res.returncode != 0:
            checks.append(CheckRecord(
                name="mutation.configure",
                stage="mutation",
                track="infra",
                severity="blocker",
                status="FAIL",
                duration_s=time.monotonic() - t0,
                detail="isolated mutation workspace configure failed",
                log_file="logs/mutation/configure.log",
            ))
            return

        # Pre-build baseline targets once so each mutant only recompiles 1 TU.
        all_tgts = sorted({t for spec in MUTATION_SPECS for t in spec["build_targets"]})
        b0 = locked_cmake_build(iso_build, all_tgts, timeout=600.0, log_path=logs / "build-baseline.log")
        if b0.returncode != 0:
            checks.append(CheckRecord(
                name="mutation.baseline_build",
                stage="mutation",
                track="infra",
                severity="blocker",
                status="FAIL",
                duration_s=time.monotonic() - t0,
                detail="mutation baseline build failed",
                log_file="logs/mutation/build-baseline.log",
            ))
            return

        for spec in MUTATION_SPECS:
            mid = spec["id"]
            fpath = iso_repo / spec["file"]
            tm = time.monotonic()
            if not fpath.is_file():
                checks.append(CheckRecord(
                    name=f"mutation.{mid}",
                    stage="mutation",
                    track="infra",
                    severity="high_advisory",
                    status="INVALID",
                    detail=f"target file missing: {spec['file']}",
                ))
                continue
            orig = fpath.read_text(encoding="utf-8")
            if spec["target"] not in orig:
                checks.append(CheckRecord(
                    name=f"mutation.{mid}",
                    stage="mutation",
                    track="infra",
                    severity="high_advisory",
                    status="INVALID",
                    detail=f"mutation pattern not found in {spec['file']}: {spec['target']!r}",
                ))
                continue

            # Verify baseline test selection is non-empty and PASSES with full JUnit reconciliation
            reg_mut = _ctest_registered_names(iso_build, spec["ctest_regex"])
            base_junit = logs / f"{mid}-base-junit.xml"
            base_test = run_cmd(
                [
                    "ctest", "--test-dir", str(iso_build), "-j1", "--no-tests=error",
                    "-R", spec["ctest_regex"], "--timeout", "60",
                    "--output-junit", str(base_junit),
                ],
                timeout=90.0,
                log_path=logs / f"{mid}-base.log",
            )
            ok_base, det_base, _ = reconcile_junit(reg_mut, reg_mut, base_junit)
            if base_test.returncode != 0 or not ok_base:
                checks.append(CheckRecord(
                    name=f"mutation.{mid}",
                    stage="mutation",
                    track="infra",
                    severity="high_advisory",
                    status="INVALID",
                    duration_s=time.monotonic() - tm,
                    detail=f"baseline test {spec['ctest_regex']} failed/unreconciled before mutation: {det_base}",
                    log_file=f"logs/mutation/{mid}-base.log",
                ))
                continue

            try:
                mutated = orig.replace(spec["target"], spec["replacement"], 1)
                fpath.write_text(mutated, encoding="utf-8")
                bm = locked_cmake_build(iso_build, spec["build_targets"], timeout=180.0, log_path=logs / f"{mid}-build.log")
                if bm.returncode != 0:
                    checks.append(CheckRecord(
                        name=f"mutation.{mid}",
                        stage="mutation",
                        track="infra",
                        severity="high_advisory",
                        status="INVALID",
                        duration_s=time.monotonic() - tm,
                        detail="mutated source failed to compile",
                        log_file=f"logs/mutation/{mid}-build.log",
                    ))
                    continue
                mut_junit = logs / f"{mid}-mut-junit.xml"
                mt = run_cmd(
                    [
                        "ctest", "--test-dir", str(iso_build), "-j1", "--no-tests=error",
                        "-R", spec["ctest_regex"], "--timeout", "60",
                        "--output-junit", str(mut_junit),
                    ],
                    timeout=90.0,
                    log_path=logs / f"{mid}-test.log",
                )
                mut_status, mut_detail = classify_mutation_junit(
                    reg_mut, mut_junit, mt.returncode, mt.timed_out, spec["ctest_regex"]
                )
                checks.append(CheckRecord(
                    name=f"mutation.{mid}",
                    stage="mutation",
                    track="infra" if mut_status == "INVALID" else "stable",
                    severity="high_advisory",
                    status=mut_status,
                    duration_s=time.monotonic() - tm,
                    detail=mut_detail,
                    log_file=f"logs/mutation/{mid}-test.log",
                ))
            finally:
                fpath.write_text(orig, encoding="utf-8")
