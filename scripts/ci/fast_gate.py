#!/usr/bin/env python3
"""Build the selected Stable closure and run its Fast checks."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import re
import subprocess

from changed_files import NET_CONSUMER_SMOKE, STABLE_PATHS, stable_build_closure

ROOT = Path(__file__).resolve().parents[2]
MODULE_OPTIONS = {
    "net": "NET", "http": "HTTP_NET", "rpc": "RPC_NET", "redis": "REDIS_NET",
    "mongo": "MONGO", "config": "CONFIG",
}
OWN_CASES = {
    "net": ("net.tcp_raw_roundtrip", "net.tls.roundtrip", "net.staged_recv_busy_close",
            "net.request_close_write_readiness", "net.tcp_write_backpressure", "net.mixed_workload_fast"),
    "http": ("http.net.get_post_reuse", "http.net.client_shutdown_drain",
             "http.net.server_shutdown_drain", "http_net.tls_roundtrip"),
    "rpc": ("rpc.payload", "rpc.net.v2s_roundtrip", "rpc.net.v2s_close_drain", "rpc_net.tls_roundtrip"),
    "redis": ("redis.net.fragmented_reply", "redis.net.close_pending_command_once", "redis.net.tls_roundtrip"),
    "mongo": ("mongo.unit", "mongo.close_single_worker", "mongo.async_compile"),
    "config": ("config.unit", "config.watch", "example_config_consume"),
}
OWN_TARGETS = {
    "net": ("Test_net_tcp", "Test_net_tls", "Test_net_contract_regressions", "Test_net_mixed_workload"),
    "http": ("Test_http_net_contract", "Test_http_net_server", "Test_http_net_tls"),
    "rpc": ("Test_positional_codec", "Test_rpc_v2_session", "Test_rpc_net_tls"),
    "redis": ("Test_redis_net_contract", "Test_redis_net_tls"),
    "mongo": ("Test_mongo_unit",),
    "config": ("Test_config_unit", "Test_config_watch", "Example_config_consume"),
}
DOWNSTREAM_TARGETS = {
    "http": ("Test_http_net_contract", "Test_http_net_tls"),
    "rpc": ("Test_rpc_v2_session", "Test_rpc_net_tls"),
    "redis": OWN_TARGETS["redis"],
}


def selection(impact: dict) -> tuple[set[str], list[str], list[str]]:
    allowed = set(STABLE_PATHS)
    for key in ("direct", "build"):
        values = impact.get(key)
        if (not isinstance(values, list) or not all(isinstance(value, str) for value in values)
                or len(values) != len(set(values)) or not set(values) <= allowed):
            raise ValueError(f"invalid Stable impact field: {key}")
    direct, build = set(impact["direct"]), set(impact["build"])
    if not direct:
        raise ValueError("Fast gate requires a nonempty Stable scope")
    expected_build, consumers = stable_build_closure(direct)
    if build != expected_build:
        raise ValueError("incomplete or unexpected Stable build closure")
    names = ["contract.basics", "contract.version"]
    targets = ["Test_contract_basics", "Test_version"]
    for module, cases in OWN_CASES.items():
        if module in direct:
            names.extend(cases)
            targets.extend(OWN_TARGETS[module])
        elif module in consumers:
            names.extend(NET_CONSUMER_SMOKE[module])
            targets.extend(DOWNSTREAM_TARGETS[module])
    if "config" in direct:
        names.append("close.public_surface")
        targets.append("Test_close_public_surface")
    return build, list(dict.fromkeys(names)), list(dict.fromkeys(targets))


def run(command: list[str]) -> None:
    subprocess.run(command, check=True)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--impact", required=True, help="stable_impact JSON from changed_files.py")
    parser.add_argument("--build-dir", required=True, type=Path)
    parser.add_argument("--coroutine-dir", required=True, type=Path)
    parser.add_argument("--boost-prefix", required=True, type=Path)
    parser.add_argument("--deps-prefix", type=Path)
    parser.add_argument("--protobuf-prefix", type=Path)
    parser.add_argument("--ccache", action="store_true")
    args = parser.parse_args()
    try:
        impact = json.loads(args.impact)
        if not isinstance(impact, dict):
            raise ValueError("Stable impact must be an object")
        build, names, targets = selection(impact)
    except ValueError as error:
        parser.error(str(error))
    if (build & {"redis", "mongo"}) and args.deps_prefix is None:
        parser.error("--deps-prefix required for Redis or Mongo")
    if "rpc" in build and args.protobuf_prefix is None:
        parser.error("--protobuf-prefix required for RPC")

    out = args.build_dir.resolve()
    pin = (ROOT / "cmake/coroutine.sha").read_text().strip()
    mixed_workload = "net" in impact["direct"]
    configure = ["cmake", "-S", str(ROOT), "-B", str(out), "-G", "Ninja",
                 "-DCMAKE_BUILD_TYPE=Release", "-DBUILD_TESTING=ON", "-DBBT_INFRA_NETWORK_ONLY=OFF",
                 "-DBBT_INFRA_MCP=OFF", "-DBBT_INFRA_MCP_HTTP=OFF", "-DBBT_INFRA_MCP_SCHEMA=OFF",
                 "-DBBT_INFRA_CONSUL=OFF", f"-DBBT_COROUTINE_SOURCE_DIR={args.coroutine_dir.resolve()}",
                 f"-DBBT_COROUTINE_PINNED_SHA={pin}", f"-DCMAKE_PREFIX_PATH={args.boost_prefix.resolve()}",
                 f"-DBOOST_ROOT={args.boost_prefix.resolve()}"]
    configure += [f"-DBBT_INFRA_{flag}={'ON' if module in build else 'OFF'}"
                  for module, flag in MODULE_OPTIONS.items()]
    if "net" in build:
        configure.append(f"-DBBT_INFRA_NET_MIXED_WORKLOAD={'ON' if mixed_workload else 'OFF'}")
    if "redis" in build:
        configure.append(f"-DBBT_HIREDIS_PREFIX={args.deps_prefix.resolve() / 'hiredis'}")
    if "mongo" in build:
        configure.extend(f"-DBBT_{component.upper()}_PREFIX={args.deps_prefix.resolve() / component}"
                         for component in ("mongoc", "mongocxx"))
    if "rpc" in build:
        configure.append(f"-DBBT_PROTOBUF_PREFIX={args.protobuf_prefix.resolve()}")
    configure.append("-DCMAKE_CXX_COMPILER_LAUNCHER=" + ("ccache" if args.ccache else ""))
    run(configure)
    command = ["cmake", "--build", str(out), "--parallel", "2", "--target", *targets]
    if os.environ.get("GITHUB_ACTIONS") != "true":
        command = ["flock", "/tmp/bbt-build.lock", *command]
    run(command)
    required = out / "fast-required.txt"
    required.write_text("\n".join(names) + "\n", encoding="utf-8")
    regex = "^(" + "|".join(re.escape(name) for name in names) + ")$"
    profile = ["bash", str(ROOT / "scripts/ci/run_test_profile.sh"), "--build-dir", str(out),
               "--profile", "full", "--regex", regex, "--require-file", str(required),
               "--junit", str(out / "junit-fast.xml")]
    if mixed_workload:
        # The exact regex limits the perf label exception to the bounded TCP fixture.
        profile.extend(("--include-labels", "perf"))
    run(profile)
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except subprocess.CalledProcessError as error:
        raise SystemExit(error.returncode if error.returncode > 0 else 1) from error
