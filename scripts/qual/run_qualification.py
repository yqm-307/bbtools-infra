#!/usr/bin/env python3
"""bbtools-infra on-demand Release Qualification & Defense-in-Depth Runner.

Usage:
  python3 -B scripts/qual/run_qualification.py --profile quick
  python3 -B scripts/qual/run_qualification.py --profile standard --out /tmp/qual-run-1
  python3 -B scripts/qual/run_qualification.py --profile deep --only static,hardening,mutation

Exit codes:
  0: Stable qualification verdict is PASS or PASS_WITH_HIGH_ADVISORIES
  1: Stable Blocker FAIL or INVALID (calibration/negative-control/reconciliation failure)
  2: CLI argument or environment precondition failure (fail-closed)
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
from pathlib import Path
import sys
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from common import BlindSpot, CheckRecord, REPO_ROOT, discover_env  # noqa: E402
from reporting import write_evidence_bundle  # noqa: E402
from stages import (  # noqa: E402
    ALL_STAGES,
    PROFILE_CONFIG,
    run_stage_adversarial,
    run_stage_fuzz,
    run_stage_hardening,
    run_stage_live,
    run_stage_mutation,
    run_stage_sanitizers,
    run_stage_soak,
    run_stage_stateful,
    run_stage_static,
)


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--profile", choices=("quick", "standard", "deep"), default="quick")
    parser.add_argument(
        "--only",
        default="",
        help=f"comma-separated subset of stages from: {','.join(ALL_STAGES)}",
    )
    parser.add_argument("--build-root", type=Path, default=None, help="build directory root (default: <repo>/build-qual)")
    parser.add_argument("--out", type=Path, default=None, help="new immutable evidence directory (must not exist)")
    parser.add_argument("--seed", type=int, default=20261226)
    parser.add_argument("--fuzz-seconds", type=int, default=None, help="override per-fuzzer duration in seconds")
    parser.add_argument("--soak-seconds", type=int, default=None, help="override runtime soak duration in seconds")
    parser.add_argument("--coroutine-dir", type=Path, default=None)
    parser.add_argument("--boost-prefix", type=Path, default=None)
    parser.add_argument("--deps-prefix", type=Path, default=None)
    parser.add_argument("--protobuf-prefix", type=Path, default=None)
    parser.add_argument("--require-clean", action="store_true", help="fail-closed if repo working tree is dirty")
    parser.add_argument(
        "--fail-on-experimental",
        action="store_true",
        help="also exit 1 when Experimental track has Blocker/INVALID verdict",
    )
    return parser.parse_args(argv)


def resolve_stages(profile: str, only: str) -> list[str]:
    if not only.strip():
        return list(PROFILE_CONFIG[profile]["stages"])
    chosen = [s.strip() for s in only.split(",") if s.strip()]
    unknown = [s for s in chosen if s not in ALL_STAGES]
    if unknown:
        raise ValueError(f"unknown stage(s): {unknown}; valid={list(ALL_STAGES)}")
    if not chosen:
        raise ValueError("--only produced empty stage list")
    return chosen


def main(argv: list[str] | None = None) -> int:
    args = parse_args(sys.argv[1:] if argv is None else argv)
    try:
        stages = resolve_stages(args.profile, args.only)
        env = discover_env(
            REPO_ROOT,
            coroutine_dir=args.coroutine_dir,
            boost_prefix=args.boost_prefix,
            deps_prefix=args.deps_prefix,
            protobuf_prefix=args.protobuf_prefix,
            require_clean=args.require_clean,
        )
    except ValueError as exc:
        print(f"[qual] FATAL precondition: {exc}", file=sys.stderr)
        return 2

    # Validate all numeric overrides and output path preconditions BEFORE touching filesystem.
    cfg: dict[str, Any] = dict(PROFILE_CONFIG[args.profile])
    if args.fuzz_seconds is not None:
        if args.fuzz_seconds < 1:
            print("[qual] FATAL: --fuzz-seconds must be >= 1", file=sys.stderr)
            return 2
        cfg["fuzz_seconds"] = args.fuzz_seconds
    if args.soak_seconds is not None:
        if args.soak_seconds < 1:
            print("[qual] FATAL: --soak-seconds must be >= 1", file=sys.stderr)
            return 2
        cfg["soak_seconds"] = args.soak_seconds

    build_root = (args.build_root or (REPO_ROOT / "build-qual")).resolve()
    started = dt.datetime.now(dt.timezone.utc)
    started_str = started.strftime("%Y-%m-%dT%H:%M:%SZ")
    if args.out is not None:
        out_dir = args.out.resolve()
        if out_dir.exists():
            print(f"[qual] FATAL: --out directory already exists (immutable evidence required): {out_dir}", file=sys.stderr)
            return 2
    else:
        stamp = started.strftime("%Y%m%dT%H%M%SZ")
        out_dir = build_root / "evidence" / f"{stamp}-{args.profile}-{env.repo_head[:8]}"
        if out_dir.exists():
            print(f"[qual] FATAL: evidence directory already exists: {out_dir}", file=sys.stderr)
            return 2

    build_root.mkdir(parents=True, exist_ok=True)
    out_dir.mkdir(parents=True, exist_ok=False)

    required_stages = set(PROFILE_CONFIG[args.profile]["stages"])
    partial_run = not required_stages.issubset(set(stages))

    checks: list[CheckRecord] = []
    blind_spots: list[BlindSpot] = []
    extra_artifacts: dict[str, str] = {}

    print(f"[qual] profile={args.profile} stages={stages} seed={args.seed} out={out_dir}", flush=True)
    for stage in stages:
        print(f"[qual] >>> stage: {stage}", flush=True)
        if stage == "static":
            run_stage_static(env, cfg, build_root, out_dir, checks, blind_spots, extra_artifacts)
        elif stage == "hardening":
            run_stage_hardening(env, cfg, build_root, out_dir, checks, blind_spots)
        elif stage == "sanitizers":
            run_stage_sanitizers(env, cfg, build_root, out_dir, checks, blind_spots)
        elif stage == "fuzz":
            run_stage_fuzz(env, cfg, build_root, out_dir, args.seed, checks)
        elif stage == "adversarial":
            run_stage_adversarial(env, cfg, build_root, out_dir, checks, blind_spots)
        elif stage == "stateful":
            run_stage_stateful(env, cfg, build_root, out_dir, args.seed, checks)
        elif stage == "live":
            run_stage_live(env, cfg, build_root, out_dir, checks)
        elif stage == "soak":
            run_stage_soak(env, cfg, build_root, out_dir, checks)
        elif stage == "mutation":
            run_stage_mutation(env, cfg, build_root, out_dir, checks)

    finished_str = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    scorecard = write_evidence_bundle(
        out_dir,
        env,
        checks,
        blind_spots,
        profile=args.profile,
        seed=args.seed,
        selected_stages=stages,
        started_at_utc=started_str,
        finished_at_utc=finished_str,
        partial_run=partial_run,
        extra_artifacts=extra_artifacts,
    )
    st_v = scorecard["stable"]["verdict"]
    ex_v = scorecard["experimental"]["verdict"]
    print(f"[qual] DONE stable={st_v} experimental={ex_v} evidence={out_dir}", flush=True)

    if st_v in ("FAIL", "INVALID"):
        return 1
    if args.fail_on_experimental and ex_v in ("FAIL", "INVALID"):
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
