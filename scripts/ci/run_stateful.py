#!/usr/bin/env python3
"""Run a real stateful test process and shrink only a reproduced model failure."""
from __future__ import annotations

import argparse
import hashlib
import json
import re
import subprocess
import sys
from pathlib import Path

MAX_SEEDS = 256
MAX_OPERATIONS = 256
MAX_TRIALS = 64
MAX_LOG_BYTES = 256 * 1024
TRACE = "STATEFUL_TRACE "
STEP = "STATEFUL_STEP "
FAILURE = "STATEFUL_FAILURE "
TOKEN = re.compile(r"[A-Za-z0-9_.,:=+/-]{1,64}")
SIGNATURE = re.compile(r"[A-Za-z0-9_./:-]{1,96}")


def read_markers(log: Path) -> tuple[list[str] | None, int, str | None]:
    with log.open("rb") as stream:
        output = stream.read(MAX_LOG_BYTES + 1)
    if len(output) > MAX_LOG_BYTES:
        return None, 0, None
    lines = output.decode(errors="replace").splitlines()
    traces = [line[len(TRACE):].split() for line in lines if line.startswith(TRACE)]
    steps = [line[len(STEP):] for line in lines if line.startswith(STEP)]
    failures = [line[len(FAILURE):] for line in lines if line.startswith(FAILURE)]
    if len(traces) != 1 or not 1 <= len(traces[0]) <= MAX_OPERATIONS:
        return None, 0, None
    operations = traces[0]
    if not all(TOKEN.fullmatch(token) for token in operations):
        return None, 0, None
    if len(steps) > len(operations) or any(
        step != f"{index} {operations[index - 1]}" for index, step in enumerate(steps, 1)
    ):
        return None, 0, None
    if not failures:
        return operations, len(steps), None
    if len(failures) != 1 or not SIGNATURE.fullmatch(failures[0]):
        return None, 0, None
    return operations, len(steps), failures[0]


def run_trial(binary: Path, args: list[str], log: Path, timeout: float) -> dict:
    argv = [str(binary), *args]
    with log.open("xb") as stream:
        try:
            exit_code = subprocess.run(
                argv, stdout=stream, stderr=subprocess.STDOUT, timeout=timeout, check=False
            ).returncode
        except subprocess.TimeoutExpired:
            exit_code = None
    operations, completed, signature = read_markers(log)
    return {"argv": argv, "exit": exit_code, "operations": operations,
            "completed": completed, "signature": signature, "log": log.name}


def shrink(binary: Path, original: dict, out: Path, timeout: float, max_trials: int) -> tuple[list[str] | None, list[dict]]:
    operations = original["operations"]
    signature = original["signature"]
    trials = []

    def matches(candidate: list[str]) -> bool:
        result = run_trial(binary, ["--replay", " ".join(candidate)], out / f"trial-{len(trials):02d}.log", timeout)
        trials.append(result)
        return result["exit"] == 1 and result["signature"] == signature and result["operations"] == candidate

    if not matches(operations):
        return None, trials
    # Remove contiguous operations first. An invalid history, timeout, or different
    # failure is not evidence that a smaller history reproduces this defect.
    chunk = len(operations) // 2
    while chunk and len(trials) < max_trials:
        for start in range(0, len(operations), chunk):
            if len(trials) >= max_trials:
                break
            candidate = operations[:start] + operations[start + chunk:]
            if candidate and matches(candidate):
                operations = candidate
                break
        else:
            chunk //= 2
    return operations, trials


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True, help="new evidence directory")
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--count", type=int, default=1)
    parser.add_argument("--timeout", type=int, default=5, help="seconds per fresh process")
    parser.add_argument("--shrink-trials", type=int, default=0, help="explicit opt-in; original still fails")
    args = parser.parse_args(argv)
    if (not 1 <= args.count <= MAX_SEEDS or not 0 <= args.seed <= 2**64 - args.count
            or not 1 <= args.timeout <= 60 or not 0 <= args.shrink_trials <= MAX_TRIALS):
        parser.error("seed range, count, timeout, or shrink budget is invalid")
    binary = args.binary.resolve(strict=True)
    args.out.mkdir(parents=True, exist_ok=False)
    with binary.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    evidence = {"binary_sha256": digest, "requested_count": args.count, "runs": []}
    for seed in range(args.seed, args.seed + args.count):
        result = run_trial(binary, ["--seed", str(seed)], args.out / f"seed-{seed}.log", args.timeout)
        evidence["runs"].append(result)
        if (result["exit"] != 0 or result["signature"] or result["operations"] is None
                or result["completed"] != len(result["operations"])):
            evidence["status"] = "FAIL"
            if args.shrink_trials and result["exit"] == 1 and result["signature"]:
                smaller, trials = shrink(binary, result, args.out, args.timeout, args.shrink_trials)
                evidence["reduction"] = {"reproduced": smaller is not None, "operations": smaller, "trials": trials}
            break
    else:
        evidence["status"] = "PASS"
    result_file = args.out / "result.json"
    result_file.write_text(json.dumps(evidence, indent=2) + "\n", encoding="utf-8")
    print(f"{evidence['status']}: {len(evidence['runs'])}/{args.count} executed; evidence: {result_file}")
    return 0 if evidence["status"] == "PASS" else 1


if __name__ == "__main__":
    try:
        raise SystemExit(main(sys.argv[1:]))
    except OSError as error:
        print(f"stateful runner: {error}", file=sys.stderr)
        raise SystemExit(2) from error
