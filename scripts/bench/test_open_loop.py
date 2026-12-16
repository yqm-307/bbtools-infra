#!/usr/bin/env python3
"""Release qualification 4.1: bounded TCP arrival/accounting regression on Linux.

Run: python3 -B scripts/bench/test_open_loop.py --loadgen-bin PATH --server-bin PATH
Use --outcomes-only with --loadgen-bin to run just the three one-request faults.
Keeps raw manifests and wire observations in a fresh directory under $TMPDIR.
This is a correctness check, not a throughput or performance comparison.
"""

import argparse
import hashlib
import json
import os
from pathlib import Path
import select
import socket
import struct
import subprocess
import tempfile
import time

from driver import _open_loop_error, run_one


HEADER = struct.Struct("<4scQQqI")  # perf_common.hpp
PAYLOAD = 8
NS_PER_MS = 1_000_000
RATE = 50
PERIOD_NS = 1_000_000_000 // RATE
LOSS = "open-loop scheduled work did not complete"
TERMINAL_FIELDS = ("send_timeouts", "recv_timeouts", "recv_eof", "recv_io_errors", "seq_bad")


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def dump(path, obj):
    path.write_text(json.dumps(obj, indent=2) + "\n", encoding="utf-8")


def recv_frame(conn, deadline):
    size = HEADER.size + PAYLOAD
    buffer = bytearray()
    while len(buffer) < size:
        remaining = deadline - time.monotonic()
        require(remaining > 0, "echo peer exceeded its read deadline")
        conn.settimeout(remaining)
        data = conn.recv(size - len(buffer))
        if not data:
            require(not buffer, "partial frame at EOF")
            return None
        buffer.extend(data)
    return buffer


def controlled_echo(loadgen, out, duration_ms, release_ms=None, *, outcome=None):
    """Delay the first echo or inject one terminal outcome after a real frame."""
    out.mkdir()
    wire = {"argv": None, "returncode": None, "frames": [], "eof_ns": None, "outcome": outcome}
    deadline = time.monotonic() + 5
    try:
        with (socket.socket() as listener,
              (out / "stdout.json").open("wb") as stdout,
              (out / "stderr").open("wb") as stderr):
            listener.bind(("127.0.0.1", 0))
            listener.listen(1)
            listener.settimeout(4)
            argv = [str(loadgen), "--mode=open-loop", f"--port={listener.getsockname()[1]}",
                    "--clients=1", f"--payload-bytes={PAYLOAD}", f"--rate={RATE}",
                    f"--duration-ms={duration_ms}", "--warmup-ms=0"]
            wire["argv"] = argv
            with subprocess.Popen(argv, cwd=out, stdout=stdout, stderr=stderr) as child:
                try:
                    conn, _ = listener.accept()
                    with conn:
                        conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                        slots = (RATE * duration_ms + 999) // 1000
                        for index in range(slots + 1):
                            frame = recv_frame(conn, deadline)
                            received_ns = time.monotonic_ns()
                            if frame is None:
                                wire["eof_ns"] = received_ns
                                break
                            fields = HEADER.unpack_from(frame)
                            magic, kind, connection, seq, planned_ns, size = fields
                            wire["frames"].append(dict(seq=seq, planned_ns=planned_ns, received_ns=received_ns))
                            require(index < slots and (magic, kind, connection, seq, size)
                                    == (b"BBT0", b"D", 1, index, PAYLOAD), f"unexpected frame: {fields}")
                            if outcome is not None:
                                if outcome == "recv_eof":
                                    conn.shutdown(socket.SHUT_WR)
                                elif outcome == "seq_bad":
                                    conn.sendall(b"!" + frame[1:])  # Complete frame with bad magic.
                                else:
                                    require(outcome == "recv_timeouts", f"unknown outcome: {outcome}")
                                    # Keep both halves open without sending or closing until the client closes.
                                continue
                            if index == 0:
                                hold_ns = planned_ns + release_ms * NS_PER_MS - received_ns
                                require(0 < hold_ns <= release_ms * NS_PER_MS,
                                        f"first receipt not inside intended stall: hold_ns={hold_ns}")
                                time.sleep(hold_ns / 1_000_000_000)
                                wire["empty_before_echo_ns"] = time.monotonic_ns()
                                require(not select.select([conn], [], [], 0)[0],
                                        "peer already readable before first echo (pipelined request or EOF)")
                            wire["frames"][-1]["echo_ns"] = time.monotonic_ns()
                            conn.sendall(frame)
                    child.wait(timeout=max(0.1, deadline - time.monotonic()))
                except BaseException:
                    if child.poll() is None:
                        child.kill()
                        child.wait(timeout=2)
                    raise
                finally:
                    wire["returncode"] = child.returncode
    finally:
        dump(out / "wire.json", wire)
    require(wire["returncode"] == (0 if outcome is None else 1), f"loadgen rc={wire['returncode']} ({out})")
    return json.loads((out / "stdout.json").read_text(encoding="utf-8")), wire


def bucket_edges(index):
    if index < 128:
        return index, index
    band, offset = divmod(index - 128, 64)
    width = 1 << (band + 1)
    return (64 + offset) * width, (65 + offset) * width - 1


def percentile(counts, percent):
    rank = (sum(counts) * percent + 99) // 100
    for index, count in enumerate(counts):
        rank -= count
        if rank <= 0:
            return bucket_edges(index)[1]
    raise AssertionError("no bucket for percentile")


def accounting(sample, rate, duration_ms):
    counts = sample["latency_histogram_counts"]
    require(sample["latency_histogram_layout"] == "binary-6-ns-v1"
            and len(counts) == 1792 and sample["latency_histogram_max_ns"] == (1 << 33) - 1,
            "wrong histogram layout")
    require(all(type(n) is int and n >= 0 for n in counts), "invalid bucket counts")
    require(sample["scheduled"] == (rate * duration_ms + 999) // 1000
            == sample["sent"] + sample["send_failed"] + sample["missed"], "arrival plan did not reconcile")
    require(sample["proc_ok"] is True and not any(sample[k] for k in (
        "errors", "timeouts", "send_failed", "latency_histogram_overflow", *TERMINAL_FIELDS)),
        "unexpected loadgen, transport, or histogram error")
    require(0 < sample["completed"] == sample["sent"] == sample["latency_samples"] == sum(counts),
            "completed echoes and histogram did not reconcile")
    require(sample["bytes_in"] == sample["bytes_out"] == sample["completed"] * (HEADER.size + PAYLOAD),
            "frame bytes did not reconcile")
    for percent in (50, 95, 99):
        expected = None if percent == 99 and sum(counts) < 10000 else percentile(counts, percent)
        require(sample[f"latency_p{percent}_ns"] == expected, f"P{percent} disagrees with histogram/sample gate")
    print("  scheduled/sent/missed/completed/buckets/P99:", *(sample[k] for k in (
        "scheduled", "sent", "missed", "completed")), sum(counts), sample["latency_p99_ns"], flush=True)
    return counts


def queue_delay(loadgen, root):
    # At 50/s, hold until planned+26 ms: slot 1 (20 ms) queues about 6 ms,
    # less than the 10 ms expiry, and completes. Two samples isolate that slot.
    sample, wire = controlled_echo(loadgen, root / "queue-delay", 40, 26)
    counts = accounting(sample, RATE, 40)
    require(sample["missed"] == 0 and sample["late"] >= 1, "queued slot must dispatch and complete late")
    require(len(wire["frames"]) == 2, "expected two echoed wire frames")
    first, second = wire["frames"]
    require(second["planned_ns"] - first["planned_ns"] == PERIOD_NS, "arrival grid was rescheduled")

    # Completion occurs between echo start and the next request (or EOF).
    # These independently observed intervals identify the two histogram buckets.
    # The queued slot's minimum queue time must exceed even the upper bound on
    # its dispatch-to-completion time, so an RTT-only sample cannot pass.
    queue_lower = first["echo_ns"] - second["planned_ns"]
    rtt_upper = wire["eof_ns"] - wire["empty_before_echo_ns"]
    require(0 < rtt_upper < queue_lower, "wire observation cannot distinguish queue delay from RTT")
    intervals = [(second["received_ns"] - second["planned_ns"], wire["eof_ns"] - second["planned_ns"]),
                 (first["echo_ns"] - first["planned_ns"], second["received_ns"] - first["planned_ns"])]
    bins = [bucket_edges(i) for i, n in enumerate(counts) for _ in range(n)]
    require(len(bins) == 2 and bins[0][0] > rtt_upper, f"missing non-RTT queue sample: {bins}")
    for (lower, upper), (bucket_lower, bucket_upper) in zip(intervals, bins):
        require(bucket_lower <= upper and lower <= bucket_upper,
                f"histogram bucket {(bucket_lower, bucket_upper)} outside measured completion interval {(lower, upper)}")
    print(f"  queue lower bound={queue_lower} ns, RTT upper bound={rtt_upper} ns, buckets={bins}", flush=True)
    require(_open_loop_error(sample, RATE, 40) is None, "driver rejected valid low-sample manifest")
    bad = dict(sample, latency_p99_ns=sample["latency_p95_ns"])
    require(_open_loop_error(bad, RATE, 40) == "open-loop p99 reported with insufficient samples",
            "driver accepted fake low-sample P99")
    bad = dict(sample, latency_histogram_counts=counts.copy())
    bad["latency_histogram_counts"][0] += 1
    require(_open_loop_error(bad, RATE, 40) == "open-loop plan, completions or samples do not reconcile",
            "driver accepted overcounted histogram")


def missed_slots(loadgen, root):
    sample, wire = controlled_echo(loadgen, root / "missed-slots", 200, 86)
    accounting(sample, RATE, 200)
    stamps = [frame["planned_ns"] for frame in wire["frames"]]
    slots = [(stamp - stamps[0]) // PERIOD_NS for stamp in stamps]
    require(all(stamp == stamps[0] + slot * PERIOD_NS for stamp, slot in zip(stamps, slots))
            and slots == sorted(set(slots)) and slots[-1] < sample["scheduled"], "invalid wire arrival grid")
    require(4 <= slots[1] and len(slots) == sample["sent"] and sample["missed"] >= 3,
            f"expired planned slots not preserved on the wire: {slots}")
    require(_open_loop_error(sample, RATE, 200) == LOSS, "driver did not specifically reject measured loss")
    print(f"  wire slot IDs={slots}; driver rejected loss", flush=True)


def driver_case(args, root, workload, duration_ms, clients, rate=None):
    print(workload + " / real raw server", flush=True)
    out = root / workload
    metadata = {"driver": str(Path(__file__).with_name("driver.py").resolve()),
                "server_bin": str(args.server_bin), "loadgen_bin": str(args.loadgen_bin),
                "rate": rate, "timeout_ms": 15000}
    result = run_one(str(args.server_bin), str(args.loadgen_bin), "raw", workload, clients,
                     PAYLOAD, duration_ms, 0, 2, 1, 15000, out, metadata, rate)
    dump(out / "manifest.json", result)
    require(result["ok"], f"driver rejected {workload}: {result['error']} ({out})")
    sample = result["loadgen"]
    if rate is None:
        require(sample["mode"] == "pingpong" and sample["completed"] > 0 and "scheduled" not in sample,
                "closed-loop output changed to an arrival manifest")
        print(f"  closed-loop completed={sample['completed']}", flush=True)
    else:
        accounting(sample, rate, duration_ms)
        require(sample["completed"] == 10000 and sample["latency_p99_ns"] > 0,
                "expected a positive histogram P99 at exactly 10000 completions")


def terminal_outcomes(loadgen, root):
    duration_ms = 20  # Exactly one arrival at 50/s.
    for outcome in ("recv_eof", "seq_bad", "recv_timeouts"):
        print(f"{outcome} / controlled peer", flush=True)
        sample, wire = controlled_echo(loadgen, root / outcome, duration_ms, outcome=outcome)
        require(len(wire["frames"]) == 1 and wire["eof_ns"] is not None,
                "expected one real request and client-side close")
        require(sample["scheduled"] == sample["sent"] == 1 and not any(sample[k] for k in (
            "missed", "send_failed", "completed", "latency_samples", "latency_histogram_overflow", "bytes_in")),
            "one sent request should fail without a completion or sample")
        require(sample["bytes_out"] == HEADER.size + PAYLOAD and not any(sample["latency_histogram_counts"])
                and all(sample[f"latency_p{p}_ns"] is None for p in (50, 95, 99)),
                "failure must not produce a successful echo or histogram sample")
        counters = {key: sample[key] for key in TERMINAL_FIELDS}
        require(counters == {key: int(key == outcome) for key in TERMINAL_FIELDS},
                f"expected only {outcome}, got {counters}")
        require(sample["timeouts"] == int(outcome == "recv_timeouts")
                and sample["errors"] == int(outcome == "recv_eof"), "incorrect aggregate failure counters")
        elapsed_ms = (wire["eof_ns"] - wire["frames"][0]["received_ns"]) / NS_PER_MS
        if outcome == "recv_timeouts":
            # Peer receipt can lag the start of the client's 3 s receive budget.
            require(elapsed_ms >= 2800, f"client closed before the receive deadline: {elapsed_ms:.1f} ms")
        require(_open_loop_error(sample, RATE, duration_ms) == LOSS,
                "driver must recognize a consistent but unsuccessful sample")
        print(f"  scheduled=1 sent=1 completed=0 samples=0 rc={wire['returncode']}; "
              f"{outcome}=1; client close after {elapsed_ms:.1f} ms", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--loadgen-bin", required=True, type=Path)
    parser.add_argument("--server-bin", type=Path)
    parser.add_argument("--outcomes-only", action="store_true")
    args = parser.parse_args()
    if args.server_bin is None and not args.outcomes_only:
        parser.error("--server-bin is required unless --outcomes-only is set")
    for key in ("loadgen_bin", "server_bin"):
        path = getattr(args, key)
        if path is None:
            continue
        if not path.is_file() or not os.access(path, os.X_OK):
            parser.error(f"not an executable file: {path}")
        setattr(args, key, path.resolve())
    if not os.environ.get("TMPDIR"):
        parser.error("set TMPDIR to a writable scratch directory")
    root = Path(tempfile.mkdtemp(prefix="tcp-open-loop-", dir=os.environ["TMPDIR"])).resolve()
    print(f"Evidence: {root}", flush=True)
    paths = (args.loadgen_bin, args.server_bin, Path(__file__).resolve(),
             Path(__file__).with_name("driver.py").resolve())
    dump(root / "identity.json", {str(path): hashlib.sha256(path.read_bytes()).hexdigest() for path in paths
                                  if path is not None})
    terminal_outcomes(args.loadgen_bin, root)
    if args.outcomes_only:
        print("PASS: EOF, malformed echo, receive deadline", flush=True)
        return
    print("queue delay / controlled peer", flush=True)
    queue_delay(args.loadgen_bin, root)
    print("missed slots / controlled peer", flush=True)
    missed_slots(args.loadgen_bin, root)
    driver_case(args, root, "open-loop", duration_ms=10000, clients=4, rate=1000)
    driver_case(args, root, "pingpong", duration_ms=100, clients=1)
    print("PASS: receive outcomes, queue delay, missed slots, histogram/P99 gate, closed-loop smoke", flush=True)


if __name__ == "__main__":
    main()
