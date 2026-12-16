#!/usr/bin/env python3
"""Driver regressions using synthetic manifests and child-process fixtures."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import ctypes
import json
import os
from pathlib import Path
import select
import signal
import subprocess
import sys
import tempfile
import time
import unittest

from driver import _open_loop_error, _StdoutLines, _teardown


class DelayedReader(_StdoutLines):
    def _run(self):
        time.sleep(0.1)
        super()._run()


class StdoutExitRace(unittest.TestCase):
    def test_final_json_survives_child_exit_before_reader(self):
        with subprocess.Popen(
            [sys.executable, '-c', 'print(\'{"role":"probe","value":7}\', flush=True)'],
            stdout=subprocess.PIPE,
        ) as child:
            reader = DelayedReader(child)
            self.assertEqual(child.wait(timeout=2), 0)
            self.assertEqual(reader.await_last_json(2), {'role': 'probe', 'value': 7})

    def test_eof_without_json_is_not_a_result(self):
        with subprocess.Popen([sys.executable, '-c', 'print("no metrics")'],
                              stdout=subprocess.PIPE) as child:
            reader = _StdoutLines(child)
            self.assertIsNone(reader.await_last_json(2))
            self.assertEqual(child.wait(timeout=2), 0)


class EndStatFailure(unittest.TestCase):
    def test_measured_loadgen_evidence_survives_missing_final_server_stat(self):
        start = {"role": "server_stat", "proc_ok": True, "cpu_ticks": 0,
                 "ticks_per_second": 100, "rss_bytes": 4096, "active_conns": 0,
                 "completed": 0, "bytes_in": 0, "bytes_out": 0}
        counts = [0] * 1792
        counts[129] = 1
        manifest = {"role": "loadgen", "mode": "open-loop", "proc_ok": True,
                    "clients": 1, "conns_ok": 1, "rate": 40, "scheduled": 4,
                    "sent": 2, "missed": 2, "completed": 1, "send_failed": 0,
                    "timeouts": 1, "errors": 0, "seq_bad": 0, "send_timeouts": 0,
                    "recv_timeouts": 1, "recv_eof": 0, "recv_io_errors": 0,
                    "late": 0, "max_dispatch_lag_ns": 0,
                    "bytes_out": 82, "bytes_in": 41, "measured_wall_seconds": 0.1,
                    "latency_samples": 1, "latency_p99_ns": None,
                    "latency_histogram_layout": "binary-6-ns-v1",
                    "latency_histogram_max_ns": (1 << 33) - 1,
                    "latency_histogram_overflow": 0, "latency_histogram_counts": counts}
        with tempfile.TemporaryDirectory(prefix="bench-end-stat-") as scratch:
            root = Path(scratch)
            server = root / "fixture-server"
            loadgen = root / "fixture-loadgen"
            # No TCP traffic or product crash: the server waits for the second
            # stat command and exits without replying. The port is a protocol token.
            server.write_text(
                f"#!{sys.executable}\n"
                "import os, sys\n"
                "print('PORT=12345', flush=True)\n"
                "if sys.stdin.readline() != 'stat\\n':\n"
                "    os._exit(90)\n"
                f"print({json.dumps(start)!r}, flush=True)\n"
                "if sys.stdin.readline() != 'stat\\n':\n"
                "    os._exit(91)\n"
                "os._exit(17)\n",
                encoding="utf-8",
            )
            loadgen.write_text(
                f"#!{sys.executable}\n"
                "import os\n"
                f"print({json.dumps(manifest)!r}, flush=True)\n"
                "os._exit(1)\n",
                encoding="utf-8",
            )
            server.chmod(0o700)
            loadgen.chmod(0o700)
            result = subprocess.run(
                [sys.executable, '-B', str(Path(__file__).with_name('driver.py')),
                 '--mode=raw', '--workload=open-loop', '--rate=40', '--clients=1',
                 '--payload-bytes=8', '--duration-ms=100', '--warmup-ms=0',
                 '--timeout-ms=1000', '--server-bin', str(server),
                 '--loadgen-bin', str(loadgen), '--log-dir', str(root)],
                capture_output=True, text=True, timeout=60,
            )
        self.assertEqual(result.returncode, 1, result.stderr)
        evidence = json.loads(result.stdout)
        self.assertIs(evidence['ok'], False)
        self.assertEqual(evidence['error'], 'measurement end /proc snapshot unavailable')
        self.assertEqual(evidence['measurement_start'], start)
        self.assertIsNone(evidence['measurement_end'])
        self.assertIsNone(evidence['server'])
        self.assertNotIn('measurement', evidence)
        self.assertEqual(evidence['loadgen'], manifest)
        self.assertEqual((evidence['loadgen_rc'], evidence['server_rc']), (1, 17))


class OpenLoopP99(unittest.TestCase):
    def setUp(self):
        self.counts = [0] * 1792
        # The 9900th sample is at the upper edge of the [130, 131] ns bin.
        self.counts[129] = 9900
        self.counts[130] = 100
        self.sample = {"mode": "open-loop", "rate": 1000, "scheduled": 10000,
                       "sent": 10000, "completed": 10000, "missed": 0,
                       "send_failed": 0, "late": 0, "max_dispatch_lag_ns": 0,
                       "timeouts": 0, "send_timeouts": 0, "recv_timeouts": 0,
                       "recv_eof": 0, "recv_io_errors": 0, "seq_bad": 0,
                       "latency_samples": 10000, "latency_p99_ns": 131,
                       "latency_histogram_layout": "binary-6-ns-v1",
                       "latency_histogram_max_ns": (1 << 33) - 1,
                       "latency_histogram_overflow": 0, "latency_histogram_counts": self.counts}

    def test_accepts_histogram_p99_at_minimum_sample_count(self):
        self.assertIsNone(_open_loop_error(self.sample, 1000, 10000))

    def test_rejects_in_range_p99_not_matching_bucket_upper_edge(self):
        self.sample['latency_p99_ns'] = 130
        self.assertEqual(_open_loop_error(self.sample, 1000, 10000),
                         'open-loop p99 does not match histogram')

    def test_rejects_stale_p99_when_bucket_changes_without_changing_total(self):
        self.counts[129] -= 1
        self.counts[130] += 1
        self.assertEqual(_open_loop_error(self.sample, 1000, 10000),
                         'open-loop p99 does not match histogram')
        self.sample['latency_p99_ns'] = 133
        self.assertIsNone(_open_loop_error(self.sample, 1000, 10000))


class OpenLoopFailureAccounting(unittest.TestCase):
    def test_failure_outcomes_must_reconcile_independently_of_plan_and_histogram(self):
        sample = {"mode": "open-loop", "rate": 50, "scheduled": 1, "sent": 1, "completed": 0,
                  "missed": 0, "send_failed": 0, "late": 0, "max_dispatch_lag_ns": 0,
                  "timeouts": 0, "send_timeouts": 0, "recv_timeouts": 0,
                  "recv_eof": 1, "recv_io_errors": 0, "seq_bad": 0, "latency_samples": 0,
                  "latency_p99_ns": None, "latency_histogram_layout": "binary-6-ns-v1",
                  "latency_histogram_max_ns": (1 << 33) - 1,
                  "latency_histogram_overflow": 0, "latency_histogram_counts": [0] * 1792}
        self.assertEqual(_open_loop_error(sample, 50, 20), 'open-loop scheduled work did not complete')
        for case, edits in (
            ('missing terminal', {'recv_eof': 0}),
            ('double terminal', {'seq_bad': 1}),
            ('send timeout exceeds send failures', {'send_timeouts': 1, 'timeouts': 1}),
            ('timeout aggregate mismatch', {'timeouts': 1}),
        ):
            with self.subTest(case=case):
                self.assertEqual(_open_loop_error(dict(sample, **edits), 50, 20),
                                 'open-loop failure outcomes do not reconcile')


class CliCancellation(unittest.TestCase):
    def test_sigterm_during_measurement_reaps_both_child_groups(self):
        start = {"role": "server_stat", "proc_ok": True}
        with tempfile.TemporaryDirectory(prefix="bench-cli-sigterm-") as scratch:
            root = Path(scratch)
            server, loadgen = root / 'server', root / 'loadgen'
            report = root / 'report.json'
            fixture = f'''#!{sys.executable}
import os, signal, sys, time
from pathlib import Path

path = Path(__file__)
parent = os.getppid()
signal.alarm(20)  # Last-resort lease, even if the driver stalls.
if path.name == 'server':
    signal.signal(signal.SIGTERM, signal.SIG_DFL)
    print('PORT=12345', flush=True)  # Protocol token; no socket is opened.
    if sys.stdin.readline() != 'stat\\n':
        sys.exit(90)
    print({json.dumps(start)!r}, flush=True)
else:
    if '--warmup-ms=0' not in sys.argv or '--duration-ms=321' not in sys.argv:
        sys.exit(91)
    def record_term(signum, frame):
        path.with_suffix('.term').write_text(str(signum), encoding='utf-8')
    signal.signal(signal.SIGTERM, record_term)  # Do not exit on TERM.

marker = path.with_suffix('.tmp')
marker.write_text(str(os.getpid()), encoding='utf-8')
marker.replace(path.with_suffix('.ready'))
while os.getppid() == parent:  # Self-release if the test must kill the CLI.
    time.sleep(0.02)
'''
            for executable in (server, loadgen):
                executable.write_text(fixture, encoding='utf-8')
                executable.chmod(0o700)
            args = [sys.executable, '-B', str(Path(__file__).with_name('driver.py')),
                    '--mode=raw', '--workload=open-loop', '--rate=40', '--warmup-ms=0',
                    '--duration-ms=321', '--server-bin', str(server), '--loadgen-bin', str(loadgen),
                    '--log-dir', str(root), '--out', str(report)]
            with subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                  text=True, start_new_session=True) as cli:
                try:
                    markers = [path.with_suffix('.ready') for path in (server, loadgen)]
                    deadline = time.monotonic() + 5
                    while not all(marker.is_file() for marker in markers):
                        self.assertIsNone(cli.poll(), 'CLI exited before the measured children were ready')
                        self.assertLess(time.monotonic(), deadline, 'timed out waiting for fixture readiness')
                        time.sleep(0.01)
                    pids = [int(marker.read_text(encoding='utf-8')) for marker in markers]
                    groups = [os.getpgid(pid) for pid in pids]
                    self.assertEqual(groups, pids, 'each child must lead its own group')
                    self.assertEqual([os.getsid(pid) for pid in pids], pids)
                    self.assertEqual(len(set(groups + [cli.pid, os.getpgrp()])), 4)
                    cli.send_signal(signal.SIGTERM)  # Signal only the driver PID.
                    stdout, stderr = cli.communicate(timeout=8)
                finally:
                    if cli.poll() is None:
                        cli.kill()
                        cli.communicate(timeout=2)

            self.assertEqual(cli.returncode, 128 + signal.SIGTERM, stderr)
            evidence = json.loads(report.read_text(encoding='utf-8'))
            self.assertEqual(json.loads(stdout), evidence)
            self.assertIs(evidence['ok'], False)
            self.assertEqual(evidence['error'], f'measurement cancelled by signal {signal.SIGTERM}')
            self.assertEqual(evidence['measurement_start'], start)
            self.assertNotIn('measurement', evidence)
            self.assertIsNone(evidence['warmup_rc'])
            self.assertEqual(evidence['server_rc'], -signal.SIGTERM)
            self.assertEqual(loadgen.with_suffix('.term').read_text(encoding='utf-8'), str(signal.SIGTERM))
            self.assertEqual(evidence['loadgen_rc'], -signal.SIGKILL)
            self.assertEqual(evidence['process_groups_clean'], {'server': True, 'loadgen': True})
            for group in groups:
                with self.assertRaises(ProcessLookupError, msg=f'fixture group {group} still exists'):
                    os.killpg(group, 0)  # Existence probe only; sends no signal.


@contextmanager
def child_subreaper():
    """Adopt this fixture's orphan rather than relying on PID 1 to reap it."""
    pr_set_child_subreaper, pr_get_child_subreaper = 36, 37  # Linux prctl.h
    prctl = ctypes.CDLL(None, use_errno=True).prctl
    prctl.argtypes = [ctypes.c_int] + [ctypes.c_ulong] * 4
    previous = ctypes.c_int()

    def call(option, arg):
        if prctl(option, arg, 0, 0, 0) != 0:
            errno = ctypes.get_errno()
            raise OSError(errno, os.strerror(errno))

    call(pr_get_child_subreaper, ctypes.addressof(previous))
    call(pr_set_child_subreaper, 1)
    try:
        yield
    finally:
        call(pr_set_child_subreaper, previous.value)


def reap_fixture(pid):
    """Reap one known child only; flag any kill performed by fixture cleanup."""
    for cleanup in (False, True):
        if cleanup:
            # This is our unreaped child, and this thread is its only waiter.
            os.kill(pid, signal.SIGKILL)
        deadline = time.monotonic() + (2 if cleanup else 4)
        while time.monotonic() < deadline:
            got, status = os.waitpid(pid, os.WNOHANG)
            if got == pid:
                return os.waitstatus_to_exitcode(status), cleanup
            time.sleep(0.01)
    raise AssertionError(f'could not reap fixture descendant {pid}')


@unittest.skipUnless(sys.platform == 'linux', 'requires Linux child subreaper')
class GroupTeardown(unittest.TestCase):
    def test_exited_leader_status_survives_descendant_escalation(self):
        fixture = '''
import os, signal, sys
from pathlib import Path

pid = os.fork()
if pid:
    os._exit(17)
signal.alarm(12)
def record_term(signum, frame):
    Path(sys.argv[1]).write_text(str(signum), encoding='utf-8')
signal.signal(signal.SIGTERM, record_term)
print(os.getpid(), flush=True)
while True:
    signal.pause()
'''
        with tempfile.TemporaryDirectory(prefix='bench-group-') as scratch, child_subreaper():
            # The leader starts a new session; the descendant inherits that group.
            # Use a separate reaper so the driver's existence probe sees no zombie.
            term = Path(scratch) / 'descendant.term'
            with subprocess.Popen([sys.executable, '-B', '-c', fixture, str(term)],
                                  stdout=subprocess.PIPE, start_new_session=True) as leader:
                try:
                    pipe = leader.stdout
                    assert pipe is not None  # Popen requested stdout=PIPE.
                    self.assertTrue(select.select([pipe], [], [], 3)[0], 'fixture not ready')
                    pid = int(pipe.readline())
                finally:
                    try:
                        leader.wait(timeout=2)
                    except subprocess.TimeoutExpired:
                        leader.kill()
                        leader.wait(timeout=2)
                with ThreadPoolExecutor(max_workers=1) as executor:
                    reaped = executor.submit(reap_fixture, pid)
                    self.assertEqual(leader.returncode, 17)
                    self.assertNotEqual(leader.pid, os.getpgrp())
                    self.assertEqual(os.getpgid(pid), leader.pid)
                    self.assertEqual(os.getsid(pid), leader.pid)
                    self.assertEqual(_teardown(leader, grace_s=1), (17, True))
                    self.assertEqual(reaped.result(timeout=2), (-signal.SIGKILL, False))
                self.assertEqual(term.read_text(encoding='utf-8'), str(signal.SIGTERM))
                with self.assertRaises(ProcessLookupError):
                    os.killpg(leader.pid, 0)


if __name__ == '__main__':
    unittest.main()
