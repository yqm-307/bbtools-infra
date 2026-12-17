#!/usr/bin/env python3
"""Run exactly one mixed-soak application with fresh local fixtures."""
import argparse
import datetime
import hashlib
import json
import os
from pathlib import Path
import re
import resource
import signal
import subprocess
import sys
import time
import uuid

ROOT = Path(__file__).resolve().parents[2]
BUILD = ROOT / 'build-stability-mixed'
BINARY = BUILD / 'tests/mixed_soak/Test_infra_mixed_soak'
IMAGES = ('redis:7-alpine', 'mongo:7.0')
RECEIPT = BUILD / 'mixed-evidence/build/candidate.json'
ENV = {k: v for k, v in os.environ.items() if k not in ('LD_LIBRARY_PATH', 'LD_PRELOAD', 'LD_AUDIT')}


def command(*argv, timeout=10):
    return subprocess.check_output(argv, cwd=ROOT, timeout=timeout, text=True,
                                   stderr=subprocess.STDOUT, env=ENV).strip()


def sha(path):
    with open(path, 'rb') as src:
        return hashlib.file_digest(src, 'sha256').hexdigest()


def candidate():
    paths = [ROOT / 'CMakeLists.txt', ROOT / 'tests/CMakeLists.txt']
    paths += sorted(p for p in Path(__file__).parent.iterdir() if p.is_file())
    cache = BUILD / 'CMakeCache.txt'
    co_path = re.search(r'^BBT_COROUTINE_SOURCE_DIR:PATH=(.+)$', cache.read_text(), re.MULTILINE)
    if not co_path:
        raise RuntimeError('coroutine source absent from actual build cache')
    co_pin = command('git', '-C', co_path[1], 'rev-parse', 'HEAD')
    if (co_pin != (ROOT / 'cmake/coroutine.sha').read_text().strip() or
            command('git', '-C', co_path[1], 'status', '--porcelain=v1', '--untracked-files=all')):
        raise RuntimeError('Coroutine pin mismatch or dirty checkout')
    ldd = command('ldd', str(BINARY))
    if 'not found' in ldd:
        raise RuntimeError('missing runtime library')
    dynamic = {p: sha(p) for p in re.findall(r'=> (/\S+)', ldd)}
    if not all(any(tag in p for p in dynamic) for tag in
               ('libhiredis', 'libmongocxx', 'libmongoc2', 'libboost_context', 'libbbt_coroutine', 'libssl')):
        raise RuntimeError('expected dynamic dependency missing')
    return {'head': command('git', 'rev-parse', 'HEAD'), 'coroutine_head': co_pin,
            'submodules': command('git', 'submodule', 'status', '--recursive'),
            'status': command('git', 'status', '--porcelain=v1', '--untracked-files=all'),
            'tracked_diff_sha256': hashlib.sha256(command('git', 'diff', '--binary', 'HEAD').encode()).hexdigest(),
            'files': {str(p.relative_to(ROOT)): sha(p) for p in paths},
            'binary_sha256': sha(BINARY), 'cmake_cache_sha256': sha(cache), 'loaded_sha256': dynamic}


def interrupted(signum, _frame):
    raise RuntimeError(f'interrupted by signal {signum}')


def app_limits():
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    resource.setrlimit(resource.RLIMIT_AS, (1536 << 20, 1536 << 20))
    cpus = sorted(os.sched_getaffinity(0))
    os.sched_setaffinity(0, cpus[:2])


def main():
    if len(sys.argv) == 3 and sys.argv[1] == '--record-build':
        log = Path(sys.argv[2]).resolve(strict=True)
        if log.parent != RECEIPT.parent:
            raise RuntimeError('build log is outside build evidence')
        RECEIPT.write_text(json.dumps({'candidate': candidate(), 'log': str(log)}, indent=2) + '\n')
        return 0
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode', choices=('ecommerce', 'neutral'))
    parser.add_argument('--seconds', type=int, required=True)
    parser.add_argument('--seed', type=int, required=True)
    parser.add_argument('--negative', action='store_true')
    args = parser.parse_args()
    if not 1 <= args.seconds <= 300 or not 0 <= args.seed < 2**64:
        parser.error('seconds must be 1..300 and seed must be uint64')
    label = 'bbt-mixed-' + uuid.uuid4().hex
    out = BUILD / 'mixed-evidence' / f'{args.mode}-{args.seconds}s-{label}'
    out.mkdir(parents=True)
    print(out, flush=True)
    evidence = {'options': vars(args), 'label': label, 'fixtures': [], 'app_rc': None,
                'cleanup': False, 'started_utc': datetime.datetime.now(datetime.UTC).isoformat()}
    signal.signal(signal.SIGTERM, interrupted)
    signal.signal(signal.SIGINT, interrupted)
    app = None
    ids = []
    ok = False
    try:
        if not BINARY.is_file():
            raise RuntimeError(f'missing binary: {BINARY}')
        evidence['candidate'] = candidate()
        built = json.loads(RECEIPT.read_text())
        if built['candidate'] != evidence['candidate'] or not Path(built['log']).is_file():
            raise RuntimeError('binary or candidate differs from the build receipt; rebuild')
        evidence['build_log'] = built['log']
        if args.mode == 'neutral':
            command('openssl', 'req', '-x509', '-newkey', 'rsa:2048', '-noenc', '-days', '1',
                    '-subj', '/CN=127.0.0.1', '-addext', 'subjectAltName=IP:127.0.0.1',
                    '-keyout', str(out / 'loopback.key'), '-out', str(out / 'loopback.pem'))
            evidence['tls_certificate_sha256'] = sha(out / 'loopback.pem')
        versions = [command('docker', 'image', 'inspect', '--format', '{{.Id}}', i) for i in IMAGES]
        services = [(6379, ('redis-server', '--save', '', '--appendonly', 'no', '--maxmemory', '64mb')),
                    (27017, ('mongod', '--bind_ip_all', '--wiredTigerCacheSizeGB', '0.25'))]
        for image, image_id, (port, entry) in zip(IMAGES, versions, services):
            argv = ('docker', 'run', '-d', '--pull=never', '--label', f'bbt.mixed={label}',
                    '--cpus=0.75', '--memory=512m', '--pids-limit=160', '--publish',
                    f'127.0.0.1::{port}', image_id, *entry)
            cid = command(*argv, timeout=30)
            if not re.fullmatch(r'[0-9a-f]{64}', cid):
                raise RuntimeError('unexpected Docker container ID')
            ids.append(cid)
            endpoint = command('docker', 'port', cid, f'{port}/tcp')
            if not re.fullmatch(r'127\.0\.0\.1:[1-9][0-9]{0,4}', endpoint):
                raise RuntimeError(f'unexpected endpoint: {endpoint}')
            evidence['fixtures'].append({'argv': argv, 'id': cid, 'image': image, 'endpoint': endpoint})
        for cid, health, marker in zip(ids, [('redis-cli', 'ping'), ('mongosh', '--quiet', '--eval',
                                                'db.adminCommand({ping:1}).ok')], ('PONG', '1')):
            cutoff = time.monotonic() + 30
            while True:
                try:
                    if command('docker', 'exec', cid, *health, timeout=3) == marker:
                        break
                except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
                    pass
                if time.monotonic() >= cutoff:
                    raise RuntimeError(f'fixture failed readiness: {cid}')
                time.sleep(0.2)
        argv = [str(BINARY), args.mode, str(args.seconds), str(args.seed),
                *(f['endpoint'].split(':')[1] for f in evidence['fixtures']),
                str(out), 'negative' if args.negative else 'normal']
        evidence['argv'] = argv
        with (out / 'app.log').open('w') as log:
            app = subprocess.Popen(argv, cwd=ROOT, env=ENV, stdout=log, stderr=log,
                                   preexec_fn=app_limits, start_new_session=True)
            evidence['app_pid'] = app.pid
            evidence['app_rc'] = app.wait(timeout=args.seconds + 30)
        text = (out / 'app.log').read_text(errors='replace').splitlines()
        marker = ('ASSERT order_inventory_conservation wave=0 before=0 after=1 paid=2'
                  if args.mode == 'ecommerce'
                  else 'ASSERT neutral_http_payload seq=1 delta=last_byte_xor_1')
        assertions = [line for line in text if line.startswith('ASSERT ')]
        if args.negative:
            ok = (evidence['app_rc'] == 17 and assertions == [marker]
                  and text[-1:] == ['APP_CLEAN'] and 'APP_PASS' not in text)
        else:
            ok = evidence['app_rc'] == 0 and not assertions and text[-2:] == ['APP_CLEAN', 'APP_PASS']
        if evidence['candidate'] != candidate():
            raise RuntimeError('candidate changed during run')
    except (OSError, RuntimeError, subprocess.SubprocessError, ValueError, KeyError) as error:
        evidence['failure'] = f'{type(error).__name__}: {error}'
        ok = False
    finally:
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        signal.signal(signal.SIGINT, signal.SIG_IGN)
        if app is not None and app.poll() is None:
            os.killpg(app.pid, signal.SIGKILL)
            evidence['app_rc'] = app.wait(timeout=5)
        try:
            # Recover a labelled container even if its docker run command timed out.
            def owned():
                return command('docker', 'ps', '-aq', '--no-trunc', '--filter', f'label=bbt.mixed={label}').splitlines()

            volumes = []
            for cid in owned():
                mounts = json.loads(command('docker', 'inspect', '--format', '{{json .Mounts}}', cid))
                volumes.extend(m['Name'] for m in mounts if m['Type'] == 'volume')
                command('docker', 'rm', '-fv', cid, timeout=15)
            evidence['remaining_container_ids'] = owned()
            evidence['fixture_volume_ids'] = volumes
            existing_volumes = command('docker', 'volume', 'ls', '-q').splitlines() if volumes else []
            evidence['remaining_volume_ids'] = sorted(set(volumes).intersection(existing_volumes))
            evidence['cleanup'] = not evidence['remaining_container_ids'] and not evidence['remaining_volume_ids']
        except (OSError, subprocess.SubprocessError) as error:
            evidence['cleanup_error'] = str(error)
        try:
            (out / 'loopback.key').unlink(missing_ok=True)
        except OSError as error:
            evidence['cleanup_error'] = str(error)
            evidence['cleanup'] = False
        evidence['passed'] = bool(ok and evidence['cleanup'])
        evidence['ended_utc'] = datetime.datetime.now(datetime.UTC).isoformat()
        (out / 'result.json').write_text(json.dumps(evidence, indent=2) + '\n')
    return 0 if evidence['passed'] else 1


if __name__ == '__main__':
    sys.exit(main())
