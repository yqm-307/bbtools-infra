#!/usr/bin/env bash
set -euo pipefail

openssl_path=${1:-}
build_dir=${2:?}
test_binary=${3:?}
test_case=${4:?}
: "${openssl_path}"
: "${build_dir}"
: "${test_case}"

root=$(mktemp -d "${TMPDIR:-/tmp}/bbt-sentinel.XXXXXX")
master_port=$((25000 + RANDOM % 1000))
replica_port=$((master_port + 1))
sentinel_port=$((master_port + 2))
bad_port=$((master_port + 3))
master_conf="$root/master.conf"
replica_conf="$root/replica.conf"
sentinel_conf="$root/sentinel.conf"
master_pid=""
replica_pid=""
sentinel_pid=""
cleanup() {
    set +e
    [[ -n "$sentinel_pid" ]] && kill "$sentinel_pid" 2>/dev/null
    [[ -n "$replica_pid" ]] && kill "$replica_pid" 2>/dev/null
    [[ -n "$master_pid" ]] && kill "$master_pid" 2>/dev/null
    wait 2>/dev/null || true
    rm -rf "$root"
}
trap cleanup EXIT

cat >"$master_conf" <<EOF
port $master_port
bind 127.0.0.1
protected-mode no
daemonize no
save ""
appendonly no
logfile $root/master.log
EOF
cat >"$replica_conf" <<EOF
port $replica_port
bind 127.0.0.1
protected-mode no
daemonize no
save ""
appendonly no
replicaof 127.0.0.1 $master_port
logfile $root/replica.log
EOF
cat >"$sentinel_conf" <<EOF
port $sentinel_port
bind 127.0.0.1
protected-mode no
daemonize no
sentinel monitor mymaster 127.0.0.1 $master_port 1
sentinel down-after-milliseconds mymaster 200
sentinel failover-timeout mymaster 3000
sentinel parallel-syncs mymaster 1
logfile $root/sentinel.log
EOF

redis-server "$master_conf" >"$root/master-start.log" 2>&1 & master_pid=$!
redis-server "$replica_conf" >"$root/replica-start.log" 2>&1 & replica_pid=$!
redis-server "$sentinel_conf" --sentinel >"$root/sentinel-start.log" 2>&1 & sentinel_pid=$!

for _ in $(seq 1 100); do
    if redis-cli -h 127.0.0.1 -p "$sentinel_port" ping >/dev/null 2>&1 \
        && redis-cli -h 127.0.0.1 -p "$replica_port" ping >/dev/null 2>&1; then
        break
    fi
    sleep 0.05
done
if ! redis-cli -h 127.0.0.1 -p "$sentinel_port" ping >/dev/null 2>&1; then
    cat "$root"/*-start.log
    exit 1
fi
redis-cli -h 127.0.0.1 -p "$master_port" set sentinel:fixture ready >/dev/null
for _ in $(seq 1 100); do
    role=$(redis-cli -h 127.0.0.1 -p "$replica_port" info replication 2>/dev/null | awk -F: '/^role:/{print $2}')
    [[ "$role" == "slave" || "$role" == "replica" ]] && break
    sleep 0.05
done

BBT_SENTINEL_BAD_PORT="$bad_port" \
BBT_SENTINEL_PORT="$sentinel_port" \
BBT_SENTINEL_MASTER_PORT="$master_port" \
BBT_SENTINEL_REPLICA_PORT="$replica_port" \
BBT_SENTINEL_MASTER_PID="$master_pid" \
"$test_binary" "$test_case"
