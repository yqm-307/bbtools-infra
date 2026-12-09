#!/usr/bin/env bash
set -euo pipefail
umask 077

build_dir=${2:?}
test_binary=${3:?}
test_case=${4:?}
# Optional master port lets the fixture's collision refusal be exercised with an owned listener.
requested_master=${5:-0}
root=$(mktemp -d "${TMPDIR:-$build_dir}/bbt-sentinel.XXXXXX")
children=()
port_guard_input=''
cleanup() {
    local pid
    # jobs -pr excludes a child stopped by the failover test; include stopped jobs too.
    for pid in $(jobs -pr; jobs -ps); do
        kill -KILL "$pid" 2>/dev/null || true
    done
    if [[ -n $port_guard_input ]]; then
        exec {port_guard_input}>&-
    fi
    wait 2>/dev/null || true
    rm -rf -- "$root"
}
trap cleanup EXIT

# Release the service ports for Redis to bind. Keep the deliberately unreachable
# port bound (not listening) until teardown so it cannot address another service.
coproc PORT_GUARD {
    exec python3 -u -c '
import socket, sys
master = int(sys.argv[1])
if not 0 <= master <= 65535:
    raise SystemExit("invalid fixture master port")
sockets = []
ports = [master] if master else []
while len(ports) < 4:
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    if port in ports:
        sock.close()
        continue
    sockets.append(sock)
    ports.append(port)
for sock in sockets[:-1]:
    sock.close()
print(*ports)
sys.stdin.buffer.read()
' "$requested_master"
}
port_guard_input=${PORT_GUARD[1]}
read -r master_port replica_port sentinel_port bad_port <&"${PORT_GUARD[0]}" || {
    printf 'Sentinel fixture could not allocate loopback ports\n' >&2
    exit 1
}

start() {
    local name=$1 port=$2
    local dir="$root/$name"
    mkdir "$dir"
    cat >"$dir/redis.conf" <<EOF
port $port
bind 127.0.0.1
unixsocket "$dir/redis.sock"
unixsocketperm 700
dir "$dir"
protected-mode yes
daemonize no
save ""
appendonly no
logfile "$dir/redis.log"
EOF
    local mode=()
    [[ $name != sentinel ]] || mode+=(--sentinel)
    redis-server "$dir/redis.conf" "${mode[@]}" >"$dir/start.log" 2>&1 &
    children+=("$!")
}

cli() {
    local name=$1
    shift
    timeout 1s redis-cli -e --raw -s "$root/$name/redis.sock" "$@"
}

info_value() {
    awk -F: -v key="$1" '$1 == key { sub(/\r$/, "", $2); print $2 }'
}

verify_identity() {
    local name=$1 port=$2 pid=$3 deadline=$((SECONDS + 5)) observed
    while (( SECONDS < deadline )); do
        if ! kill -0 "$pid" 2>/dev/null; then
            printf 'Sentinel fixture %s child %s exited before ownership verification (port %s)\n' "$name" "$pid" "$port" >&2
            return 1
        fi
        # Do not even probe a TCP port until the process has answered over its private socket.
        observed=$(cli "$name" INFO server 2>/dev/null | info_value process_id) || observed=''
        if [[ $observed == "$pid" ]]; then
            observed=$(timeout 1s redis-cli -e --raw -h 127.0.0.1 -p "$port" INFO server | info_value process_id) || return 1
            if [[ $observed == "$pid" ]]; then
                return 0
            fi
            printf 'Sentinel fixture %s port %s ownership mismatch: expected PID %s, got %s\n' "$name" "$port" "$pid" "$observed" >&2
            return 1
        fi
        sleep 0.05
    done
    printf 'Sentinel fixture %s child %s never established ownership of port %s\n' "$name" "$pid" "$port" >&2
    return 1
}

# No startup config refers to another instance. Do not wire topology until all
# TCP endpoints and private command sockets have answered with the exact child PID.
start master "$master_port"
start replica "$replica_port"
start sentinel "$sentinel_port"
master_pid=${children[0]}
verify_identity master "$master_port" "$master_pid"
verify_identity replica "$replica_port" "${children[1]}"
verify_identity sentinel "$sentinel_port" "${children[2]}"

expect_ok() {
    local reply
    reply=$(cli "$@") || return 1
    if [[ $reply != OK ]]; then
        printf 'Sentinel fixture setup expected OK for %s %s, got: %s\n' "$1" "$2" "$reply" >&2
        return 1
    fi
}
expect_ok master CONFIG SET repl-diskless-sync-delay 0
expect_ok replica REPLICAOF 127.0.0.1 "$master_port"
expect_ok sentinel SENTINEL MONITOR mymaster 127.0.0.1 "$master_port" 1
expect_ok sentinel SENTINEL SET mymaster down-after-milliseconds 200 failover-timeout 3000 parallel-syncs 1

replica_ready() {
    local info replicas
    info=$(cli replica INFO replication) || return 1
    [[ $(info_value master_link_status <<<"$info") == up && $(info_value master_port <<<"$info") == "$master_port" ]] || return 1
    replicas=$(cli sentinel SENTINEL REPLICAS mymaster) || return 1
    awk -v name="127.0.0.1:$replica_port" '
        $0 == "name" { getline; matched = ($0 == name) }
        matched && $0 == "flags" { getline; if ($0 == "slave") ready = 1 }
        END { exit !ready }
    ' <<<"$replicas"
}
ready_deadline=$((SECONDS + 12))
until replica_ready; do
    if (( SECONDS >= ready_deadline )); then
        printf 'Sentinel fixture replica did not synchronize and become eligible for failover\n' >&2
        exit 1
    fi
    sleep 0.05
done

BBT_SENTINEL_BAD_PORT="$bad_port" \
BBT_SENTINEL_PORT="$sentinel_port" \
BBT_SENTINEL_MASTER_PORT="$master_port" \
BBT_SENTINEL_REPLICA_PORT="$replica_port" \
BBT_SENTINEL_MASTER_PID="$master_pid" \
"$test_binary" "$test_case"
