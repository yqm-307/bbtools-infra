#!/usr/bin/env bash
set -euo pipefail
umask 077
openssl=$1
root=$(mktemp -d "${TMPDIR:-$2}/bbt-redis-tls.XXXXXXXX")
redis_pid=
cleanup() {
    if [[ -n $redis_pid ]]; then
        kill "$redis_pid" 2>/dev/null || true
        wait "$redis_pid" 2>/dev/null || true
    fi
    rm -rf -- "$root"
}
trap cleanup EXIT

make_certificates() {
    cd "$root"
    for ca in ca unrelated; do
        "$openssl" req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 1 \
            -subj "/CN=loopback-$ca" -addext basicConstraints=critical,CA:TRUE -out "$ca.pem" -keyout "$ca.key" || return
    done
    printf '%s\n' 'subjectAltName=DNS:redis-loopback.test,IP:127.0.0.1' 'extendedKeyUsage=serverAuth' > server.ext
    printf '%s\n' 'extendedKeyUsage=clientAuth' > client.ext
    for identity in server client untrusted; do
        local usage=client issuer=ca serial=2
        case "$identity" in
            server) usage=server; serial=1 ;;
            untrusted) issuer=unrelated; serial=3 ;;
        esac
        "$openssl" req -new -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
            -subj "/CN=fixture-identity-$identity" -out "$identity.csr" -keyout "$identity.key" || return
        "$openssl" x509 -req -in "$identity.csr" -CA "$issuer.pem" -CAkey "$issuer.key" -set_serial "$serial" \
            -days 1 -extfile "$usage.ext" -out "$identity.pem" || return
    done
    "$openssl" pkcs8 -topk8 -in client.key -passout pass:fixture-only -out encrypted.key
}

# A generation error is observable but its OpenSSL output may include paths or subjects.
(make_certificates) >/dev/null 2>&1 || { printf '%s\n' 'TLS fixture certificate generation failed' >&2; exit 1; }
if [[ $4 == tls_live ]]; then
    for tool in "$5" "$6" "$7"; do
        command -v "$tool" >/dev/null || { printf 'Missing Redis TLS live fixture tool: %s\n' "$tool" >&2; exit 1; }
    done
    # The only TCP listener is ephemeral loopback TLS; use the private Unix socket for readiness.
    port=$("$7" -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])')
    "$5" --bind 127.0.0.1 --port 0 --tls-port "$port" --tls-protocols TLSv1.2 --tls-auth-clients yes \
        --tls-ca-cert-file "$root/ca.pem" --tls-cert-file "$root/server.pem" --tls-key-file "$root/server.key" \
        --unixsocket "$root/redis.sock" --unixsocketperm 700 --save '' --appendonly no \
        --dir "$root" --daemonize no >"$root/redis.log" 2>&1 &
    redis_pid=$!
    ready=false
    for _ in {1..80}; do
        kill -0 "$redis_pid" 2>/dev/null || break
        if [[ $("$6" -s "$root/redis.sock" ping 2>/dev/null) == PONG ]]; then
            ready=true
            break
        fi
        sleep .05
    done
    "$ready" || { printf '%s\n' 'Isolated Redis TLS server failed to become ready' >&2; exit 1; }
    export BBT_REDIS_TLS_PORT=$port
fi
BBT_REDIS_TLS_FIXTURE="$root" "$3" "$4"
