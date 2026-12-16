#!/usr/bin/env bash
# 网络插桩门禁：每档独立构建，先跑正常对照，再检验工具能报出已知错误。
# 运行：bash scripts/ci/sanitizer_gate.sh <asan-ubsan|tsan>
# 环境：BUILD_DIR（本档构建目录）、COROUTINE_DIR、BOOST_PREFIX。
# SANITIZER_SOURCE_DIR 可让受信任的门禁脚本验证独立检出的候选源码。
set -euo pipefail

if [ "$#" -ne 1 ]; then
    printf 'usage: %s <asan-ubsan|tsan>\n' "$0" >&2
    exit 2
fi
mode=$1
case "$mode" in
    asan-ubsan) sanitizer=address,undefined ;;
    tsan) sanitizer=thread ;;
    *) printf 'unknown sanitizer mode: %s\n' "$mode" >&2; exit 2 ;;
esac

: "${BUILD_DIR:?need a separate BUILD_DIR for this mode}" "${COROUTINE_DIR:?need COROUTINE_DIR}" \
  "${BOOST_PREFIX:?need BOOST_PREFIX}"
script_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
repo_dir=$(cd "${SANITIZER_SOURCE_DIR:-$script_dir/../..}" && pwd)
pin=$(<"$repo_dir/cmake/coroutine.sha")
mkdir -p "$BUILD_DIR"
build_dir=$(cd "$BUILD_DIR" && pwd)
mode_file="$build_dir/infra-sanitizer-mode"
if [ -f "$mode_file" ]; then
    if [ "$(<"$mode_file")" != "$mode" ]; then
        printf '[sanitizer] BUILD_DIR belongs to another mode\n' >&2
        exit 2
    fi
elif [ -n "$(ls -A -- "$build_dir")" ]; then
    printf '[sanitizer] use an empty BUILD_DIR for a new profile\n' >&2
    exit 2
else
    printf '%s\n' "$mode" > "$mode_file"
fi

export BOOST_ROOT="$BOOST_PREFIX" CMAKE_PREFIX_PATH="$BOOST_PREFIX"
# 不继承关闭诊断、suppression 或 recovery 等会影响门禁结论的调用方变量。
export ASAN_OPTIONS=halt_on_error=1:exitcode=86
export UBSAN_OPTIONS=halt_on_error=1:exitcode=86
export TSAN_OPTIONS=halt_on_error=1:exitcode=86
export LSAN_OPTIONS=exitcode=86
flags="-fsanitize=$sanitizer -fno-omit-frame-pointer -fno-sanitize-recover=all"
cmake -S "$repo_dir" -B "$build_dir" -G Ninja \
    -DCMAKE_BUILD_TYPE=Debug -DBUILD_TESTING=ON -DBBT_INFRA_NETWORK_ONLY=ON \
    -DBBT_INFRA_NET_SANITIZER_PROBE=ON -DCMAKE_EXPORT_COMPILE_COMMANDS=ON \
    -DBBT_COROUTINE_SOURCE_DIR="$COROUTINE_DIR" -DBBT_COROUTINE_PINNED_SHA="$pin" \
    -DCMAKE_CXX_COMPILER_LAUNCHER=ccache "-DCMAKE_CXX_FLAGS=$flags" \
    "-DCMAKE_EXE_LINKER_FLAGS=-fsanitize=$sanitizer"

build=(cmake --build "$build_dir" --parallel 2 --target
    Test_net_sanitizer_probe Test_net_contract_regressions Test_net_tls)
if [ "${GITHUB_ACTIONS:-false}" = true ]; then
    "${build[@]}"
else
    flock /tmp/bbt-build.lock "${build[@]}"
fi

required="$script_dir/required_sanitizer_net.txt"
bash "$script_dir/run_test_profile.sh" --build-dir "$build_dir" --profile focused \
    --regex '^net\.(sanitizer_probe_clean|co_pingpong_strict|staged_recv_busy_close|request_close_write_readiness|tls\.roundtrip)$' \
    --require-file "$required" --junit "$build_dir/sanitizer.xml"

require_diagnostic() {
    local kind=$1 pattern=$2 rc=0
    local log="$build_dir/probe-$kind.log"
    timeout --kill-after=2s 15s "$build_dir/tests/net/Test_net_sanitizer_probe" "$kind" \
        > "$log" 2>&1 || rc=$?
    if [ "$rc" -ne 86 ] || ! grep -Eq -- "$pattern" "$log"; then
        printf '[sanitizer] %s: expected diagnostic / exit 86, got exit %s; see %s\n' \
            "$kind" "$rc" "$log" >&2
        return 1
    fi
    printf '[sanitizer] %s diagnostic verified: %s\n' "$kind" "$log"
}

case "$mode" in
    asan-ubsan)
        require_diagnostic address '^SUMMARY: AddressSanitizer: heap-use-after-free .*Test_net_sanitizer_probe\.cc:'
        require_diagnostic undefined 'Test_net_sanitizer_probe\.cc:[0-9]+:[0-9]+: runtime error: signed integer overflow'
        ;;
    tsan) require_diagnostic thread '^SUMMARY: ThreadSanitizer: data race .*Test_net_sanitizer_probe\.cc:' ;;
esac
