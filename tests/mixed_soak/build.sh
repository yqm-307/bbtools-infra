#!/usr/bin/env bash
# Build only the opt-in target, with the two local qualification caches as inputs.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
build="$PWD/build-stability-mixed"
evidence="$build/mixed-evidence/build"
mkdir -p "$evidence"
log=$(mktemp "$evidence/build.XXXXXXXX.log")
printf '%s\n' "$log"
exec > >(tee -a "$log") 2>&1
set -x

cache_value() {
    awk -v key="$1" 'index($0, key ":") == 1 {print substr($0,index($0,"=")+1); hits++}
                    END {if (hits != 1) exit 1}' "$2/CMakeCache.txt"
}

# The parent lock covers pin resolution/configure, compile, and the resulting build receipt.
exec 9>/tmp/bbt-build.lock
flock --exclusive --timeout 120 9
args=()
for key in BBT_COROUTINE_SOURCE_DIR BBT_HIREDIS_PREFIX BBT_PROTOBUF_PREFIX Boost_DIR \
           OPENSSL_INCLUDE_DIR OPENSSL_SSL_LIBRARY OPENSSL_CRYPTO_LIBRARY; do
    value=$(cache_value "$key" build-stability)
    test -n "$value"
    test -e "$value"
    args+=("-D$key=$value")
done
for key in BBT_MONGOC_PREFIX BBT_MONGOCXX_PREFIX; do
    value=$(cache_value "$key" build-stability-crypto)
    test -n "$value"
    test -d "$value"
    args+=("-D$key=$value")
done
co=$(cache_value BBT_COROUTINE_SOURCE_DIR build-stability)
pin=$(<cmake/coroutine.sha)
test "$pin" = d3a26ddc19a9a7340847e406b7a91b77de8f0fc7
test "$(git -C "$co" rev-parse HEAD)" = "$pin"
test -z "$(git -C "$co" status --porcelain=v1 --untracked-files=all)"
cmake --version
c++ --version
ccache --version
git submodule status --recursive

# No user package registry or loader override; explicit prefixes and the consumer's
# CMake pin checks must pass. Check resolved package paths before building.
unset LD_LIBRARY_PATH LD_PRELOAD LD_AUDIT CMAKE_PREFIX_PATH
rm -f -- "$evidence/candidate.json"
timeout --kill-after=5s 120s cmake -S . -B "$build" -G Ninja "${args[@]}" \
    -DCMAKE_BUILD_TYPE=Release -DCMAKE_CXX_COMPILER_LAUNCHER=ccache \
    -DCMAKE_FIND_USE_PACKAGE_REGISTRY=OFF -DCMAKE_FIND_USE_SYSTEM_PACKAGE_REGISTRY=OFF \
    -DBBT_COROUTINE_PINNED_SHA="$pin" -DBUILD_TESTING=ON \
    -DBBT_INFRA_MIXED_SOAK=ON -DBBT_INFRA_NETWORK_ONLY=OFF \
    -DBBT_INFRA_NET=ON -DBBT_INFRA_HTTP_NET=ON -DBBT_INFRA_RPC_NET=ON \
    -DBBT_INFRA_REDIS_NET=ON -DBBT_INFRA_CONFIG=ON -DBBT_INFRA_MONGO=ON
for key in Boost_DIR OPENSSL_SSL_LIBRARY OPENSSL_CRYPTO_LIBRARY hiredis_DIR; do
    test "$(cache_value "$key" "$build")" = "$(cache_value "$key" build-stability)"
done
for key in mongocxx_DIR BBT_MONGOC_PREFIX BBT_MONGOCXX_PREFIX; do
    test "$(cache_value "$key" "$build")" = "$(cache_value "$key" build-stability-crypto)"
done
timeout --kill-after=5s 15m cmake --build "$build" --parallel 2 --target Test_infra_mixed_soak
python3 -B tests/mixed_soak/run.py --record-build "$log"
