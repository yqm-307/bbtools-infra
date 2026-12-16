#!/usr/bin/env bash
# Build and run MCP core/stdio, MCP HTTP and Consul loopback independently of Stable CI.
set -euo pipefail

: "${BUILD_DIR:?need BUILD_DIR}" "${COROUTINE_DIR:?need COROUTINE_DIR}" "${BOOST_PREFIX:?need BOOST_PREFIX}"
script_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
repo_dir=$(cd "$script_dir/../.." && pwd)
pin=$(GITHUB_OUTPUT=/dev/null bash "$script_dir/verify_coroutine_pin.sh" "$repo_dir/cmake/coroutine.sha")

launcher=()
build_lock=()
jobs=${JOBS:-3}
if [ "${GITHUB_ACTIONS:-false}" != true ]; then
    launcher=(-DCMAKE_CXX_COMPILER_LAUNCHER=ccache)
    build_lock=(flock /tmp/bbt-build.lock)
    jobs=2
fi

cmake -S "$repo_dir" -B "$BUILD_DIR" -G Ninja \
    -DCMAKE_BUILD_TYPE=Release "${launcher[@]}" \
    -DBUILD_TESTING=ON -DBBT_INFRA_NETWORK_ONLY=OFF -DBBT_INFRA_NET=ON -DBBT_INFRA_HTTP_NET=ON \
    -DBBT_INFRA_CONSUL=ON -DBBT_INFRA_MCP=ON -DBBT_INFRA_MCP_HTTP=ON -DBBT_INFRA_MCP_SCHEMA=OFF \
    -DBBT_INFRA_CONFIG=OFF -DBBT_INFRA_MONGO=OFF -DBBT_INFRA_REDIS_NET=OFF -DBBT_INFRA_RPC_NET=OFF \
    -DBOOST_ROOT="$BOOST_PREFIX" -DCMAKE_PREFIX_PATH="$BOOST_PREFIX" \
    -DBBT_COROUTINE_SOURCE_DIR="$COROUTINE_DIR" -DBBT_COROUTINE_PINNED_SHA="${pin#coroutine_pin_sha=}"
"${build_lock[@]}" cmake --build "$BUILD_DIR" --parallel "$jobs" --target \
    bbt_infra_mcp_header_selfcheck bbt_infra_mcp_http_header_selfcheck bbt_infra_consul_header_selfcheck \
    Test_mcp_json Test_mcp_protocol Test_mcp_server Test_mcp_registry Test_mcp_subscribe \
    Test_mcp_stdio_transport Test_mcp_teardown Test_mcp_http_transport Test_infra_consul \
    Example_mcp_stdio_server Example_mcp_http_server
bash "$script_dir/run_test_profile.sh" --build-dir "$BUILD_DIR" --profile full \
    --regex '^(mcp\.|infra\.consul\.protocol$)' --timeout 120 \
    --require-file "$script_dir/required_experimental.txt"
