cmake_minimum_required(VERSION 3.16)
project(infra_perf_baseline_consumer LANGUAGES CXX)

# 两侧独立构建，使用同一 BBT_PERF_HARNESS_SRC。每侧的 BBT_BASELINE_SOURCE_DIR
# 指向实际被测产品树（基线或候选），由其公开 target 传递真实链接依赖。
# BBT_COROUTINE_SOURCE_DIR / BBT_COROUTINE_PINNED_SHA 按该产品版本显式传入。
# 本目录独立 cmake -S/-B；BBT_PERF_SMOKE=ON 只注册两项短冒烟。

if(POLICY CMP0167)
    cmake_policy(SET CMP0167 NEW)
endif()
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

set(BBT_BASELINE_SOURCE_DIR "" CACHE PATH "被测 bbtools-infra 产品源码树")
set(BBT_PERF_HARNESS_SRC "" CACHE PATH "candidate tests/net/perf 源目录")
option(BBT_PERF_SMOKE "注册冒烟 ctest" OFF)

if(NOT BBT_BASELINE_SOURCE_DIR OR NOT EXISTS "${BBT_BASELINE_SOURCE_DIR}/CMakeLists.txt")
    message(FATAL_ERROR "BBT_BASELINE_SOURCE_DIR 必须指向被测产品源码树")
endif()
if(NOT BBT_PERF_HARNESS_SRC OR NOT EXISTS "${BBT_PERF_HARNESS_SRC}/tcp_echo_server.cc")
    message(FATAL_ERROR "BBT_PERF_HARNESS_SRC 必须指向公共使用的压测源码目录")
endif()
if(NOT BBT_COROUTINE_PINNED_SHA)
    message(FATAL_ERROR "必须显式指定 BBT_COROUTINE_PINNED_SHA")
endif()
file(READ "${BBT_BASELINE_SOURCE_DIR}/cmake/coroutine.sha" _product_coroutine_pin)
string(STRIP "${_product_coroutine_pin}" _product_coroutine_pin)
if(NOT "${BBT_COROUTINE_PINNED_SHA}" STREQUAL "${_product_coroutine_pin}")
    message(FATAL_ERROR "BBT_COROUTINE_PINNED_SHA 与被测产品 cmake/coroutine.sha 不一致")
endif()

find_package(Boost 1.90 REQUIRED)
find_package(Threads REQUIRED)
set(BUILD_TESTING OFF)
set(BBT_INFRA_NETWORK_ONLY ON)
set(BBT_INFRA_HTTP_NET OFF)
set(BBT_INFRA_RPC_NET OFF)
set(BBT_INFRA_REDIS_NET OFF)
add_subdirectory("${BBT_BASELINE_SOURCE_DIR}" product EXCLUDE_FROM_ALL)

add_executable(bbt_net_tcp_echo_server_b0 "${BBT_PERF_HARNESS_SRC}/tcp_echo_server.cc")
target_include_directories(bbt_net_tcp_echo_server_b0 PRIVATE
    "${BBT_PERF_HARNESS_SRC}")
target_link_libraries(bbt_net_tcp_echo_server_b0 PRIVATE
    bbt::infra_net Boost::headers)
target_compile_options(bbt_net_tcp_echo_server_b0 PRIVATE
    -Wall -Wextra -Wpedantic)

add_executable(bbt_net_tcp_loadgen_b0 "${BBT_PERF_HARNESS_SRC}/tcp_loadgen.cc")
target_include_directories(bbt_net_tcp_loadgen_b0 PRIVATE
    "${BBT_PERF_HARNESS_SRC}")
target_compile_options(bbt_net_tcp_loadgen_b0 PRIVATE
    -Wall -Wextra -Wpedantic)
target_link_libraries(bbt_net_tcp_loadgen_b0 PRIVATE Threads::Threads)

if(BBT_PERF_SMOKE)
    find_package(Python3 COMPONENTS Interpreter REQUIRED)
    enable_testing()
    foreach(_mode raw co)
        add_test(NAME b0.perf_smoke_${_mode}
            COMMAND ${Python3_EXECUTABLE}
                "${BBT_PERF_HARNESS_SRC}/../../../scripts/bench/driver.py"
                --mode ${_mode} --workload pingpong
                --server-bin "$<TARGET_FILE:bbt_net_tcp_echo_server_b0>"
                --loadgen-bin "$<TARGET_FILE:bbt_net_tcp_loadgen_b0>"
                --clients 2 --payload-bytes 64
                --duration-ms 800 --warmup-ms 100 --timeout-ms 15000)
        set_tests_properties(b0.perf_smoke_${_mode} PROPERTIES TIMEOUT 60)
    endforeach()
endif()
