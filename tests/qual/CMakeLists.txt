# Manual on-demand qualification suite (opt-in via BBT_INFRA_QUAL_SUITE=ON).
# Driven by scripts/qual/run_qualification.py; intentionally has no CTest entries
# so default PR/release/network-gate test inventories remain unchanged.

if(NOT UNIX OR APPLE)
    message(FATAL_ERROR "BBT_INFRA_QUAL_SUITE is currently Linux-only")
endif()

find_package(OpenSSL REQUIRED)
find_package(Boost 1.90 REQUIRED)
if(TARGET bbt::infra_redis_net)
    if(NOT BBT_HIREDIS_PREFIX)
        message(FATAL_ERROR "BBT_INFRA_QUAL_SUITE with Redis requires BBT_HIREDIS_PREFIX")
    endif()
    find_package(hiredis CONFIG REQUIRED PATHS "${BBT_HIREDIS_PREFIX}" NO_DEFAULT_PATH)
endif()

# Calibration probe for non-runtime LeakSanitizer (normal return, no _Exit).
add_executable(Qual_lsan_probe Qual_lsan_probe.cc)
target_compile_features(Qual_lsan_probe PRIVATE cxx_std_17)
target_compile_options(Qual_lsan_probe PRIVATE -Wall -Wextra)

# Shared coverage-guided fuzz driver (LLVMFuzzerTestOneInput ABI).
# Exclude driver TU itself from trace-pc instrumentation to avoid recursion.
add_library(qual_fuzz_main OBJECT QualFuzzMain.cc)
target_compile_features(qual_fuzz_main PRIVATE cxx_std_17)
target_compile_options(qual_fuzz_main PRIVATE -Wall -Wextra)
if(CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
    set_source_files_properties(QualFuzzMain.cc PROPERTIES
        COMPILE_OPTIONS "-fno-sanitize-coverage=trace-pc;-fno-sanitize-coverage=trace-cmp")
endif()

option(BBT_INFRA_QUAL_FUZZ_COVERAGE "Enable GCC trace-pc edge coverage on qual fuzz targets and parsers" OFF)
if(BBT_INFRA_QUAL_FUZZ_COVERAGE AND CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
    foreach(_cov_lib
            bbt_infra_common bbt_infra_rpc_net bbt_infra_http_net
            bbt_infra_redis_net bbt_infra_config bbt_infra_mongo bbt_infra_mcp_core)
        if(TARGET ${_cov_lib})
            target_compile_options(${_cov_lib} PRIVATE -fsanitize-coverage=trace-pc)
        endif()
    endforeach()
endif()

if(TARGET bbt::infra_rpc_net AND TARGET bbt::infra_common)
    add_executable(Qual_fuzz_rpc_codec
        Qual_fuzz_rpc_codec.cc
        $<TARGET_OBJECTS:qual_fuzz_main>)
    target_compile_features(Qual_fuzz_rpc_codec PRIVATE cxx_std_17)
    target_compile_options(Qual_fuzz_rpc_codec PRIVATE -Wall -Wextra)
    if(BBT_INFRA_QUAL_FUZZ_COVERAGE AND CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
        target_compile_options(Qual_fuzz_rpc_codec PRIVATE -fsanitize-coverage=trace-pc)
    endif()
    target_link_libraries(Qual_fuzz_rpc_codec PRIVATE bbt::infra_rpc_net bbt::infra_common)
endif()

if(TARGET bbt::infra_http_net)
    add_executable(Qual_fuzz_http_wire
        Qual_fuzz_http_wire.cc
        $<TARGET_OBJECTS:qual_fuzz_main>)
    target_compile_features(Qual_fuzz_http_wire PRIVATE cxx_std_17)
    target_compile_options(Qual_fuzz_http_wire PRIVATE -Wall -Wextra)
    if(BBT_INFRA_QUAL_FUZZ_COVERAGE AND CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
        target_compile_options(Qual_fuzz_http_wire PRIVATE -fsanitize-coverage=trace-pc)
    endif()
    target_link_libraries(Qual_fuzz_http_wire PRIVATE bbt::infra_http_net Boost::headers)
endif()

if(TARGET bbt::infra_redis_net)
    add_executable(Qual_fuzz_redis_resp
        Qual_fuzz_redis_resp.cc
        $<TARGET_OBJECTS:qual_fuzz_main>)
    target_compile_features(Qual_fuzz_redis_resp PRIVATE cxx_std_17)
    target_compile_options(Qual_fuzz_redis_resp PRIVATE -Wall -Wextra)
    if(BBT_INFRA_QUAL_FUZZ_COVERAGE AND CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
        target_compile_options(Qual_fuzz_redis_resp PRIVATE -fsanitize-coverage=trace-pc)
    endif()
    target_link_libraries(Qual_fuzz_redis_resp PRIVATE bbt::infra_redis_net hiredis::hiredis)
endif()

if(TARGET bbt::infra_mcp_core AND TARGET bbt::infra_config)
    add_executable(Qual_fuzz_mcp_json
        Qual_fuzz_mcp_json.cc
        $<TARGET_OBJECTS:qual_fuzz_main>)
    target_compile_features(Qual_fuzz_mcp_json PRIVATE cxx_std_17)
    target_compile_options(Qual_fuzz_mcp_json PRIVATE -Wall -Wextra)
    if(BBT_INFRA_QUAL_FUZZ_COVERAGE AND CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
        target_compile_options(Qual_fuzz_mcp_json PRIVATE -fsanitize-coverage=trace-pc)
    endif()
    target_link_libraries(Qual_fuzz_mcp_json PRIVATE bbt::infra_mcp_core bbt::infra_config)
    if(TARGET bbt::infra_mongo)
        target_link_libraries(Qual_fuzz_mcp_json PRIVATE bbt::infra_mongo)
        target_compile_definitions(Qual_fuzz_mcp_json PRIVATE BBT_QUAL_HAS_MONGO=1)
    endif()
endif()

if(TARGET bbt::infra_net AND TARGET bbt::infra_http_net AND TARGET bbt::infra_rpc_net
   AND TARGET bbt::infra_redis_net AND TARGET bbt::infra_config)
    add_executable(Qual_adversarial_probes Qual_adversarial_probes.cc)
    target_compile_features(Qual_adversarial_probes PRIVATE cxx_std_17)
    target_compile_options(Qual_adversarial_probes PRIVATE -Wall -Wextra)
    target_link_libraries(Qual_adversarial_probes PRIVATE
        bbt::infra_net
        bbt::infra_http_net
        bbt::infra_rpc_net
        bbt::infra_redis_net
        bbt::infra_config
        bbt::infra_common
        OpenSSL::SSL
        OpenSSL::Crypto)
    if(TARGET bbt::infra_mongo)
        target_link_libraries(Qual_adversarial_probes PRIVATE bbt::infra_mongo)
        target_compile_definitions(Qual_adversarial_probes PRIVATE BBT_QUAL_HAS_MONGO=1)
    endif()
    if(TARGET bbt::infra_mcp_core AND TARGET bbt::infra_mcp_stdio AND TARGET bbt::infra_mcp_http)
        target_link_libraries(Qual_adversarial_probes PRIVATE
            bbt::infra_mcp_core bbt::infra_mcp_stdio bbt::infra_mcp_http)
        target_compile_definitions(Qual_adversarial_probes PRIVATE BBT_QUAL_HAS_MCP=1)
    endif()
    if(TARGET bbt::infra_consul)
        target_link_libraries(Qual_adversarial_probes PRIVATE bbt::infra_consul)
        target_compile_definitions(Qual_adversarial_probes PRIVATE BBT_QUAL_HAS_CONSUL=1)
    endif()

    add_executable(Qual_stateful_pools Qual_stateful_pools.cc)
    target_compile_features(Qual_stateful_pools PRIVATE cxx_std_17)
    target_compile_options(Qual_stateful_pools PRIVATE -Wall -Wextra)
    target_link_libraries(Qual_stateful_pools PRIVATE
        bbt::infra_net bbt::infra_http_net bbt::infra_rpc_net bbt::infra_redis_net bbt::infra_config)
endif()

if(TARGET bbt::infra_net AND TARGET bbt::infra_http_net AND TARGET bbt::infra_rpc_net
   AND TARGET bbt::infra_config)
    add_executable(Qual_runtime_leak_soak Qual_runtime_leak_soak.cc)
    target_compile_features(Qual_runtime_leak_soak PRIVATE cxx_std_17)
    target_compile_options(Qual_runtime_leak_soak PRIVATE -Wall -Wextra)
    target_link_libraries(Qual_runtime_leak_soak PRIVATE
        bbt::infra_net bbt::infra_http_net bbt::infra_rpc_net bbt::infra_config)
endif()
