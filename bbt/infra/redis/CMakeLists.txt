# Redis 协程客户端与连接池（BBT_INFRA_REDIS_NET=ON 时接入；依赖显式 hiredis 1.4.0 前缀）。
if(NOT BBT_HIREDIS_PREFIX OR NOT IS_DIRECTORY "${BBT_HIREDIS_PREFIX}")
    message(FATAL_ERROR
        "BBT_INFRA_REDIS_NET=ON requires a valid explicit BBT_HIREDIS_PREFIX: '${BBT_HIREDIS_PREFIX}'")
endif()
# NO_DEFAULT_PATH does not override hiredis_DIR. Search again when the prefix changes.
set(hiredis_DIR "hiredis_DIR-NOTFOUND")
get_filename_component(hiredis_prefix "${BBT_HIREDIS_PREFIX}" REALPATH)
find_package(hiredis 1.4.0 EXACT CONFIG QUIET
    PATHS "${hiredis_prefix}" NO_DEFAULT_PATH NO_CMAKE_FIND_ROOT_PATH)
if(NOT hiredis_FOUND OR NOT hiredis_CONFIG)
    message(FATAL_ERROR "hiredis 1.4.0 config not found under BBT_HIREDIS_PREFIX: '${hiredis_prefix}'")
endif()
# Config redirects and symlinks must not select a package outside the prefix.
get_filename_component(hiredis_config "${hiredis_CONFIG}" REALPATH)
file(RELATIVE_PATH hiredis_config_relative "${hiredis_prefix}" "${hiredis_config}")
if(IS_ABSOLUTE "${hiredis_config_relative}" OR hiredis_config_relative MATCHES "^\\.\\.(/|$)")
    message(FATAL_ERROR "hiredis config '${hiredis_config}' is outside BBT_HIREDIS_PREFIX: '${hiredis_prefix}'")
endif()

add_library(bbt_infra_redis_net STATIC
    Client.cc
    Pool.cc
    Session.cc
    Transaction.cc
    detail/Detail.cc)
add_library(bbt::infra_redis_net ALIAS bbt_infra_redis_net)
target_include_directories(bbt_infra_redis_net
    PUBLIC  "$<BUILD_INTERFACE:${PROJECT_SOURCE_DIR}>"
    PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}")
target_compile_features(bbt_infra_redis_net PUBLIC cxx_std_17)
target_link_libraries(bbt_infra_redis_net
    PUBLIC  bbt::infra_net bbt::infra_common
    PRIVATE hiredis::hiredis)
if(NOT MSVC)
    target_compile_options(bbt_infra_redis_net PRIVATE -Wall -Wextra -Wpedantic)
endif()
bbt_share_module(bbt_infra_redis_net FULL)

bbt_add_header_selfcheck(
    TARGET bbt_infra_redis_net_header_selfcheck
    LINK_TARGET bbt::infra_redis_net
    PREFIX "bbt/infra/redis"
    HEADERS redis.hpp interface/IRedisCli.hpp Types.hpp ValueCodec.hpp
            Client.hpp Pool.hpp Session.hpp Pipeline.hpp Transaction.hpp Subscription.hpp)

if(BUILD_TESTING AND NOT WIN32)
    add_subdirectory("${PROJECT_SOURCE_DIR}/tests/redis" redis_net_tests)
endif()
add_subdirectory("${PROJECT_SOURCE_DIR}/examples/redis" redis_net_examples)
