# Redis 协程客户端与连接池（BBT_INFRA_REDIS_NET=ON 时接入；依赖显式 hiredis 1.4.0 前缀）。
if(NOT BBT_HIREDIS_PREFIX)
    message(FATAL_ERROR
        "BBT_INFRA_REDIS_NET=ON 需要显式 BBT_HIREDIS_PREFIX；"
        "缺必需前缀明确拒绝，不假成功。")
endif()
find_package(hiredis 1.4.0 EXACT CONFIG REQUIRED
    PATHS "${BBT_HIREDIS_PREFIX}" NO_DEFAULT_PATH)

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
target_compile_options(bbt_infra_redis_net PRIVATE -Wall -Wextra -Wpedantic)

bbt_add_header_selfcheck(
    TARGET bbt_infra_redis_net_header_selfcheck
    LINK_TARGET bbt::infra_redis_net
    PREFIX "bbt/infra/redis"
    HEADERS redis.hpp interface/IRedisCli.hpp Types.hpp ValueCodec.hpp
            Client.hpp Pool.hpp Session.hpp Pipeline.hpp Transaction.hpp Subscription.hpp
    COMPILE_OPTIONS -Wall -Wextra)

if(BUILD_TESTING)
    add_subdirectory("${PROJECT_SOURCE_DIR}/tests/redis" redis_net_tests)
endif()
add_subdirectory("${PROJECT_SOURCE_DIR}/examples/redis" redis_net_examples)
