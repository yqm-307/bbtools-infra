# Consul agent HTTP adapter（BBT_INFRA_CONSUL=ON 时经 cmake/Consul.cmake 接入）。
add_library(bbt_infra_consul STATIC Client.cc detail/ClientState.cc)
add_library(bbt::infra_consul ALIAS bbt_infra_consul)
target_include_directories(bbt_infra_consul
    PUBLIC "$<BUILD_INTERFACE:${PROJECT_SOURCE_DIR}>")
target_compile_features(bbt_infra_consul PUBLIC cxx_std_17)
target_link_libraries(bbt_infra_consul
    PUBLIC bbt::infra_http_net bbt::infra_common
    PRIVATE bbt_infra_boost_json Boost::headers Threads::Threads)
if(NOT MSVC)
    target_compile_options(bbt_infra_consul PRIVATE -Wall -Wextra -Wpedantic)
endif()
bbt_share_module(bbt_infra_consul FULL)

bbt_add_header_selfcheck(
    TARGET bbt_infra_consul_header_selfcheck
    LINK_TARGET bbt::infra_consul
    PREFIX "bbt/infra/consul"
    HEADERS consul.hpp Client.hpp)

# 依赖方向门禁：本 target 的接口闭包不得引入旧栈或 RPC/Redis/Mongo。
get_target_property(_consul_links bbt_infra_consul INTERFACE_LINK_LIBRARIES)
if(_consul_links MATCHES "infra_rpc|infra_redis|infra_mongo|infra_transport|infra_tcp|infra_udp")
    message(FATAL_ERROR
        "Consul adapter 依赖方向破坏：接口闭包含禁项（${_consul_links}）")
endif()

if(BUILD_TESTING AND NOT WIN32)
    add_subdirectory("${PROJECT_SOURCE_DIR}/tests/consul" consul_tests)
endif()
