# MCP server 核心 + stdio/HTTP transport（BBT_INFRA_MCP=ON 时经 cmake/McpCore.cmake 接入）。
add_library(bbt_infra_mcp_core STATIC
    JsonValue.cc
    Types.cc
    detail/Protocol.cc
    detail/Registry.cc
    detail/Server.cc)
add_library(bbt::infra_mcp_core ALIAS bbt_infra_mcp_core)
target_include_directories(bbt_infra_mcp_core
    PUBLIC "$<BUILD_INTERFACE:${PROJECT_SOURCE_DIR}>")
target_compile_features(bbt_infra_mcp_core PUBLIC cxx_std_17)
target_link_libraries(bbt_infra_mcp_core
    PUBLIC  bbt::infra_common
    PRIVATE bbt_infra_boost_json Boost::headers Threads::Threads)
target_compile_options(bbt_infra_mcp_core PRIVATE -Wall -Wextra -Wpedantic)
bbt_share_module(bbt_infra_mcp_core FULL)

add_library(bbt_infra_mcp_stdio STATIC StdioTransport.cc)
add_library(bbt::infra_mcp_stdio ALIAS bbt_infra_mcp_stdio)
target_include_directories(bbt_infra_mcp_stdio
    PUBLIC "$<BUILD_INTERFACE:${PROJECT_SOURCE_DIR}>")
target_compile_features(bbt_infra_mcp_stdio PUBLIC cxx_std_17)
target_link_libraries(bbt_infra_mcp_stdio
    PUBLIC  bbt::infra_mcp_core
    PRIVATE Boost::headers Threads::Threads)
target_compile_options(bbt_infra_mcp_stdio PRIVATE -Wall -Wextra -Wpedantic)
bbt_share_module(bbt_infra_mcp_stdio FULL)

if(BBT_INFRA_MCP_HTTP)
    add_library(bbt_infra_mcp_http STATIC HttpTransport.cc)
    add_library(bbt::infra_mcp_http ALIAS bbt_infra_mcp_http)
    target_include_directories(bbt_infra_mcp_http
        PUBLIC "$<BUILD_INTERFACE:${PROJECT_SOURCE_DIR}>")
    target_compile_features(bbt_infra_mcp_http PUBLIC cxx_std_17)
    target_compile_definitions(bbt_infra_mcp_http PUBLIC BBT_INFRA_MCP_HTTP)
    target_link_libraries(bbt_infra_mcp_http
        PUBLIC  bbt::infra_mcp_core bbt::infra_http_net
        PRIVATE Boost::headers Threads::Threads)
    target_compile_options(bbt_infra_mcp_http PRIVATE -Wall -Wextra -Wpedantic)
    bbt_share_module(bbt_infra_mcp_http FULL)
endif()

foreach(_mcp_target IN ITEMS bbt_infra_mcp_core bbt_infra_mcp_stdio)
    get_target_property(_mcp_links ${_mcp_target} INTERFACE_LINK_LIBRARIES)
    if(_mcp_links MATCHES "infra_http|infra_rpc|infra_redis|infra_mongo|infra_transport|infra_tcp|infra_udp")
        message(FATAL_ERROR
            "MCP 依赖方向破坏：${_mcp_target} 的接口闭包含禁项（${_mcp_links}）")
    endif()
endforeach()
message(STATUS "MCP 闭包证据: core=[bbt_infra_common, bbt_infra_boost_json] stdio=[bbt_infra_mcp_core]")

if(BBT_INFRA_MCP_SCHEMA)
    add_subdirectory(schema)
endif()

bbt_add_header_selfcheck(
    TARGET bbt_infra_mcp_header_selfcheck
    LINK_TARGET bbt::infra_mcp_stdio
    PREFIX "bbt/infra/mcp"
    HEADERS mcp.hpp JsonValue.hpp Types.hpp Server.hpp StdioTransport.hpp)

if(TARGET bbt_infra_mcp_http)
    bbt_add_header_selfcheck(
        TARGET bbt_infra_mcp_http_header_selfcheck
        LINK_TARGET bbt::infra_mcp_http
        PREFIX "bbt/infra/mcp"
        HEADERS mcp.hpp HttpTransport.hpp)
endif()

if(BUILD_TESTING)
    add_subdirectory("${PROJECT_SOURCE_DIR}/tests/mcp" mcp_tests)
endif()
add_subdirectory("${PROJECT_SOURCE_DIR}/examples/mcp/stdio" mcp_stdio_examples)
if(TARGET bbt_infra_mcp_http)
    add_subdirectory("${PROJECT_SOURCE_DIR}/examples/mcp/http" mcp_http_examples)
endif()
