# HTTP 客户端与服务端（BBT_INFRA_HTTP_NET=ON 时接入）。
add_library(bbt_infra_http_net STATIC
    Client.cc
    Dependency.cc
    Router.cc
    Server.cc
    detail/Http11.cc
    detail/Pool.cc)
add_library(bbt::infra_http_net ALIAS bbt_infra_http_net)
target_include_directories(bbt_infra_http_net
    PUBLIC "$<BUILD_INTERFACE:${PROJECT_SOURCE_DIR}>")
target_compile_features(bbt_infra_http_net PUBLIC cxx_std_17)
target_link_libraries(bbt_infra_http_net
    PUBLIC bbt::infra_net bbt::infra_common
    PRIVATE Boost::headers)
if(NOT MSVC)
    target_compile_options(bbt_infra_http_net PRIVATE -Wall -Wextra -Wpedantic)
endif()
bbt_share_module(bbt_infra_http_net BASE)

bbt_add_header_selfcheck(
    TARGET bbt_infra_http_net_header_selfcheck
    LINK_TARGET bbt::infra_http_net
    PREFIX "bbt/infra/http"
    HEADERS http.hpp Client.hpp Dependency.hpp Router.hpp Server.hpp)

if(BUILD_TESTING AND NOT WIN32)
    add_subdirectory("${PROJECT_SOURCE_DIR}/tests/http" http_net_tests)
endif()
add_subdirectory("${PROJECT_SOURCE_DIR}/examples/http" http_net_examples)
