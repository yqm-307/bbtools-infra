# 公共底座库：值类型契约（Result/NetworkTypes/Codec/ValueCodec/PositionalCodec/ObjectLifecycleStats）与关闭等待支撑。
add_library(bbt_infra_common STATIC
    Result.cc
    Codec.cc
    NetworkTypes.cc
    PositionalCodec.cc
    detail/CloseWait.cc)
add_library(bbt::infra_common ALIAS bbt_infra_common)

target_include_directories(bbt_infra_common PUBLIC
    $<BUILD_INTERFACE:${PROJECT_SOURCE_DIR}>
    $<INSTALL_INTERFACE:include>)
target_compile_features(bbt_infra_common PUBLIC cxx_std_17)
if(NOT MSVC)
    target_compile_options(bbt_infra_common PRIVATE -Wall -Wextra -Wpedantic)
endif()
target_link_libraries(bbt_infra_common PUBLIC bbt_coroutine)
bbt_share_module(bbt_infra_common BASE)

# Consul 与 MCP 可同进程链接，Boost.JSON 仅编入单编译单元（Boost::headers 由父作用域 cmake/Common.cmake 查找）。
if(BBT_INFRA_CONSUL OR BBT_INFRA_MCP)
    add_library(bbt_infra_boost_json STATIC detail/BoostJson.cc)
    target_link_libraries(bbt_infra_boost_json PRIVATE Boost::headers)
    # Boost.JSON is compiled here from headers; do not request Boost archives
    # through MSVC auto-link from this TU or its consumers.
    target_compile_definitions(bbt_infra_boost_json PUBLIC BOOST_ALL_NO_LIB)
    bbt_share_module(bbt_infra_boost_json FULL)
endif()

bbt_add_header_selfcheck(
    TARGET bbt_infra_common_header_selfcheck
    LINK_TARGET bbt::infra_common
    PREFIX "bbt/infra/common"
    HEADERS common.hpp Version.hpp Result.hpp CoWait.hpp NetworkTypes.hpp
            Codec.hpp ValueCodec.hpp PositionalCodec.hpp ObjectLifecycleStats.hpp)
