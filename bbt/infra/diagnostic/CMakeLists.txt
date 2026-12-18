# 按需诊断模块（bbt/infra/diagnostic/）；启用时随 common 编译，公共头恒独立自检。
option(BBT_INFRA_ENABLE_DIAGNOSTICS "Enable on-demand infra diagnostics" OFF)

if(BBT_INFRA_ENABLE_DIAGNOSTICS AND TARGET bbt_infra_common)
    target_compile_definitions(bbt_infra_common PUBLIC BBT_INFRA_ENABLE_DIAGNOSTICS)
    target_sources(bbt_infra_common PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/Diagnostics.cc")
endif()

bbt_add_header_selfcheck(
    TARGET bbt_infra_diagnostic_header_selfcheck
    LINK_TARGET bbt::infra_common
    PREFIX "bbt/infra/diagnostic"
    HEADERS diagnostic.hpp Diagnostics.hpp)
