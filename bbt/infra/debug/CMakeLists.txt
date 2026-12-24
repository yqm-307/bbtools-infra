# 内部 debug 观测层（仅 Debug 配置且 BBT_INFRA_STRINGENT_DEBUG=ON 时定义宏）。
option(BBT_INFRA_STRINGENT_DEBUG
    "启用 bbtools-infra 内部 debug 观测层（仅 Debug 配置定义宏）" OFF)

add_library(bbt_infra_internal_debug STATIC Debug.cc)
add_library(bbt::infra_internal_debug ALIAS bbt_infra_internal_debug)
target_include_directories(bbt_infra_internal_debug PUBLIC
    "$<BUILD_INTERFACE:${PROJECT_SOURCE_DIR}>")
target_compile_features(bbt_infra_internal_debug PUBLIC cxx_std_17)
if(NOT MSVC)
    target_compile_options(bbt_infra_internal_debug PRIVATE -Wall -Wextra -Wpedantic)
endif()

if(BBT_INFRA_STRINGENT_DEBUG)
    target_compile_definitions(bbt_infra_internal_debug PUBLIC
        $<$<CONFIG:Debug>:BBT_INFRA_STRINGENT_DEBUG>)
    message(STATUS
        "bbtools-infra: 内部 debug 观测层已启用（仅 Debug 配置定义 BBT_INFRA_STRINGENT_DEBUG）")
else()
    message(STATUS "bbtools-infra: 内部 debug 观测层已关闭（BBT_INFRA_STRINGENT_DEBUG=OFF）")
endif()
if(BBT_INFRA_MONGO)
    bbt_share_module(bbt_infra_internal_debug FULL)
endif()
