# 公共依赖段：普通模式与 NETWORK_ONLY 共用，一次定义，禁止两条路径各自接线。
#
# 统一提供：bbtools-coroutine 源码接入与 pin 校验、AsyncMisuseErrors、Threads、
# bbt_infra_internal_debug、bbt_infra_diagnostic、bbt_infra_common。
#
# 本文件被顶层 CMakeLists.txt include 一次。

if(TARGET bbt_infra_common)
    message(FATAL_ERROR
        "cmake/Common.cmake 被重复 include：公共依赖只允许接入一次")
endif()

include("${CMAKE_CURRENT_LIST_DIR}/HeaderSelfcheck.cmake")

# --- bbtools-coroutine 源码接入 + pin（两条消费路径共用）-------------------------
# 上游不导出可消费的 CMake 包，源码消费只能经显式路径 add_subdirectory 接入。
# 禁止把本机私有绝对路径写进默认值或提交内容。
set(BBT_COROUTINE_SOURCE_DIR "" CACHE PATH
    "bbtools-coroutine 本地源码树路径；默认使用当前内容，指定版本用 BBT_COROUTINE_PINNED_SHA")
if(NOT BBT_COROUTINE_SOURCE_DIR)
    message(FATAL_ERROR
        "需要显式 -DBBT_COROUTINE_SOURCE_DIR=<bbtools-coroutine 源码树路径>；"
        "公共头与全部模块都消费 coroutine，缺失时明确拒绝而非假成功。")
endif()

function(bbt_add_source_dependency _target _src_dir _bin_subdir)
    if(NOT EXISTS "${_src_dir}/CMakeLists.txt")
        message(FATAL_ERROR
            "源码依赖 '${_src_dir}' 无效：未找到顶层 CMakeLists.txt")
    endif()

    set(_shadowed "")
    set(_saved_names "")
    set(_saved_values "")
    foreach(_opt IN LISTS ARGN)
        if(DEFINED CACHE{${_opt}})
            list(APPEND _saved_names "${_opt}")
            list(APPEND _saved_values "$CACHE{${_opt}}")
        endif()
        list(APPEND _shadowed "${_opt}")
        set(${_opt} OFF CACHE BOOL "temporarily shadowed for source dependency" FORCE)
    endforeach()

    set(CMAKE_POLICY_VERSION_MINIMUM 3.5)
    add_subdirectory("${_src_dir}"
                     "${CMAKE_BINARY_DIR}/_deps/${_bin_subdir}"
                     EXCLUDE_FROM_ALL)

    target_include_directories(${_target} SYSTEM INTERFACE
        "$<BUILD_INTERFACE:${_src_dir}>")

    foreach(_opt IN LISTS _shadowed)
        list(FIND _saved_names "${_opt}" _saved_index)
        if(_saved_index GREATER -1)
            list(GET _saved_values ${_saved_index} _saved_value)
            set(${_opt} "${_saved_value}" CACHE BOOL
                "上游 option 语义；对本仓无作用" FORCE)
        else()
            unset(${_opt} CACHE)
        endif()
    endforeach()
endfunction()

include("${CMAKE_CURRENT_LIST_DIR}/CoroutinePin.cmake")
get_filename_component(_bbt_co_expected "${BBT_COROUTINE_SOURCE_DIR}" REALPATH)

bbt_coroutine_verify_existing_target("${_bbt_co_expected}")

if(NOT EXISTS "${BBT_COROUTINE_SOURCE_DIR}/CMakeLists.txt")
    message(FATAL_ERROR
        "BBT_COROUTINE_SOURCE_DIR='${BBT_COROUTINE_SOURCE_DIR}' 无效："
        "未找到顶层 CMakeLists.txt")
endif()

bbt_coroutine_pin_verify("${_bbt_co_expected}")
unset(_bbt_co_expected)

if(NOT TARGET bbt_coroutine)
    bbt_add_source_dependency(bbt_coroutine "${BBT_COROUTINE_SOURCE_DIR}"
        bbtools-coroutine NEED_TEST NEED_EXAMPLE NEED_BENCHMARK NEED_DEBUG)
else()
    target_include_directories(bbt_coroutine SYSTEM INTERFACE
        "$<BUILD_INTERFACE:${BBT_COROUTINE_SOURCE_DIR}>")
endif()

# 返回值与丢弃延迟操作的编译诊断，仅施加给之后创建的本仓目标。
include("${CMAKE_CURRENT_LIST_DIR}/AsyncMisuseErrors.cmake")

find_package(Threads REQUIRED)

# Consul 与 MCP 同进程共享 Boost.JSON；Boost 查找留在父作用域以保证独立 MCP（NET=OFF）可见 Boost::headers。
if(BBT_INFRA_CONSUL OR BBT_INFRA_MCP)
    find_package(Boost 1.90 REQUIRED)
endif()

# 公共底座、内部观测与按需诊断（普通模式与 NETWORK_ONLY 共用）。
add_subdirectory("${PROJECT_SOURCE_DIR}/bbt/infra/debug" bbt_infra_internal_debug)
add_subdirectory("${PROJECT_SOURCE_DIR}/bbt/infra/common" bbt_infra_common)
add_subdirectory("${PROJECT_SOURCE_DIR}/bbt/infra/diagnostic" bbt_infra_diagnostic)
