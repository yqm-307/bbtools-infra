cmake_minimum_required(VERSION 3.16)
project(bbtools-infra VERSION 0.1.0 LANGUAGES CXX)

# Boost>=1.70 自带 BoostConfig.cmake；明确跳过已废弃的 FindBoost 模块，
# 消除 CMP0167 dev 警告（新版 CMake 上 find_package(Boost) 否则告警）。
if(POLICY CMP0167)
    cmake_policy(SET CMP0167 NEW)
endif()

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

# --- 公共依赖段（一次定义）----------------------------------------------------
# 新模块开关不再是互斥分流：公共依赖（bbt_infra_common / bbt_infra_internal_debug /
# coroutine 源码接入 + pin / AsyncMisuse / Threads）在 cmake/Common.cmake 统一定义，
# 普通模式与 NETWORK_ONLY 共用同一套 target 与同一棵 pin 过的 coroutine 树。
# 新协议模块共用 NetworkTypes/Result 等公共值类型，common
# 属于公共面而非旧栈——因此「新 HTTP + common + config」可在同一
# add_subdirectory 消费里链接，不再被开关互斥断开。
option(BBT_INFRA_BUILD_LITE "Build the independent lite shared library" OFF)
option(BBT_INFRA_BUILD_FULL "Build the independent full shared library" OFF)
option(BBT_INFRA_NETWORK_ONLY "只构建新 gnet 网络基础及其实际依赖闭包" OFF)
set(_bbt_shared OFF)
if(BBT_INFRA_BUILD_LITE OR BBT_INFRA_BUILD_FULL)
    set(_bbt_shared ON)
    if(BBT_INFRA_NETWORK_ONLY)
        message(FATAL_ERROR "Shared variants cannot be combined with BBT_INFRA_NETWORK_ONLY")
    endif()
endif()
option(BBT_INFRA_REDIS_NET "构建基于新 net 的 Redis 窄适配及其依赖闭包" OFF)
if(BBT_INFRA_NETWORK_ONLY)
    set(_bbt_http_default OFF)
else()
    set(_bbt_http_default ON)
endif()
option(BBT_INFRA_HTTP_NET "构建基于 net 的 HTTP 客户端与服务端" ${_bbt_http_default})
option(BBT_INFRA_RPC_NET "构建双向 TCP RPC 会话及其依赖闭包" OFF)
option(BBT_INFRA_MCP "构建 MCP server 核心与 stdio（bbt::infra_mcp_core / bbt::infra_mcp_stdio）；核心不需要第三方前缀" OFF)
option(BBT_INFRA_CONSUL "构建 Consul agent HTTP adapter（bbt::infra_consul）；需 BBT_INFRA_HTTP_NET 同开" OFF)
option(BBT_INFRA_MCP_HTTP "构建 MCP Streamable HTTP transport（bbt::infra_mcp_http）；需 BBT_INFRA_MCP 与 BBT_INFRA_HTTP_NET 同开" OFF)
option(BBT_INFRA_MCP_SCHEMA "构建 MCP JSON Schema 校验器私有 adapter（需 BBT_JSONCONS_PREFIX 与 BBT_ICU_PREFIX）" OFF)

option(BBT_INFRA_NET "构建 net 网络基础" ON)
if(BBT_INFRA_NETWORK_ONLY OR _bbt_shared)
    set(_bbt_module_default OFF)
else()
    set(_bbt_module_default ON)
endif()
option(BBT_INFRA_CONFIG "构建 config 动态配置模块" ${_bbt_module_default})
option(BBT_INFRA_MONGO "构建 Mongo 模块（需显式 driver 前缀）" ${_bbt_module_default})
option(BBT_INFRA_MIXED_SOAK "Build the manual same-process mixed soak test" OFF)
option(BBT_INFRA_QUAL_SUITE "Build the on-demand qualification/fuzz/adversarial binaries" OFF)

include(cmake/SharedVariants.cmake)
if(_bbt_shared)
    bbt_check_net_platform()
    # A shared variant cannot drop any base protocol via a legacy module flag.
    set(BBT_INFRA_HTTP_NET ON)
    set(BBT_INFRA_RPC_NET ON)
    set(BBT_INFRA_NET ON)
    foreach(_extra CONFIG MONGO REDIS_NET CONSUL MCP MCP_HTTP MCP_SCHEMA)
        if(BBT_INFRA_${_extra} AND NOT BBT_INFRA_BUILD_FULL)
            message(FATAL_ERROR "BBT_INFRA_${_extra}=ON requires BBT_INFRA_BUILD_FULL with shared variants")
        endif()
    endforeach()
    if(BBT_INFRA_MONGO AND (NOT BBT_MONGOCXX_PREFIX OR NOT BBT_MONGOC_PREFIX))
        message(FATAL_ERROR "Shared full with Mongo requires BBT_MONGOCXX_PREFIX and BBT_MONGOC_PREFIX")
    endif()
    if(WIN32 AND (BBT_INFRA_MCP OR BBT_INFRA_MCP_HTTP OR BBT_INFRA_MCP_SCHEMA))
        message(FATAL_ERROR "MCP stdio and schema in full are not supported on Windows")
    endif()
    if(WIN32)
        # The explicit bridge uses this pinned upstream's MSVC mangled names.
        file(STRINGS "${PROJECT_SOURCE_DIR}/cmake/coroutine.sha" _bbt_shared_pin LIMIT_COUNT 1)
        if(BBT_COROUTINE_PINNED_SHA AND NOT BBT_COROUTINE_PINNED_SHA STREQUAL _bbt_shared_pin)
            message(FATAL_ERROR "Windows shared variants require the coroutine.sha revision for the MSVC export bridge")
        endif()
        set(BBT_COROUTINE_PINNED_SHA "${_bbt_shared_pin}")
    endif()
    bbt_declare_shared_variants()
endif()
if(BBT_INFRA_CONSUL AND NOT BBT_INFRA_HTTP_NET)
    message(FATAL_ERROR
        "BBT_INFRA_CONSUL=ON 需要 BBT_INFRA_HTTP_NET=ON；开关 fail-closed，不静默跳过。")
endif()
if(BBT_INFRA_MIXED_SOAK AND (NOT BUILD_TESTING OR BBT_INFRA_NETWORK_ONLY))
    message(FATAL_ERROR "BBT_INFRA_MIXED_SOAK requires BUILD_TESTING=ON and the full module build")
endif()
if(BBT_INFRA_NETWORK_ONLY AND (BBT_INFRA_CONFIG OR BBT_INFRA_MONGO))
    message(FATAL_ERROR "NETWORK_ONLY 与 CONFIG/MONGO=ON 冲突；请关闭非网络模块")
endif()
if(BBT_INFRA_NETWORK_ONLY AND (BBT_INFRA_MCP OR BBT_INFRA_MCP_HTTP OR BBT_INFRA_MCP_SCHEMA))
    message(FATAL_ERROR "NETWORK_ONLY 不接入 MCP，请关闭这些开关")
endif()
include(cmake/Common.cmake)

# 严格闭包仅接入 net 与显式选择的协议，不探测 config/Mongo。
if(BBT_INFRA_NETWORK_ONLY)
    include(cmake/NetworkOnly.cmake)
    return()
endif()

# --- mongo-cxx-driver 依赖接入（Issue #7，Mongo 模块）-----------------------
set(BBT_MONGOCXX_PREFIX "" CACHE PATH
    "mongo-cxx-driver 安装前缀（含 include/mongocxx 与 lib/cmake/mongocxx）")
set(BBT_MONGOC_PREFIX "" CACHE PATH
    "mongo-c-driver 安装前缀（含 include/mongoc 与 lib/cmake/mongoc）；mongocxxConfig.cmake 内 find_dependency(mongoc) 需要")

# 成对门禁：两个前缀必须同时给或同时不给——只给 mongocxx 前缀会让
# find_dependency(mongoc) 回落默认搜索路径，可能误链系统 libmongoc。
if((NOT _bbt_shared OR BBT_INFRA_MONGO) AND (BBT_MONGOCXX_PREFIX OR BBT_MONGOC_PREFIX))
    if(NOT BBT_MONGOCXX_PREFIX OR NOT BBT_MONGOC_PREFIX)
        message(FATAL_ERROR
            "BBT_MONGOCXX_PREFIX 与 BBT_MONGOC_PREFIX 必须成对设置："
            "mongo-cxx-driver 的 package config 依赖 mongo-c-driver 前缀；"
            "只给一个会导致 find_dependency 回落系统路径。")
    endif()
endif()
if(BBT_INFRA_MONGO AND BBT_MONGOCXX_PREFIX)
    include(cmake/MongoDriver.cmake)
endif()

add_subdirectory(bbt/infra)

include(cmake/NetworkModules.cmake)
# MCP schema 前缀门禁先于 MCP 核心接入（核心 add_subdirectory 时需已知 schema 开关）。
if(BBT_INFRA_MCP_SCHEMA)
    include("${CMAKE_CURRENT_SOURCE_DIR}/cmake/McpSchema.cmake")
endif()
# MCP HTTP transport 开关校验：必须依赖 MCP + HTTP_NET 双开（fail-closed，
# 双开缺一即 configure 失败，不静默跳过）。
if(BBT_INFRA_MCP_HTTP AND NOT (BBT_INFRA_MCP AND BBT_INFRA_HTTP_NET))
    message(FATAL_ERROR
        "BBT_INFRA_MCP_HTTP=ON 需要同时开启 BBT_INFRA_MCP 与 BBT_INFRA_HTTP_NET；"
        "开关 fail-closed，不静默跳过。")
endif()
if(BBT_INFRA_MCP)
    include("${CMAKE_CURRENT_SOURCE_DIR}/cmake/McpCore.cmake")
endif()

if(_bbt_shared)
    bbt_finish_shared_variants()
    if(CMAKE_SOURCE_DIR STREQUAL PROJECT_SOURCE_DIR)
        include(cmake/InstallVariants.cmake)
    endif()
endif()

# Issue #27：最小真实消费示例（examples/）；不影响库目标与测试注册。
add_subdirectory(examples)

# 顶层入口头文件自检（公共底座头与模块各自头文件已由各模块 CMakeLists 独立自检）。
bbt_add_header_selfcheck(
    TARGET bbt_infra_header_selfcheck
    LINK_TARGET bbt::infra_common
    PREFIX "bbt/infra"
    HEADERS infra.hpp
    INCLUDE_DIRS "${PROJECT_SOURCE_DIR}")

if(BUILD_TESTING)
    add_subdirectory(tests)
endif()
