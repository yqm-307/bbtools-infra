# MCP 互操作 harness（独立 consumer 工程，非 CTest 用例）
#
# 这是一个独立的 consumer 工程：从固定主线源码构建 MCP HTTP / stdio server 与
# Schema probe，只消费公共头与公共 target。它不参与主构建树、不注册 CTest，
# 由 tests/interop/README.md 的命令单独 configure/build。
#
# 存在理由：独立接入验收要证明「外部 consumer 能只用公共面构建并跑通」，以及
# 依赖闭包没有链接 RPC、protobuf、Redis、Mongo 模块库。后者取证于本工程的
# target 图与实际链接命令行，不是注释承诺。
#
# 构建（路径替换为绝对路径；BBT_COROUTINE_SOURCE_DIR 是父工程必填项）：
#   cmake -S tests/interop -B build-interop \
#     -DBBT_INFRA_SOURCE_DIR=<repo 根> -DBBT_COROUTINE_SOURCE_DIR=<coroutine 源码树> \
#     -DBBT_INFRA_MCP=ON -DBBT_INFRA_MCP_HTTP=ON -DBBT_INFRA_MCP_SCHEMA=ON \
#     -DBBT_JSONCONS_PREFIX=<jsoncons 根> -DBBT_ICU_PREFIX=<icu 根>

cmake_minimum_required(VERSION 3.16)
project(bbt_infra_mcp_interop LANGUAGES CXX)

if(NOT BBT_INFRA_SOURCE_DIR)
    message(FATAL_ERROR "需要 -DBBT_INFRA_SOURCE_DIR=<bbtools-infra 源码根>")
endif()
if(NOT IS_ABSOLUTE "${BBT_INFRA_SOURCE_DIR}" OR NOT EXISTS "${BBT_INFRA_SOURCE_DIR}/CMakeLists.txt")
    message(FATAL_ERROR "BBT_INFRA_SOURCE_DIR 必须是含 CMakeLists.txt 的绝对路径: ${BBT_INFRA_SOURCE_DIR}")
endif()

find_package(Threads REQUIRED)

# 与主构建同一份源码、同一批开关；EXCLUDE_FROM_ALL 只构建本工程用到的 target。
add_subdirectory("${BBT_INFRA_SOURCE_DIR}" infra EXCLUDE_FROM_ALL)

if(NOT TARGET bbt::infra_mcp_http)
    message(FATAL_ERROR "未找到 bbt::infra_mcp_http：需要 BBT_INFRA_MCP=ON 与 BBT_INFRA_MCP_HTTP=ON")
endif()
if(NOT TARGET bbt::infra_mcp_schema)
    message(FATAL_ERROR
        "未找到 bbt::infra_mcp_schema：需要 BBT_INFRA_MCP_SCHEMA=ON 且 BBT_JSONCONS_PREFIX / BBT_ICU_PREFIX 有效")
endif()

# 两个 server 都用 EnableToolsSchemaValidation 注册真实工具（interop 覆盖
# 输入拒绝、handler 未执行、输出校验三类边界），因此必须链接 schema adapter。
add_executable(Interop_mcp_http_server interop_http_server.cc)
target_compile_features(Interop_mcp_http_server PRIVATE cxx_std_17)
target_compile_options(Interop_mcp_http_server PRIVATE -Wall -Wextra)
target_link_libraries(Interop_mcp_http_server PRIVATE
    bbt::infra_mcp_http bbt::infra_mcp_schema Threads::Threads)

# stdio consumer 走 BBTCO_MAIN_WITH_OPTIONS；协程栈默认 256 KiB（见 README
# 「协程栈要求」：默认 12 KiB 会在注册工具编译 schema 时溢出）。
add_executable(Interop_mcp_stdio_server interop_stdio_server.cc)
target_compile_features(Interop_mcp_stdio_server PRIVATE cxx_std_17)
target_compile_options(Interop_mcp_stdio_server PRIVATE -Wall -Wextra)
target_link_libraries(Interop_mcp_stdio_server PRIVATE
    bbt::infra_mcp_stdio bbt::infra_mcp_schema)

# Schema 对照用的探针：stdin 逐行读 remotes/schema，stdout 逐字符给判定。
add_executable(Schema_probe schema_probe.cc)
target_compile_features(Schema_probe PRIVATE cxx_std_17)
target_compile_options(Schema_probe PRIVATE -Wall -Wextra)
target_link_libraries(Schema_probe PRIVATE bbt::infra_mcp_schema)
