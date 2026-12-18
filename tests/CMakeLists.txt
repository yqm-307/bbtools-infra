# tests/ 平铺层注册：Mongo/config/contract 与
# 通用位置参数 codec 测试。命名与 label 约定见 docs/conventions.md §6：
#   文件   tests/Test_<行为>.cc
#   ctest  <module>.<行为>
#   label  smoke（快速冒烟）/ unit（模块内行为与边界）/
#          integration（真实组件协作，无外部服务）/ live（外部服务）/ perf

if(BBT_INFRA_MIXED_SOAK)
    add_subdirectory(mixed_soak)
endif()
#
# smoke 分配口径：每模块/每覆盖轴至少 1 项秒级-亚秒级代表用例（实测见
# build-baseline CTestCostData；mongo.unit 129s、config.watch 等重项刻意
# 不打 smoke，归 full/extended 路径）。PR CI 只跑 -L smoke 选集，缺 smoke
# 的模块在 PR 层无保护，新增测试须同步决定 label。
#
# 非 Boost.Test 的 case-dispatch 形态（自建 main + RunTestProcessExit）与
# tests/net 的 RunCases 约定一致，见 tests/README.md。

add_executable(Test_contract_basics Test_contract_basics.cc)
target_link_libraries(Test_contract_basics PRIVATE bbt::infra_common)
target_compile_options(Test_contract_basics PRIVATE -Wall -Wextra)
add_test(NAME contract.basics COMMAND Test_contract_basics)
set_tests_properties(contract.basics PROPERTIES TIMEOUT 60 LABELS "smoke;unit")

add_executable(Test_version Test_version.cc)
target_link_libraries(Test_version PRIVATE bbt::infra_common)
target_compile_options(Test_version PRIVATE -Wall -Wextra)
add_test(NAME contract.version COMMAND Test_version)
set_tests_properties(contract.version PROPERTIES TIMEOUT 60 LABELS "smoke;unit")

add_executable(Test_infra_diagnostics Test_infra_diagnostics.cc)
target_link_libraries(Test_infra_diagnostics PRIVATE bbt::infra_common)
target_compile_options(Test_infra_diagnostics PRIVATE -Wall -Wextra)
if(BBT_INFRA_ENABLE_DIAGNOSTICS)
    foreach(module IN ITEMS http_net rpc_net config)
        if(TARGET bbt_infra_${module})
            string(TOUPPER "${module}" module_define)
            target_link_libraries(Test_infra_diagnostics PRIVATE bbt::infra_${module})
            target_compile_definitions(Test_infra_diagnostics PRIVATE BBT_DIAG_TEST_${module_define})
        endif()
    endforeach()
endif()
add_test(NAME infra.diagnostics COMMAND Test_infra_diagnostics)
set_tests_properties(infra.diagnostics PROPERTIES TIMEOUT 60 LABELS "unit")

# --- waypoint 3-3 前置：infra 通用位置参数 payload codec。----------------------
# 只链接 bbt::infra_common（模板实现随头提供，非模板实现由库目标提供）。
# HTTP-only 闭包不注册 RPC 测试。
if(NOT BBT_INFRA_HTTP_NET OR BBT_INFRA_RPC_NET)
    add_executable(Test_rpc_payload Test_rpc_payload.cc)
    target_link_libraries(Test_rpc_payload PRIVATE bbt::infra_common)
    target_compile_options(Test_rpc_payload PRIVATE -Wall -Wextra)
    add_test(NAME rpc.payload COMMAND Test_rpc_payload)
    set_tests_properties(rpc.payload PROPERTIES TIMEOUT 60 LABELS "smoke;unit")
endif()


# --- Config 基础配置模块测试（Issue #35）--------------------------------------
# unit：Value 类型化读取/指纹、内存源版本、文件源读取/更新/格式错误（无需调度器）。
# P1-6：随 BBT_INFRA_CONFIG 开关注册。
if((BBT_INFRA_CONFIG OR TARGET bbt_infra_mongo) AND NOT TARGET Boost::boost)
    # 非网络闭包不会由 NetBase 在父目录导入 Boost；兄弟目录的导入也不可见。
    find_package(Boost 1.90 REQUIRED)
endif()
if(BBT_INFRA_CONFIG)
add_executable(Test_config_unit Test_config_unit.cc)
target_link_libraries(Test_config_unit PRIVATE
    bbt::infra_config Boost::boost Threads::Threads)
target_compile_options(Test_config_unit PRIVATE -Wall -Wextra)
add_test(NAME config.unit COMMAND Test_config_unit)
set_tests_properties(config.unit PROPERTIES TIMEOUT 60 LABELS "smoke;unit")

# watch：初始/去重/更新、关闭后不再回调、失败/恢复、Close 停止轮询并释放源。
add_executable(Test_config_watch Test_config_watch.cc)
target_link_libraries(Test_config_watch PRIVATE
    bbt::infra_config Boost::boost Threads::Threads)
target_compile_options(Test_config_watch PRIVATE -Wall -Wextra)
add_test(NAME config.watch COMMAND Test_config_watch)
set_tests_properties(config.watch PROPERTIES TIMEOUT 120 LABELS "unit")
endif()

# --- Mongo 模块测试（Issue #7 + #40 owner/句柄归属）：仅在构建
# bbt_infra_mongo 时注册。单元套件不依赖外部 MongoDB（不可达地址 +
# 驱动超时上界驱动确定性失败路径；worker 并发/容量/多句柄共享经 impl
# 观测钩子核验）；live 套件按 BBT_TEST_MONGO_URI 环境变量驱动真实
# 容器验收，未提供时整件跳过。
if(TARGET bbt_infra_mongo)
    add_executable(Test_mongo_unit Test_mongo_unit.cc)
    target_include_directories(Test_mongo_unit PRIVATE
        ${PROJECT_SOURCE_DIR})
    # mongo::mongocxx_shared 只为 impl 内部头（bbt/infra/mongo/detail/）的 include
    # 路径与符号；测试不直接调 driver API。
    target_link_libraries(Test_mongo_unit PRIVATE
        bbt_infra_mongo bbt::infra_common Boost::boost Threads::Threads
        mongo::mongocxx_shared)
    target_compile_options(Test_mongo_unit PRIVATE -Wall -Wextra)
    add_test(NAME mongo.unit COMMAND Test_mongo_unit)
    set_tests_properties(mongo.unit PROPERTIES TIMEOUT 300 LABELS "unit")

    # 单 worker 独立进程：唯一 Co worker 上的 pulse 在 Close 等待期间仍能推进。
    # 两 worker 进程无法排除「Close 阻塞了另一个 worker」，故固定 BBT_MONGO_TEST_STATIC_THREADS=1
    # 另起进程只跑 setup + 该用例；普通 mongo.unit 中该用例按配置跳过。
    add_test(NAME mongo.close_single_worker
        COMMAND Test_mongo_unit
            --run_test=mongo_unit/t_setup_scheduler:mongo_unit/t_owner_shutdown_single_worker)
    set_tests_properties(mongo.close_single_worker PROPERTIES
        TIMEOUT 120 LABELS "unit"
        ENVIRONMENT "BBT_MONGO_TEST_STATIC_THREADS=1")

    add_executable(Test_mongo_live Test_mongo_live.cc)
    # Issue #34：live 用例需要真实生产状态观测（runtime 的 worker/执行槽计数、
    # MongoCollImpl::Runtime）——读取 bbt/infra/mongo/detail/ 内部头；mongo::mongocxx_shared
    # 只为该内部头的 include 路径与符号，测试不直接调 driver API。仅本目标可见。
    target_include_directories(Test_mongo_live PRIVATE
        ${PROJECT_SOURCE_DIR})
    target_link_libraries(Test_mongo_live PRIVATE
        bbt_infra_mongo bbt::infra_common Boost::boost Threads::Threads
        mongo::bsoncxx_shared mongo::mongocxx_shared)
    target_compile_options(Test_mongo_live PRIVATE -Wall -Wextra)
    add_test(NAME mongo.live COMMAND Test_mongo_live)
    # 与 redis.live 相同：无 BBT_TEST_MONGO_URI 时测试体打印 "skip:" 后
    # return 0，须经 SKIP_REGULAR_EXPRESSION/SKIP_RETURN_CODE 标为真正
    # 的 Skipped，避免无容器环境下冒充「live 已通过」。
    set_tests_properties(mongo.live PROPERTIES
        TIMEOUT 120 LABELS "live"
        SKIP_REGULAR_EXPRESSION "skip:"
        SKIP_RETURN_CODE 77)

    # Session/事务/Change Stream live（新公共入口独立二进制；要求指向
    # replica set 的 BBT_TEST_MONGO_URI，standalone 或未设置时打印 "skip:"
    # 退出，与 mongo.live 同规约）。
    add_executable(Test_mongo_session_live Test_mongo_session_live.cc)
    target_include_directories(Test_mongo_session_live PRIVATE
        ${PROJECT_SOURCE_DIR})
    target_link_libraries(Test_mongo_session_live PRIVATE
        bbt_infra_mongo bbt::infra_common Boost::boost Threads::Threads)
    target_compile_options(Test_mongo_session_live PRIVATE -Wall -Wextra)
    add_test(NAME mongo.session_live COMMAND Test_mongo_session_live)
    set_tests_properties(mongo.session_live PROPERTIES
        TIMEOUT 300 LABELS "live"
        SKIP_REGULAR_EXPRESSION "skip:"
        SKIP_RETURN_CODE 77)

    # 公开 BSON/async 入口的消费示例（examples/mongo_client）：只链接
    # bbt::infra_mongo、只含公开头。真实 CRUD 由 BBT_TEST_MONGO_URI 注入；
    # 未注入时示例打印 "skip:" 并返回 77，与 mongo.live 同规约。注册点必须在
    # include(CTest) 之后（tests/ 由根 CMakeLists 的 BUILD_TESTING 块加入），
    # examples/ 自身处理时 add_test 尚未 enable_testing。
    if(TARGET mongo_client_example)
        add_test(NAME mongo.client.consumer COMMAND mongo_client_example)
        set_tests_properties(mongo.client.consumer PROPERTIES
            TIMEOUT 120 LABELS "live"
            SKIP_REGULAR_EXPRESSION "skip:"
            SKIP_RETURN_CODE 77)
    endif()

    # Mongo 协程接口编译契约：顺序调用直接返回 result<T>；
    # 空 await 标记不由编译器强制。
    # 只做 -fsyntax-only，不需要后端或链接。
    # 探针不链接目标，须显式传入 coroutine 公开头依赖的 Boost 路径；
    # Boost 可以装在编译器默认搜索路径之外。
    file(GENERATE OUTPUT "${CMAKE_CURRENT_BINARY_DIR}/mongo-async-includes.txt"
        CONTENT "${PROJECT_SOURCE_DIR}\n${BBT_COROUTINE_SOURCE_DIR}\n$<JOIN:$<TARGET_PROPERTY:Boost::headers,INTERFACE_INCLUDE_DIRECTORIES>,\n>\n")
    add_test(NAME mongo.async_compile COMMAND ${CMAKE_COMMAND}
        "-DCXX=${CMAKE_CXX_COMPILER}"
        "-DINCLUDES=${CMAKE_CURRENT_BINARY_DIR}/mongo-async-includes.txt"
        "-DSOURCE=${CMAKE_CURRENT_SOURCE_DIR}/mongo_async/AsyncCompile.cc"
        -P "${CMAKE_CURRENT_SOURCE_DIR}/mongo_async/AsyncCompile.cmake")
    set_tests_properties(mongo.async_compile PROPERTIES TIMEOUT 60 LABELS "integration")
endif()

# Config-only Fast still compiles the Watcher close contract without other adapters.
if(TARGET bbt_infra_config)
    add_executable(Test_close_public_surface Test_close_public_surface.cc)
    target_link_libraries(Test_close_public_surface PRIVATE bbt::infra_config)
    if(TARGET bbt_infra_http_net AND TARGET bbt_infra_rpc_net AND TARGET bbt_infra_redis_net AND TARGET bbt_infra_mongo)
        target_link_libraries(Test_close_public_surface PRIVATE bbt::infra_http_net bbt::infra_rpc_net bbt::infra_redis_net bbt::infra_mongo)
        target_compile_definitions(Test_close_public_surface PRIVATE BBT_CLOSE_FULL_SURFACE)
        if(TARGET bbt_infra_mcp_http)
            target_link_libraries(Test_close_public_surface PRIVATE bbt::infra_mcp_http bbt::infra_mcp_stdio)
            target_compile_definitions(Test_close_public_surface PRIVATE BBT_CLOSE_MCP)
        endif()
        if(TARGET bbt_infra_consul)
            target_link_libraries(Test_close_public_surface PRIVATE bbt::infra_consul)
            target_compile_definitions(Test_close_public_surface PRIVATE BBT_CLOSE_CONSUL)
        endif()
    endif()
    add_test(NAME close.public_surface COMMAND Test_close_public_surface)
    set_tests_properties(close.public_surface PROPERTIES LABELS "unit" TIMEOUT 30)
endif()
