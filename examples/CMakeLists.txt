# examples/：每个示例一个目录，附 README（演示什么、怎么跑、期望输出）。
# 独立 CMake 消费验证工程统一放在 examples/consumers/，不由默认构建接入。
find_package(Threads REQUIRED)

if(BBT_INFRA_CONFIG)
    add_subdirectory(config)
endif()

if(TARGET bbt::infra_mongo)
    add_subdirectory(mongo)
endif()

if(TARGET bbt::infra_net)
    add_subdirectory(net/co_service)
    add_subdirectory(net/ico_connection)
endif()

if(_bbt_shared)
    add_subdirectory(consumers/shared)
endif()

# http/redis/rpc/mcp 示例由各自模块 CMakeLists.txt 挂接，不在此重复注册。
