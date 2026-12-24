# Config 动态配置模块（只依赖 bbt::infra_common，协程域轮询 watch）。
if(BBT_INFRA_CONFIG)
    find_package(Threads REQUIRED)

    add_library(bbt_infra_config STATIC
        MemorySource.cc
        FileSource.cc
        Watch.cc
        Value.cc
        Snapshot.cc)
    add_library(bbt::infra_config ALIAS bbt_infra_config)

    target_include_directories(bbt_infra_config PUBLIC
        "$<BUILD_INTERFACE:${PROJECT_SOURCE_DIR}>")
    target_compile_features(bbt_infra_config PUBLIC cxx_std_17)
    target_link_libraries(bbt_infra_config
        PUBLIC bbt::infra_common
        PRIVATE Threads::Threads)
    if(NOT MSVC)
        target_compile_options(bbt_infra_config PRIVATE -Wall -Wextra)
    endif()
    bbt_share_module(bbt_infra_config FULL)

    bbt_add_header_selfcheck(
        TARGET bbt_infra_config_header_selfcheck
        LINK_TARGET bbt::infra_config
        PREFIX "bbt/infra/config"
        HEADERS config.hpp Value.hpp Snapshot.hpp interface/ISource.hpp
                MemorySource.hpp FileSource.hpp Watch.hpp)
endif()
