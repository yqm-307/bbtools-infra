# Manual live test: the per-run driver owns the external fixtures; no CTest entry.
foreach(module IN ITEMS net http_net rpc_net redis_net mongo config)
    if(NOT TARGET bbt::infra_${module})
        message(FATAL_ERROR "BBT_INFRA_MIXED_SOAK requires bbt::infra_${module}")
    endif()
endforeach()
# OpenSSL::SSL is private to bbt/infra/net; that target already requires TLS.
if(NOT BBT_COROUTINE_PINNED_SHA)
    message(FATAL_ERROR "BBT_INFRA_MIXED_SOAK requires the repository Coroutine pin")
endif()
add_executable(Test_infra_mixed_soak Main.cc)
target_link_options(Test_infra_mixed_soak PRIVATE -Wl,--wrap=sendmsg)
target_link_libraries(Test_infra_mixed_soak PRIVATE bbt::infra_net bbt::infra_http_net
    bbt::infra_rpc_net bbt::infra_redis_net bbt::infra_mongo bbt::infra_config)
target_compile_options(Test_infra_mixed_soak PRIVATE -Wall -Wextra)