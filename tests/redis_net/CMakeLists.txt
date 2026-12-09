add_executable(Test_redis_net_tls Test_redis_net_tls.cc)
target_link_libraries(Test_redis_net_tls PRIVATE bbt::infra_redis_net bbt_infra_tls_test_support)
add_test(NAME redis.net.tls_roundtrip COMMAND Test_redis_net_tls)
set_tests_properties(redis.net.tls_roundtrip PROPERTIES TIMEOUT 20 LABELS "unit;tls")

add_executable(Test_redis_net_contract Test_redis_net_contract.cc)
# The sibling net directories' PRIVATE OpenSSL imports are not visible here.
find_package(OpenSSL 1.1.1 REQUIRED COMPONENTS SSL)
target_link_libraries(Test_redis_net_contract PRIVATE bbt::infra_redis_net hiredis::hiredis OpenSSL::SSL)
target_compile_options(Test_redis_net_contract PRIVATE -Wall -Wextra -Wpedantic)
# 仅测试可执行文件观察 hiredis reader 寿命/分帧和注入 Feed 失败；无公共测试 API。
target_link_options(Test_redis_net_contract PRIVATE
    -Wl,--wrap=redisReaderCreate -Wl,--wrap=redisReaderFree
    -Wl,--wrap=redisReaderGetReply -Wl,--wrap=redisReaderFeed
    -Wl,--wrap=sendmsg)
foreach(_case connect_failure_owned seal_during_connect_start close_invalidates_immediately close_idempotent
        close_during_connect close_pending_command_once handle_destroy_late_callback
        shared_engine_isolation host_drain_no_residue set_get_remote_error
        fragmented_reply unknown_disconnect framing_and_faults operation_settlement
        pool_connect pool_basic_commands pool_concurrent pool_overloaded pool_close pool_close_undelivered_dial
        pool_stages pool_wait_exits pool_wait_windows pool_repair_waiter pool_connect_rollback
        session_single_lease session_pool_handoff session_retire_and_repair session_pipeline_wire
        raw_session_execute typed_family_live typed_family_settlement typed_family_blocking
        resp3_values resp3_negotiation_failure resp3_push_interleaving resp3_parser_limits
        pubsub_settlement pubsub_ack pubsub_cancel pubsub_cancel_read pubsub_overflow pubsub_overflow_after_reply
        pubsub_close pubsub_close_pending pubsub_live
        transaction_normal transaction_watch_abort transaction_item_error transaction_discard transaction_dirty_lease
        transaction_exec_disconnect transaction_exec_timeout transaction_exec_cancel transaction_exec_close
        set_options_contract expire_ttl_contract incr_family_contract hash_contract
        handshake_auth_select pool_new_commands pool_handshake_auth hgetall_protocol_faults
        close_during_handshake lazy_command_argument_ownership close_options
        session_select_no_cross_borrow session_auth_no_cross_borrow
        pipeline_framing_break_zero_write pipeline_truncated_write_items pipeline_close_options_admission
        resp3_typed_live resp3_attribute_projection)
    add_test(NAME redis.net.${_case} COMMAND Test_redis_net_contract ${_case})
    set_tests_properties(redis.net.${_case} PROPERTIES TIMEOUT 30 LABELS "unit")
endforeach()

add_executable(Test_redis_resp2 Test_redis_resp2.cc)
target_link_libraries(Test_redis_resp2 PRIVATE bbt::infra_redis_net hiredis::hiredis)
target_compile_options(Test_redis_resp2 PRIVATE -Wall -Wextra -Wpedantic)
add_test(NAME redis.net.resp2_decode COMMAND Test_redis_resp2)
set_tests_properties(redis.net.resp2_decode PROPERTIES TIMEOUT 30 LABELS "unit")

file(GENERATE OUTPUT "${CMAKE_CURRENT_BINARY_DIR}/async-includes.txt"
    CONTENT "$<JOIN:$<TARGET_PROPERTY:Test_redis_net_contract,INCLUDE_DIRECTORIES>,\n>\n")
add_test(NAME redis.net.async_compile COMMAND ${CMAKE_COMMAND}
    "-DCXX=${CMAKE_CXX_COMPILER}"
    "-DINCLUDES=${CMAKE_CURRENT_BINARY_DIR}/async-includes.txt"
    "-DSOURCE=${CMAKE_CURRENT_SOURCE_DIR}/AsyncCompile.cc"
    -P "${CMAKE_CURRENT_SOURCE_DIR}/AsyncCompile.cmake")
set_tests_properties(redis.net.async_compile PROPERTIES TIMEOUT 60 LABELS "integration")

set_tests_properties(redis.net.fragmented_reply redis.net.close_pending_command_once redis.net.connect_failure_owned PROPERTIES LABELS "smoke;unit")

# 需要真实 Redis 的用例归 live；PR 的 unit 代表项使用独占原始对端。
set_tests_properties(redis.net.transaction_normal redis.net.transaction_watch_abort redis.net.transaction_item_error
    redis.net.transaction_discard redis.net.transaction_dirty_lease PROPERTIES LABELS "live")
set_tests_properties(redis.net.set_get_remote_error redis.net.close_invalidates_immediately redis.net.close_during_connect redis.net.framing_and_faults redis.net.close_idempotent redis.net.shared_engine_isolation redis.net.host_drain_no_residue redis.net.pool_connect redis.net.pool_basic_commands redis.net.pool_concurrent redis.net.pool_overloaded redis.net.pool_close redis.net.set_options_contract redis.net.expire_ttl_contract redis.net.incr_family_contract redis.net.hash_contract redis.net.handshake_auth_select redis.net.pool_new_commands redis.net.pool_handshake_auth PROPERTIES LABELS "live")

set_tests_properties(redis.net.typed_family_live redis.net.pubsub_live PROPERTIES LABELS "live")
set_tests_properties(redis.net.session_select_no_cross_borrow redis.net.session_auth_no_cross_borrow
    redis.net.resp3_typed_live PROPERTIES LABELS "live")

add_test(NAME redis.net.pool_options_legacy_compile COMMAND ${CMAKE_COMMAND}
    "-DCXX=${CMAKE_CXX_COMPILER}"
    "-DINCLUDES=${CMAKE_CURRENT_BINARY_DIR}/async-includes.txt"
    "-DSOURCE=${CMAKE_CURRENT_SOURCE_DIR}/PoolOptionsLegacyCompile.cc"
    -P "${CMAKE_CURRENT_SOURCE_DIR}/PoolOptionsLegacyCompile.cmake")
set_tests_properties(redis.net.pool_options_legacy_compile PROPERTIES TIMEOUT 60 LABELS "unit")

find_program(BBT_SENTINEL_BASH_EXECUTABLE NAMES bash REQUIRED)
add_test(NAME redis.net.sentinel_topology COMMAND "${BBT_SENTINEL_BASH_EXECUTABLE}"
    "${CMAKE_CURRENT_SOURCE_DIR}/run-sentinel-case.sh" "" "${CMAKE_CURRENT_BINARY_DIR}" "$<TARGET_FILE:Test_redis_net_contract>" sentinel_topology)
add_test(NAME redis.net.sentinel_discovery_failure COMMAND "${BBT_SENTINEL_BASH_EXECUTABLE}"
    "${CMAKE_CURRENT_SOURCE_DIR}/run-sentinel-case.sh" "" "${CMAKE_CURRENT_BINARY_DIR}" "$<TARGET_FILE:Test_redis_net_contract>" sentinel_discovery_failure)
set_tests_properties(redis.net.sentinel_topology redis.net.sentinel_discovery_failure PROPERTIES TIMEOUT 30 LABELS "live;sentinel")
add_test(NAME redis.net.sentinel_stale_handoff COMMAND Test_redis_net_contract sentinel_stale_handoff)
set_tests_properties(redis.net.sentinel_stale_handoff PROPERTIES TIMEOUT 30 LABELS "unit;sentinel")

find_program(BBT_OPENSSL_TEST_EXECUTABLE NAMES openssl REQUIRED)
foreach(_case valid_sni ip_san bad_ca bad_hostname client_auth client_untrusted client_missing invalid_config
        timeout cancel close pool_repair redaction partial_write key_update)
    add_test(NAME redis.net.tls_${_case} COMMAND "${BBT_SENTINEL_BASH_EXECUTABLE}"
        "${CMAKE_CURRENT_SOURCE_DIR}/run-tls-case.sh" "${BBT_OPENSSL_TEST_EXECUTABLE}"
        "${CMAKE_CURRENT_BINARY_DIR}" $<TARGET_FILE:Test_redis_net_contract> tls_${_case})
    set_tests_properties(redis.net.tls_${_case} PROPERTIES TIMEOUT 30 LABELS "unit;tls")
endforeach()
add_test(NAME redis.net.tls_live COMMAND "${BBT_SENTINEL_BASH_EXECUTABLE}"
    "${CMAKE_CURRENT_SOURCE_DIR}/run-tls-case.sh" "${BBT_OPENSSL_TEST_EXECUTABLE}"
    "${CMAKE_CURRENT_BINARY_DIR}" $<TARGET_FILE:Test_redis_net_contract> tls_live redis-server redis-cli python3)
set_tests_properties(redis.net.tls_live PROPERTIES TIMEOUT 30 LABELS "live;tls")
