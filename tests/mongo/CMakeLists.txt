# Mongo 模块测试（仅在构建 bbt_infra_mongo 时注册）。
if(TARGET bbt_infra_mongo)
    if(NOT TARGET Boost::boost)
        find_package(Boost 1.90 REQUIRED)
    endif()

    add_executable(Test_mongo_unit Test_mongo_unit.cc)
    target_include_directories(Test_mongo_unit PRIVATE ${PROJECT_SOURCE_DIR})
    target_link_libraries(Test_mongo_unit PRIVATE
        bbt_infra_mongo bbt::infra_common Boost::boost Threads::Threads
        mongo::mongocxx_shared)
    target_compile_options(Test_mongo_unit PRIVATE -Wall -Wextra)
    add_test(NAME mongo.unit COMMAND Test_mongo_unit)
    set_tests_properties(mongo.unit PROPERTIES TIMEOUT 300 LABELS "unit")

    add_test(NAME mongo.close_single_worker
        COMMAND Test_mongo_unit
            --run_test=mongo_unit/t_setup_scheduler:mongo_unit/t_owner_shutdown_single_worker)
    set_tests_properties(mongo.close_single_worker PROPERTIES
        TIMEOUT 120 LABELS "unit"
        ENVIRONMENT "BBT_MONGO_TEST_STATIC_THREADS=1")

    add_executable(Test_mongo_live Test_mongo_live.cc)
    target_include_directories(Test_mongo_live PRIVATE ${PROJECT_SOURCE_DIR})
    target_link_libraries(Test_mongo_live PRIVATE
        bbt_infra_mongo bbt::infra_common Boost::boost Threads::Threads
        mongo::bsoncxx_shared mongo::mongocxx_shared)
    target_compile_options(Test_mongo_live PRIVATE -Wall -Wextra)
    add_test(NAME mongo.live COMMAND Test_mongo_live)
    set_tests_properties(mongo.live PROPERTIES
        TIMEOUT 120 LABELS "live"
        SKIP_REGULAR_EXPRESSION "skip:"
        SKIP_RETURN_CODE 77)

    add_executable(Test_mongo_session_live Test_mongo_session_live.cc)
    target_include_directories(Test_mongo_session_live PRIVATE ${PROJECT_SOURCE_DIR})
    target_link_libraries(Test_mongo_session_live PRIVATE
        bbt_infra_mongo bbt::infra_common Boost::boost Threads::Threads)
    target_compile_options(Test_mongo_session_live PRIVATE -Wall -Wextra)
    add_test(NAME mongo.session_live COMMAND Test_mongo_session_live)
    set_tests_properties(mongo.session_live PROPERTIES
        TIMEOUT 300 LABELS "live"
        SKIP_REGULAR_EXPRESSION "skip:"
        SKIP_RETURN_CODE 77)

    if(TARGET mongo_client_example)
        add_test(NAME mongo.client.consumer COMMAND mongo_client_example)
        set_tests_properties(mongo.client.consumer PROPERTIES
            TIMEOUT 120 LABELS "live"
            SKIP_REGULAR_EXPRESSION "skip:"
            SKIP_RETURN_CODE 77)
    endif()

    file(GENERATE OUTPUT "${CMAKE_CURRENT_BINARY_DIR}/mongo-async-includes.txt"
        CONTENT "${PROJECT_SOURCE_DIR}\n${BBT_COROUTINE_SOURCE_DIR}\n$<JOIN:$<TARGET_PROPERTY:Boost::headers,INTERFACE_INCLUDE_DIRECTORIES>,\n>\n")
    add_test(NAME mongo.async_compile COMMAND ${CMAKE_COMMAND}
        "-DCXX=${CMAKE_CXX_COMPILER}"
        "-DINCLUDES=${CMAKE_CURRENT_BINARY_DIR}/mongo-async-includes.txt"
        "-DSOURCE=${CMAKE_CURRENT_SOURCE_DIR}/async/AsyncCompile.cc"
        -P "${CMAKE_CURRENT_SOURCE_DIR}/async/AsyncCompile.cmake")
    set_tests_properties(mongo.async_compile PROPERTIES TIMEOUT 60 LABELS "integration")
endif()
