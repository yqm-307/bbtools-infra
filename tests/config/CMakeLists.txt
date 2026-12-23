# Config 动态配置模块测试（随 BBT_INFRA_CONFIG 开关注册）。
if(BBT_INFRA_CONFIG AND NOT WIN32)
    if(NOT TARGET Boost::boost)
        find_package(Boost 1.90 REQUIRED)
    endif()

    add_executable(Test_config_unit Test_config_unit.cc)
    target_link_libraries(Test_config_unit PRIVATE
        bbt::infra_config Boost::boost Threads::Threads)
    target_compile_options(Test_config_unit PRIVATE -Wall -Wextra)
    add_test(NAME config.unit COMMAND Test_config_unit)
    set_tests_properties(config.unit PROPERTIES TIMEOUT 60 LABELS "smoke;unit")

    add_executable(Test_config_watch Test_config_watch.cc)
    target_link_libraries(Test_config_watch PRIVATE
        bbt::infra_config Boost::boost Threads::Threads)
    target_compile_options(Test_config_watch PRIVATE -Wall -Wextra)
    add_test(NAME config.watch COMMAND Test_config_watch)
    set_tests_properties(config.watch PROPERTIES TIMEOUT 120 LABELS "unit")
endif()
