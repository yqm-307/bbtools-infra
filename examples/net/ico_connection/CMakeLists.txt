# 同一 Engine 双端回环，消费公开 IConnection 接口。
add_executable(Example_ico_connection main.cc ../LoopbackHost.cc)
target_link_libraries(Example_ico_connection PRIVATE bbt::infra_net Threads::Threads)
if(NOT MSVC)
    target_compile_options(Example_ico_connection PRIVATE -Wall -Wextra)
endif()

if(BUILD_TESTING)
    add_test(NAME example_ico_connection_roundtrip COMMAND Example_ico_connection)
    set_tests_properties(example_ico_connection_roundtrip PROPERTIES TIMEOUT 60
        LABELS "integration")
endif()
