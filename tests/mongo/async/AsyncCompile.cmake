# Mongo 编译契约：顺序调用直接返回 result<T>。
# 不检查空宏 bbt_co_await 是否存在。不链接、不运行，只做 -fsyntax-only。
file(STRINGS "${INCLUDES}" _includes)
set(_flags -std=c++17 -fsyntax-only)
foreach(_include IN LISTS _includes)
    if(NOT _include STREQUAL "")
        list(APPEND _flags "-I${_include}")
    endif()
endforeach()
execute_process(COMMAND "${CXX}" ${_flags} "${SOURCE}" RESULT_VARIABLE _positive
    OUTPUT_VARIABLE _out ERROR_VARIABLE _error)
if(NOT _positive EQUAL 0)
    message(FATAL_ERROR "mongo async 正例编译失败: ${_out}${_error}")
endif()
message(STATUS "mongo async 正例编译通过：顺序调用直接得到 result<T>")
