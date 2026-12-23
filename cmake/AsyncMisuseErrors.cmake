# 非 void 函数须返回值；丢弃 [[nodiscard]] 延迟操作须报错。
# 挂起标记不由这两个编译诊断检查，也不检查协程上下文。
# 必须在 bbtools-coroutine 接入之后 include：directory 级 COMPILE_OPTIONS 只作用于
# 之后创建的目标，不改变被 pin 的上游源码。依据见 bbtools-coroutine 的
# bbt/coroutine/syntax/Async.hpp 宏处注释。
if(MSVC)
    add_compile_options(/we4715 /we4834 /utf-8)
else()
    add_compile_options(-Werror=return-type -Werror=unused-result)
endif()
