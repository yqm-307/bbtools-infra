# 双向 RPC 会话唯一消费目标；protobuf 生成物不进入公开头。
add_library(bbt_infra_rpc_net STATIC
    Response.cc
    SessionCodec.cc
    detail/SessionFrameDecoder.cc
    detail/Session.cc
    Client.cc
    Server.cc
    Hooks.cc
    Options.cc
    detail/RpcSession.cc
    detail/Handshake.cc
    detail/Inbound.cc
    detail/AdmissionImpl.cc
    detail/SessionTestAccess.cc
    detail/SessionHooks.cc
    detail/SessionState.cc
    detail/SessionOwner.cc
    detail/Tcp.cc)
add_library(bbt::infra_rpc_net ALIAS bbt_infra_rpc_net)
target_include_directories(bbt_infra_rpc_net
    PUBLIC "$<BUILD_INTERFACE:${PROJECT_SOURCE_DIR}>")
target_compile_features(bbt_infra_rpc_net PUBLIC cxx_std_17)
target_link_libraries(bbt_infra_rpc_net
    PUBLIC bbt::infra_common bbt::infra_net
    PRIVATE bbt_infra_rpc_proto)
if(NOT MSVC)
    target_compile_options(bbt_infra_rpc_net PRIVATE -Wall -Wextra -Wpedantic)
endif()
bbt_share_module(bbt_infra_rpc_net BASE)

set(_rpc_headers rpc.hpp Client.hpp Server.hpp Request.hpp Response.hpp Options.hpp
    Stats.hpp SessionCodec.hpp Admission.hpp Hooks.hpp)
bbt_add_header_selfcheck(
    TARGET bbt_infra_rpc_net_header_selfcheck
    LINK_TARGET bbt::infra_rpc_net
    PREFIX "bbt/infra/rpc"
    HEADERS ${_rpc_headers})

# net/Address.hpp 是公开监听地址的纯值类型；其它物理栈头不得泄漏。
set(_rpc_leak_check "${CMAKE_CURRENT_BINARY_DIR}/rpc_public_header_leak_check.cmake")
file(WRITE "${_rpc_leak_check}"
    "foreach(_hdr ${_rpc_headers})\n"
    "    file(READ \"${CMAKE_CURRENT_SOURCE_DIR}/\${_hdr}\" _content)\n"
    "    string(REGEX REPLACE \"#include[^\\n]*infra/net/Address[.]hpp\" \"\" _content \"\${_content}\")\n"
    "    if(_content MATCHES \"#include[^\\n]*infra/http/|#include[^\\n]*infra/net/|#include[^\\n]*[.]pb[.]h|google::protobuf|boost::beast|boost::asio|beast::|asio::\")\n"
    "        message(FATAL_ERROR \"rpc public header \${_hdr} leaks HTTP/net/protobuf types\")\n"
    "    endif()\n"
    "endforeach()\n")
add_custom_target(bbt_infra_rpc_public_header_leak_check ALL
    COMMAND "${CMAKE_COMMAND}" -P "${_rpc_leak_check}"
    COMMENT "rpc public headers: no HTTP/net/protobuf type leakage")

if(BUILD_TESTING AND NOT WIN32)
    target_compile_definitions(bbt_infra_rpc_net PRIVATE BBT_INFRA_RPC_TEST_ATTEMPT_BARRIER)
    add_subdirectory("${PROJECT_SOURCE_DIR}/tests/rpc" rpc_net_tests)
    add_subdirectory("${PROJECT_SOURCE_DIR}/examples/rpc" rpc_net_examples)
endif()
