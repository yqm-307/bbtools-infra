find_package(OpenSSL 1.1.1 REQUIRED COMPONENTS SSL)
add_library(bbt_infra_net STATIC
    CoObject.cc Address.cc NativeSocket.cc detail/SocketSystem.cc LoadBalancing.cc
    Connection.cc TcpConnectionHandle.cc TcpClient.cc TcpServer.cc detail/CoInternal.cc detail/EngineSupport.cc
    Engine.cc detail/EngineState.cc detail/Reactor.cc
    detail/EngineTestAccess.cc detail/ReactorDriver.cc detail/DriverBinder.cc detail/OptionsNormalize.cc
    detail/TestAccess.cc detail/TestHooks.cc
    Buffer.cc Error.cc NetError.cc IConnection.cc detail/SourceAddrHash.cc
    detail/EventRingBuffer.cc detail/OutboundQueue.cc
    detail/ReceiveRing.cc detail/WaitSet.cc detail/TlsConnectionHandle.cc)
add_library(bbt::infra_net ALIAS bbt_infra_net)
target_include_directories(bbt_infra_net PUBLIC
    "$<BUILD_INTERFACE:${PROJECT_SOURCE_DIR}>")
target_compile_features(bbt_infra_net PUBLIC cxx_std_17)
target_link_libraries(bbt_infra_net PUBLIC bbt_coroutine bbt::infra_common PRIVATE Boost::headers OpenSSL::SSL)
if(WIN32)
    target_compile_definitions(bbt_infra_net PRIVATE NOMINMAX WIN32_LEAN_AND_MEAN _WIN32_WINNT=0x0A00)
    target_link_libraries(bbt_infra_net PRIVATE ws2_32)
else()
    target_compile_options(bbt_infra_net PRIVATE -Wall -Wextra -Wpedantic)
endif()
bbt_share_module(bbt_infra_net BASE)

# 白名单单头 C++17 自检；detail/* 与 Udp.hpp（显式 #error 拒绝入口）不列入。
bbt_add_header_selfcheck(
    TARGET bbt_infra_net_header_selfcheck
    LINK_TARGET bbt::infra_net
    PREFIX "bbt/infra/net"
    HEADERS net.hpp Annotations.hpp interface/ICoObject.hpp CoObject.hpp Address.hpp
            NativeSocket.hpp Options.hpp LoadBalancing.hpp Types.hpp Connection.hpp
            RawHandler.hpp Engine.hpp Error.hpp NetError.hpp Buffer.hpp
            interface/IConnection.hpp TcpConnectionHandle.hpp RoleDomain.hpp
            interface/ISource.hpp interface/IAcceptor.hpp TcpClient.hpp
            TcpServer.hpp TlsSource.hpp TlsAcceptor.hpp)

bbt_add_header_selfcheck(
    TARGET bbt_infra_export_header_selfcheck
    LINK_TARGET bbt::infra_net
    PREFIX "bbt/infra"
    HEADERS Export.hpp)

# 额外核验 TLS 角色头未泄漏 OpenSSL 头与基础类型契约。
foreach(_tls_hdr IN ITEMS TlsSource.hpp TlsAcceptor.hpp)
    set(_tls_tu "${CMAKE_CURRENT_BINARY_DIR}/header_selfcheck_bbt_infra_net_header_selfcheck/${_tls_hdr}.cc")
    file(APPEND "${_tls_tu}" [=[
#if defined(OPENSSL_SSL_H) || defined(OPENSSL_TYPES_H) || defined(HEADER_SSL_H) || defined(HEADER_OPENSSL_TYPES_H)
#error TLS role headers must keep OpenSSL private
#endif
#include <type_traits>
using namespace bbt::infra::net;
]=])
    if(_tls_hdr STREQUAL "TlsSource.hpp")
        file(APPEND "${_tls_tu}" [=[
static_assert(std::is_base_of_v<ISource, TlsSource>);
static_assert(std::is_same_v<decltype(TlsClientOptions::certificate_chain_file), std::string>);
static_assert(std::is_same_v<decltype(TlsClientOptions::private_key_file), std::string>);
]=])
    else()
        file(APPEND "${_tls_tu}" [=[
static_assert(std::is_base_of_v<IAcceptor, TlsAcceptor>);
static_assert(std::is_same_v<decltype(TlsServerOptions::client_ca_file), std::string>);
]=])
    endif()
endforeach()
