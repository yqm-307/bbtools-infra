#include <bbt/infra/config/Watch.hpp>

#include <bbt/coroutine/object/CoRuntimeOnly.hpp>

#ifdef BBT_CLOSE_FULL_SURFACE
#include <bbt/infra/http/Client.hpp>
#include <bbt/infra/http/Server.hpp>
#include <bbt/infra/mongo/ChangeStream.hpp>
#include <bbt/infra/mongo/Collection.hpp>
#include <bbt/infra/mongo/Cursor.hpp>
#include <bbt/infra/mongo/MongoClient.hpp>
#include <bbt/infra/mongo/Session.hpp>
#include <bbt/infra/net/TcpConnectionHandle.hpp>
#include <bbt/infra/net/Engine.hpp>
#include <bbt/infra/net/TcpClient.hpp>
#include <bbt/infra/net/TcpServer.hpp>
#include <bbt/infra/net/TlsAcceptor.hpp>
#include <bbt/infra/net/TlsSource.hpp>
#include <bbt/infra/net/detail/TestAccess.hpp>
#include <bbt/infra/redis/CoRedisCli.hpp>
#include <bbt/infra/redis/CoRedisPool.hpp>
#include <bbt/infra/rpc/CoRpcClient.hpp>
#include <bbt/infra/rpc/CoRpcServer.hpp>

#ifdef BBT_CLOSE_MCP
#include <bbt/infra/mcp/McpHttpTransport.hpp>
#include <bbt/infra/mcp/McpServer.hpp>
#include <bbt/infra/mcp/McpStdioTransport.hpp>
#endif
#ifdef BBT_CLOSE_CONSUL
#include <bbt/infra/consul/Client.hpp>
#endif
#endif

#include <memory>
#include <optional>
#include <type_traits>
#include <utility>

namespace {
template <class T, class = void> struct HasRequestClose : std::false_type {};

template <class T>
struct HasRequestClose<T, std::void_t<decltype(std::declval<T&>().RequestClose())>> : std::true_type {};

template <class T, class = void> struct HasWaitStopped : std::false_type {};

template <class T>
struct HasWaitStopped<T, std::void_t<decltype(std::declval<T&>().WaitStopped(bbt::coroutine::Deadline{}))>>
    : std::true_type {};

template <class T, class = void> struct HasCloseImmediate : std::false_type {};

template <class T>
struct HasCloseImmediate<T, std::void_t<decltype(std::declval<T&>().CloseImmediate())>> : std::true_type {};

template <class T, class = void> struct HasShutdown : std::false_type {};

template <class T>
struct HasShutdown<T, std::void_t<decltype(std::declval<T&>().Shutdown(bbt::coroutine::Deadline{}, std::nullopt))>>
    : std::true_type {};

template <class T, class = void> struct HasNoArgShutdown : std::false_type {};

template <class T> struct HasNoArgShutdown<T, std::void_t<decltype(std::declval<T&>().Shutdown())>> : std::true_type {};

template <class T, class = void> struct HasDeadlineShutdown : std::false_type {};

template <class T>
struct HasDeadlineShutdown<T, std::void_t<decltype(std::declval<T&>().Shutdown(bbt::coroutine::Deadline{}))>>
    : std::true_type {};

template <class T, bool SupportsShutdown> constexpr bool SplitClose()
{
    static_assert(!HasCloseImmediate<T>::value);
    static_assert(!HasRequestClose<T>::value && !HasWaitStopped<T>::value);
    static_assert(HasShutdown<T>::value == SupportsShutdown);
    static_assert(HasDeadlineShutdown<T>::value == SupportsShutdown && !HasNoArgShutdown<T>::value);
    static_assert(std::is_same_v<decltype(std::declval<T&>().Close()), bbt::infra::result<void>>);
    return std::is_same_v<decltype(std::declval<T&>().Close(std::nullopt)), bbt::infra::result<void>>;
}

static_assert(SplitClose<bbt::infra::config::Watcher, true>());
static_assert(bbt::coroutine::IsCoRuntimeOnly_v<bbt::infra::config::Watcher>);
static_assert(bbt::coroutine::HasCoDomainRestriction_v<std::shared_ptr<bbt::infra::config::Watcher>>);

#ifdef BBT_CLOSE_FULL_SURFACE
template <class T, class = void> struct HasClose : std::false_type {};

template <class T> struct HasClose<T, std::void_t<decltype(std::declval<T&>().Close())>> : std::true_type {};

template <class T, class = void> struct HasRelease : std::false_type {};

template <class T> struct HasRelease<T, std::void_t<decltype(std::declval<T&>().IsReleased())>> : std::true_type {};

template <class T, class = void> struct HasListenerStop : std::false_type {};

template <class T>
struct HasListenerStop<T, std::void_t<decltype(std::declval<T&>().AcceptingStopped())>> : std::true_type {};

template <class T, class = void> struct HasWaitClosed : std::false_type {};

template <class T> struct HasWaitClosed<T, std::void_t<decltype(std::declval<T&>().WaitClosed())>> : std::true_type {};

template <class T, class = void> struct HasObserveClosed : std::false_type {};

template <class T>
struct HasObserveClosed<T, std::void_t<decltype(std::declval<T&>().ObserveClosed())>> : std::true_type {};

template <class T, class = void> struct HasReleasedField : std::false_type {};

template <class T> struct HasReleasedField<T, std::void_t<decltype(std::declval<T&>().released)>> : std::true_type {};

static_assert(SplitClose<bbt::infra::http::Client, true>());
static_assert(SplitClose<bbt::infra::http::Server, true>());
static_assert(bbt::coroutine::IsCoRuntimeOnly_v<bbt::infra::http::Client>);
static_assert(bbt::coroutine::IsCoRuntimeOnly_v<bbt::infra::http::Server>);
static_assert(!bbt::coroutine::IsCoRuntimeOnly_v<bbt::infra::http::ResponseBody>);
static_assert(SplitClose<bbt::infra::rpc::CoRpcClient, true>());
static_assert(SplitClose<bbt::infra::rpc::CoRpcServer, true>());
static_assert(bbt::coroutine::IsCoRuntimeOnly_v<bbt::infra::rpc::CoRpcClient>);
static_assert(bbt::coroutine::IsCoRuntimeOnly_v<bbt::infra::rpc::CoRpcServer>);
static_assert(bbt::coroutine::HasCoDomainRestriction_v<std::shared_ptr<bbt::infra::rpc::CoRpcClient>>);
static_assert(bbt::coroutine::HasCoDomainRestriction_v<std::shared_ptr<bbt::infra::rpc::CoRpcServer>>);
static_assert(SplitClose<bbt::infra::redis::IRedisCli, false>());
static_assert(SplitClose<bbt::infra::redis::CoRedisCli, false>());
static_assert(SplitClose<bbt::infra::redis::CoRedisPool, true>());
static_assert(SplitClose<bbt::infra::redis::RedisSession, true>());
static_assert(SplitClose<bbt::infra::redis::RedisSubscription, true>());
static_assert(SplitClose<bbt::infra::redis::RedisPipeline, false>());
static_assert(SplitClose<bbt::infra::redis::RedisTransaction, false>());
static_assert(SplitClose<bbt::infra::mongo::MongoClient, true>());
static_assert(SplitClose<bbt::infra::mongo::Cursor, false>());
static_assert(SplitClose<bbt::infra::mongo::Session, false>());
static_assert(SplitClose<bbt::infra::mongo::ChangeStream, false>());
static_assert(!HasShutdown<bbt::infra::mongo::Collection>::value);
static_assert(std::is_same_v<decltype(std::declval<bbt::infra::mongo::Collection&>().Close()), void>);
static_assert(noexcept(std::declval<bbt::infra::mongo::Collection&>().Close()));
namespace net = bbt::infra::net;

template <class T> constexpr bool NoDrain()
{
    return !HasShutdown<T>::value && !HasDeadlineShutdown<T>::value && !HasNoArgShutdown<T>::value
           && !HasRelease<T>::value && !HasListenerStop<T>::value && !HasWaitClosed<T>::value
           && !HasObserveClosed<T>::value;
}

template <class T> constexpr bool NetConnectionClose()
{
    static_assert(NoDrain<T>());
    static_assert(std::is_same_v<decltype(std::declval<T&>().Close()), std::error_code>);
    return std::is_same_v<decltype(std::declval<T&>().Close(std::error_code{})), std::error_code>;
}

template <class T> constexpr bool NetAcceptorClose()
{
    static_assert(NoDrain<T>());
    static_assert(std::is_same_v<decltype(std::declval<T&>().Close()), void>);
    return noexcept(std::declval<T&>().Close());
}

static_assert(NetConnectionClose<net::Connection>());
static_assert(NetConnectionClose<net::IConnection>());
static_assert(NetConnectionClose<net::TcpConnectionHandle>());
static_assert(!HasReleasedField<net::ConnectionStatus>::value);
static_assert(NetAcceptorClose<net::IAcceptor>());
static_assert(NetAcceptorClose<net::TcpServer>());
static_assert(NetAcceptorClose<net::TlsAcceptor>());
static_assert(NoDrain<net::ISource>() && !HasClose<net::ISource>::value);
static_assert(NoDrain<net::TcpClient>() && !HasClose<net::TcpClient>::value);
static_assert(NoDrain<net::TlsSource>() && !HasClose<net::TlsSource>::value);
static_assert(std::is_same_v<decltype(&net::Engine::Close), std::error_code (net::Engine::*)() noexcept>);
static_assert(std::is_same_v<decltype(&net::Engine::Shutdown), void (net::Engine::*)() noexcept>);
static_assert(!HasListenerStop<net::Engine>::value);
#ifdef BBT_CLOSE_MCP
static_assert(SplitClose<bbt::infra::mcp::McpHttpTransport, true>());
static_assert(bbt::coroutine::IsCoRuntimeOnly_v<bbt::infra::mcp::McpHttpTransport>);
static_assert(SplitClose<bbt::infra::mcp::McpStdioTransport, true>());
static_assert(!HasShutdown<bbt::infra::mcp::McpServer>::value);
static_assert(std::is_same_v<decltype(std::declval<bbt::infra::mcp::McpServer&>().Close()), void>);
static_assert(noexcept(std::declval<bbt::infra::mcp::McpServer&>().Close()));
#endif
#ifdef BBT_CLOSE_CONSUL
static_assert(SplitClose<bbt::infra::consul::Client, true>());
static_assert(bbt::coroutine::IsCoRuntimeOnly_v<bbt::infra::consul::Client>);
static_assert(bbt::coroutine::HasCoDomainRestriction_v<std::shared_ptr<bbt::infra::consul::Client>>);
#endif
#endif
// clang-format off
}
// clang-format on

int main()
{
#ifdef BBT_CLOSE_FULL_SURFACE
    const auto connection = bbt::infra::net::ConnectionTestAccess::Make(1, 4096, 4096, 1, nullptr);
    return connection->Close() ? 1 : 0;
#endif
}
