#include <bbt/infra/CloseOptions.hpp>
#include <bbt/infra/config/Watch.hpp>
#include <bbt/infra/http/Client.hpp>
#include <bbt/infra/http/Server.hpp>
#include <bbt/infra/mongo/ChangeStream.hpp>
#include <bbt/infra/mongo/Collection.hpp>
#include <bbt/infra/mongo/Cursor.hpp>
#include <bbt/infra/mongo/MongoClient.hpp>
#include <bbt/infra/mongo/Session.hpp>
#include <bbt/infra/net/TcpConnectionHandle.hpp>
#include <bbt/infra/net/Engine.hpp>
#include <bbt/infra/net/detail/TestAccess.hpp>
#include <bbt/infra/redis/CoRedisCli.hpp>
#include <bbt/infra/redis/CoRedisPool.hpp>
#include <bbt/infra/rpc/CoRpcClient.hpp>
#include <bbt/infra/rpc/CoRpcServer.hpp>

#include <type_traits>
#include <utility>

#ifdef BBT_CLOSE_MCP
#include <bbt/infra/mcp/McpHttpTransport.hpp>
#include <bbt/infra/mcp/McpServer.hpp>
#include <bbt/infra/mcp/McpStdioTransport.hpp>
#endif
#ifdef BBT_CLOSE_CONSUL
#include <bbt/infra/consul/Client.hpp>
#endif

namespace {
template <class T, class = void> struct HasRequestClose : std::false_type {};

template <class T>
struct HasRequestClose<T, std::void_t<decltype(std::declval<T&>().RequestClose())>> : std::true_type {};

template <class T, class = void> struct HasWaitStopped : std::false_type {};

template <class T>
struct HasWaitStopped<T, std::void_t<decltype(std::declval<T&>().WaitStopped(bbt::coroutine::Deadline{}))>>
    : std::true_type {};

template <class T> constexpr bool LegacyClose()
{
    static_assert(!HasRequestClose<T>::value, "RequestClose must not be public");
    static_assert(!HasWaitStopped<T>::value, "WaitStopped must not be public");
    using CloseResult = decltype(std::declval<T&>().Close(bbt::infra::CloseOptions{}));
    return !std::is_void_v<CloseResult>;
}

template <class T, class = void> struct HasOptionsClose : std::false_type {};

template <class T>
struct HasOptionsClose<T, std::void_t<decltype(std::declval<T&>().Close(bbt::infra::CloseOptions{}))>>
    : std::true_type {};

template <class T, class = void> struct HasCloseImmediate : std::false_type {};

template <class T>
struct HasCloseImmediate<T, std::void_t<decltype(std::declval<T&>().CloseImmediate())>> : std::true_type {};

template <class T, class = void> struct HasShutdown : std::false_type {};

template <class T>
struct HasShutdown<T, std::void_t<decltype(std::declval<T&>().Shutdown(bbt::coroutine::Deadline{}, std::nullopt))>>
    : std::true_type {};

template <class T, bool SupportsShutdown> constexpr bool SplitClose()
{
    static_assert(!HasOptionsClose<T>::value && !HasCloseImmediate<T>::value);
    static_assert(!HasRequestClose<T>::value && !HasWaitStopped<T>::value);
    static_assert(HasShutdown<T>::value == SupportsShutdown);
    static_assert(std::is_same_v<decltype(std::declval<T&>().Close()), bbt::infra::result<void>>);
    return std::is_same_v<decltype(std::declval<T&>().Close(std::nullopt)), bbt::infra::result<void>>;
}

static_assert(SplitClose<bbt::infra::http::Client, true>());
static_assert(SplitClose<bbt::infra::http::Server, true>());
static_assert(SplitClose<bbt::infra::rpc::CoRpcClient, true>());
static_assert(SplitClose<bbt::infra::rpc::CoRpcServer, true>());
static_assert(SplitClose<bbt::infra::redis::IRedisCli, false>());
static_assert(SplitClose<bbt::infra::redis::CoRedisCli, false>());
static_assert(SplitClose<bbt::infra::redis::CoRedisPool, true>());
static_assert(SplitClose<bbt::infra::redis::RedisSession, true>());
static_assert(SplitClose<bbt::infra::redis::RedisSubscription, true>());
static_assert(SplitClose<bbt::infra::redis::RedisPipeline, false>());
static_assert(SplitClose<bbt::infra::redis::RedisTransaction, false>());
static_assert(SplitClose<bbt::infra::config::Watcher, true>());
static_assert(SplitClose<bbt::infra::mongo::MongoClient, true>());
static_assert(SplitClose<bbt::infra::mongo::Cursor, false>());
static_assert(SplitClose<bbt::infra::mongo::Session, false>());
static_assert(SplitClose<bbt::infra::mongo::ChangeStream, false>());
static_assert(!HasShutdown<bbt::infra::mongo::Collection>::value);
static_assert(std::is_same_v<decltype(std::declval<bbt::infra::mongo::Collection&>().Close()), void>);
static_assert(noexcept(std::declval<bbt::infra::mongo::Collection&>().Close()));
static_assert(LegacyClose<bbt::infra::net::Connection>());
static_assert(LegacyClose<bbt::infra::net::IConnection>());
static_assert(LegacyClose<bbt::infra::net::Engine>());
#ifdef BBT_CLOSE_MCP
static_assert(SplitClose<bbt::infra::mcp::McpHttpTransport, true>());
static_assert(SplitClose<bbt::infra::mcp::McpStdioTransport, true>());
static_assert(!HasShutdown<bbt::infra::mcp::McpServer>::value);
static_assert(std::is_same_v<decltype(std::declval<bbt::infra::mcp::McpServer&>().Close()), void>);
static_assert(noexcept(std::declval<bbt::infra::mcp::McpServer&>().Close()));
#endif
#ifdef BBT_CLOSE_CONSUL
static_assert(SplitClose<bbt::infra::consul::Client, true>());
#endif
// clang-format off
}
// clang-format on

int main()
{
    const auto connection = bbt::infra::net::ConnectionTestAccess::Make(1, 4096, 4096, 1, nullptr);
    bbt::infra::CloseOptions release;
    release.wait_release = true;
    if (connection->Close(release) != std::make_error_code(std::errc::invalid_argument))
        return 1;
    release.deadline = std::chrono::steady_clock::now();
    if (connection->Close(release) != std::make_error_code(std::errc::operation_not_permitted))
        return 2;

    /**
     * 默认 Immediate 必须能在没有运行时、也没有受管协程的进程里直接使用。
     */
    return connection->Close() ? 3 : 0;
}
