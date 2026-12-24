/**
 * @file Client.hpp
 * @brief 原生协程 HTTP 客户端的装配面与请求/响应值类型（bbt::infra::http）。
 *
 * 形态借鉴 httpx AsyncClient：单一有栈协程 Client、内建连接池；不是其完整
 * 功能兼容实现。已支持范围与验证入口见 docs/guides/http-net.md。
 *
 * 职责边界：
 *   - Client 只装配，不联网、不建线程、无全局单例；连接来源与执行底座由应用
 *     装配并收口。多个 Client 可共享同一来源，池/默认配置互不共享。
 *   - HTTP 4xx/5xx 是有效 Response（不是错误）；result 错误只表达传输/排队/
 *     装配失败。错误码沿用 bbt::infra::ErrorCode。
 *   - 编解码用 Beast；网络只经 bbt::infra::net 协程成员接口（ISource::Connect、
 *     IConnection::CoRead/CoWrite），不触碰 Asio socket/native fd/net detail。
 *
 * 支持范围（未实现能力不得在注释或接口上暗示）：
 *   - 支持：GET/POST/Request（任意方法）、raw body、base_url/默认与请求级
 *     headers/params 合并、分阶段超时、内建连接池（复用/上限/排队/退役/过期）。
 *   - 不支持：https/TLS、主机名 DNS（host 仅数值 IP，net Address 同界）、
 *     json/form 编码、流式响应、重定向、代理、HTTP/2、请求自动重试。
 */
#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <bbt/infra/Export.hpp>

#include <bbt/infra/common/NetworkTypes.hpp>
#include <bbt/infra/common/Result.hpp>
#include <bbt/infra/net/interface/ISource.hpp>
#include <bbt/coroutine/object/CoRuntimeOnly.hpp>
#include <bbt/coroutine/syntax/Async.hpp>

namespace bbt::infra::http {

/**
 * @brief 请求/响应头序列；保留插入顺序，允许重复键。
 */
using Headers = std::vector<std::pair<std::string, std::string>>;

/**
 * @brief 查询参数序列；编码按此顺序拼接。
 */
using QueryParams = std::vector<std::pair<std::string, std::string>>;

/**
 * @brief 连接池配额。
 *
 * 全局配额（active+idle+dialing 计入 max_connections），无每 origin
 * 限额。max_queue 是排队人数上界，满即 Overloaded（不静默无限排队）。
 *
 * max_keepalive_connections 是空闲保活上限；keepalive_expiry 为 nullopt 表示不过期，
 * 过期在池 sweep 中惰性判定。
 */
struct PoolLimits {
    std::size_t max_connections{8};
    std::size_t max_keepalive_connections{4};
    std::optional<std::chrono::milliseconds> keepalive_expiry{std::chrono::milliseconds{15000}};
    std::size_t max_queue{32};
};

/**
 * @brief Client 级装配选项：默认地址、默认头/参数、分档超时与池配额。
 *
 * base_url 形如 "http://127.0.0.1:8080"，scheme 仅 http，host 仅数值 IP（DNS 未
 * 交付）；headers/params 是 client 级默认值，请求级同名覆盖、参数追加在后；
 * 各阶段超时独立限时，max() 表示该阶段不设上限，默认均为 5 秒；limits 是连接池
 * 配额；max_body_bytes 是单响应体上限（Beast body_limit）；
 * max_request_body_bytes / max_header_bytes 未设置时保留原有行为。
 *
 * 超时配置只在 Create 前有意义，Create 后不再读取改动。
 */
struct BBT_INFRA_API ClientOptions {
    std::string base_url;
    Headers headers;
    QueryParams params;
    std::chrono::milliseconds connect_timeout{5000};
    std::chrono::milliseconds read_timeout{5000};
    std::chrono::milliseconds write_timeout{5000};
    std::chrono::milliseconds pool_timeout{5000};
    PoolLimits limits{};
    std::uint64_t max_body_bytes{8 * 1024 * 1024};
    std::optional<std::uint64_t> max_request_body_bytes;
    std::optional<std::uint64_t> max_header_bytes;

    /**
     * @name 超时设置与禁用
     * @brief 覆盖 Client 级默认阶段超时；时长须为正，由 Create 校验。
     *
     * 共享语义：SetTimeout 一次设置全部四个阶段；SetXxxTimeout 只改对应阶段；
     * DisableXxxTimeout 只禁用该阶段的超时，不取消 CallOptions 的总期限。禁用把
     * 该阶段保存为 milliseconds::max()，即这个阶段不再有上限。
     * @{
     */

    /**
     * @brief 同时设置 connect/read/write/pool 四个阶段。
     */
    ClientOptions& SetTimeout(std::chrono::milliseconds value) noexcept;

    /**
     * @brief 只设置建连阶段超时。
     */
    ClientOptions& SetConnectTimeout(std::chrono::milliseconds value) noexcept;

    /**
     * @brief 只设置读阶段超时。
     */
    ClientOptions& SetReadTimeout(std::chrono::milliseconds value) noexcept;

    /**
     * @brief 只设置写阶段超时。
     */
    ClientOptions& SetWriteTimeout(std::chrono::milliseconds value) noexcept;

    /**
     * @brief 只设置排队等池的阶段超时。
     */
    ClientOptions& SetPoolTimeout(std::chrono::milliseconds value) noexcept;

    /**
     * @brief 禁用全部四个阶段的超时。
     */
    ClientOptions& DisableTimeout() noexcept;

    /**
     * @brief 禁用建连阶段超时。
     */
    ClientOptions& DisableConnectTimeout() noexcept;

    /**
     * @brief 禁用读阶段超时。
     */
    ClientOptions& DisableReadTimeout() noexcept;

    /**
     * @brief 禁用写阶段超时。
     */
    ClientOptions& DisableWriteTimeout() noexcept;

    /**
     * @brief 禁用排队等池的阶段超时。
     */
    ClientOptions& DisablePoolTimeout() noexcept;

    /**
     * @}
     */
};

/**
 * @brief 原始请求体。
 *
 * content 原样发送；content_type 非空时写入 Content-Type（无请求级覆盖时）。
 * json/form 编码未实现，因此不用互斥 union 假装两种形态。
 */
struct RequestBody {
    std::string content;
    std::string content_type;
};

/**
 * @brief 单请求覆盖项：头、查询参数与分档超时。
 *
 * headers 按「client 打底、同名覆盖」合并；params 按「client 在前、请求级追加
 * 在后」拼接；四个 timeout 字段 nullopt 表示继承 Client 配置。
 */
struct BBT_INFRA_API RequestOptions {
    Headers headers;
    QueryParams params;
    std::optional<std::chrono::milliseconds> connect_timeout;
    std::optional<std::chrono::milliseconds> read_timeout;
    std::optional<std::chrono::milliseconds> write_timeout;
    std::optional<std::chrono::milliseconds> pool_timeout;

    /**
     * @name 超时覆盖与禁用
     * @brief 只覆盖指定阶段；未设置的阶段继承 Client 配置。
     *
     * 共享语义：SetTimeout 覆盖全部阶段；SetXxxTimeout 只改对应阶段；
     * DisableXxxTimeout 显式禁用该阶段（不等于继承）。时长须为正，由
     * BuildRequest 和 Send 校验；对字段 reset() 即恢复继承。
     * @{
     */

    /**
     * @brief 同时覆盖 connect/read/write/pool 四个阶段。
     */
    RequestOptions& SetTimeout(std::chrono::milliseconds value) noexcept;

    /**
     * @brief 只覆盖建连阶段超时。
     */
    RequestOptions& SetConnectTimeout(std::chrono::milliseconds value) noexcept;

    /**
     * @brief 只覆盖读阶段超时。
     */
    RequestOptions& SetReadTimeout(std::chrono::milliseconds value) noexcept;

    /**
     * @brief 只覆盖写阶段超时。
     */
    RequestOptions& SetWriteTimeout(std::chrono::milliseconds value) noexcept;

    /**
     * @brief 只覆盖排队等池的阶段超时。
     */
    RequestOptions& SetPoolTimeout(std::chrono::milliseconds value) noexcept;

    /**
     * @brief 禁用全部四个阶段的超时。
     */
    RequestOptions& DisableTimeout() noexcept;

    /**
     * @brief 禁用建连阶段超时。
     */
    RequestOptions& DisableConnectTimeout() noexcept;

    /**
     * @brief 禁用读阶段超时。
     */
    RequestOptions& DisableReadTimeout() noexcept;

    /**
     * @brief 禁用写阶段超时。
     */
    RequestOptions& DisableWriteTimeout() noexcept;

    /**
     * @brief 禁用排队等池的阶段超时。
     */
    RequestOptions& DisablePoolTimeout() noexcept;

    /**
     * @}
     */
};

/**
 * @brief 一次 HTTP 响应（含 4xx/5xx，它们不是错误）。
 *
 * status_code 是 HTTP 状态码；headers 保持线上顺序；body 受 max_body_bytes 限制。
 */
struct Response {
    int status_code{0};
    Headers headers;
    std::string body;

    /**
     * @brief 2xx 为 true；其余（含 4xx/5xx）为 false，但仍是有效响应。
     */
    bool Ok() const noexcept { return status_code >= 200 && status_code < 300; }
};

/**
 * @brief 可独立构造与编辑的出站请求，拥有全部数据，不持有连接。
 *
 * url 必须是绝对 URL；options.params 以未编码的键值追加到已有查询串。
 * 需要相对路径、默认头或默认参数时改用 Client::BuildRequest。
 */
struct ClientRequest {
    std::string method;
    std::string url;
    RequestOptions options;
    std::string body;
};

/**
 * @brief 连接池观测快照（产品公开面，供容量/退役验证）。
 *
 * active 是在飞请求占用；idle 空闲可复用；dialing 建连中；waiting 是排队等待者。
 * budget 为前三种连接之和，受 max_connections 约束。retiring 不再参与记账，恒为零。
 * max_connections/max_keepalive_connections/max_queue 是装配限额快照。
 * requests_* 累计协程内 Get/Post/Request/Send 已结束的请求，含构造或校验失败和
 * 封口拒绝，不含非协程调用的 InvalidContext 和直接调用 BuildRequest。
 * 有效响应（含 4xx/5xx）计为成功，timed_out/cancelled 是失败按对外错误码单列的子集。
 * 每次快照均满足 requests_total == requests_succeeded_total + requests_failed_total。
 * pool_* 是取连接路径累计：reused 复用既有连接（含等待者领取的转交连接）、
 * dialed 新建连接、queue_rejected 满队拒绝、wait_timed_out 排队期限到点。
 * closed 表示池已封口（非 Open）。
 */
struct PoolStats {
    std::size_t active{0};
    std::size_t idle{0};
    std::size_t dialing{0};
    std::size_t retiring{0};
    std::size_t waiting{0};
    std::size_t budget{0};
    std::size_t max_connections{0};
    std::size_t max_keepalive_connections{0};
    std::size_t max_queue{0};
    std::size_t requests_total{0};
    std::size_t requests_succeeded_total{0};
    std::size_t requests_failed_total{0};
    std::size_t requests_timed_out_total{0};
    std::size_t requests_cancelled_total{0};
    std::size_t pool_reused_total{0};
    std::size_t pool_dialed_total{0};
    std::size_t pool_queue_rejected_total{0};
    std::size_t pool_wait_timed_out_total{0};
    bool closed{false};
};

/**
 * @brief 单一有栈协程 HTTP 客户端，持有连接池与默认配置。
 *
 * 创建、使用和最终释放均在受管协程内。生命周期单向：Open → Draining → Closed，不可重开。
 * Client 只关闭自己的池连接，物理回收由网络宿主收口。
 */
class Client : public bbt::co::CoRuntimeOnly {
public:
    /**
     * @brief 只装配：校验 options、构造池；不联网。
     *
     * 连接来源由应用装配并保证可推进。
     * @param source 应用提供的非空、未停止的连接来源
     * @param options 默认地址、头/参数、分档超时与池配额
     * @return 装配失败时为错误（参数非法等）
     */
    BBT_INFRA_API static result<std::shared_ptr<Client>> Create(
        std::shared_ptr<net::ISource> source,
        ClientOptions options);
    BBT_INFRA_API ~Client() noexcept;
    Client(const Client&) = delete;
    Client& operator=(const Client&) = delete;

    /**
     * @brief BuildRequest 纯构造，不挂起（可在协程外调用）。
     *
     * 合并基础 URL、头、参数及阶段超时；结构化参数到发送时才编码。
     * @param method 请求方法
     * @param url 绝对 URL 或相对 base_url 的路径
     * @param options 请求级覆盖项
     * @return 已解析的待发请求；解析失败（非法 URL、非正值超时等）为错误
     */
    BBT_INFRA_API result<ClientRequest> BuildRequest(
        std::string_view method,
        std::string_view url,
        const RequestOptions& options) const;

    /**
     * @name 请求入口
     * @brief 在协程上下文中执行请求，阶段超时受 CallOptions 的非重置总期限共同约束。
     *
     * 省略 call 表示无总期限；显式 CallOptions{} 的 epoch deadline 会被拒绝。
     * 各入口只在请求形态、body 和已构建请求方面不同。
     * @{
     */

    /**
     * @brief GET 请求。
     *
     * 这一族入口挂起等待，须在受管协程中调用，并在调用前写 `bbt_co_await`。省略 call 时
     * 默认无总期限（Deadline::max()），各阶段默认超时限速仍生效；显式传
     * CallOptions{} 表示已过期（deadline 为 epoch），会被拒绝——省略与显式零值是
     * 两种语义，不是同一缺省。
     *
     * @param url 绝对 URL 或相对 base_url 的路径
     * @param options 请求级覆盖
     * @param call 总期限，省略表示无总期限
     * @return 有效响应（含 4xx/5xx）或传输/排队/装配错误
     */
    BBT_INFRA_API bbt_co_async result<Response> Get(
        std::string_view url,
        const RequestOptions& options,
        const CallOptions& call = {bbt::co::Deadline::max()});

    /**
     * @brief POST 请求（原始 body）。
     *
     * @param url 绝对 URL 或相对 base_url 的路径
     * @param body 内容与默认 Content-Type
     * @param options 请求级覆盖
     * @param call 总期限，省略表示无总期限
     * @return 有效响应（含 4xx/5xx）或传输/排队/装配错误
     */
    BBT_INFRA_API bbt_co_async result<Response> Post(
        std::string_view url,
        RequestBody body,
        const RequestOptions& options,
        const CallOptions& call = {bbt::co::Deadline::max()});

    /**
     * @brief 发送任意方法的无 body 请求。需要 body 时，用 BuildRequest 装配、设置 body 后交给 Send。
     *
     * @param method 请求方法
     * @param url 绝对 URL 或相对 base_url 的路径
     * @param options 请求级覆盖
     * @param call 总期限，省略表示无总期限
     * @return 有效响应（含 4xx/5xx）或传输/排队/装配错误
     */
    BBT_INFRA_API bbt_co_async result<Response> Request(
        std::string_view method,
        std::string_view url,
        const RequestOptions& options,
        const CallOptions& call = {bbt::co::Deadline::max()});

    /**
     * @brief 在协程中发送请求。按最终 URL 和请求头校验，不追加客户端默认头和参数。
     *
     * @param request 手工构造或 BuildRequest 生成的值，未设置的阶段超时继承本客户端
     * @param call 总期限，省略表示无总期限
     * @return 有效响应（含 4xx/5xx）或传输/排队/装配错误
     */
    BBT_INFRA_API bbt_co_async result<Response> Send(
        const ClientRequest& request,
        const CallOptions& call = {bbt::co::Deadline::max()});

    // clang-format off

    /**
     * @}
     */
    // clang-format on

    /**
     * @brief 在受管协程内立即封口并取消在途请求，不等待物理回收或关闭连接来源。
     *
     * @param reason 首次封口的原因；省略时用 Closed
     * @return 成功或 InvalidContext（未封口）
     */
    BBT_INFRA_API result<void> Close(std::optional<Error> reason = std::nullopt);

    /**
     * @brief 在受管协程内封口并限时等待在途责任结算；超时保留未结算责任。
     *
     * @param deadline 有限绝对期限
     * @param reason 首次封口的原因；省略时用 Closed
     * @return 成功表示逻辑排空；非法域和自等待返回 InvalidContext 且不封口
     */
    BBT_INFRA_API bbt_co_async result<void> Shutdown(
        bbt::co::Deadline deadline,
        std::optional<Error> reason = std::nullopt);

    /**
     * @brief 非 Open 即 true：优雅关闭置 Draining 后同样报已封口。
     */
    BBT_INFRA_API bool IsClosed() const noexcept;

    /**
     * @brief 关闭原因；任意模式首次发布后固定。
     */
    BBT_INFRA_API std::optional<Error> CloseReason() const noexcept;

    /**
     * @brief 当前池占用快照（只读，不阻塞）。
     */
    BBT_INFRA_API PoolStats Stats() const noexcept;

private:
    void _BeginClose(Error reason = MakeError(ErrorCode::Closed, "http client: closed by owner")) noexcept;

    class State;
    explicit Client(std::shared_ptr<State> state) noexcept;
    std::shared_ptr<State> m_state;
};

// clang-format off
}
// clang-format on
