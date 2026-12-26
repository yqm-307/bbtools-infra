#include <bbt/infra/consul/detail/ClientState.hpp>

#include <bbt/infra/consul/detail/ClientTestAccess.hpp>

#include <algorithm>
#include <chrono>
#include <memory>
#include <mutex>
#include <string>
#include <utility>

#include <bbt/coroutine/coroutine.hpp>

namespace bbt::infra::consul {

bbt_co_domain_only Client::State::State(std::shared_ptr<bbt::infra::http::Client> client, Options opts) :
    http(std::move(client)),
    options(std::move(opts))
{
}

bbt_co_domain_only std::chrono::milliseconds Client::State::ReadBudgetForQuery(bool blocking) const
{
    if (!blocking || options.query_wait <= std::chrono::milliseconds{0}) {
        return options.request_timeout;
    }
    const auto jitter = std::chrono::milliseconds{(options.query_wait.count() + 15) / 16};
    const auto budget = options.query_wait + jitter + std::chrono::milliseconds{250};
    return std::min(options.request_timeout, budget);
}

void Client::State::SealLocked(std::optional<Error>&& cause) noexcept
{
    if (!closed.load() && cause) {
        reason = std::move(*cause);
    }
    closed.store(true);
}

bool Client::State::BeginHttpCloseLocked() noexcept
{
    if (!closed.load() || (!immediate && inflight != 0) || http_close_started) {
        return false;
    }
    http_close_started = true;
    return true;
}

bbt_co_async result<http::Response> Client::State::Send(
    std::string_view method,
    const std::string& target,
    std::string body,
    std::chrono::milliseconds read_budget) const
{
    http::RequestOptions request;
    request.headers.emplace_back("Accept", "application/json");
    if (!options.token.empty()) {
        request.headers.emplace_back("X-Consul-Token", options.token);
    }
    request.SetTimeout(options.request_timeout).SetReadTimeout(read_budget);

    auto prepared = http->BuildRequest(method, base + target, request);
    if (!prepared) {
        return result<http::Response>::err(std::move(prepared.error()));
    }
    if (!body.empty()) {
        prepared.value().body = std::move(body);
        prepared.value().options.headers.emplace_back("Content-Type", "application/json");
    }
    CallOptions call;
    call.deadline = std::chrono::steady_clock::now() + options.request_timeout;
    auto response = bbt_co_await http->Send(prepared.value(), call);
    return response;
}

bbt_co_domain_only std::shared_ptr<HealthDeliveryPause> Client::State::TakeHealthDeliveryPause()
{
    std::lock_guard<std::mutex> lock(mutex);
    return std::exchange(health_delivery_pause, {}).lock();
}

bbt_co_domain_only std::shared_ptr<HealthDeliveryPause> ClientTestAccess::PauseHealthDelivery(const Client& client)
{
    auto pause = std::make_shared<HealthDeliveryPause>();
    const auto& state = client.m_state;
    std::lock_guard<std::mutex> lock(state->mutex);
    state->health_delivery_pause = pause;
    return pause;
}

bbt_co_domain_only void Client::State::CompleteHttpClose() noexcept
try {
    const auto outcome = http->Close(MakeError(ErrorCode::Closed, "consul: owned http client closed"));
    {
        std::lock_guard<std::mutex> lock(mutex);
        http_closed = bool(outcome);
        http_close_started = http_closed;
    }
    NotifyClose();
} catch (...) {

    /**
     * 未确认 HTTP 已封口；最后一个 HTTP owner 释放时仍有析构兜底。
     */
}

void Client::State::NotifyClose() noexcept
try {
    close_signal->Notify();
} catch (...) {

    /**
     * 等待方仍会按期限分片复查关闭谓词。
     */
}

// clang-format off
}
// clang-format on
