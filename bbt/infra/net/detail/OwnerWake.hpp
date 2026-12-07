#pragma once

#include <memory>
#include <optional>
#include <utility>

namespace bbt::infra::net {

class ConnectionState;
class Reactor;

/**
 * 随连接状态生存；残留句柄仅借 Reactor 请求推进，不保活 I/O 后端。
 */
class OwnerWake {
public:
    OwnerWake(const ConnectionState& state, std::optional<std::weak_ptr<Reactor>> reactor)
        : m_state(state)
        , m_reactor(std::move(reactor))
    {
    }

    void Wake() const;

    bool Attached() const noexcept { return m_reactor.has_value(); }

private:
    friend class ConnectionState;
    const ConnectionState& m_state;
    std::optional<std::weak_ptr<Reactor>> m_reactor;
};

// clang-format off
}
// clang-format on
