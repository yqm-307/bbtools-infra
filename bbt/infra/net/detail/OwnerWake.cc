#include <bbt/infra/net/detail/OwnerWake.hpp>

#include <bbt/infra/net/detail/Reactor.hpp>

namespace bbt::infra::net {

void OwnerWake::Wake() const
{
    if (m_reactor) {
        if (const auto reactor = m_reactor->lock())
            reactor->MarkDirty(m_state);
    }
}

// clang-format off
}
// clang-format on
