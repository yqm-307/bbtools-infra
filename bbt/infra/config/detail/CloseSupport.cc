#include <bbt/infra/config/detail/CloseSupport.hpp>

namespace bbt::infra::config_detail {

bool ManagedCloseState::BeginClose() noexcept
{
    int expected = kOpen;
    return m_phase.compare_exchange_strong(expected, kClosing);
}

// clang-format off
}
// clang-format on
