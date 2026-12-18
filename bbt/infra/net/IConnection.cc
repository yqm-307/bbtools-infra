#include <bbt/infra/net/interface/IConnection.hpp>

namespace bbt::infra::net {

std::tuple<Buffer, std::error_code> IConnection::CoRead(const bbt::coroutine::WaitOptions& options)
{
    Buffer out;
    auto error = CoRead(out, options);
    return {std::move(out), error};
}

std::tuple<Buffer, std::error_code> IConnection::TryRead()
{
    Buffer out;
    auto error = TryRead(out);
    return {std::move(out), error};
}

// clang-format off
}
// clang-format on
