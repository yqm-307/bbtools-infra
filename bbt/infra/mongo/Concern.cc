#include <bbt/infra/mongo/Concern.hpp>

namespace bbt::infra::mongo {

result<void> ValidateConcernOptions(const ConcernOptions& options)
{
    if (options.write_concern) {
        const auto& wc = *options.write_concern;
        if (wc.majority && wc.nodes)
            return result<void>::err(MakeError(
                ErrorCode::InvalidArgument, "mongo write concern: nodes and majority are mutually exclusive"));
    }
    if (options.read_preference) {
        const auto& rp = *options.read_preference;
        for (const auto& tag : rp.tags) {
            if (tag.name.empty() || tag.value.empty())
                return result<void>::err(
                    MakeError(ErrorCode::InvalidArgument, "mongo read preference: tag name and value must be set"));
        }
        if (rp.max_staleness && *rp.max_staleness < std::chrono::seconds{90})
            return result<void>::err(
                MakeError(ErrorCode::InvalidArgument, "mongo read preference: max_staleness must be >= 90s"));
    }
    return result<void>::ok();
}

ConcernOptions ResolveConcernPrecedence(const ConcernOptions& inner, const ConcernOptions& outer)
{
    ConcernOptions out = outer;
    if (inner.read_concern)
        out.read_concern = inner.read_concern;
    if (inner.write_concern)
        out.write_concern = inner.write_concern;
    if (inner.read_preference)
        out.read_preference = inner.read_preference;
    return out;
}

// clang-format off
}
// clang-format on
