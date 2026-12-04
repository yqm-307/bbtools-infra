#include <bbt/infra/mongo/detail/MongoOp.hpp>
#include <bbt/infra/mongo/detail/MongoRuntime.hpp>

namespace bbt::infra::mongo_detail {

MongoOp::MongoOp(std::shared_ptr<MongoRuntime> rt, MongoTarget ns, Kind k, mongo::Document d, mongo::Document u)
    : m_runtime(std::move(rt))
    , m_target(std::move(ns))
    , m_kind(k)
    , m_doc(std::move(d))
    , m_update(std::move(u))
{
}

void MongoOp::Finish(result<MongoOpOutcome> r) noexcept
{
    if (TryClaimPublication()) {
        PublishOutcome(std::move(r));
        return;
    }
    MaybeUnregister();
}

void MongoOp::MaybeUnregister()
{

    /**
     * 两条路径先推进各自的原子状态再检查，至少一方看到两者均已落定。
     */
    if (IsPublished() && m_phase.load() == Phase::kDone)
        m_runtime->UnregisterOp(shared_from_this());
}

bool MongoOp::TryClaimPublication() noexcept
{
    auto expected = Publication::kPending;
    return m_publication.compare_exchange_strong(expected, Publication::kPublishing);
}

void MongoOp::PublishOutcome(result<MongoOpOutcome> r) noexcept
{
    m_outcome = std::move(r);

    /**
     * 结果先落地、再唤醒：等待者恢复后直接读 outcome，不依赖载荷。
     * Notify 跨线程安全；等待者尚未 park 时走 CoPollEvent PENDING 兑现。
     */
    m_sig->Notify();
    m_publication.store(Publication::kPublished);
    MaybeUnregister();
    if (m_runtime->m_state.load() != MongoRuntime::kRunning)
        m_runtime->WakePublishWaiters();
}

// clang-format off
}
// clang-format on
