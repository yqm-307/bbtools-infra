#pragma once

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/coroutine/detail/Coroutine.hpp>
#include <bbt/infra/net/detail/EngineTestAccess.hpp>
#include <bbt/infra/net/detail/TestHooks.hpp>
#include <chrono>
#include <future>
#include <memory>
#include <utility>

namespace bbt_net_test {

inline std::future<void> ObserveRegistration(bbt::infra::net::Engine& engine, bbt::infra::net::HookPoint point)
{
    auto event = std::make_shared<std::promise<void>>();
    auto ready = event->get_future();
    bbt::infra::net::EngineTestAccess::ArmHook(engine, point, [event] { event->set_value(); }, true);
    return ready;
}

/**
 * The runtime exposes a borrowed Coroutine*. Keep this one task alive across Write's return,
 * including exceptions. Destroying the controller breaks the release promise on failure.
 */
class CancelTarget {
    using Coroutine = bbt::coroutine::detail::Coroutine;
    std::shared_ptr<std::promise<Coroutine*>> target_ = std::make_shared<std::promise<Coroutine*>>();
    std::future<Coroutine*> handle_ = target_->get_future();
    std::promise<void> release_;

public:
    template <class F> auto Protect(F task)
    {
        return [target = target_, release = release_.get_future().share(), task = std::move(task)]() mutable {
            struct HoldUntilReleased {
                std::shared_future<void>& release;
                ~HoldUntilReleased() { release.wait(); }
            } hold{release};
            target->set_value(g_bbt_tls_coroutine_co);
            return task();
        };
    }

    void RequestCancel()
    {
        handle_.get()->RequestCancel();
        release_.set_value();
    }
};

// clang-format off
}
// clang-format on
