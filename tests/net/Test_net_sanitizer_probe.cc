#include <bbt/coroutine/coroutine.hpp>
#include "ProcessRuntimeTestMain.hpp"

#include <atomic>
#include <chrono>
#include <future>
#include <limits>
#include <memory>
#include <stdexcept>
#include <string_view>
#include <thread>

namespace {

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;

enum class Mode { Clean, Address, Undefined, Thread };

struct ProbeState {
    std::promise<void> done;
    std::atomic<bool> coroutine_ready{false};
    std::atomic<bool> native_wrote{false};

    /**
     * Keep polling traffic out of the witness's 8-byte TSan shadow cell.
     */
    alignas(8) volatile int shared_value = 0;
};

void Check(bool condition, const char* message)
{
    if (!condition) {
        throw std::runtime_error(message);
    }
}

bool WaitForFlag(const std::atomic<bool>& flag, std::memory_order order, Clock::time_point deadline)
{
    while (!flag.load(order)) {
        if (Clock::now() >= deadline) {
            return false;
        }
        std::this_thread::yield();
    }
    return true;
}

void SuspendAndResume()
{
    const auto id = bbt::coroutine::GetLocalCoroutineId();
    Check(id != 0, "not on a managed coroutine stack");
    auto channel = std::make_shared<bbt::coroutine::sync::Chan<int, 0>>();

    /**
     * One worker and no channel buffer: TryWrite can only deliver while this
     * coroutine is parked as a reader, not before it waits or after it returns.
     */
    bbt_co_fire bbt_co_bind([channel] { (void)channel->TryWrite(42); });
    int received = 0;
    Check(channel->TryRead(received, 2000) == 0 && received == 42, "no suspended-reader handoff");
    Check(bbt::coroutine::GetLocalCoroutineId() == id, "resumed on a different coroutine");
}

/**
 * Keep the witness as an instrumentable access even in optimized builds.
 */
[[gnu::noinline]] int ReadHeap(const volatile int* value)
{
    return *value;
}

[[gnu::noinline]] int AddTwo(int input)
{

    /* Volatile runtime input keeps the intentional overflow in the instrumented TU. */
    volatile int value = input;

    return value + 2;
}

void RunOnCoroutine(Mode mode, ProbeState& state, Clock::time_point deadline)
{
    auto heap = std::make_unique<int>(42);
    const int* address = heap.get();
    SuspendAndResume();

    if (mode == Mode::Address) {
        heap.reset();
    }
    Check(ReadHeap(address) == 42, "heap witness did not return the control value");

    const int input = mode == Mode::Undefined ? std::numeric_limits<int>::max() : 40;
    Check(AddTwo(input) == 42, "arithmetic witness did not return the control value");

    /**
     * Stay on the resumed fiber until the native write. The relaxed flags
     * stage both accesses without establishing happens-before between them.
     */
    if (mode == Mode::Thread) {
        state.coroutine_ready.store(true, std::memory_order_relaxed);
        Check(WaitForFlag(state.native_wrote, std::memory_order_relaxed, deadline), "native write did not arrive");
        state.shared_value = 2;
    } else {
        state.shared_value = 1;
        state.coroutine_ready.store(true, std::memory_order_release);
    }
}

int Run(Mode mode)
{
    g_bbt_coroutine_config->m_cfg_static_thread_num = 1;
    g_bbt_coroutine_config->m_cfg_processer_auto_scale = false;
    g_bbt_coroutine_config->m_cfg_stack_size = 128 * 1024;
    g_scheduler->Start();

    auto state = std::make_shared<ProbeState>();
    auto done = state->done.get_future();
    const auto deadline = Clock::now() + 5s;
    bbt_co_fire bbt_co_bind([state, mode, deadline] {
        try {
            RunOnCoroutine(mode, *state, deadline);
            state->done.set_value();
        } catch (...) {
            state->done.set_exception(std::current_exception());
        }
    });

    const auto order = mode == Mode::Thread ? std::memory_order_relaxed : std::memory_order_acquire;
    if (!WaitForFlag(state->coroutine_ready, order, deadline)) {
        if (done.wait_for(0s) == std::future_status::ready) {
            done.get();
        }
        throw std::runtime_error("coroutine did not reach the native handoff");
    }
    if (mode == Mode::Thread) {
        state->shared_value = 1;
        state->native_wrote.store(true, std::memory_order_relaxed);
    } else {
        state->shared_value = 2;
    }
    Check(done.wait_until(deadline) == std::future_status::ready, "coroutine did not complete");
    done.get();
    Check(state->shared_value == 2, "native handoff did not complete");
    Check(mode == Mode::Clean, "negative witness returned without a fatal sanitizer report");
    std::cout << "net sanitizer probe: suspended, resumed, and completed cleanly\n";
    return 0;
}

// clang-format off
}
// clang-format on

int main(int argc, char** argv)
{
    if (argc != 2) {
        return 2;
    }
    const std::string_view arg = argv[1];
    Mode mode;
    if (arg == "clean") {
        mode = Mode::Clean;
    } else if (arg == "address") {
        mode = Mode::Address;
    } else if (arg == "undefined") {
        mode = Mode::Undefined;
    } else if (arg == "thread") {
        mode = Mode::Thread;
    } else {
        return 2;
    }
    return bbt_net_test::RunTestProcessExit([mode] {
        try {
            return Run(mode);
        } catch (const std::exception& error) {
            std::cerr << "net sanitizer probe: " << error.what() << '\n';
            return 1;
        }
    });
}
