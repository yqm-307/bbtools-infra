#pragma once

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <filesystem>
#include <iostream>
#include <iterator>
#include <stdexcept>
#include <thread>

namespace bbt_net_test {
using StaircaseClock = std::chrono::steady_clock;
inline constexpr unsigned kStaircaseTicks = 10;
inline constexpr auto kStaircaseCadence = std::chrono::milliseconds(100);

/**
 * A fresh EAGAIN can precede more kernel progress even with the peer paused.
 * Qualify only the initial fill: require the same write to stay short of its
 * full wire receipt for 250 ms without progress, within the existing fill deadline.
 */
template <class Sent> bool QualifyStaircaseHold(Sent read_sent, std::size_t end, StaircaseClock::time_point deadline)
{
    using namespace std::chrono_literals;
    auto sent = read_sent();
    auto quiet_until = StaircaseClock::now() + 250ms;
    for (;;) {
        const auto sampled_at = StaircaseClock::now();
        const auto current = read_sent();
        const auto now = StaircaseClock::now();
        if (now >= deadline)
            throw std::runtime_error("EAGAIN qualification exceeded the staircase fill deadline");
        if (current > end)
            throw std::runtime_error("wire bytes exceeded the offered staircase write");

        /**
         * The original write completed; continue the bounded ramp.
         */
        if (current == end)
            return false;

        if (current != sent) {
            sent = current;
            quiet_until = now + 250ms;
        } else if (sampled_at >= quiet_until) {
            return true;
        }
        std::this_thread::sleep_until(std::min({now + 1ms, quiet_until, deadline}));
    }
}

/**
 * Pace on the test thread, not either connection owner. Each pair gets a fresh
 * delay after the previous one, so late work cannot trigger a catch-up burst.
 */
template <class Pair> auto PaceStaircase(Pair pair)
{
    const auto started = StaircaseClock::now();
    const auto deadline = started + std::chrono::seconds(2);
    for (unsigned tick = 0; tick < kStaircaseTicks; ++tick) {
        const auto next = StaircaseClock::now() + kStaircaseCadence;
        const auto slot_deadline = std::min(next + kStaircaseCadence, deadline);
        std::this_thread::sleep_until(std::min(next, deadline));
        if (StaircaseClock::now() >= slot_deadline)
            throw std::runtime_error("staircase pressure slot missed before offer");
        pair(tick, slot_deadline);
        if (StaircaseClock::now() >= slot_deadline)
            throw std::runtime_error("staircase pressure pair exceeded its slot deadline");
    }
    const auto elapsed = StaircaseClock::now() - started;
    if (elapsed < std::chrono::seconds(1) || StaircaseClock::now() >= deadline)
        throw std::runtime_error("staircase held pressure duration outside its window");
    return std::chrono::duration_cast<std::chrono::milliseconds>(elapsed);
}

struct StaircaseResources {
    std::size_t fds;
    std::size_t threads;

    bool operator==(const StaircaseResources& other) const { return fds == other.fds && threads == other.threads; }
};

inline StaircaseResources ReadStaircaseResources()
{
    const auto count = [](const char* path) {
        return std::distance(std::filesystem::directory_iterator(path), std::filesystem::directory_iterator{});
    };

    /**
     * /proc/self/fd includes the iterator's own directory FD, which closes on return.
     */
    return {static_cast<std::size_t>(count("/proc/self/fd") - 1), static_cast<std::size_t>(count("/proc/self/task"))};
}

/**
 * Called after runtime startup and after each fixture (including its peers) has
 * been destroyed. The coroutine runtime remains live at all four samples.
 */
template <class RunGeneration> void RunStaircaseGenerations(const char* name, RunGeneration run)
{
    using namespace std::chrono_literals;
    const auto baseline = ReadStaircaseResources();
    std::cerr << name << " runtime_baseline fds=" << baseline.fds << " threads=" << baseline.threads << std::endl;
    for (unsigned generation = 1; generation <= 3; ++generation) {
        std::cerr << name << " generation=" << generation << " begin" << std::endl;
        run(generation);
        const auto started = StaircaseClock::now();
        const auto deadline = started + 500ms;
        auto resources = ReadStaircaseResources();
        bool previous_match = false;
        bool reclaimed = false;
        while (StaircaseClock::now() < deadline) {
            const bool matches = resources == baseline;
            if (matches && previous_match) {
                reclaimed = true;
                break;
            }
            previous_match = matches;

            /**
             * A joined thread can still appear in /proc briefly; require two
             * separated matches and never move the baseline between generations.
             */
            std::this_thread::sleep_until(std::min(StaircaseClock::now() + 10ms, deadline));
            resources = ReadStaircaseResources();
        }
        std::cerr << name << " generation=" << generation << " resources=" << (reclaimed ? "reclaimed" : "mismatch")
                  << " fds=" << resources.fds << " baseline_fds=" << baseline.fds << " threads=" << resources.threads
                  << " baseline_threads=" << baseline.threads << " settle_ms="
                  << std::chrono::duration_cast<std::chrono::milliseconds>(StaircaseClock::now() - started).count()
                  << std::endl;
        if (!reclaimed)
            throw std::runtime_error("staircase process resources did not return to runtime baseline");
    }
    std::cerr << name << " generations_complete=3" << std::endl;
}

// clang-format off
}
// clang-format on
