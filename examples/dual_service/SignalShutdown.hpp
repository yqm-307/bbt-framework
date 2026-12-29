#pragma once

#include <atomic>
#include <csignal>
#include <memory>
#include <bbt/coroutine/coroutine.hpp>
#include <bbt/framework/CoApp.hpp>

namespace dual_service {

static_assert(std::atomic_bool::is_always_lock_free, "signal handler requires a lock-free flag");
inline std::atomic_bool g_stop{false};

inline void InstallSignals() {
    std::signal(SIGINT, [](int) { g_stop.store(true, std::memory_order_relaxed); });
    std::signal(SIGTERM, [](int) { g_stop.store(true, std::memory_order_relaxed); });
}

/**
 * 信号处理函数只置位；等待结束后确认 watcher 已不再访问 App，再交给调用方 CoStop。
 */
bbt_co_async inline bool CoWaitForSignalShutdown(const std::shared_ptr<bbt::framework::CoApp>& app) {
    struct Watcher {
        std::atomic_bool stop{false};
        std::atomic_bool done{false};
    };
    auto watcher = std::make_shared<Watcher>();
    bool submitted = false;
    bbtco_noexcept(&submitted) [app, watcher]() {
        while (!watcher->stop.load()) {
            if (g_stop.load(std::memory_order_relaxed)) {
                app->RequestShutdown();
                break;
            }
            bbt_co_await bbtco_sleep(20);
        }
        watcher->done.store(true);
    };
    if (!submitted)
        return false;

    const auto waited = bbt_co_await app->CoWaitShutdownRequest();
    watcher->stop.store(true);
    while (!watcher->done.load())
        bbt_co_await bbtco_sleep(1);
    return static_cast<bool>(waited);
}

}
