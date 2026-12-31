/**
 * @file ResourceReloadGate.hpp
 * @brief 内置资源组件共用的轻量重载闸门与停服等待辅助（internal/）。
 */

#pragma once

#include <chrono>
#include <memory>
#include <mutex>
#include <utility>

#include <bbt/coroutine/sync/CoWaiter.hpp>
#include <bbt/coroutine/syntax/Async.hpp>
#include <bbt/framework/Result.hpp>

namespace bbt::framework::detail {

inline constexpr auto kDefaultResourceReloadTimeout = std::chrono::seconds{5};

inline bbt::co::Deadline EffectiveResourceDeadline(bbt::co::Deadline deadline) {
    if (deadline == bbt::co::Deadline::max())
        return std::chrono::steady_clock::now() + kDefaultResourceReloadTimeout;
    return deadline;
}

/**
 * @brief 单飞重载闸门：仅管理 open/reloading 仲裁与 OnStop 等待；
 * 生命周期门禁与事件派发仍由 Registry::CoCommitReload 仲裁。
 */
struct ResourceReloadGate {
    std::mutex mutex;
    bool open = false;
    bool reloading = false;
    std::shared_ptr<bbt::co::sync::CoWaiter> stop_waiter;

    class ReloadScope {
    public:
        explicit ReloadScope(std::shared_ptr<ResourceReloadGate> gate) noexcept
            : m_gate(std::move(gate)) {}
        ReloadScope(const ReloadScope&) = delete;
        ReloadScope& operator=(const ReloadScope&) = delete;
        ~ReloadScope() noexcept {
            if (!m_gate)
                return;
            std::shared_ptr<bbt::co::sync::CoWaiter> to_notify;
            {
                std::lock_guard<std::mutex> lk(m_gate->mutex);
                m_gate->reloading = false;
                to_notify = m_gate->stop_waiter;
            }
            if (to_notify)
                to_notify->Notify();
        }

    private:
        std::shared_ptr<ResourceReloadGate> m_gate;
    };

    result<void> TryBeginReloadLocked(const char* closed_msg, const char* busy_msg) {
        if (!open)
            return result<void>::err(MakeError(ErrorCode::Closed, closed_msg));
        if (reloading)
            return result<void>::err(MakeError(ErrorCode::Overloaded, busy_msg));
        reloading = true;
        return result<void>::ok();
    }

    bbt_co_async result<void> CoWaitReloadSettled(
        const std::shared_ptr<bbt::co::sync::CoWaiter>& waiter,
        bbt::co::Deadline deadline,
        const char* timeout_msg) {
        if (!waiter)
            return result<void>::ok();
        bbt::co::WaitOptions wait;
        wait.deadline = deadline;
        const auto status = bbt_co_await waiter->WaitWithCallback(wait, [this, waiter] {
            std::lock_guard<std::mutex> lk(mutex);
            if (!reloading)
                waiter->Notify();
            return true;
        });
        std::lock_guard<std::mutex> lk(mutex);
        if (stop_waiter == waiter)
            stop_waiter.reset();
        if (reloading) {
            const auto code = status == bbt::co::WaitStatus::TimedOut
                                  ? ErrorCode::TimedOut
                              : status == bbt::co::WaitStatus::Cancelled
                                  ? ErrorCode::Cancelled
                                  : ErrorCode::RuntimeUnavailable;
            return result<void>::err(MakeError(code, timeout_msg));
        }
        return result<void>::ok();
    }
};

}
