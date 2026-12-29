#pragma once

#include <condition_variable>
#include <functional>
#include <memory>
#include <mutex>
#include <system_error>
#include <bbt/coroutine/syntax/Async.hpp>
#include <bbt/framework/Result.hpp>
#include <bbt/infra/net/Engine.hpp>

namespace bbt::framework::detail {

/**
 * 单次发布与单次原生 Run 交接闸门；协议对象不跨越此边界。
 */
class HostGate {
public:
    using OnRunFailure = std::function<void(std::error_code)>;

    HostGate();
    ~HostGate();
    static HostGate& RuntimeGate();

    bbt_co_native_only bool Prepare();
    result<void> Publish(std::shared_ptr<bbt::infra::net::Engine> engine,
                         bbt::infra::net::EngineConfig config, OnRunFailure on_failure = {});

    void MainTaskDone() noexcept;
    bbt_co_native_only std::error_code Run() noexcept;
    bbt_co_native_only std::error_code FinalizePendingEngine() noexcept;
    bbt_co_native_only bool HasPendingEngine() const noexcept;

private:
    struct State {
        bbt_co_native_only void WaitForPublication(std::unique_lock<std::mutex>& lock) {
            changed.wait(lock, [this] { return engine || main_done; });
        }

        std::mutex mutex;
        std::condition_variable changed;
        bool prepared{false};
        bool entered{false};
        bool main_done{false};
        bool finished{false};
        bool pending{false};
        bool finalizing{false};
        std::shared_ptr<bbt::infra::net::Engine> engine;
        bbt::infra::net::EngineConfig config;
        OnRunFailure on_failure;
    };

    const std::unique_ptr<State> m_state;
};

}
