#include <bbt/framework/HostRuntime.hpp>
#include <bbt/framework/internal/HostGate.hpp>

#include <condition_variable>
#include <cstdio>
#include <mutex>
#include <stdexcept>
#include <utility>
#include <bbt/coroutine/syntax/Async.hpp>

namespace bbt::framework {
namespace detail {
namespace net = bbt::infra::net;

struct HostGate::State {
    std::mutex mutex;
    std::condition_variable changed;
    bool prepared{false};
    bool entered{false};
    bool main_done{false};
    bool finished{false};
    bool pending{false};
    bool finalizing{false};
    std::shared_ptr<net::Engine> engine;
    net::EngineConfig config;
    OnRunFailure on_failure;
};

HostGate::HostGate() : m_state(std::make_unique<State>()) {}
HostGate::~HostGate() = default;

/**
 * RuntimeMain 为进程级寿命；待回收 Engine 不可在静态析构期销毁。
 */
HostGate& HostGate::RuntimeGate() {
    static auto* const gate = new HostGate;
    return *gate;
}

bbt_co_native_only bool HostGate::Prepare() {
    std::lock_guard<std::mutex> lock(m_state->mutex);
    if (m_state->prepared || m_state->entered || m_state->main_done)
        return false;
    m_state->prepared = true;
    return true;
}

result<void> HostGate::Publish(std::shared_ptr<net::Engine> engine, net::EngineConfig config,
                               OnRunFailure on_failure) {
    {
        std::lock_guard<std::mutex> lock(m_state->mutex);
        if ((!m_state->prepared && !m_state->entered) || m_state->main_done)
            return result<void>::err(MakeError(ErrorCode::InvalidContext, "framework network requires a prepared HostHook"));
        if (m_state->engine || m_state->finished)
            return result<void>::err(MakeError(ErrorCode::Overloaded, "framework host already has an Engine"));
        if (!engine || engine->Phase() != net::EnginePhase::Idle)
            return result<void>::err(MakeError(ErrorCode::InvalidArgument, "framework host requires an Idle Engine"));
        m_state->config = std::move(config);
        m_state->on_failure = std::move(on_failure);
        m_state->engine = std::move(engine);
    }
    m_state->changed.notify_one();
    return result<void>::ok();
}

void HostGate::MainTaskDone() noexcept {
    std::shared_ptr<net::Engine> engine;
    {
        std::lock_guard<std::mutex> lock(m_state->mutex);
        if (m_state->main_done)
            return;
        m_state->main_done = true;
        engine = m_state->engine;
    }
    if (engine)
        (void)engine->Close();
    m_state->changed.notify_one();
}

bbt_co_native_only std::error_code HostGate::Run() noexcept {
    std::shared_ptr<net::Engine> engine;
    net::EngineConfig config;
    OnRunFailure on_failure;
    {
        std::unique_lock<std::mutex> lock(m_state->mutex);
        if (m_state->entered)
            return std::make_error_code(std::errc::device_or_resource_busy);
        m_state->entered = true;
        m_state->changed.wait(lock, [this] { return m_state->engine || m_state->main_done; });
        if (!m_state->engine)
            return {};
        engine = m_state->engine;
        config = std::move(m_state->config);
        on_failure = std::move(m_state->on_failure);
    }

    const auto run_error = engine->Run(config);
    const auto phase = engine->Phase();
    auto error = engine->LastError();
    if (!error)
        error = run_error;
    bool early_exit;
    {
        std::lock_guard<std::mutex> lock(m_state->mutex);
        early_exit = !m_state->main_done;
        m_state->finished = true;
        m_state->pending = phase != net::EnginePhase::Stopped;
        if (!m_state->pending)
            m_state->engine.reset();
    }
    if (!error && (early_exit || phase != net::EnginePhase::Stopped))
        error = std::make_error_code(std::errc::io_error);
    if (error && early_exit && on_failure)
        on_failure(error);
    return error;
}

bbt_co_native_only std::error_code HostGate::FinalizePendingEngine() noexcept {
    std::shared_ptr<net::Engine> engine;
    {
        std::lock_guard<std::mutex> lock(m_state->mutex);
        if (!m_state->pending)
            return {};
        if (m_state->finalizing)
            return std::make_error_code(std::errc::device_or_resource_busy);
        m_state->finalizing = true;
        engine = m_state->engine;
    }
    auto error = engine->FinalizeNative();
    const bool stopped = engine->Phase() == net::EnginePhase::Stopped;
    {
        std::lock_guard<std::mutex> lock(m_state->mutex);
        m_state->finalizing = false;
        if (stopped) {
            m_state->pending = false;
            m_state->engine.reset();
        }
    }
    return !error && !stopped ? std::make_error_code(std::errc::operation_in_progress) : error;
}

bbt_co_native_only bool HostGate::HasPendingEngine() const noexcept {
    std::lock_guard<std::mutex> lock(m_state->mutex);
    return m_state->pending;
}
}

bbt_co_native_only void PrepareHostRuntime() {
    if (!detail::HostGate::RuntimeGate().Prepare())
        throw std::logic_error("framework HostHook already prepared");
}

bbt_co_native_only int HostHook(bbt::co::HostHookContext& ctx) noexcept {
    try {
        auto& gate = detail::HostGate::RuntimeGate();
        ctx.OnMainTaskDone([]() noexcept { detail::HostGate::RuntimeGate().MainTaskDone(); });
        if (const auto error = gate.Run()) {
            std::fprintf(stderr, "framework HostHook: Engine::Run: %s%s\n", error.message().c_str(),
                         gate.HasPendingEngine() ? " (physical reclaim pending)" : "");
            return 1;
        }
        return 0;
    } catch (...) {
        std::fputs("framework HostHook failed\n", stderr);
        return 1;
    }
}

bbt_co_native_only std::error_code FinalizePendingEngine() noexcept {
    return detail::HostGate::RuntimeGate().FinalizePendingEngine();
}

bbt_co_native_only bool HasPendingEngine() noexcept {
    return detail::HostGate::RuntimeGate().HasPendingEngine();
}
}
