#pragma once

#include <chrono>
#include <cstdlib>
#include <future>
#include <memory>
#include <string>
#include <thread>
#include <utility>
#include <boost/test/unit_test.hpp>
#include <bbt/coroutine/coroutine.hpp>
#include <bbt/framework/internal/HostGate.hpp>
#include <bbt/framework/internal/InfraHttpHost.hpp>

namespace framework_test {

/**
 * Boost.Test 同进程多用例共享调度器；仅本测试夹具持有原生控制线程与单次闸门，
 * 协议 owner 留在协程域。
 */
class TestEngineFixture {
    using HostGate = bbt::framework::detail::HostGate;

public:
    TestEngineFixture() {
        if (!m_gate->Prepare())
            std::abort();
        m_runner = std::thread([this] { m_run_error = m_gate->Run(); });
    }

    ~TestEngineFixture() {
        if (m_runner.joinable()) {
            const auto error = Finish();
            BOOST_CHECK_MESSAGE(!error, "test Engine did not stop cleanly: " << error.message());
        }
    }

    const std::shared_ptr<HostGate>& Gate() const { return m_gate; }

    std::shared_ptr<bbt::framework::InfraHttpHost> MakeHost(
        bbt::infra::NetworkLimits limits, bbt::infra::ListenAddress listen, std::string identity) const {
        return std::make_shared<bbt::framework::InfraHttpHost>(
            limits, std::move(listen), std::move(identity), HostGate::OnRunFailure{}, nullptr, m_gate);
    }

    /**
     * 在协议 owner 收口后调用；join 同步 m_run_error。
     */
    std::error_code Finish() noexcept {
        if (m_runner.joinable()) {
            m_gate->MainTaskDone();
            m_runner.join();
        }
        if (m_gate->HasPendingEngine()) {
            const auto error = m_gate->FinalizePendingEngine();
            if (m_gate->HasPendingEngine())
                std::abort();
            if (error)
                return error;
        }
        return m_run_error;
    }

private:
    const std::shared_ptr<HostGate> m_gate = std::make_shared<HostGate>();
    std::error_code m_run_error;
    std::thread m_runner;
};

/**
 * 原生测试侧等待已投递协程；超时不展开仍被在途协程借用的栈帧。
 */
template <class F>
auto RunNetworkCo(F fn) {
    auto task = std::make_shared<std::packaged_task<decltype(fn())()>>(std::move(fn));
    auto done = task->get_future();
    bbtco [task]() { (*task)(); };
    if (done.wait_for(std::chrono::seconds{20}) != std::future_status::ready)
        std::abort();
    return done.get();
}

inline bbt::framework::Error TestCloseReason() {
    return bbt::framework::MakeError(bbt::framework::ErrorCode::Closed, "test host closed");
}

inline bbt::framework::result<void> StartTestHost(bbt::framework::InfraHttpHost& host) {
    return RunNetworkCo([&] {
        auto created = host.Create();
        if (!created)
            return created;
        return bbt_co_await host.Start(std::chrono::steady_clock::now() + std::chrono::seconds{5});
    });
}

inline bbt::framework::result<void> DrainTestHost(bbt::framework::InfraHttpHost& host, bbt::co::Deadline deadline) {
    return RunNetworkCo([&] { return bbt_co_await host.WaitHandlersDone(deadline); });
}

inline bbt::framework::result<void> WaitTestOwners(bbt::framework::InfraHttpHost& host, bbt::co::Deadline deadline) {
    return RunNetworkCo([&] { return bbt_co_await host.CoWaitOwnersReleased(deadline); });
}

inline void CloseTestHost(bbt::framework::InfraHttpHost& host) {
    host.Close(TestCloseReason());
    const auto released = WaitTestOwners(host, std::chrono::steady_clock::now() + std::chrono::seconds{5});
    BOOST_CHECK_MESSAGE(static_cast<bool>(released), (released ? std::string{} : released.error().message));
}

}
