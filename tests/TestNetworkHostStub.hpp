#pragma once

#include <mutex>
#include <utility>
#include <bbt/framework/internal/NetworkHost.hpp>

namespace framework_test {

/**
 * 无真实协议 owner 的测试桩仍像生产宿主一样锁存关闭首因。
 */
class NetworkHostStub : public bbt::framework::INetworkHost {
    using Error = bbt::framework::Error;
    using Result = bbt::framework::result<void>;

public:
    Result Create() override { return Result::ok(); }
    bbt_co_async Result Start(bbt::co::Deadline) override { return Result::ok(); }
    void StopAccepting() noexcept override {}
    bbt_co_async Result WaitHandlersDone(bbt::co::Deadline) override {
        auto reason = CloseReason();
        return reason ? Result::err(std::move(*reason)) : Result::ok();
    }
    void Close(Error reason) noexcept override {
        std::lock_guard<std::mutex> lock(m_mutex);
        if (!m_reason)
            m_reason = std::move(reason);
    }
    std::optional<Error> CloseReason() const noexcept override {
        std::lock_guard<std::mutex> lock(m_mutex);
        return m_reason;
    }
    bbt_co_async Result CoWaitOwnersReleased(bbt::co::Deadline) override { return Result::ok(); }

private:
    mutable std::mutex m_mutex;
    std::optional<Error> m_reason;
};

}
