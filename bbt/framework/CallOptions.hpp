#pragma once
/**
 * @brief 单次出站调用的期限和可选的有序票据。
 * 票据由 OrderedSession 签发。副本共享重试内容，最后一份副本销毁时释放。
 */

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <utility>

#include <bbt/infra/common/CoWait.hpp>
#include <bbt/coroutine/sync/WaitTypes.hpp>
#include <bbt/framework/OrderedTypes.hpp>

namespace bbt::framework {

class OrderedSession;
class ServiceCaller;

class OrderedStamp : public bbt::co::CoRuntimeOnly {
public:
    OrderedStamp(const OrderedStamp&) noexcept = default;
    OrderedStamp& operator=(const OrderedStamp&) noexcept = default;
    std::string request_id() const;
    std::uint64_t sequence() const;

private:
    struct State;
    std::shared_ptr<State> state_;
    explicit OrderedStamp(std::shared_ptr<State> state) noexcept;
    friend class OrderedSession;
    friend class ServiceCaller;
};

enum class CallTargetKind {
    Route,
    Local,
    Remote
};

/**
 * @brief 显式选择逻辑路由、本进程分发或远端 TCP；远端失败不回落到本地。
 */
struct CallTarget {
    CallTargetKind kind = CallTargetKind::Route;
    std::string endpoint;

    static CallTarget Route() { return {CallTargetKind::Route, {}}; }
    static CallTarget Local() { return {CallTargetKind::Local, {}}; }
    static CallTarget Remote(std::string target_endpoint = {}) {
        return {CallTargetKind::Remote, std::move(target_endpoint)};
    }
};

namespace detail {
struct OrderedSessionState;
}

/**
 * @brief 单次协程调用的选项；若包含票据，副本仍只能留在受管协程域。
 */
struct CallOptions : public bbt::co::CoRuntimeOnly {
    std::optional<bbt::co::Deadline> deadline;
    std::optional<OrderedStamp> ordered;
    CallTarget target = CallTarget::Route();
};

/**
 * —— 以下为内部实现细节；State 是 OrderedStamp 的私有成员类型，
 * 外部代码无法命名或构造，票据字段不可由业务修改。
 * 拷贝 OrderedStamp 共享同一票据，保证重发校验使用首次绑定的内容。
 */
struct OrderedStamp::State : public bbt::co::CoRuntimeOnly {
    State(std::uint64_t seq, std::string req_id,
          std::weak_ptr<detail::OrderedSessionState> issuer)
        : sequence(seq), request_id(std::move(req_id)), session(std::move(issuer)) {}

    const std::uint64_t sequence;
    const std::string request_id;
    OrderedTicket::BoundContent content;
    bool bound{false};

    /* 核对签发关系，同时允许会话析构释放 grant 占位。 */
    const std::weak_ptr<detail::OrderedSessionState> session;
};

inline OrderedStamp::OrderedStamp(std::shared_ptr<State> state) noexcept
    : state_(std::move(state)) {}

inline std::string OrderedStamp::request_id() const {
    return state_ ? state_->request_id : std::string{};
}

inline std::uint64_t OrderedStamp::sequence() const {
    return state_ ? state_->sequence : 0;
}

}
