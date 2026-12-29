/**
 * OrderedSession 发送侧实现。语义见头注释。
 */

#include <bbt/framework/OrderedSession.hpp>

#include <atomic>
#include <limits>
#include <mutex>
#include <utility>
#include <vector>

#include <bbt/framework/internal/CoAppSeam.hpp>
#include <bbt/framework/internal/ErrorDomainRule.hpp>

namespace bbt::framework {

namespace detail {

struct OrderedSessionState {
    OrderedSessionState(OrderedGrant stream_grant, std::uint64_t id, std::uint64_t first_sequence)
        : grant(std::move(stream_grant)), instance_id(id), next_sequence(first_sequence) {}

    const OrderedGrant grant;

    /* 进程内会话实例序号，用于构造 request_id。 */
    const std::uint64_t instance_id;

    /* 需要同时取锁时，先锁会话状态，再锁票据。 */
    std::mutex mutex;
    std::uint64_t next_sequence;
    bool exhausted{false};

    /* 已连续完成首次绑定的最大序号。 */
    std::uint64_t bind_watermark{0};
};

}

namespace {

std::mutex g_registry_mutex;

/* 只记非域受限底层状态的弱引用；会话析构不重入注册表，过期项在下次打开时移除。 */
std::vector<std::weak_ptr<detail::OrderedSessionState>> g_sessions;

/**
 * 六个错误统一 RemoteError + domain="framework.actor"。
 * 本函数是 actor 域错误的真实构造边界，经
 * ValidateErrorAtBoundary 落实域保留键归属/格式校验后才返回；
 * 校验失败整体降级为 ProtocolError，不放行非法 actor 错误。
 */
Error OrderedDomainError(const char* domain_code, std::string message) {
    Error e = MakeError(ErrorCode::RemoteError, std::move(message));
    e.domain = kOrderedErrorDomain;
    e.domain_code = domain_code;
    return e;
}

/**
 * 带 details 的 actor 域错误：构造后即过边界校验，非法形态不进入调用方。
 */
Error OrderedDomainErrorWithDetails(const char* domain_code,
                                    std::string message, ErrorDetails details) {
    Error e = OrderedDomainError(domain_code, std::move(message));
    e.details = std::move(details);
    auto v = ValidateErrorAtBoundary(e);
    if (!v)
        return v.error();
    return e;
}

/* 会话实例序号：request_id 唯一性分量之一，不依赖墙钟。 */
std::atomic<std::uint64_t> g_session_instance{0};

}

struct OrderedTicket::State {
    std::mutex mutex;
    BoundContent content;
    bool bound{false};
};

OrderedTicket::OrderedTicket(std::uint64_t sequence, std::string request_id)
    : sequence_(sequence), request_id_(std::move(request_id)), state_(std::make_unique<State>()) {}

OrderedTicket::~OrderedTicket() = default;

bool OrderedTicket::IsSent() const {
    std::lock_guard<std::mutex> lk(state_->mutex);
    return state_->bound;
}

bool OrderedTicket::BindOrCheck(const BoundContent& content) {
    std::lock_guard<std::mutex> lk(state_->mutex);
    auto& bound_content = state_->content;
    if (!state_->bound) {
        bound_content = content;
        state_->bound = true;
        return true;
    }
    return bound_content.service == content.service &&
           bound_content.method == content.method &&
           bound_content.actor_key == content.actor_key &&
           bound_content.custom == content.custom &&
           bound_content.request_bytes == content.request_bytes;
}

bool OrderedTicket::BoundContentOf(BoundContent& out) const {
    std::lock_guard<std::mutex> lk(state_->mutex);
    if (!state_->bound)
        return false;
    out = state_->content;
    return true;
}

OrderedSession::OrderedSession(std::shared_ptr<detail::OrderedSessionState> state) noexcept
    : state_(std::move(state)) {}

OrderedSession::~OrderedSession() = default;

const OrderedGrant& OrderedSession::grant() const noexcept {
    return state_->grant;
}

OrderedSession::SPtr OrderedSession::LockFromStamp(const OrderedStamp& stamp) {
    if (!stamp.state_)
        return {};
    auto state = stamp.state_->session.lock();
    if (!state)
        return {};
    return SPtr(new OrderedSession(std::move(state)));
}

result<OrderedSession::SPtr> OrderedSession::Open(const OrderedGrant& grant) {
    return OpenImpl(grant, 1);
}

struct OrderedSessionTestAccess {
    bbt_co_domain_only static result<OrderedSession::SPtr> Open(
        const OrderedGrant& grant, std::uint64_t first_sequence) {
        return OrderedSession::OpenImpl(grant, first_sequence);
    }
};

bbt_co_domain_only result<OrderedSession::SPtr> OpenOrderedSessionForTest(
    const OrderedGrant& grant, std::uint64_t first_sequence) {
    if (first_sequence == 0) {
        return result<OrderedSession::SPtr>::err(
            MakeError(ErrorCode::InvalidArgument,
                      "ordered first_sequence must be >= 1"));
    }
    return OrderedSessionTestAccess::Open(grant, first_sequence);
}

result<OrderedSession::SPtr> OrderedSession::OpenImpl(
    const OrderedGrant& grant, std::uint64_t first_sequence) {
    if (!bbt::co::IsInCoroutineContext())
        return result<SPtr>::err(MakeError(ErrorCode::InvalidContext, "ordered session requires coroutine context"));
    std::lock_guard<std::mutex> lk(g_registry_mutex);
    for (auto it = g_sessions.begin(); it != g_sessions.end();) {
        if (auto live = it->lock()) {
            if (SameOrderedStreamId(live->grant, grant)) {
                if (live->grant == grant)
                    return result<SPtr>::ok(SPtr(new OrderedSession(std::move(live))));
                return result<SPtr>::err(OrderedDomainError(
                    ordered_domain_code::kStreamRejected,
                    "ordered stream grant conflicts with a live session"));
            }
            ++it;
        } else {
            it = g_sessions.erase(it);
        }
    }
    const auto id = g_session_instance.fetch_add(1, std::memory_order_relaxed) + 1;
    auto state = std::make_shared<detail::OrderedSessionState>(grant, id, first_sequence);
    g_sessions.push_back(state);
    return result<SPtr>::ok(SPtr(new OrderedSession(std::move(state))));
}

std::string OrderedSession::MakeRequestId(std::uint64_t sequence) const {
    /**
     * 唯一性由 (grant 流标识, 会话实例序号, sequence) 保证；不依赖墙钟、
     * 不依赖客户端自增。
     */
    return state_->grant.producer_id + "/" + state_->grant.producer_epoch + "/" +
           state_->grant.receiver_epoch + "/" + std::to_string(state_->instance_id) + "/" +
           std::to_string(sequence);
}

result<OrderedStamp> OrderedSession::prepare() {
    if (!bbt::co::IsInCoroutineContext())
        return result<OrderedStamp>::err(MakeError(ErrorCode::InvalidContext, "ordered prepare requires coroutine context"));
    std::lock_guard<std::mutex> lk(state_->mutex);
    if (state_->exhausted) {
        return result<OrderedStamp>::err(MakeError(
            ErrorCode::InternalError,
            "ordered sequence space exhausted; refusing to wrap"));
    }
    const std::uint64_t seq = state_->next_sequence;
    if (seq == std::numeric_limits<std::uint64_t>::max()) {
        /**
         * 分配最后一个序号后关闭，不回绕到 0/1
         */
        state_->exhausted = true;
    } else {
        ++state_->next_sequence;
    }
    auto state = std::make_shared<OrderedStamp::State>(seq, MakeRequestId(seq), state_);
    return result<OrderedStamp>::ok(OrderedStamp(std::move(state)));
}

result<void> OrderedSession::BindForSend(
    const OrderedStamp& stamp, const OrderedTicket::BoundContent& content) {
    if (!bbt::co::IsInCoroutineContext())
        return result<void>::err(MakeError(ErrorCode::InvalidContext, "ordered send requires coroutine context"));
    if (!stamp.state_) {
        return result<void>::err(MakeError(
            ErrorCode::InvalidArgument, "empty ordered stamp"));
    }
    if (stamp.state_->session.lock().get() != state_.get()) {
        return result<void>::err(MakeError(
            ErrorCode::InvalidArgument,
            "ordered stamp not issued by this session"));
    }
    auto& ticket = stamp.state_->ticket;
    std::lock_guard<std::mutex> lk(state_->mutex);
    if (ticket.IsSent()) {
        /**
         * 复用票据只能重发同一请求；内容不一致本地拒绝，不发出。
         */
        if (ticket.BindOrCheck(content))
            return result<void>::ok();
        return result<void>::err(OrderedDomainError(
            ordered_domain_code::kSequenceConflict,
            "ordered ticket already bound to a different request"));
    }

    /**
     * 水位记录缺号，即使缺号所对应的票据已被丢弃。
     */
    if (ticket.sequence() != state_->bind_watermark + 1) {
        return result<void>::err(OrderedDomainErrorWithDetails(
            ordered_domain_code::kSequenceGap,
            "first send would skip an unsent ticket",
            {{std::string(kErrorDetailExpectedSequence),
              std::to_string(state_->bind_watermark + 1)}}));
    }

    /**
     * 未绑定，必然成功
     */
    ticket.BindOrCheck(content);
    ++state_->bind_watermark;
    return result<void>::ok();
}

bool OrderedSession::IsTicketSent(const OrderedStamp& stamp) const {
    if (!stamp.state_ || stamp.state_->session.lock().get() != state_.get())
        return false;
    std::lock_guard<std::mutex> lk(state_->mutex);
    return stamp.state_->ticket.IsSent();
}

}
