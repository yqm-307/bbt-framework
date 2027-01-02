#include <bbt/framework/ProtocolIngress.hpp>

#include <utility>

#include <bbt/coroutine/coroutine.hpp>

#include <bbt/framework/internal/CoAppNetworkState.hpp>
#include <bbt/framework/internal/NetworkHost.hpp>
#include <bbt/framework/internal/Registry.hpp>
#include <bbt/framework/internal/RequestScope.hpp>

namespace bbt::framework {
namespace {

/**
 * @brief 独占服务分发租约的 move-only 释放器，避免异常路径重复归还或泄漏。
 */
class LeaseReleaser final {
public:
    LeaseReleaser(std::shared_ptr<detail::Registry> reg, ObjectId service_id) noexcept
        : m_reg(std::move(reg)), m_service_id(std::move(service_id)) {}

    ~LeaseReleaser() noexcept {
        if (m_reg)
            m_reg->ReleaseDispatchLease(m_service_id);
    }

    LeaseReleaser(const LeaseReleaser&) = delete;
    LeaseReleaser& operator=(const LeaseReleaser&) = delete;

    LeaseReleaser(LeaseReleaser&& other) noexcept
        : m_reg(std::exchange(other.m_reg, nullptr)),
          m_service_id(std::move(other.m_service_id)) {}

    LeaseReleaser& operator=(LeaseReleaser&& other) noexcept {
        if (this != &other) {
            if (m_reg)
                m_reg->ReleaseDispatchLease(m_service_id);
            m_reg = std::exchange(other.m_reg, nullptr);
            m_service_id = std::move(other.m_service_id);
        }
        return *this;
    }

private:
    std::shared_ptr<detail::Registry> m_reg;
    ObjectId m_service_id;
};

}

/**
 * @brief 成员按 lease -> inbound_guard -> request_scope 顺序构造，析构严格逆序释放。
 */
struct IngressExecutionGuard::State : public bbt::co::CoRuntimeOnly {
    LeaseReleaser lease;
    detail::Registry::InboundExecutionGuard inbound_guard;
    RequestScope request_scope;

    State(LeaseReleaser lease_guard,
          const std::shared_ptr<detail::Registry>& reg,
          std::shared_ptr<const RequestContext> ctx)
        : lease(std::move(lease_guard)),
          inbound_guard(reg),
          request_scope(std::move(ctx)) {}
};

struct IngressRuntime::Impl {
    mutable std::mutex mtx;
    std::shared_ptr<detail::Registry> registry;
    std::weak_ptr<INetworkHost> host;
};

IngressExecutionGuard::IngressExecutionGuard() noexcept = default;
IngressExecutionGuard::~IngressExecutionGuard() noexcept = default;
IngressExecutionGuard::IngressExecutionGuard(IngressExecutionGuard&& other) noexcept = default;
IngressExecutionGuard& IngressExecutionGuard::operator=(IngressExecutionGuard&& other) noexcept = default;

IngressExecutionGuard::IngressExecutionGuard(std::unique_ptr<State> state) noexcept
    : m_state(std::move(state)) {}

IngressExecutionGuard::IngressExecutionGuard(Error error) noexcept
    : m_error(std::move(error)) {}

bbt_co_domain_only result<IngressPublishTarget> IngressRuntime::ResolvePublishTarget(
    const ObjectHandle& service) const {
    using Out = result<IngressPublishTarget>;
    if (!bbt::co::IsInCoroutineContext()) {
        return Out::err(MakeError(
            ErrorCode::InvalidContext, "ingress publish requires a managed coroutine"));
    }
    if (!m_impl || !m_impl->registry) {
        return Out::err(MakeError(
            ErrorCode::RuntimeUnavailable, "ingress runtime unavailable"));
    }
    std::lock_guard<std::mutex> lock(m_impl->registry->Mutex());
    auto resolved = m_impl->registry->ResolveHandleLocked(service);
    if (!resolved)
        return Out::err(std::move(resolved.error()));
    const auto* entry = resolved.value();
    if (entry->kind != ObjectKind::Service) {
        return Out::err(MakeError(
            ErrorCode::InvalidArgument, "ingress publish target must be a service"));
    }
    if (entry->gate_closed ||
        (entry->state != ObjectState::Starting && entry->state != ObjectState::Running)) {
        return Out::err(MakeError(
            ErrorCode::Closed, "ingress publish target is not starting or running"));
    }
    return Out::ok(IngressPublishTarget{entry->id, entry->generation, entry->dispatch_epoch});
}

bool IngressRuntime::OwnsServiceGeneration(const ObjectHandle& service,
                                           std::uint64_t expected_generation) const noexcept {
    if (!m_impl || !m_impl->registry)
        return false;
    std::lock_guard<std::mutex> lock(m_impl->registry->Mutex());
    auto resolved = m_impl->registry->ResolveHandleLocked(service);
    return resolved &&
           resolved.value()->kind == ObjectKind::Service &&
           resolved.value()->generation == expected_generation;
}

bool IngressRuntime::IsServiceActive(const ObjectId& service_id,
                                     std::uint64_t generation,
                                     std::uint64_t dispatch_epoch) const noexcept {
    if (!m_impl || !m_impl->registry)
        return false;
    std::lock_guard<std::mutex> lock(m_impl->registry->Mutex());
    const auto* entry = m_impl->registry->FindEntryLocked(service_id);
    return entry &&
           entry->generation == generation &&
           entry->dispatch_epoch == dispatch_epoch &&
           !entry->gate_closed &&
           (entry->state == ObjectState::Starting || entry->state == ObjectState::Running);
}

bbt_co_domain_only IngressExecutionGuard IngressRuntime::AcquireServiceExecution(
    const ObjectId& service_id,
    std::uint64_t generation,
    std::uint64_t dispatch_epoch,
    bbt::co::Deadline deadline,
    std::string peer_principal) const {
    if (!bbt::co::IsInCoroutineContext()) {
        return IngressExecutionGuard(
            MakeError(ErrorCode::InvalidContext, "ingress execution requires a managed coroutine"));
    }
    if (!m_impl || !m_impl->registry) {
        return IngressExecutionGuard(
            MakeError(ErrorCode::RuntimeUnavailable, "ingress runtime unavailable"));
    }
    auto reg = m_impl->registry;
    ObjectId id_copy = service_id;
    auto ctx = std::make_shared<RequestContext>();
    ctx->deadline = deadline;
    ctx->peer_principal = std::move(peer_principal);
    if (!reg->AcquireDispatchLease(id_copy, dispatch_epoch, generation)) {
        return IngressExecutionGuard(
            MakeError(ErrorCode::RuntimeUnavailable, "service unavailable"));
    }
    LeaseReleaser lease(reg, std::move(id_copy));
    auto state = std::make_unique<IngressExecutionGuard::State>(
        std::move(lease), reg, std::move(ctx));
    return IngressExecutionGuard(std::move(state));
}

Error IngressRuntime::NotifyOwnerFailure(Error reason) const noexcept {
    if (!m_impl)
        return reason;
    std::weak_ptr<INetworkHost> weak_host;
    {
        std::lock_guard<std::mutex> lock(m_impl->mtx);
        weak_host = m_impl->host;
    }
    if (auto host = weak_host.lock()) {
        try {
            host->Close(reason);
            if (auto latched = host->CloseReason())
                return std::move(*latched);
        } catch (...) {
        }
    }
    return reason;
}

IngressRuntime detail::IngressRuntimeAccess::Make(std::shared_ptr<Registry> registry,
                                                  std::weak_ptr<INetworkHost> host) {
    auto impl = std::make_shared<IngressRuntime::Impl>();
    impl->registry = std::move(registry);
    impl->host = std::move(host);
    return IngressRuntime(std::move(impl));
}

void detail::IngressRuntimeAccess::BindHost(const IngressRuntime& runtime,
                                            std::weak_ptr<INetworkHost> host) noexcept {
    if (!runtime.m_impl)
        return;
    std::lock_guard<std::mutex> lock(runtime.m_impl->mtx);
    runtime.m_impl->host = std::move(host);
}

}
