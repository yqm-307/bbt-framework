#include <bbt/framework/internal/CoAppNetworkState.hpp>

#include <map>
#include <mutex>
#include <optional>

#include <bbt/framework/ProtocolIngress.hpp>
#include <bbt/framework/internal/AppRuntimeState.hpp>
#include <bbt/framework/internal/InfraHttpHost.hpp>

namespace bbt::framework {

void CoApp::_ReleaseIngresses() noexcept {
    for (const auto& ingress : m_net->owned_ingresses) {
        if (ingress)
            ingress->Release();
    }
}

result<void> CoApp::_ValidateNetworkConfig() const {
    if (!m_net->host)
        return result<void>::err(MakeError(ErrorCode::InvalidArgument,
                                           "CoApp: network host is not configured"));
    if (m_net->ingress_attach_error)
        return result<void>::err(*m_net->ingress_attach_error);

    const bool has_rpc_listen = m_options.ListenUri().has_value();
    std::size_t listen_count = has_rpc_listen ? 1 : 0;
    for (const auto& ingress : m_options.Ingresses()) {
        if (!ingress)
            return result<void>::err(MakeError(ErrorCode::InvalidArgument,
                                               "CoApp: ingress must not be null"));
        if (auto addr = ingress->ListenAddress()) {
            if (addr->host.empty())
                return result<void>::err(MakeError(ErrorCode::InvalidArgument,
                                                   "CoApp: ingress listen host is empty"));
            ++listen_count;
        }
    }
    if (listen_count > 1)
        return result<void>::err(MakeError(ErrorCode::InvalidArgument,
                                           "CoApp: cannot configure multiple listeners on a single Engine"));
    if (has_rpc_listen && m_options.ListenAddr().host.empty())
        return result<void>::err(MakeError(ErrorCode::InvalidArgument,
                                           "CoApp: listen host is empty"));

    const bool has_ingresses = !m_options.Ingresses().empty();
    const bool has_rpc_egress =
        has_rpc_listen || !m_options.StaticRoutes().empty() ||
        m_options.DynamicRoutes() != nullptr || !m_options.LocalIdentity().empty();
    const bool protocol_enabled =
        !m_net->host->UsesDefaultProtocolGate() || has_ingresses || has_rpc_egress;
    if (!protocol_enabled)
        return result<void>::ok();

    if (auto r = bbt::infra::ValidateNetworkLimits(m_options.NetworkLimits()); !r)
        return r;
    for (const auto& ingress : m_options.Ingresses()) {
        if (auto r = ingress->ValidateConfig(m_options.NetworkLimits()); !r)
            return r;
    }
    if (has_rpc_egress || !m_net->host->UsesDefaultProtocolGate()) {
        bbt::infra::rpc::ClientOptions client_options;
        client_options.SetLocalIdentity(m_options.LocalIdentity())
            .SetTrustedNetworkPlaintext(true);
        if (auto valid = client_options.Validate(); !valid)
            return valid;
    }
    std::map<std::string, int> seen;
    for (const auto& r : m_options.StaticRoutes()) {
        if (r.service_name.empty())
            return result<void>::err(MakeError(ErrorCode::InvalidArgument,
                                               "CoApp: static route with empty service_name"));
        if (r.address.empty())
            return result<void>::err(MakeError(ErrorCode::InvalidArgument,
                                               "CoApp: static route '" + r.service_name +
                                                   "' has empty endpoint"));
        if (seen.count(r.service_name) != 0)
            return result<void>::err(MakeError(ErrorCode::InvalidArgument,
                                               "CoApp: duplicate static route service_name"));
        seen.emplace(r.service_name, 1);
    }
    return result<void>::ok();
}

bool CoApp::_NeedsNetwork() const noexcept {
    return (m_net->host != nullptr && !m_net->host->UsesDefaultProtocolGate()) ||
           m_options.ListenUri().has_value() || !m_options.Ingresses().empty() ||
           !m_options.StaticRoutes().empty() || m_options.DynamicRoutes() ||
           !m_options.LocalIdentity().empty() || m_net->network_needed.load();
}

result<void> CoApp::_PublishServiceLocked(const ObjectId& id, InboundDispatcher& dispatcher) {
    const auto* e = m_registry->FindEntryLocked(id);
    if (!e || e->gate_closed || (e->state != ObjectState::Running && e->state != ObjectState::Starting))
        return result<void>::ok();
    const auto& name = e->service_address;
    const auto& description = m_net->service_descriptions.at(id);
    auto reg = m_registry;
    const auto epoch = e->dispatch_epoch;
    const auto gen = e->generation;
    InboundDispatcher::ServiceTarget target{
        static_cast<CoServiceBase*>(e->object.get()),
        [reg, id, epoch, gen] { return reg->AcquireDispatchLease(id, epoch, gen); },
        [reg, id] { reg->ReleaseDispatchLease(id); }};
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
    target.service_generation = gen;
#endif
    target.accepting = [reg, id, epoch, gen] { return reg->CanDispatch(id, epoch, gen); };
    if (!dispatcher.AddService(name, {description, std::move(target)}))
        return result<void>::err(MakeError(ErrorCode::InvalidArgument, "dispatch: service already published: " + name));
    return result<void>::ok();
}

result<void> CoApp::_PublishDispatch() {
    auto dispatcher = std::make_shared<InboundDispatcher>(
        std::map<std::string, InboundDispatcher::ServiceBinding>{}, m_net->dispatcher_totals);
    std::lock_guard lock(m_registry->Mutex());
    const auto services = m_registry->ListIdsLocked(ObjectKind::Service, ObjectState::Running);
    for (const auto& id : services)
        if (auto r = _PublishServiceLocked(id, *dispatcher); !r)
            return r;

    m_net->runtime->Publish(std::move(dispatcher));
    return result<void>::ok();
}

bbt_co_async result<void> CoApp::_StartNetworkPhase(bbt::co::Deadline deadline) {
    auto r = m_net->host->Create();
    if (r)
        r = bbt_co_await m_net->host->Start(deadline);
    if (!r)
        return r;
    m_net->network_published.store(true, std::memory_order_release);
    return result<void>::ok();
}

bbt_co_async result<bbt::infra::rpc::Response> CoApp::dispatch_inbound(
    const bbt::infra::rpc::Request& request) {
    return bbt_co_await m_net->runtime->Dispatch(request);
}

std::string CoApp::BoundEndpoint() const {
    return m_net->host ? m_net->host->BoundEndpoint() : std::string{};
}

}
