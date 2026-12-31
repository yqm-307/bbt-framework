#include <bbt/framework/internal/CoAppNetworkState.hpp>

#include <algorithm>
#include <map>
#include <mutex>

#include <bbt/framework/internal/AppRuntimeState.hpp>
#include <bbt/framework/internal/InfraHttpHost.hpp>
#include <bbt/framework/internal/OrderedIngress.hpp>

namespace bbt::framework {

result<void> CoApp::_ValidateNetworkConfig() const {
    if (!m_net->host)
        return result<void>::err(MakeError(ErrorCode::InvalidArgument,
                                           "CoApp: network host is not configured"));
    if (m_options.ListenUri() && m_options.ListenAddr().host.empty())
        return result<void>::err(MakeError(ErrorCode::InvalidArgument,
                                           "CoApp: listen host is empty"));
    const bool protocol_enabled =
        !m_net->host->UsesDefaultProtocolGate() || m_options.ListenUri().has_value() ||
        !m_options.StaticRoutes().empty() || m_options.DynamicRoutes() != nullptr ||
        !m_options.LocalIdentity().empty();
    if (!protocol_enabled)
        return result<void>::ok();
    if (auto r = bbt::infra::ValidateNetworkLimits(m_options.NetworkLimits()); !r)
        return r;
    bbt::infra::rpc::ClientOptions client_options;
    client_options.SetLocalIdentity(m_options.LocalIdentity())
        .SetTrustedNetworkPlaintext(true);
    if (auto valid = client_options.Validate(); !valid)
        return valid;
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
           m_options.ListenUri().has_value() || !m_options.StaticRoutes().empty() ||
           m_options.DynamicRoutes() || !m_options.LocalIdentity().empty() ||
           m_net->network_needed.load();
}

result<void> CoApp::_PublishService(const ObjectId& id, InboundDispatcher& dispatcher) {
    std::lock_guard registry_lock(m_registry->Mutex());
    const auto* e = m_registry->FindEntryLocked(id);
    if (!e || e->gate_closed || (e->state != ObjectState::Running && e->state != ObjectState::Starting))
        return result<void>::ok();
    const auto& name = e->service_address;
    const auto& description = m_net->service_descriptions.at(id);
    const auto& ordered = description->options.OrderedIngress();
    if (ordered.enabled && !description->ordered_ingress) {
        auto ingress = OrderedIngress::Create(OrderedIngressConfig{
            name, ordered.max_ordered_streams, ordered.max_cached_results,
            ordered.max_cached_result_bytes});
        if (!ingress)
            return result<void>::err(std::move(ingress.error()));
        if (auto grants_it = m_net->pending_ordered_grants.find(id);
            grants_it != m_net->pending_ordered_grants.end() &&
            grants_it->second.generation == e->generation) {
            for (const auto& g : grants_it->second.grants) {
                if (auto r = ingress.value()->GrantStream(g); !r)
                    return r;
            }
            m_net->pending_ordered_grants.erase(grants_it);
        }
        description->ordered_ingress = std::move(ingress.value());
    }
    auto reg = m_registry;
    const auto epoch = e->dispatch_epoch;
    InboundDispatcher::ServiceTarget target{
        static_cast<CoServiceBase*>(e->object.get()),
        [reg, id, epoch] { return reg->AcquireDispatchLease(id, epoch); },
        [reg, id] { reg->ReleaseDispatchLease(id); }};
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
    target.service_generation = e->generation;
#endif
    target.handle = reg->MakeHandleLocked(*e);
    target.accepting = [reg, id, epoch] { return reg->CanDispatch(id, epoch); };
    if (!dispatcher.AddService(name, {description, std::move(target)}))
        return result<void>::err(MakeError(ErrorCode::InvalidArgument, "dispatch: service already published: " + name));
    return result<void>::ok();
}

result<void> CoApp::_PublishDispatch() {
    auto dispatcher = std::make_shared<InboundDispatcher>(
        std::map<std::string, InboundDispatcher::ServiceBinding>{}, m_net->dispatcher_totals);
    std::lock_guard publication_lock(m_net->publication_mutex);
    std::vector<ObjectId> services;
    {
        std::lock_guard lock(m_registry->Mutex());
        services = m_registry->ListIdsLocked(ObjectKind::Service, ObjectState::Running);
    }
    for (const auto& id : services)
        if (auto r = _PublishService(id, *dispatcher); !r)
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
    m_net->network_published = true;
    return result<void>::ok();
}

bbt_co_async result<bbt::infra::rpc::Response> CoApp::dispatch_inbound(
    const bbt::infra::rpc::Request& request) {
    return bbt_co_await m_net->runtime->Dispatch(request);
}

bbt_co_domain_only result<void> CoApp::grant_ordered_stream(OrderedGrant grant) {
    if (auto ctx = _CheckCoContext(); !ctx)
        return ctx;
    std::lock_guard<std::mutex> lk(m_net->publication_mutex);
    if (m_state.load() != AppState::Created)
        return result<void>::err(MakeError(
            ErrorCode::Closed,
            "grant_ordered_stream: registration closed (app already started)"));
    const auto& descriptions = m_net->service_descriptions;
    auto it = std::find_if(descriptions.begin(), descriptions.end(), [&](const auto& entry) {
        return entry.second->options.ServiceAddress() == grant.service;
    });
    if (it == descriptions.end())
        return result<void>::err(MakeError(
            ErrorCode::NotFound,
            "grant_ordered_stream: service '" + grant.service +
                "' is not registered"));
    if (!it->second->options.OrderedIngress().enabled)
        return result<void>::err(MakeError(
            ErrorCode::InvalidArgument,
            "grant_ordered_stream: service '" + grant.service +
                "' does not enable ordered_ingress"));

    std::uint64_t generation = 0;
    {
        std::lock_guard<std::mutex> reg_lk(m_registry->Mutex());
        const auto* entry = m_registry->FindEntryLocked(it->first);
        if (!entry || entry->gate_closed || entry->state == ObjectState::InstallFailed)
            return result<void>::err(MakeError(
                ErrorCode::Closed,
                "grant_ordered_stream: service '" + grant.service +
                    "' is not eligible for grants"));
        generation = entry->generation;
    }

    auto& bucket = m_net->pending_ordered_grants[it->first];
    if (bucket.generation != generation) {
        bucket.generation = generation;
        bucket.grants.clear();
    }

    /**
     * 重复登记相同授权不报错。同一条流的授权内容若不同，则返回 InvalidArgument；不同流互不影响。
     */
    for (const auto& existing : bucket.grants) {
        if (!SameOrderedStreamId(existing, grant))
            continue;
        if (existing == grant)
            return result<void>::ok();
        return result<void>::err(MakeError(
            ErrorCode::InvalidArgument,
            "grant_ordered_stream: conflicting grant for stream '" +
                grant.service + "/" + grant.actor_key + "'"));
    }
    bucket.grants.push_back(std::move(grant));
    return result<void>::ok();
}

std::string CoApp::BoundEndpoint() const {
    return m_net->host ? m_net->host->BoundEndpoint() : std::string{};
}

}
