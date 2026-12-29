#include <bbt/framework/CoApp.hpp>

#include <bbt/framework/internal/AppRuntimeState.hpp>
#include <bbt/framework/internal/InfraHttpHost.hpp>
#include <bbt/framework/internal/OrderedIngress.hpp>

namespace bbt::framework {

result<void> CoApp::_ValidateNetworkConfig() const {
    if (!m_network_host)
        return result<void>::err(MakeError(ErrorCode::InvalidArgument,
                                           "CoApp: network host is not configured"));
    if (m_options.ListenUri() && m_options.ListenAddr().host.empty())
        return result<void>::err(MakeError(ErrorCode::InvalidArgument,
                                           "CoApp: listen host is empty"));
    const bool protocol_enabled =
        m_default_host == nullptr || m_options.ListenUri().has_value() ||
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

CoServiceBase::RpcSendFn CoApp::_MakeEgress() {
    /**
     * 出站回调复制运行时状态的 shared_ptr——不捕获 this、不借用 CoApp
     * 成员；路由门/策略/发送实现全部在状态内（见 AppRuntimeState::Send）。
     * 返回类型即服务侧受管出站注入点；真实出站可挂起当前协程。
     */
    auto state = m_runtime;
    return [state = std::move(state)](const bbt::infra::rpc::Request& env,
                                      const bbt::infra::CallOptions& options)
               -> result<bbt::infra::rpc::Response> {
        return state->Send(env, options);
    };
}

result<void> CoApp::_PublishService(const ObjectId& id, InboundDispatcher& dispatcher) {
    std::lock_guard net_lock(m_net_mtx);
    std::lock_guard registry_lock(m_registry->Mutex());
    const auto* e = m_registry->FindEntryLocked(id);
    if (!e || e->gate_closed || (e->state != ObjectState::Running && e->state != ObjectState::Starting && e->state != ObjectState::Paused))
        return result<void>::ok();
    const auto& name = e->name;
    const auto& description = m_service_descriptions.at(name);
    const auto& ordered = description->options.OrderedIngress();
    if (ordered.enabled && !description->ordered_ingress) {
        auto ingress = OrderedIngress::Create(OrderedIngressConfig{
            name, ordered.max_ordered_streams, ordered.max_cached_results,
            ordered.max_cached_result_bytes});
        if (!ingress)
            return result<void>::err(std::move(ingress.error()));
        for (const auto& g : m_pending_ordered_grants) {
            if (g.service == name)
                if (auto r = ingress.value()->GrantStream(g); !r)
                    return r;
        }
        description->ordered_ingress = std::move(ingress.value());
    }
    auto reg = m_registry;
    InboundDispatcher::ServiceTarget target{
        static_cast<CoServiceBase*>(e->object.get()),
        [reg, id] { return reg->AcquireDispatchLease(id); },
        [reg, id] { reg->ReleaseDispatchLease(id); }};
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
    target.service_generation = e->generation;
#endif
    target.accepting = [reg, id] { return reg->CanDispatch(id); };
    if (!dispatcher.AddService(name, {description, std::move(target)}))
        return result<void>::err(MakeError(ErrorCode::InvalidArgument, "dispatch: service already published: " + name));
    return result<void>::ok();
}

bbt_co_async result<void> CoApp::_StartNetworkPhase(bbt::co::Deadline deadline) {
    auto dispatcher = std::make_shared<InboundDispatcher>(
        std::map<std::string, InboundDispatcher::ServiceBinding>{}, m_dispatcher_totals);
    std::vector<ObjectId> services;
    {
        std::lock_guard lock(m_registry->Mutex());
        services = m_registry->ListIdsByKindLocked(ObjectKind::Service);
    }
    for (const auto& id : services)
        if (auto r = _PublishService(id, *dispatcher); !r)
            return r;

    /**
     * Publish 最后开放接纳：宿主 Start 之前 dispatcher 已可分发
     * （测试缝入站路径在宿主外驱动），真实入站在宿主 Start 后到达。
     */
    m_runtime->Publish(std::move(dispatcher));

    auto r = m_network_host->Create();
    if (r)
        r = bbt_co_await m_network_host->Start(deadline);
    if (!r) {
        m_runtime->Release();
        return r;
    }
    m_network_published = true;
    return result<void>::ok();
}

result<bbt::infra::rpc::Response> CoApp::dispatch_inbound(
    const bbt::infra::rpc::Request& request) {
    return m_runtime->Dispatch(request);
}

result<void> CoApp::grant_ordered_stream(OrderedGrant grant) {
    std::lock_guard<std::mutex> lk(m_net_mtx);
    if (m_state.load() != AppState::Created)
        return result<void>::err(MakeError(
            ErrorCode::Closed,
            "grant_ordered_stream: registration closed (app already started)"));
    auto it = m_service_descriptions.find(grant.service);
    if (it == m_service_descriptions.end())
        return result<void>::err(MakeError(
            ErrorCode::NotFound,
            "grant_ordered_stream: service '" + grant.service +
                "' is not registered"));
    if (!it->second->options.OrderedIngress().enabled)
        return result<void>::err(MakeError(
            ErrorCode::InvalidArgument,
            "grant_ordered_stream: service '" + grant.service +
                "' does not enable ordered_ingress"));
    /**
     * 重复登记相同授权不报错。同一条流的授权内容若不同，则返回 StreamRejected；不同流互不影响。
     */
    for (const auto& existing : m_pending_ordered_grants) {
        if (!SameOrderedStreamId(existing, grant))
            continue;
        if (existing == grant)
            return result<void>::ok();
        return result<void>::err(MakeError(
            ErrorCode::InvalidArgument,
            "grant_ordered_stream: conflicting grant for stream '" +
                grant.service + "/" + grant.actor_key + "'"));
    }
    m_pending_ordered_grants.push_back(std::move(grant));
    return result<void>::ok();
}

std::string CoApp::BoundEndpoint() const {
    return m_default_host ? m_default_host->bound_endpoint()
                          : std::string{};
}

}
