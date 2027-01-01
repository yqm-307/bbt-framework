#include <bbt/framework/internal/CoAppNetworkState.hpp>

#include <exception>
#include <map>
#include <mutex>

#include <boost/scope/scope_exit.hpp>

#include <bbt/framework/internal/AppRuntimeState.hpp>
#include <bbt/framework/internal/InfraHttpHost.hpp>
#include <bbt/framework/internal/RequestScope.hpp>

namespace bbt::framework {
namespace {

bool IsStopState(AppState state) noexcept {
    return state == AppState::Stopping || state == AppState::StopIncomplete || state == AppState::Stopped;
}

/**
 * 构造单服务 HTTP 门禁中间件：不捕获裸 CoApp* 或 CoServiceBase*，只捕获
 * (reg, id, generation, dispatch_epoch) 与该服务持久化的在途计数。
 */
bbt::infra::http::Middleware MakeServiceHttpGate(
    std::shared_ptr<detail::Registry> reg,
    ObjectId service_id,
    std::uint64_t generation,
    std::uint64_t dispatch_epoch,
    std::shared_ptr<std::atomic_size_t> inflight,
    std::size_t max_inflight) {
    return [reg = std::move(reg),
            service_id = std::move(service_id),
            generation,
            dispatch_epoch,
            inflight = std::move(inflight),
            max_inflight](bbt::infra::http::Request& req, const bbt::infra::http::Next& next)
               -> bbt::infra::http::Reply {
        if (!bbt::co::IsInCoroutineContext()) {
            bbt::infra::http::Response resp;
            resp.status_code = 500;
            resp.headers.emplace_back("Content-Type", "text/plain; charset=utf-8");
            resp.body = "invalid execution context";
            return bbt::infra::http::Reply::ok(std::move(resp));
        }

        if (!reg->AcquireDispatchLease(service_id, dispatch_epoch, generation)) {
            bbt::infra::http::Response resp;
            resp.status_code = 503;
            resp.headers.emplace_back("Content-Type", "text/plain; charset=utf-8");
            resp.body = "service unavailable";
            return bbt::infra::http::Reply::ok(std::move(resp));
        }
        auto release_lease = boost::scope::make_scope_exit([reg, service_id]() noexcept {
            reg->ReleaseDispatchLease(service_id);
        });

        bool counted_inflight = false;
        if (max_inflight > 0) {
            std::size_t cur = inflight->load(std::memory_order_relaxed);
            for (;;) {
                if (cur >= max_inflight) {
                    bbt::infra::http::Response resp;
                    resp.status_code = 429;
                    resp.headers.emplace_back("Content-Type", "text/plain; charset=utf-8");
                    resp.body = "too many requests";
                    return bbt::infra::http::Reply::ok(std::move(resp));
                }
                if (inflight->compare_exchange_weak(cur, cur + 1, std::memory_order_acq_rel, std::memory_order_relaxed)) {
                    counted_inflight = true;
                    break;
                }
            }
        }
        auto release_inflight = boost::scope::make_scope_exit([inflight, counted_inflight]() noexcept {
            if (counted_inflight)
                inflight->fetch_sub(1, std::memory_order_acq_rel);
        });

        detail::Registry::InboundExecutionGuard exec_guard(reg);
        auto ctx = std::make_shared<RequestContext>();
        ctx->deadline = req.context.deadline;
        ctx->peer_principal = req.context.peer_principal;
        RequestScope scope(std::move(ctx));
        try {
            return next(req);
        } catch (const std::exception&) {
            bbt::infra::http::Response resp;
            resp.status_code = 500;
            resp.headers.emplace_back("Content-Type", "text/plain; charset=utf-8");
            resp.body = "internal server error";
            return bbt::infra::http::Reply::ok(std::move(resp));
        } catch (...) {
            bbt::infra::http::Response resp;
            resp.status_code = 500;
            resp.headers.emplace_back("Content-Type", "text/plain; charset=utf-8");
            resp.body = "internal server error";
            return bbt::infra::http::Reply::ok(std::move(resp));
        }
    };
}

}

result<void> CoApp::_ValidateNetworkConfig() const {
    if (!m_net->host)
        return result<void>::err(MakeError(ErrorCode::InvalidArgument,
                                           "CoApp: network host is not configured"));
    const bool has_rpc_listen = m_options.ListenUri().has_value();
    const bool has_http_listen = m_options.ListenHttpUri().has_value();
    if (has_rpc_listen && has_http_listen)
        return result<void>::err(MakeError(ErrorCode::InvalidArgument,
                                           "CoApp: cannot configure both Listen and ListenHttp on a single Engine"));
    if (has_rpc_listen && m_options.ListenAddr().host.empty())
        return result<void>::err(MakeError(ErrorCode::InvalidArgument,
                                           "CoApp: listen host is empty"));
    if (has_http_listen && m_options.ListenHttpAddr().host.empty())
        return result<void>::err(MakeError(ErrorCode::InvalidArgument,
                                           "CoApp: HTTP listen host is empty"));

    const bool has_rpc_egress =
        has_rpc_listen || !m_options.StaticRoutes().empty() ||
        m_options.DynamicRoutes() != nullptr || !m_options.LocalIdentity().empty();
    const bool protocol_enabled =
        !m_net->host->UsesDefaultProtocolGate() || has_http_listen || has_rpc_egress;
    if (!protocol_enabled)
        return result<void>::ok();

    if (auto r = bbt::infra::ValidateNetworkLimits(m_options.NetworkLimits()); !r)
        return r;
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
           m_options.ListenUri().has_value() || m_options.ListenHttpUri().has_value() ||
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

result<void> CoApp::_PublishHttp(const std::optional<ObjectId>& publish_service_id) {
    if (!m_options.ListenHttpUri().has_value())
        return result<void>::ok();

    struct HttpRouteSnapshot : public bbt::co::CoRuntimeOnly {
        ObjectId id;
        std::uint64_t generation = 0;
        std::uint64_t dispatch_epoch = 0;
        std::shared_ptr<const InboundDispatcher::ServiceDescription> desc;
    };

    for (;;) {
        std::vector<HttpRouteSnapshot> snapshots;
        std::uint64_t snapshot_version = 0;
        std::function<void()> build_hook;
        {
            std::lock_guard lock(m_registry->Mutex());
            if (IsStopState(m_state.load()))
                return result<void>::ok();
            snapshot_version = m_net->http_route_version;
            build_hook = m_net->http_publish_build_hook_for_test;
            if (publish_service_id) {
                const auto* target = m_registry->FindEntryLocked(*publish_service_id);
                if (!target || target->gate_closed ||
                    (target->state != ObjectState::Starting && target->state != ObjectState::Running))
                    return result<void>::err(MakeError(ErrorCode::Closed, "publish_http: service closed during start"));
            }
            const auto services = m_registry->ListIdsByKindLocked(ObjectKind::Service);
            for (const auto& id : services) {
                const auto* e = m_registry->FindEntryLocked(id);
                if (!e || e->gate_closed)
                    continue;
                const bool is_included = publish_service_id && id == *publish_service_id;
                if (!e->http_published && !is_included)
                    continue;
                auto desc_it = m_net->service_descriptions.find(id);
                if (desc_it == m_net->service_descriptions.end() || !desc_it->second->has_http_routes)
                    continue;
                snapshots.push_back({{}, id, e->generation, e->dispatch_epoch, desc_it->second});
            }
        }

        /* 路由 Include 与 Build 涉及业务 std::function 拷贝，必须在 Registry 锁外执行并捕获异常。 */
        std::shared_ptr<const bbt::infra::http::ServerHandler> handler;
        if (!snapshots.empty()) {
            try {
                bbt::infra::http::Router app_router;
                for (const auto& snap : snapshots) {
                    const auto& desc = *snap.desc;
                    bbt::infra::http::Router wrapped;
                    wrapped.Use(MakeServiceHttpGate(
                        m_registry, snap.id, snap.generation, snap.dispatch_epoch,
                        desc.http_inflight, desc.options.MaxInflight()));
                    wrapped.Include("", desc.http_router);
                    app_router.Include(desc.options.HttpPrefix(), wrapped);
                }
                auto built = app_router.Build();
                if (!built)
                    return result<void>::err(std::move(built.error()));
                handler = std::make_shared<const bbt::infra::http::ServerHandler>(std::move(built.value()));
            } catch (const std::exception& ex) {
                return result<void>::err(MakeError(
                    ErrorCode::InternalError, std::string("publish_http: route build failed: ") + ex.what()));
            } catch (...) {
                return result<void>::err(MakeError(
                    ErrorCode::InternalError, "publish_http: route build threw non-standard exception"));
            }
        }
        if (build_hook)
            build_hook();

        std::shared_ptr<const bbt::infra::http::ServerHandler> old_http;
        {
            std::lock_guard lock(m_registry->Mutex());
            if (IsStopState(m_state.load()))
                return result<void>::ok();
            if (m_net->http_route_version != snapshot_version)
                continue;
            if (publish_service_id) {
                auto* target = m_registry->FindEntryLocked(*publish_service_id);
                if (!target || target->gate_closed ||
                    (target->state != ObjectState::Starting && target->state != ObjectState::Running))
                    return result<void>::err(MakeError(ErrorCode::Closed, "publish_http: service closed before commit"));
                target->http_published = true;
                ++m_net->http_route_version;
            }
            old_http = m_net->runtime->PublishHttp(std::move(handler));
        }
        return result<void>::ok();
    }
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
