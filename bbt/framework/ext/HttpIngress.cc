#include <bbt/framework/ext/HttpIngress.hpp>

#include <algorithm>
#include <atomic>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <exception>
#include <map>
#include <mutex>
#include <system_error>
#include <utility>
#include <vector>

#include <boost/scope/scope_exit.hpp>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/coroutine/sync/CoWaiter.hpp>

namespace bbt::framework::ext::http {
namespace {

namespace inf_http = bbt::infra::http;
constexpr std::size_t kHttpOwnerStackBytes = 256 * 1024;

bbt::infra::ListenAddress ParseListenUri(const std::string& uri) {
    const auto colon = uri.rfind(':');
    if (colon == std::string::npos || colon == 0)
        return {};
    std::uint16_t port = 0;
    const auto parsed = std::from_chars(uri.data() + colon + 1, uri.data() + uri.size(), port);
    if (parsed.ec == std::errc{} && parsed.ptr == uri.data() + uri.size())
        return {uri.substr(0, colon), port};
    return {};
}

inf_http::Reply MakeTextReply(int status, std::string body) {
    inf_http::Response resp;
    resp.status_code = status;
    resp.headers.emplace_back("Content-Type", "text/plain; charset=utf-8");
    resp.body = std::move(body);
    return inf_http::Reply::ok(std::move(resp));
}

result<void> ValidateHttpPrefix(std::string_view prefix) {
    if (prefix.empty())
        return result<void>::ok();
    if (prefix.size() > 8192 || prefix.front() != '/' || prefix.back() == '/') {
        return result<void>::err(MakeError(
            ErrorCode::InvalidArgument,
            "HttpIngress: prefix must be empty or start with '/' and not end with '/'"));
    }
    for (std::size_t begin = 1; begin <= prefix.size();) {
        const auto end = prefix.find('/', begin);
        const auto part = prefix.substr(begin, end == std::string_view::npos ? std::string_view::npos : end - begin);
        if (part.empty() || part == "." || part == "..")
            return result<void>::err(MakeError(ErrorCode::InvalidArgument, "HttpIngress: invalid prefix segment"));
        for (const unsigned char c : part) {
            const bool ok = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
                            (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.' || c == '~';
            if (!ok)
                return result<void>::err(MakeError(ErrorCode::InvalidArgument, "HttpIngress: invalid prefix character"));
        }
        if (end == std::string_view::npos)
            break;
        begin = end + 1;
    }
    return result<void>::ok();
}

struct PublishedRoute {
    ObjectId id;
    std::uint64_t generation{0};
    std::uint64_t dispatch_epoch{0};
    std::string prefix;
    inf_http::Router router;
    std::size_t max_inflight{0};
    std::shared_ptr<std::atomic_size_t> inflight{std::make_shared<std::atomic_size_t>(0)};
};

/**
 * 构造单服务 HTTP 门禁中间件：不捕获裸 CoApp* 或 CoServiceBase*，
 * 仅捕获 IngressRuntime、代次标识与该服务持久化的在途计数。
 */
inf_http::Middleware MakeServiceHttpGate(IngressRuntime runtime, const PublishedRoute& route) {
    return [runtime = std::move(runtime),
            id = route.id,
            gen = route.generation,
            epoch = route.dispatch_epoch,
            inflight = route.inflight,
            max_inflight = route.max_inflight](inf_http::Request& req, const inf_http::Next& next)
               -> inf_http::Reply {
        auto guard = runtime.AcquireServiceExecution(
            id, gen, epoch, req.context.deadline, req.context.peer_principal);
        if (!guard)
            return MakeTextReply(guard.error().code == ErrorCode::InvalidContext ? 500 : 503,
                                 guard.error().code == ErrorCode::InvalidContext ? "invalid execution context"
                                                                                 : "service unavailable");
        bool counted = false;
        if (max_inflight > 0) {
            std::size_t cur = inflight->load(std::memory_order_relaxed);
            for (;;) {
                if (cur >= max_inflight)
                    return MakeTextReply(429, "too many requests");
                if (inflight->compare_exchange_weak(
                        cur, cur + 1, std::memory_order_acq_rel, std::memory_order_relaxed)) {
                    counted = true;
                    break;
                }
            }
        }
        auto release = boost::scope::make_scope_exit([inflight, counted]() noexcept {
            if (counted)
                inflight->fetch_sub(1, std::memory_order_acq_rel);
        });
        try {
            return next(req);
        } catch (...) {
            return MakeTextReply(500, "internal server error");
        }
    };
}

}

struct HttpIngress::Impl {
    explicit Impl(IngressOptions opts)
        : options(std::move(opts)) {}

    const IngressOptions options;
    mutable std::mutex mtx;

    /* 路由与运行时绑定状态。 */
    bool attached{false};
    bool released{false};
    bool start_attempted{false};
    IngressRuntime runtime;
    std::map<ObjectId, std::shared_ptr<const PublishedRoute>> routes;
    std::uint64_t route_version{0};
    std::shared_ptr<const inf_http::ServerHandler> current_handler;
    std::function<void()> publish_build_hook_for_test;

    /* 协议 owner 同步状态：http::Server (CoRuntimeOnly) 严禁驻留于此。 */
    bbt::co::sync::CoWaiter wait_state;
    bbt::co::sync::CoWaiter stop_waiter;
    std::optional<result<void>> start_result;
    std::optional<result<void>> done_result;
    std::optional<result<void>> drain_result;
    bbt::co::Deadline drain_deadline{bbt::co::Deadline::max()};
    std::optional<Error> close_reason;
    std::optional<Error> owner_fault_for_test;
    std::string bound_endpoint;
    bool owner_pending{false};
    bool stop_accepting_requested{false};
    bool drain_requested{false};
    bool drained{false};
    bool server_ready{false};
    bool server_sealed{false};

    bool IsClosedLocked() const noexcept {
        return released || close_reason.has_value();
    }

    bbt_co_async static result<void> WaitFor(const std::shared_ptr<Impl>& impl,
                                             bbt::co::Deadline deadline,
                                             const std::function<bool()>& ready,
                                             const char* timeout_msg) {
        auto is_ready = [&] {
            std::lock_guard<std::mutex> lock(impl->mtx);
            return ready();
        };
        while (!is_ready()) {
            const auto st = bbt_co_await impl->wait_state.WaitWithCallback({deadline}, [&] {
                if (is_ready())
                    impl->wait_state.Notify();
                return true;
            });
            if (st == bbt::co::WaitStatus::Completed)
                continue;
            if (st == bbt::co::WaitStatus::TimedOut)
                return result<void>::err(MakeError(ErrorCode::TimedOut, timeout_msg));
            if (st == bbt::co::WaitStatus::Cancelled)
                return result<void>::err(MakeError(ErrorCode::Cancelled, "HTTP ingress wait cancelled"));
            return result<void>::err(MakeError(ErrorCode::RuntimeUnavailable, "HTTP ingress wait failed"));
        }
        return result<void>::ok();
    }

    bbt_co_async static result<void> ServeHttp(
        const std::shared_ptr<Impl>& impl,
        const std::shared_ptr<bbt::infra::net::IAcceptor>& acceptor,
        const inf_http::ServerOptions& server_options,
        const IngressRuntime& rt) {
        std::shared_ptr<inf_http::Server> server;
        std::optional<Error> reason;
        try {
            {
                std::lock_guard<std::mutex> lock(impl->mtx);
                if (impl->close_reason)
                    reason = *impl->close_reason;
            }
            if (!reason) {
                inf_http::ServerHandler dispatch = [impl](bbt::infra::IncomingCallContext ctx,
                                                          inf_http::IncomingRequest req) {
                    std::shared_ptr<const inf_http::ServerHandler> h;
                    {
                        std::lock_guard<std::mutex> lock(impl->mtx);
                        if (impl->IsClosedLocked())
                            return MakeTextReply(503, "service unavailable");
                        h = impl->current_handler;
                    }
                    return (h && *h) ? (*h)(std::move(ctx), std::move(req))
                                     : MakeTextReply(503, "service unavailable");
                };
                auto created = inf_http::Server::Create(acceptor, std::move(dispatch), server_options);
                if (!created)
                    reason = std::move(created.error());
                else
                    server = std::move(created).value();
            }
            if (!reason) {
                if (auto started = server->Start(); !started)
                    reason = std::move(started.error());
            }
            if (!reason) {
                {
                    std::lock_guard<std::mutex> lock(impl->mtx);
                    if (impl->close_reason)
                        reason = *impl->close_reason;
                    else {
                        impl->server_ready = true;
                        impl->start_result = result<void>::ok();
                    }
                }
                if (!reason)
                    impl->wait_state.Notify();
            }
            while (!reason) {
                bool stop_accepting = false;
                bool do_drain = false;
                bbt::co::Deadline drain_dl = bbt::co::Deadline::max();
                {
                    std::lock_guard<std::mutex> lock(impl->mtx);
                    if (impl->close_reason) {
                        reason = *impl->close_reason;
                        break;
                    }
                    if (impl->owner_fault_for_test) {
                        reason = std::move(*impl->owner_fault_for_test);
                        impl->owner_fault_for_test.reset();
                        break;
                    }
                    if (impl->stop_accepting_requested && !impl->server_sealed) {
                        stop_accepting = true;
                        impl->server_sealed = true;
                    }
                    if (impl->drain_requested && !impl->drained) {
                        do_drain = true;
                        drain_dl = impl->drain_deadline;
                    }
                }
                if (stop_accepting && server)
                    server->StopAccepting();
                if (do_drain && server) {
                    auto drained = bbt_co_await server->Shutdown(drain_dl);
                    {
                        std::lock_guard<std::mutex> lock(impl->mtx);
                        impl->drain_requested = false;
                        impl->drain_result = drained;
                        if (drained)
                            impl->drained = true;
                        if (impl->close_reason) {
                            reason = *impl->close_reason;
                            impl->wait_state.Notify();
                            break;
                        }
                    }
                    impl->wait_state.Notify();
                    continue;
                }
                const auto waited = bbt_co_await impl->stop_waiter.WaitWithCallback(
                    {},
                    [impl] {
                        bool ready = false;
                        {
                            std::lock_guard<std::mutex> lock(impl->mtx);
                            ready = impl->close_reason.has_value() ||
                                    impl->owner_fault_for_test.has_value() ||
                                    (impl->stop_accepting_requested && !impl->server_sealed) ||
                                    (impl->drain_requested && !impl->drained);
                        }
                        if (ready)
                            impl->stop_waiter.Notify();
                        return true;
                    },
                    nullptr);
                if (waited != bbt::co::WaitStatus::Completed)
                    reason = MakeError(ErrorCode::RuntimeUnavailable, "HTTP owner stop wait failed");
            }
        } catch (...) {
            reason = MakeError(ErrorCode::InternalError, "HTTP owner failed");
        }

        bool should_notify_host = false;
        {
            std::lock_guard<std::mutex> lock(impl->mtx);
            if (impl->close_reason)
                reason = impl->close_reason;
            else if (impl->start_result)
                should_notify_host = true;
        }
        if (should_notify_host) {
            Error authoritative = rt.NotifyOwnerFailure(*reason);
            std::lock_guard<std::mutex> lock(impl->mtx);
            if (!impl->close_reason)
                impl->close_reason = std::move(authoritative);
            reason = impl->close_reason;
        }
        impl->wait_state.Notify();

        if (server) {
            (void)server->Close(*reason);
            for (;;) {
                const auto st = server->Stats();
                if (st.tasks == 0 && st.inflight == 0)
                    break;
                auto drained = bbt_co_await server->Shutdown(
                    std::chrono::steady_clock::now() + std::chrono::milliseconds{50}, *reason);
                if (drained || drained.error().code != ErrorCode::TimedOut)
                    break;
            }
            server.reset();
        }
        return result<void>::err(std::move(*reason));
    }

    static void SubmitHttpOwner(const std::shared_ptr<Impl>& impl,
                                const std::shared_ptr<bbt::infra::net::IAcceptor>& acceptor,
                                const inf_http::ServerOptions& server_options,
                                const IngressRuntime& rt) {
        const auto publish_released = [impl](result<void> done) noexcept {
            {
                std::lock_guard<std::mutex> lock(impl->mtx);
                impl->owner_pending = false;
                impl->server_ready = false;
                impl->server_sealed = true;
                try {
                    if (!impl->start_result)
                        impl->start_result = done;
                    if (!impl->drained && !impl->drain_result)
                        impl->drain_result = done;
                    impl->done_result = std::move(done);
                } catch (...) {
                }
            }
            impl->wait_state.Notify();
        };
        std::shared_ptr<std::shared_ptr<bbt::infra::net::IAcceptor>> acceptor_box;
        try {
            acceptor_box = std::make_shared<std::shared_ptr<bbt::infra::net::IAcceptor>>(acceptor);
            bool submitted = false;
            // NOLINTNEXTLINE(coroutine-sugar) -- HTTP owner uses an explicit stack size (SyntaxMacro.hpp gap).
            g_scheduler->RegistCoroutineTask(
                kHttpOwnerStackBytes,
                [impl, acceptor_box, server_options, rt, publish_released] {
                    bool published = false;
                    auto ensure_released = boost::scope::make_scope_exit([&]() noexcept {
                        if (acceptor_box)
                            acceptor_box->reset();
                        if (!published) {
                            published = true;
                            try {
                                publish_released(result<void>::err(
                                    MakeError(ErrorCode::InternalError, "HTTP owner exited abnormally")));
                            } catch (...) {
                                {
                                    std::lock_guard<std::mutex> lock(impl->mtx);
                                    impl->owner_pending = false;
                                    impl->server_ready = false;
                                    impl->server_sealed = true;
                                }
                                impl->wait_state.Notify();
                            }
                        }
                    });
                    auto done = bbt_co_await ServeHttp(impl, *acceptor_box, server_options, rt);
                    acceptor_box->reset();
                    publish_released(std::move(done));
                    published = true;
                },
                submitted);
            if (submitted)
                return;
        } catch (...) {
        }
        if (acceptor_box)
            acceptor_box->reset();
        publish_released(result<void>::err(MakeError(ErrorCode::RuntimeUnavailable, "cannot submit HTTP owner")));
    }

    /**
     * 锁外合成并原子切换全局 Router 快照；upsert 与 remove 均在构建成功后一次提交，
     * 并在每次重试时按同代次复用 inflight 计数及剔除已失效陈旧路由。
     */
    static result<void> Rebuild(const std::shared_ptr<Impl>& impl,
                                const std::shared_ptr<const PublishedRoute>& upsert,
                                const ObjectId* remove_id = nullptr,
                                std::uint64_t remove_generation = 0) {
        for (;;) {
            std::vector<std::shared_ptr<const PublishedRoute>> active;
            std::vector<ObjectId> stale_ids;
            std::shared_ptr<const PublishedRoute> effective_upsert;
            std::uint64_t version = 0;
            std::function<void()> hook;
            IngressRuntime rt;
            bool will_remove_target = false;
            {
                std::lock_guard<std::mutex> lock(impl->mtx);
                if (impl->IsClosedLocked()) {
                    return upsert ? result<void>::err(MakeError(ErrorCode::Closed, "HttpIngress closed"))
                                  : result<void>::ok();
                }
                version = impl->route_version;
                hook = impl->publish_build_hook_for_test;
                rt = impl->runtime;
                if (remove_id) {
                    auto rit = impl->routes.find(*remove_id);
                    if (rit == impl->routes.end() || rit->second->generation != remove_generation)
                        return result<void>::ok();
                    will_remove_target = true;
                }
                for (const auto& [id, r] : impl->routes) {
                    if (upsert && id == upsert->id)
                        continue;
                    if (will_remove_target && id == *remove_id)
                        continue;
                    if (rt.IsServiceActive(r->id, r->generation, r->dispatch_epoch))
                        active.push_back(r);
                    else
                        stale_ids.push_back(id);
                }
                if (upsert) {
                    if (!rt.IsServiceActive(upsert->id, upsert->generation, upsert->dispatch_epoch))
                        return result<void>::err(MakeError(ErrorCode::Closed, "HttpIngress: service closed during publish"));
                    auto candidate = std::make_shared<PublishedRoute>(*upsert);
                    if (auto it = impl->routes.find(candidate->id);
                        it != impl->routes.end() && it->second->generation == candidate->generation) {
                        candidate->inflight = it->second->inflight;
                    }
                    effective_upsert = std::move(candidate);
                    active.push_back(effective_upsert);
                }
            }

            std::shared_ptr<const inf_http::ServerHandler> handler;
            if (!active.empty()) {
                try {
                    inf_http::Router app_router;
                    for (const auto& r : active) {
                        inf_http::Router wrapped;
                        wrapped.Use(MakeServiceHttpGate(rt, *r));
                        wrapped.Include("", r->router);
                        app_router.Include(r->prefix, wrapped);
                    }
                    auto built = app_router.Build();
                    if (!built)
                        return result<void>::err(std::move(built.error()));
                    handler = std::make_shared<const inf_http::ServerHandler>(std::move(built.value()));
                } catch (const std::exception& ex) {
                    return result<void>::err(MakeError(
                        ErrorCode::InternalError, std::string("HttpIngress: route build failed: ") + ex.what()));
                } catch (...) {
                    return result<void>::err(MakeError(
                        ErrorCode::InternalError, "HttpIngress: route build threw non-standard exception"));
                }
            }
            if (hook)
                hook();

            std::shared_ptr<const inf_http::ServerHandler> old_handler;
            std::vector<std::shared_ptr<const PublishedRoute>> dropped;
            {
                std::lock_guard<std::mutex> lock(impl->mtx);
                if (impl->IsClosedLocked()) {
                    return effective_upsert ? result<void>::err(MakeError(ErrorCode::Closed, "HttpIngress closed"))
                                            : result<void>::ok();
                }
                if (impl->route_version != version)
                    continue;
                for (const auto& id : stale_ids) {
                    if (auto it = impl->routes.find(id); it != impl->routes.end()) {
                        dropped.push_back(std::move(it->second));
                        impl->routes.erase(it);
                    }
                }
                if (will_remove_target) {
                    if (auto it = impl->routes.find(*remove_id);
                        it != impl->routes.end() && it->second->generation == remove_generation) {
                        dropped.push_back(std::move(it->second));
                        impl->routes.erase(it);
                    }
                }
                if (effective_upsert) {
                    if (!rt.IsServiceActive(effective_upsert->id, effective_upsert->generation, effective_upsert->dispatch_epoch))
                        return result<void>::err(MakeError(ErrorCode::Closed, "HttpIngress: service closed before commit"));
                    impl->routes[effective_upsert->id] = effective_upsert;
                    ++impl->route_version;
                } else if (will_remove_target || !stale_ids.empty()) {
                    ++impl->route_version;
                }
                old_handler = std::exchange(impl->current_handler, std::move(handler));
            }
            return result<void>::ok();
        }
    }
};

IngressOptions& IngressOptions::Listen(std::string uri) {
    m_listen_uri = std::move(uri);
    m_listen_addr = ParseListenUri(*m_listen_uri);
    return *this;
}

std::shared_ptr<HttpIngress> HttpIngress::Create(IngressOptions options) {
    return std::shared_ptr<HttpIngress>(new HttpIngress(std::move(options)));
}

HttpIngress::HttpIngress(IngressOptions options)
    : m_impl(std::make_shared<Impl>(std::move(options))) {}

HttpIngress::~HttpIngress() noexcept {
    Close(MakeError(ErrorCode::Closed, "HTTP ingress destroyed"));
}

bbt_co_domain_only result<void> HttpIngress::Publish(const ObjectHandle& service,
                                                     std::string prefix,
                                                     inf_http::Router router,
                                                     std::size_t max_inflight) {
    if (auto valid = ValidateHttpPrefix(prefix); !valid)
        return valid;
    IngressRuntime rt;
    {
        std::lock_guard<std::mutex> lock(m_impl->mtx);
        if (m_impl->IsClosedLocked())
            return result<void>::err(MakeError(ErrorCode::Closed, "HttpIngress closed"));
        rt = m_impl->runtime;
    }
    if (!rt)
        return result<void>::err(MakeError(ErrorCode::InvalidArgument, "HttpIngress is not attached to a CoApp"));
    auto target = rt.ResolvePublishTarget(service);
    if (!target)
        return result<void>::err(std::move(target.error()));

    try {
        inf_http::Router probe;
        probe.Include(prefix, router);
        if (auto ok = probe.Build(); !ok)
            return result<void>::err(std::move(ok.error()));
    } catch (const std::exception& ex) {
        return result<void>::err(MakeError(
            ErrorCode::InternalError, std::string("HttpIngress: route validation failed: ") + ex.what()));
    } catch (...) {
        return result<void>::err(MakeError(
            ErrorCode::InternalError, "HttpIngress: route validation threw non-standard exception"));
    }

    auto spec = std::make_shared<PublishedRoute>();
    spec->id = target.value().service_id;
    spec->generation = target.value().generation;
    spec->dispatch_epoch = target.value().dispatch_epoch;
    spec->prefix = std::move(prefix);
    spec->router = std::move(router);
    spec->max_inflight = max_inflight;
    return Impl::Rebuild(m_impl, spec);
}

bbt_co_domain_only result<void> HttpIngress::Unpublish(const ObjectHandle& service) {
    IngressRuntime rt;
    std::uint64_t generation = 0;
    {
        std::lock_guard<std::mutex> lock(m_impl->mtx);
        if (m_impl->IsClosedLocked())
            return result<void>::ok();
        rt = m_impl->runtime;
        auto it = m_impl->routes.find(service.Id());
        if (it == m_impl->routes.end())
            return result<void>::ok();
        generation = it->second->generation;
    }
    if (!rt || !rt.OwnsServiceGeneration(service, generation))
        return result<void>::ok();
    const ObjectId service_id = service.Id();
    return Impl::Rebuild(m_impl, nullptr, &service_id, generation);
}

result<void> HttpIngress::AttachRuntime(IngressRuntime runtime) {
    if (!runtime)
        return result<void>::err(MakeError(ErrorCode::InvalidArgument, "HttpIngress: runtime is empty"));
    std::lock_guard<std::mutex> lock(m_impl->mtx);
    if (m_impl->attached) {
        return result<void>::err(MakeError(
            ErrorCode::InvalidArgument, "HttpIngress: already attached to another CoApp"));
    }
    m_impl->runtime = std::move(runtime);
    m_impl->attached = true;
    return result<void>::ok();
}

result<void> HttpIngress::ValidateConfig(const bbt::infra::NetworkLimits& limits) const {
    if (!m_impl->options.ListenUri().has_value() || m_impl->options.ListenAddr().host.empty())
        return result<void>::err(MakeError(ErrorCode::InvalidArgument, "HttpIngress: invalid listen address"));
    return bbt::infra::ValidateNetworkLimits(limits);
}

std::optional<bbt::infra::ListenAddress> HttpIngress::ListenAddress() const {
    return m_impl->options.ListenUri() ? std::optional<bbt::infra::ListenAddress>{m_impl->options.ListenAddr()}
                                       : std::nullopt;
}

bbt_co_async result<void> HttpIngress::Start(const IngressTransport& transport, bbt::co::Deadline deadline) {
    if (!bbt::co::IsInCoroutineContext())
        return result<void>::err(MakeError(ErrorCode::InvalidContext, "HTTP ingress startup requires a coroutine"));
    if (!transport.acceptor)
        return result<void>::err(MakeError(ErrorCode::InvalidArgument, "HTTP ingress requires an acceptor"));
    if (auto valid = ValidateConfig(transport.limits); !valid)
        return valid;

    inf_http::ServerOptions opts;
    opts.limits = transport.limits;
    opts.max_target_bytes = std::min(opts.max_target_bytes, transport.limits.max_header_bytes);

    IngressRuntime rt;
    {
        std::lock_guard<std::mutex> lock(m_impl->mtx);
        if (m_impl->close_reason)
            return result<void>::err(*m_impl->close_reason);
        if (m_impl->released)
            return result<void>::err(MakeError(ErrorCode::Closed, "HTTP ingress already released"));
        if (m_impl->start_attempted || m_impl->owner_pending || m_impl->server_ready)
            return result<void>::err(MakeError(ErrorCode::RuntimeUnavailable, "HTTP ingress already started"));
        rt = transport.runtime ? transport.runtime : m_impl->runtime;
        if (!rt)
            return result<void>::err(MakeError(ErrorCode::InvalidArgument, "HTTP ingress runtime unavailable"));
        m_impl->bound_endpoint = transport.bound_endpoint;
        m_impl->start_attempted = true;
        m_impl->owner_pending = true;
    }

    Impl::SubmitHttpOwner(m_impl, transport.acceptor, opts, rt);
    auto waited = bbt_co_await Impl::WaitFor(
        m_impl, deadline,
        [this] { return m_impl->start_result.has_value() || m_impl->close_reason.has_value(); },
        "HTTP owner startup timed out");
    if (!waited)
        return waited;
    std::lock_guard<std::mutex> lock(m_impl->mtx);
    return m_impl->close_reason ? result<void>::err(*m_impl->close_reason) : *m_impl->start_result;
}

void HttpIngress::StopAccepting() noexcept {
    {
        std::lock_guard<std::mutex> lock(m_impl->mtx);
        if (m_impl->server_ready)
            m_impl->stop_accepting_requested = true;
    }
    m_impl->stop_waiter.Notify();
}

bbt_co_async result<void> HttpIngress::CoDrain(bbt::co::Deadline deadline) {
    if (!bbt::co::IsInCoroutineContext())
        return result<void>::err(MakeError(ErrorCode::InvalidContext, "HTTP handler drain requires a coroutine"));
    {
        std::lock_guard<std::mutex> lock(m_impl->mtx);
        if (m_impl->close_reason)
            return result<void>::err(*m_impl->close_reason);
        if ((!m_impl->owner_pending && !m_impl->server_ready) || m_impl->drained)
            return result<void>::ok();
        m_impl->stop_accepting_requested = true;
        m_impl->drain_requested = true;
        m_impl->drain_deadline = deadline;
        m_impl->drain_result.reset();
    }
    m_impl->stop_waiter.Notify();
    auto waited = bbt_co_await Impl::WaitFor(
        m_impl, deadline,
        [this] {
            return m_impl->drained || m_impl->drain_result.has_value() ||
                   m_impl->close_reason.has_value() || !m_impl->owner_pending;
        },
        "HTTP inbound handlers still running");
    if (!waited)
        return waited;
    std::lock_guard<std::mutex> lock(m_impl->mtx);
    if (m_impl->close_reason)
        return result<void>::err(*m_impl->close_reason);
    return m_impl->drained ? result<void>::ok()
                           : (m_impl->drain_result ? *m_impl->drain_result : result<void>::ok());
}

void HttpIngress::Release() noexcept {
    std::shared_ptr<const inf_http::ServerHandler> old_handler;
    std::map<ObjectId, std::shared_ptr<const PublishedRoute>> old_routes;
    IngressRuntime old_runtime;
    {
        std::lock_guard<std::mutex> lock(m_impl->mtx);
        m_impl->released = true;
        old_handler = std::move(m_impl->current_handler);
        old_routes = std::move(m_impl->routes);
        old_runtime = std::move(m_impl->runtime);
    }
}

void HttpIngress::Close(Error reason) noexcept {
    {
        std::lock_guard<std::mutex> lock(m_impl->mtx);
        if (!m_impl->close_reason)
            m_impl->close_reason = std::move(reason);
        m_impl->bound_endpoint.clear();
    }
    m_impl->stop_waiter.Notify();
    m_impl->wait_state.Notify();
}

bbt_co_async result<void> HttpIngress::CoWaitReleased(bbt::co::Deadline deadline) {
    if (!bbt::co::IsInCoroutineContext())
        return result<void>::err(MakeError(ErrorCode::InvalidContext, "HTTP release wait requires a coroutine"));
    {
        std::lock_guard<std::mutex> lock(m_impl->mtx);
        if (!m_impl->close_reason)
            return result<void>::err(MakeError(ErrorCode::InvalidContext, "HTTP release wait requires closing ingress"));
    }
    return bbt_co_await Impl::WaitFor(
        m_impl, deadline, [this] { return !m_impl->owner_pending; }, "HTTP owner has not settled");
}

std::string HttpIngress::BoundEndpoint() const {
    std::lock_guard<std::mutex> lock(m_impl->mtx);
    return m_impl->bound_endpoint;
}

std::shared_ptr<const inf_http::ServerHandler> detail::HttpIngressTestAccess::CurrentHandler(
    const HttpIngress& ingress) {
    std::lock_guard<std::mutex> lock(ingress.m_impl->mtx);
    return ingress.m_impl->current_handler;
}

void detail::HttpIngressTestAccess::SetPublishBuildHook(HttpIngress& ingress, std::function<void()> hook) {
    std::lock_guard<std::mutex> lock(ingress.m_impl->mtx);
    ingress.m_impl->publish_build_hook_for_test = std::move(hook);
}

void detail::HttpIngressTestAccess::InjectOwnerFault(HttpIngress& ingress, Error error) {
    {
        std::lock_guard<std::mutex> lock(ingress.m_impl->mtx);
        ingress.m_impl->owner_fault_for_test = std::move(error);
    }
    ingress.m_impl->stop_waiter.Notify();
}

bool detail::HttpIngressTestAccess::HasServer(const HttpIngress& ingress) {
    std::lock_guard<std::mutex> lock(ingress.m_impl->mtx);
    return ingress.m_impl->server_ready;
}

bool detail::HttpIngressTestAccess::OwnerReleased(const HttpIngress& ingress) {
    std::lock_guard<std::mutex> lock(ingress.m_impl->mtx);
    return ingress.m_impl->done_result.has_value();
}

}
