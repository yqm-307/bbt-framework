/**
 * framework CoApp 生命周期与受管对象装配。
 *
 * 条目引用纪律：Registry 使用 std::list 存储条目，删除其他条目不使指针
 * 失效；但任何锁外 hook/事件派发/析构仍只携带 ObjectId 与对象 owner（
 * shared_ptr<void> 的 callback lease），回到锁内再 FindEntry 重查，防止
 * 目标条目在解锁期间已被销毁。
 */

#include <algorithm>
#include <atomic>
#include <chrono>
#include <exception>
#include <functional>
#include <mutex>
#include <set>
#include <stdexcept>
#include <unordered_map>
#include <unordered_set>
#include <utility>

#include <boost/scope/scope_exit.hpp>
#include <boost/scope/scope_fail.hpp>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/coroutine/object/CoObject.hpp>
#include <bbt/coroutine/sync/CoWaiter.hpp>

#include <bbt/framework/CoApp.hpp>
#include <bbt/framework/internal/AppRuntimeState.hpp>
#include <bbt/framework/internal/CoAppNetworkState.hpp>
#include <bbt/framework/internal/CoAppSeam.hpp>
#include <bbt/framework/internal/InboundDispatcher.hpp>
#include <bbt/framework/internal/InfraHttpHost.hpp>
#include <bbt/infra/net/TcpClient.hpp>

namespace bbt::framework {

namespace {

struct EntityCounters {
    std::atomic<std::uint64_t> created_total{0};
    std::atomic<std::uint64_t> destroyed_total{0};
    std::atomic<std::uint64_t> alive{0};
    std::atomic<std::uint64_t> peak_alive{0};
};

static_assert(std::atomic<std::uint64_t>::is_always_lock_free);
EntityCounters g_entity_stats[3];

EntityCounters* EntityStatsBucket(ObjectKind kind) noexcept {
    switch (kind) {
    case ObjectKind::App:
        return &g_entity_stats[0];
    case ObjectKind::Service:
        return &g_entity_stats[1];
    case ObjectKind::Component:
        return &g_entity_stats[2];
    }
    return nullptr;
}

void OnEntityCreated(ObjectKind kind) noexcept {
    auto& stats = *EntityStatsBucket(kind);
    stats.created_total.fetch_add(1, std::memory_order_relaxed);
    const auto alive = stats.alive.fetch_add(1, std::memory_order_relaxed) + 1;
    auto peak = stats.peak_alive.load(std::memory_order_relaxed);
    while (peak < alive && !stats.peak_alive.compare_exchange_weak(peak, alive, std::memory_order_relaxed)) {
    }
}

void OnEntityDestroyed(ObjectKind kind) noexcept {
    auto& stats = *EntityStatsBucket(kind);
    stats.alive.fetch_sub(1, std::memory_order_relaxed);
    stats.destroyed_total.fetch_add(1, std::memory_order_relaxed);
}

/**
 * 类型化删除在最后一个 owner 归还时执行；控制块分配失败或登记失败不记账。
 */
template <ObjectKind Kind, class T, class Destroy>
std::shared_ptr<T> MakeEntityOwner(T* object, Destroy destroy,
                                   const std::shared_ptr<std::atomic<bool>>& armed) {
    return std::shared_ptr<T>(object, [armed, destroy = std::move(destroy)](T* ptr) noexcept {
        destroy(ptr);
        if (armed->exchange(false, std::memory_order_acq_rel))
            OnEntityDestroyed(Kind);
    });
}

template <ObjectKind Kind, class T, class Destroy>
std::shared_ptr<void> MakeManagedObjectOwner(T* object, Destroy destroy,
                                             const std::shared_ptr<std::atomic<bool>>& armed) {
    return std::shared_ptr<void>(static_cast<void*>(object),
                                 [object, armed, destroy = std::move(destroy)](void*) noexcept {
                                     destroy(object);
                                     if (armed->exchange(false, std::memory_order_acq_rel))
                                         OnEntityDestroyed(Kind);
                                 });
}

void CommitEntity(ObjectKind kind, std::atomic<bool>& armed) noexcept {
    OnEntityCreated(kind);
    armed.store(true, std::memory_order_release);
}

bool IsStopState(AppState state) {
    return state == AppState::Stopping || state == AppState::StopIncomplete || state == AppState::Stopped;
}

/**
 * hook 错误捕获：业务 hook 的错误返回原样透出；异常 → InternalError。
 */
template <class F>
result<void> RunHookCaught(F&& fn) {
    try {
        return fn();
    } catch (const std::exception& ex) {
        Error e = MakeError(ErrorCode::InternalError,
                            std::string("hook threw: ") + ex.what());
        e.domain = "framework";
        return result<void>::err(std::move(e));
    } catch (...) {
        Error e = MakeError(ErrorCode::InternalError, "hook threw (non-std)");
        e.domain = "framework";
        return result<void>::err(std::move(e));
    }
}

bool CheckPlanCycle(
    const std::vector<detail::ComponentPlanEntry>& components,
    const std::vector<detail::ComponentBindingPlan>& bindings,
    std::string* out_chain) {
    std::unordered_map<std::string, std::vector<std::string>> adj;
    for (const auto& c : components)
        adj.emplace(c.role, std::vector<std::string>{});
    for (const auto& b : bindings)
        adj[b.subject_component].push_back(b.target_component);

    /* 0=未访问，1=递归栈中，2=已完成。 */
    std::unordered_map<std::string, int> color;
    std::vector<std::string> stack;
    std::function<bool(const std::string&)> dfs = [&](const std::string& u) -> bool {
        color[u] = 1;
        stack.push_back(u);
        for (const auto& v : adj[u]) {
            const int c = color[v];
            if (c == 1) {
                if (out_chain) {
                    out_chain->clear();
                    bool started = false;
                    for (const auto& node : stack) {
                        if (node == v)
                            started = true;
                        if (started) {
                            if (!out_chain->empty())
                                *out_chain += " -> ";
                            *out_chain += node;
                        }
                    }
                    *out_chain += " -> " + v;
                }
                return true;
            }
            if (c == 0 && dfs(v))
                return true;
        }
        stack.pop_back();
        color[u] = 2;
        return false;
    };
    for (const auto& c : components) {
        if (color[c.role] == 0 && dfs(c.role))
            return true;
    }
    return false;
}

std::vector<std::size_t> PlanTopoOrder(
    const std::vector<detail::ComponentPlanEntry>& components,
    const std::vector<detail::ComponentBindingPlan>& bindings) {
    std::unordered_map<std::string, std::size_t> index_of;
    for (std::size_t i = 0; i < components.size(); ++i)
        index_of.emplace(components[i].role, i);
    std::vector<std::vector<std::size_t>> deps(components.size());
    for (const auto& b : bindings)
        deps[index_of.at(b.subject_component)].push_back(index_of.at(b.target_component));

    std::vector<bool> visited(components.size(), false);
    std::vector<std::size_t> order;
    order.reserve(components.size());
    std::function<void(std::size_t)> visit = [&](std::size_t idx) {
        if (visited[idx])
            return;
        visited[idx] = true;
        for (std::size_t dep : deps[idx])
            visit(dep);
        order.push_back(idx);
    };
    for (std::size_t i = 0; i < components.size(); ++i)
        visit(i);
    return order;
}

}

EntityLifecycleStats GetEntityLifecycleStats(ObjectKind kind) noexcept {
    const auto* stats = EntityStatsBucket(kind);
    if (!stats)
        return {};
    return {stats->created_total.load(std::memory_order_relaxed),
            stats->destroyed_total.load(std::memory_order_relaxed),
            stats->alive.load(std::memory_order_relaxed),
            stats->peak_alive.load(std::memory_order_relaxed)};
}

std::shared_ptr<CoApp> CoApp::Create(AppOptions options, std::string name) {
    return _Create(std::move(options), std::move(name), {});
}

struct detail::CoAppTestAccess {
    bbt_co_domain_only static std::shared_ptr<CoApp> CreateWithGate(
        AppOptions options, std::string name, std::shared_ptr<detail::HostGate> gate) {
        return CoApp::_Create(std::move(options), std::move(name), std::move(gate));
    }

    bbt_co_domain_only static std::shared_ptr<CoApp> Create(AppOptions options, CoAppSeam seam);

    bbt_co_async static result<bbt::infra::rpc::Response> Dispatch(
        CoApp& app, const bbt::infra::rpc::Request& request) {
        return bbt_co_await app.dispatch_inbound(request);
    }

    bbt_co_domain_only static std::shared_ptr<Registry> GetRegistry(const CoApp& app) {
        return app.m_registry;
    }

    bbt_co_domain_only static std::shared_ptr<const bbt::infra::http::ServerHandler> GetHttpHandler(const CoApp& app) {
        return app.m_net->runtime->GetHttpHandler();
    }

    bbt_co_domain_only static void SetHttpPublishBuildHook(CoApp& app, std::function<void()> hook) {
        std::lock_guard<std::mutex> lock(app.m_registry->Mutex());
        app.m_net->http_publish_build_hook_for_test = std::move(hook);
    }
};

bbt_co_domain_only std::shared_ptr<CoApp> MakeCoAppWithHostGateForTest(AppOptions options, std::string name,
                                                                       std::shared_ptr<detail::HostGate> gate) {
    return detail::CoAppTestAccess::CreateWithGate(std::move(options), std::move(name), std::move(gate));
}

std::shared_ptr<CoApp> CoApp::_Create(AppOptions options, std::string name, std::shared_ptr<detail::HostGate> gate) {
    bbt::co::RequireCoroutineContext();
    auto armed = std::make_shared<std::atomic<bool>>(false);
    auto app = MakeEntityOwner<ObjectKind::App>(
        new CoApp(std::move(options), std::move(name), std::move(gate)), std::default_delete<CoApp>{}, armed);
    app->m_net->self_app = app;
    CommitEntity(ObjectKind::App, *armed);
    return app;
}

namespace {

ObjectState AppStateToObjectState(AppState state) noexcept {
    switch (state) {
    case AppState::Created:
        return ObjectState::Created;
    case AppState::Starting:
        return ObjectState::Starting;
    case AppState::Running:
        return ObjectState::Running;
    case AppState::Stopping:
        return ObjectState::Stopping;
    case AppState::StopIncomplete:
        return ObjectState::StopIncomplete;
    case AppState::Stopped:
        return ObjectState::Stopped;
    }
    return ObjectState::Unknown;
}

std::shared_ptr<detail::Registry> MakeRegistry(const AppOptions& options) {
    detail::Registry::Limits limits;
    limits.max_objects = options.MaxObjects();
    limits.max_bindings = options.MaxBindings();
    limits.max_observers = options.MaxObservers();
    limits.max_tasks = options.MaxTasks();
    limits.lifecycle_budget = options.LifecycleBudget();
    limits.shutdown_budget = options.ShutdownBudget();
    return std::make_shared<detail::Registry>(limits);
}

}

struct CoApp::ShutdownSignal {
    void Request(std::error_code failure = {}) noexcept {
        std::shared_ptr<bbt::co::sync::CoWaiter> waiting;
        {
            std::lock_guard<std::mutex> lock(mutex);
            requested = true;
            if (!network_failure)
                network_failure = failure;
            waiting = waiter;
        }
        if (waiting)
            waiting->Notify();
    }

    std::mutex mutex;
    bool requested{false};
    std::error_code network_failure;
    std::shared_ptr<bbt::co::sync::CoWaiter> waiter;
};

namespace {

class SeamNetworkHost final : public INetworkHost {
public:
    SeamNetworkHost(std::shared_ptr<INetworkHost> inner, RpcSendAppFn rpc_send,
                    std::shared_ptr<bbt::infra::net::ISource> network_source)
        : m_inner(std::move(inner)),
          m_rpc_send(std::move(rpc_send)),
          m_network_source(std::move(network_source)) {}

    result<void> Create() override { return m_inner->Create(); }
    bbt_co_async result<void> Start(bbt::co::Deadline deadline) override {
        return bbt_co_await m_inner->Start(deadline);
    }
    void StopAccepting() noexcept override { m_inner->StopAccepting(); }
    bbt_co_async result<void> WaitHandlersDone(bbt::co::Deadline deadline) override {
        return bbt_co_await m_inner->WaitHandlersDone(deadline);
    }
    bbt_co_async result<void> WaitHttpHandlersDone(bbt::co::Deadline deadline) override {
        return bbt_co_await m_inner->WaitHttpHandlersDone(deadline);
    }
    void Close(bbt::infra::Error reason) noexcept override { m_inner->Close(std::move(reason)); }
    bbt_co_async result<void> CoWaitOwnersReleased(bbt::co::Deadline deadline) override {
        return bbt_co_await m_inner->CoWaitOwnersReleased(deadline);
    }
    std::optional<bbt::infra::Error> CloseReason() const noexcept override { return m_inner->CloseReason(); }
    void InstallRpcHandler(RpcDispatch handler) override { m_inner->InstallRpcHandler(std::move(handler)); }
    void InstallHttpHandler(HttpDispatch handler) override { m_inner->InstallHttpHandler(std::move(handler)); }
    bbt_co_async result<bbt::infra::rpc::Response> RpcCall(
        std::string_view target, const bbt::infra::rpc::Request& request,
        const bbt::infra::CallOptions& options) override {
        if (!m_rpc_send)
            return result<bbt::infra::rpc::Response>::err(MakeError(
                ErrorCode::RuntimeUnavailable, "CoApp: rpc_send egress not configured"));
        return bbt_co_await m_rpc_send(target, request, options);
    }
    std::string BoundEndpoint() const override { return m_inner->BoundEndpoint(); }
    result<std::shared_ptr<bbt::infra::net::ISource>> BorrowNetworkSource(bool) override {
        if (m_network_source)
            return result<std::shared_ptr<bbt::infra::net::ISource>>::ok(m_network_source);
        return result<std::shared_ptr<bbt::infra::net::ISource>>::err(MakeError(
            ErrorCode::RuntimeUnavailable, "no shared network source installed"));
    }

private:
    std::shared_ptr<INetworkHost> m_inner;
    RpcSendAppFn m_rpc_send;
    std::shared_ptr<bbt::infra::net::ISource> m_network_source;
};

struct RpcAdmission final : public bbt::co::CoRuntimeOnly {
    explicit RpcAdmission(std::shared_ptr<AppRuntimeState> runtime_state)
        : state(std::move(runtime_state)) {}

    std::shared_ptr<AppRuntimeState> state;

    bbt_co_async result<bbt::infra::rpc::Response> operator()(
        const bbt::infra::rpc::Request& request, const std::function<void()>& on_dispatched,
        std::uint64_t local_attempt_id) const {
        return bbt_co_await state->Dispatch(request, on_dispatched, local_attempt_id);
    }
};

struct HttpAdmission final : public bbt::co::CoRuntimeOnly {
    explicit HttpAdmission(std::shared_ptr<AppRuntimeState> runtime_state)
        : state(std::move(runtime_state)) {}

    std::shared_ptr<AppRuntimeState> state;

    bbt::infra::result<bbt::infra::http::Response> operator()(
        bbt::infra::IncomingCallContext context,
        bbt::infra::http::IncomingRequest request) const {
        return state->DispatchHttp(std::move(context), std::move(request));
    }
};

std::shared_ptr<AppRuntimeState> MakeRuntimeState(
    const AppOptions& options, const std::shared_ptr<INetworkHost>& host) {
    auto runtime = std::make_shared<AppRuntimeState>();
    for (const auto& r : options.StaticRoutes())
        runtime->routes.emplace(r.service_name, r.address);
    runtime->dynamic_routes = options.DynamicRoutes();
    runtime->rpc_policy = options.RpcPolicyPtr();
    runtime->host = host;
    runtime->local_identity = options.LocalIdentity();
    return runtime;
}

}

CoApp::CoApp(AppOptions options, std::string name, std::shared_ptr<detail::HostGate> gate)
    : m_options(std::move(options)),
      m_object_info(bbt::co::CreateObjectInfo("framework.CoApp", std::move(name))),
      m_net(std::make_unique<NetworkState>()),
      m_shutdown(std::make_shared<ShutdownSignal>()) {
    m_registry = MakeRegistry(m_options);
    auto registered = _RegisterAppObject();
    if (!registered)
        throw std::runtime_error(registered.error().message);

    const bool has_rpc_listen = m_options.ListenUri().has_value();
    const bool has_rpc_egress = has_rpc_listen || !m_options.StaticRoutes().empty() ||
                                m_options.DynamicRoutes() != nullptr || !m_options.LocalIdentity().empty();
    m_net->host = std::make_shared<InfraHttpHost>(
        m_options.NetworkLimits(), m_options.ListenAddr(),
        m_options.LocalIdentity(), [signal = m_shutdown](std::error_code error) noexcept { signal->Request(error); },
        nullptr, std::move(gate), m_options.ListenHttpAddr(), has_rpc_egress);
    m_net->runtime = MakeRuntimeState(m_options, m_net->host);
    m_net->host->InstallRpcHandler(RpcAdmission{m_net->runtime});
    m_net->host->InstallHttpHandler(HttpAdmission{m_net->runtime});
}

CoApp::CoApp(AppOptions options, CoAppSeam seam)
    : m_options(std::move(options)),
      m_object_info(bbt::co::CreateObjectInfo("framework.CoApp", "app")),
      m_net(std::make_unique<NetworkState>()),
      m_shutdown(std::make_shared<ShutdownSignal>()) {
    m_registry = MakeRegistry(m_options);
    auto registered = _RegisterAppObject();
    if (!registered)
        throw std::runtime_error(registered.error().message);

    if (seam.host)
        m_net->host = std::make_shared<SeamNetworkHost>(
            std::move(seam.host), std::move(seam.rpc_send), std::move(seam.network_source));
    m_net->runtime = MakeRuntimeState(m_options, m_net->host);
}

bbt_co_domain_only std::shared_ptr<CoApp> MakeCoAppForTest(AppOptions options, CoAppSeam seam) {
    return detail::CoAppTestAccess::Create(std::move(options), std::move(seam));
}

bbt_co_domain_only std::shared_ptr<CoApp> detail::CoAppTestAccess::Create(AppOptions options, CoAppSeam seam) {
    bbt::co::RequireCoroutineContext();
    auto armed = std::make_shared<std::atomic<bool>>(false);
    auto app = MakeEntityOwner<ObjectKind::App>(
        new CoApp(std::move(options), std::move(seam)), std::default_delete<CoApp>{}, armed);
    app->m_net->self_app = app;
    CommitEntity(ObjectKind::App, *armed);
    return app;
}

bbt_co_async result<bbt::infra::rpc::Response> DispatchInboundForTest(
    CoApp& app,
    const bbt::infra::rpc::Request& request) {
    return bbt_co_await detail::CoAppTestAccess::Dispatch(app, request);
}

CoApp::~CoApp() {
    m_net->runtime->Release();
}

result<TypeId> CoApp::_RegisterType(detail::RegisteredType type) {
    std::lock_guard lock(m_registry->Mutex());
    if (IsStopState(m_state.load()))
        return result<TypeId>::err(MakeError(ErrorCode::Closed, "RegisterType: app is stopping or stopped"));
    if (type.info.type_key.empty())
        return result<TypeId>::err(MakeError(ErrorCode::InvalidArgument, "RegisterType: empty type key"));
    for (const auto& existing : m_net->types) {
        if (existing->info.type_key == type.info.type_key || existing->cpp_type == type.cpp_type)
            return result<TypeId>::err(MakeError(ErrorCode::InvalidArgument, "RegisterType: duplicate type '" + type.info.type_key + "'"));
    }
    std::unordered_set<std::string_view> roles;
    for (const auto& dep : type.info.dependencies) {
        if (dep.role.empty() || (!dep.cpp_type && dep.type_key.empty()) || !roles.insert(dep.role).second)
            return result<TypeId>::err(MakeError(ErrorCode::InvalidArgument, "RegisterType: invalid role declaration on '" + type.info.type_key + "'"));
    }
    type.info.id.value = detail::Registry::NextTypeId();
    auto stored = std::make_shared<const detail::RegisteredType>(std::move(type));
    m_net->types.push_back(stored);
    return result<TypeId>::ok(stored->info.id);
}

result<std::shared_ptr<const detail::RegisteredType>> CoApp::_GetType(std::string_view key) const {
    std::lock_guard lock(m_registry->Mutex());
    for (const auto& type : m_net->types) {
        if (type->info.type_key == key)
            return result<std::shared_ptr<const detail::RegisteredType>>::ok(type);
    }
    return result<std::shared_ptr<const detail::RegisteredType>>::err(MakeError(ErrorCode::NotFound, "type not found: '" + std::string(key) + "'"));
}

result<std::shared_ptr<const detail::RegisteredType>> CoApp::_GetType(TypeId id) const {
    std::lock_guard lock(m_registry->Mutex());
    for (const auto& type : m_net->types) {
        if (type->info.id == id)
            return result<std::shared_ptr<const detail::RegisteredType>>::ok(type);
    }
    return result<std::shared_ptr<const detail::RegisteredType>>::err(MakeError(ErrorCode::NotFound, "type id not found"));
}

std::shared_ptr<const detail::RegisteredType> CoApp::_FindCppTypeLocked(const std::type_info& type) const {
    for (const auto& registered : m_net->types) {
        if (*registered->cpp_type == type)
            return registered;
    }
    return {};
}

std::shared_ptr<const detail::RegisteredType> CoApp::_FindRegisteredType(const std::type_info& type) const {
    std::lock_guard lock(m_registry->Mutex());
    return _FindCppTypeLocked(type);
}

RegistryStats CoApp::GetRegistryStats() const noexcept {
    return m_registry->Stats();
}

DispatcherStats CoApp::GetDispatcherStats() const noexcept {
    if (auto dispatcher = m_net->runtime->GetDispatcher())
        return dispatcher->Stats();
    return m_net->dispatcher_totals->Stats();
}

result<void> CoApp::_RegisterAppObject() {
    std::lock_guard<std::mutex> lk(m_registry->Mutex());
    auto r = m_registry->CreateEntryLocked(
        ObjectKind::App, "framework.CoApp", m_object_info.name,
        {}, typeid(CoApp), {});
    if (!r)
        return result<void>::err(std::move(r.error()));
    auto* e = r.value();
    m_self = m_registry->MakeHandleLocked(*e);
    e->state = ObjectState::Created;
    return result<void>::ok();
}

void CoApp::_SetAppStateLocked(AppState state) noexcept {
    m_state.store(state, std::memory_order_release);
    if (auto* e = m_registry->FindEntryLocked(m_self.Id())) {
        e->state = AppStateToObjectState(state);
        e->gate_closed = state == AppState::Stopping || state == AppState::StopIncomplete || state == AppState::Stopped;
        ++e->revision;
    }
}

void CoApp::_SetAppState(AppState state) noexcept {
    std::lock_guard<std::mutex> lk(m_registry->Mutex());
    _SetAppStateLocked(state);
}

result<ObjectHandle> CoApp::FindService(std::string_view service) const {
    return _FindServiceImpl(service, nullptr);
}

result<ObjectHandle> CoApp::_FindServiceImpl(std::string_view service, const std::type_info* type) const {
    std::lock_guard lk(m_registry->Mutex());
    auto* e = m_registry->FindServiceLocked(service);
    if (!e)
        return result<ObjectHandle>::err(MakeError(ErrorCode::NotFound,
                                                   "FindService: service not found: '" + std::string(service) + "'"));
    if (type && *e->object_type != *type)
        return result<ObjectHandle>::err(MakeError(ErrorCode::InvalidArgument,
                                                   "FindService: service type mismatch: '" + std::string(service) + "'"));
    return result<ObjectHandle>::ok(m_registry->MakeHandleLocked(*e));
}

result<ObjectHandle> CoApp::FindObject(const ObjectId& id) const {
    std::lock_guard lock(m_registry->Mutex());
    const auto* entry = m_registry->FindEntryLocked(id);
    if (!entry)
        return result<ObjectHandle>::err(MakeError(ErrorCode::NotFound, "FindObject: instance not found"));
    return result<ObjectHandle>::ok(m_registry->MakeHandleLocked(*entry));
}

result<ObjectHandle> CoApp::_FindServiceComponentImpl(
    const ObjectHandle& service, const std::type_info* ctype, std::string_view role) const {
    std::lock_guard lk(m_registry->Mutex());
    auto resolved = m_registry->ResolveHandleLocked(service);
    if (!resolved)
        return result<ObjectHandle>::err(std::move(resolved.error()));
    const auto* svc = resolved.value();
    if (svc->kind != ObjectKind::Service)
        return result<ObjectHandle>::err(MakeError(ErrorCode::InvalidArgument,
                                                   "FindServiceComponent: handle must reference a Service"));
    if (!ctype) {
        auto found = m_registry->FindUntypedServiceComponentLocked(svc->id, role);
        if (!found)
            return result<ObjectHandle>::err(std::move(found.error()));
        return result<ObjectHandle>::ok(m_registry->MakeHandleLocked(*found.value()));
    }
    auto* e = m_registry->FindServiceComponentLocked(svc->id, *ctype, role);
    if (!e)
        return result<ObjectHandle>::err(MakeError(ErrorCode::NotFound,
                                                   "FindServiceComponent: component not found: '" + std::string(role) + "'"));
    return result<ObjectHandle>::ok(m_registry->MakeHandleLocked(*e));
}

result<ObjectHandle> CoApp::FindServiceComponent(const ObjectHandle& service, std::string_view role) const {
    return _FindServiceComponentImpl(service, nullptr, role);
}

result<std::shared_ptr<CoComponent>> CoApp::_GetServiceComponentImpl(
    const ObjectHandle& service, const std::type_info& ctype, std::string_view role) const {
    using Result = result<std::shared_ptr<CoComponent>>;
    if (!bbt::co::IsInCoroutineContext())
        return Result::err(MakeError(ErrorCode::InvalidContext, "GetServiceComponent requires coroutine context"));
    std::lock_guard<std::mutex> lk(m_registry->Mutex());
    auto resolved = m_registry->ResolveHandleLocked(service);
    if (!resolved)
        return Result::err(std::move(resolved.error()));
    const auto* svc = resolved.value();
    if (svc->kind != ObjectKind::Service)
        return Result::err(MakeError(ErrorCode::InvalidArgument,
                                     "GetServiceComponent: handle must reference a Service"));
    if (auto* entry = m_registry->FindServiceComponentLocked(svc->id, ctype, role))
        return Result::ok(std::static_pointer_cast<CoComponent>(entry->object));
    auto any = m_registry->FindUntypedServiceComponentLocked(svc->id, role);
    if (any)
        return Result::err(MakeError(ErrorCode::InvalidArgument,
                                     "GetServiceComponent: component '" + std::string(role) + "' has the wrong type"));
    if (any.error().code == ErrorCode::InvalidArgument)
        return Result::err(std::move(any.error()));
    return Result::err(MakeError(ErrorCode::NotFound,
                                 "GetServiceComponent: component '" + std::string(role) + "' not found"));
}

result<TypeInfo> CoApp::FindType(std::string_view type_key) const {
    auto type = _GetType(type_key);
    if (!type)
        return result<TypeInfo>::err(std::move(type.error()));
    return result<TypeInfo>::ok(type.value()->info);
}

result<TypeInfo> CoApp::FindType(TypeId id) const {
    auto type = _GetType(id);
    if (!type)
        return result<TypeInfo>::err(std::move(type.error()));
    return result<TypeInfo>::ok(type.value()->info);
}

bbt_co_domain_only result<ObserverToken> CoApp::CoObserve(const ObjectHandle& observer,
                                                          const ObjectHandle& target,
                                                          ObjectObserver callback) {
    if (auto ctx = _CheckCoContext(); !ctx)
        return result<ObserverToken>::err(std::move(ctx.error()));
    return m_registry->Observe(observer, target, std::move(callback));
}

ObjectHandle CoApp::Handle() const {
    return m_self;
}

namespace {

std::vector<PublishedMethodInfo> CopyPublishedMethods(const RpcMethodTable& table, std::size_t count) {
    std::vector<PublishedMethodInfo> methods;
    methods.reserve(count);
    for (std::size_t i = 0; i < count; ++i) {
        const auto& method = table.methods()[i];
        methods.push_back({method.name, method.request_schema, method.response_schema, method.role});
    }
    return methods;
}

void CopyInspectedMethods(ObjectRuntimeSnapshot& snapshot, const RpcMethodTable& table) {
    constexpr std::size_t max_inspected_methods = 256;
    const auto count = std::min(table.size(), max_inspected_methods);
    snapshot.published_methods = CopyPublishedMethods(table, count);
    snapshot.published_methods_omitted = table.size() - count;
}

void SetAppObjectState(ObjectRuntimeSnapshot& snapshot, AppState state) {
    snapshot.state = AppStateToObjectState(state);
    snapshot.accepting = state == AppState::Running;
    snapshot.gate_closed = state == AppState::Stopping || state == AppState::StopIncomplete || state == AppState::Stopped;
}

ObjectBase* ToObjectBase(const detail::RegistryEntry& entry) noexcept {
    return entry.kind == ObjectKind::Component
               ? static_cast<ObjectBase*>(static_cast<CoComponent*>(entry.object.get()))
               : static_cast<ObjectBase*>(static_cast<CoServiceBase*>(entry.object.get()));
}

}

result<ObjectRuntimeSnapshot> CoApp::InspectObject(const ObjectId& id) const {
    std::lock_guard lock(m_registry->Mutex());
    auto result = m_registry->InspectObjectLocked(id);
    if (!result)
        return result;
    auto& snapshot = result.value();
    const auto& descriptions = m_net->service_descriptions;
    if (snapshot.kind == ObjectKind::App)
        SetAppObjectState(snapshot, State());
    else if (const auto it = descriptions.find(id); it != descriptions.end())
        CopyInspectedMethods(snapshot, *it->second->table);
    return result;
}

AppSnapshot CoApp::InspectApp() const {
    AppSnapshot snapshot;
    snapshot.state = State();
    snapshot.dispatcher = GetDispatcherStats();
    std::lock_guard lock(m_registry->Mutex());
    m_registry->InspectAppLocked(snapshot);
    const auto& descriptions = m_net->service_descriptions;
    for (auto& object : snapshot.objects) {
        if (object.kind == ObjectKind::App) {
            SetAppObjectState(object, snapshot.state);
            continue;
        }
        const auto description = descriptions.find(object.id);
        if (description == descriptions.end())
            continue;
        CopyInspectedMethods(object, *description->second->table);

        auto& services = snapshot.dispatcher.services;
        const auto service = std::lower_bound(services.begin(), services.end(), object.service_address,
                                              [](const ServiceDispatchStats& stats, const std::string& address) {
                                                  return stats.service_name < address;
                                              });
        if (service != services.end() && service->service_name == object.service_address) {
            const auto& options = description->second->options;
            service->max_inflight = options.MaxInflight();
            if (options.Execution() == ExecutionPolicy::SerialByKey)
                service->serial_queue_capacity = options.SerialQueueCapacity();
        }
    }
    return snapshot;
}

std::vector<CleanupInfo> CoApp::PendingCleanup() const {
    return m_registry->PendingCleanup();
}

std::vector<LifecycleFailure> CoApp::LifecycleFailures() const {
    return m_registry->Failures();
}

result<void> CoApp::_CheckCoContext() const {
    const auto co = bbt::co::GetLocalCoroutineId();
    if (co == 0)
        return result<void>::err(MakeError(ErrorCode::InvalidContext,
                                           "lifecycle: Co* entry points require a managed coroutine context"));
    if (m_hook_co->load(std::memory_order_acquire) == co)
        return result<void>::err(MakeError(ErrorCode::InvalidContext,
                                           "lifecycle: a lifecycle entry point called by its own hook would wait on itself"));
    return result<void>::ok();
}

struct CoApp::HookCompletion {
    std::mutex mtx;
    bool done = false;
    result<void> rc = result<void>::ok();
    bbt::co::sync::CoWaiter::SPtr waiter =
        bbt::co::sync::CoWaiter::Create();

    void Publish(result<void> r) {
        {
            std::lock_guard<std::mutex> lk(mtx);
            rc = std::move(r);
            done = true;
        }
        waiter->Notify();
    }

    result<void> Take() {
        std::lock_guard<std::mutex> lk(mtx);
        return std::move(rc);
    }

    result<void> FinishWait(bbt::co::WaitStatus status);
};

result<void> CoApp::HookCompletion::FinishWait(bbt::co::WaitStatus ws) {
    using WS = bbt::co::WaitStatus;
    switch (ws) {
    case WS::Completed:
        return Take();
    case WS::TimedOut:
        return result<void>::err(MakeError(ErrorCode::TimedOut,
                                           "lifecycle hook deadline exceeded"));
    case WS::Cancelled:
        return result<void>::err(MakeError(ErrorCode::Cancelled,
                                           "lifecycle hook wait cancelled"));
    case WS::InvalidContext:
        return result<void>::err(MakeError(ErrorCode::InvalidContext,
                                           "lifecycle: CoWaiter must be awaited from a managed coroutine"));
    case WS::AlreadyWaiting:
        return result<void>::err(MakeError(ErrorCode::Overloaded,
                                           "lifecycle: hook wait slot already occupied"));
    case WS::RuntimeUnavailable:
        return result<void>::err(MakeError(ErrorCode::RuntimeUnavailable,
                                           "lifecycle: coroutine wait runtime unavailable"));
    }
    return result<void>::err(MakeError(ErrorCode::InternalError,
                                       "lifecycle: unknown wait status"));
}

struct LifecycleActiveGuard {
    std::atomic_bool& active;
    explicit LifecycleActiveGuard(std::atomic_bool& a) : active(a) {}
    ~LifecycleActiveGuard() { active.store(false, std::memory_order_release); }
};

bbt_co_async result<std::shared_ptr<bbt::infra::net::ISource>> CoApp::BorrowNetworkSource() {
    using Source = result<std::shared_ptr<bbt::infra::net::ISource>>;
    if (!bbt::co::IsInCoroutineContext())
        return Source::err(MakeError(ErrorCode::InvalidContext, "BorrowNetworkSource requires a managed coroutine"));
    const auto state = m_state.load();
    if (IsStopState(state))
        return Source::err(MakeError(ErrorCode::Closed, "BorrowNetworkSource: app is stopping or stopped"));
    if (state != AppState::Running)
        return Source::err(MakeError(ErrorCode::RuntimeUnavailable, "BorrowNetworkSource: app is not running"));
    if (!m_net->host || !m_net->network_published.load(std::memory_order_acquire))
        return Source::err(MakeError(ErrorCode::RuntimeUnavailable, "BorrowNetworkSource: network host is not ready"));
    if (auto closed = m_net->host->CloseReason())
        return Source::err(std::move(*closed));
    return m_net->host->BorrowNetworkSource(false);
}

bbt_co_async result<std::shared_ptr<bbt::infra::net::ISource>>
CoApp::_BorrowNetworkSourceForComponent(const ObjectHandle& subject) {
    using Source = result<std::shared_ptr<bbt::infra::net::ISource>>;
    if (IsStopState(m_state.load()))
        return Source::err(MakeError(ErrorCode::Closed, "network owner is closed"));
    bbt::co::Deadline deadline;
    {
        std::lock_guard<std::mutex> lock(m_registry->Mutex());
        const auto* entry = m_registry->FindEntryLocked(subject.Id());
        if (!entry || entry->generation != subject.Generation() || entry->gate_closed)
            return Source::err(MakeError(ErrorCode::Closed, "component is closed"));
        if (entry->state != ObjectState::Starting || !entry->component_start_deadline)
            return Source::err(MakeError(ErrorCode::InvalidContext, "network source requires component OnStart"));
        deadline = *entry->component_start_deadline;
    }
    return bbt_co_await _BorrowNetworkSource(deadline);
}

bbt_co_async result<std::shared_ptr<bbt::infra::net::ISource>>
CoApp::_BorrowNetworkSource(bbt::co::Deadline deadline) {
    using Source = result<std::shared_ptr<bbt::infra::net::ISource>>;
    const auto state = m_state.load();
    if (state != AppState::Starting && state != AppState::Running)
        return Source::err(MakeError(ErrorCode::Closed, "network owner is not starting or running"));
    if (std::chrono::steady_clock::now() >= deadline)
        return Source::err(MakeError(ErrorCode::TimedOut, "network source startup deadline expired"));
    if (!m_net->host)
        return Source::err(MakeError(ErrorCode::RuntimeUnavailable, "no shared network source installed"));
    if (state == AppState::Starting) {
        auto source = m_net->host->BorrowNetworkSource(true);
        if (source && m_net->host->UsesDefaultProtocolGate())
            m_net->network_needed.store(true);
        return source;
    }
    if (auto closed = m_net->host->CloseReason())
        return Source::err(std::move(*closed));
    if (m_net->host->UsesDefaultProtocolGate() && !m_net->network_published.load(std::memory_order_acquire)) {
        if (auto valid = _ValidateNetworkConfig(); !valid)
            return Source::err(std::move(valid.error()));
        if (auto started = bbt_co_await _StartNetworkPhase(deadline); !started)
            return Source::err(std::move(started.error()));
    }
    return m_net->host->BorrowNetworkSource(false);
}

bbt_co_async result<void> CoApp::CoStartObject(const ObjectHandle& handle, const LifecycleOptions& life) {
    if (auto ctx = _CheckCoContext(); !ctx)
        return ctx;
    if (m_lifecycle_active.exchange(true, std::memory_order_acq_rel))
        return result<void>::err(MakeError(ErrorCode::Overloaded, "app lifecycle transition in progress"));
    LifecycleActiveGuard release{m_lifecycle_active};
    if (IsStopState(m_state.load()))
        return result<void>::err(MakeError(ErrorCode::Closed, "object lifecycle requires a Running app"));
    {
        std::lock_guard lock(m_registry->Mutex());
        auto resolved = m_registry->ResolveHandleLocked(handle);
        if (resolved && resolved.value()->kind == ObjectKind::Component)
            return result<void>::err(MakeError(ErrorCode::InvalidArgument,
                                               "CoStartObject: direct component lifecycle is forbidden; start the owning service"));
        if (m_state.load() != AppState::Running)
            return result<void>::err(MakeError(ErrorCode::Closed, "object lifecycle requires a Running app"));
        if (!resolved)
            return result<void>::err(std::move(resolved.error()));
        if (resolved.value()->kind != ObjectKind::Service)
            return result<void>::err(MakeError(ErrorCode::InvalidArgument,
                                               "CoStartObject: direct component lifecycle is forbidden; start the owning service"));
    }
    const auto deadline = m_registry->ResolveDeadline(life);

    bool already_running_for_deferred_network = false;
    if (m_net->host != nullptr && _NeedsNetwork() && !m_net->network_published.load(std::memory_order_acquire)) {
        std::lock_guard lock(m_registry->Mutex());
        if (auto resolved = m_registry->ResolveHandleLocked(handle); resolved) {
            const auto* entry = resolved.value();
            if (entry->kind == ObjectKind::Service && !entry->gate_closed &&
                entry->state == ObjectState::Running && !entry->op_in_progress)
                already_running_for_deferred_network = true;
        }
    }
    result<void> r = result<void>::ok();
    if (!already_running_for_deferred_network)
        r = bbt_co_await _StartServiceSubtree(handle, deadline);
    if (r && m_net->host != nullptr && _NeedsNetwork() && !m_net->network_published.load(std::memory_order_acquire)) {
        if (auto valid = _ValidateNetworkConfig(); !valid)
            return valid;
        if (auto started = bbt_co_await _StartNetworkPhase(deadline); !started)
            return started;
    }
    return r;
}

bbt_co_async result<void> CoApp::_StartServiceSubtree(const ObjectHandle& service, bbt::co::Deadline deadline,
                                                      bool* dependency_rejected) {
    const auto& service_id = service.Id();
    bool service_has_http = false;
    {
        std::lock_guard lock(m_registry->Mutex());
        auto resolved = m_registry->ResolveHandleLocked(service);
        if (!resolved)
            return result<void>::err(std::move(resolved.error()));
        const auto* entry = resolved.value();
        if (entry->kind != ObjectKind::Service)
            return result<void>::err(MakeError(ErrorCode::InvalidArgument, "expected a service instance"));
        if (entry->state == ObjectState::StopIncomplete || entry->state == ObjectState::UninstallIncomplete)
            return result<void>::err(MakeError(ErrorCode::Overloaded, "start: service has pending cleanup"));
        if (entry->uninstall_required)
            return result<void>::err(MakeError(ErrorCode::Closed, "start: object requires uninstall: " + service_id));
        const bool retry = entry->state == ObjectState::Failed && entry->last_error && entry->last_error->phase == "start";
        const bool restart = entry->state == ObjectState::Stopped;
        if (!restart && (entry->gate_closed || (entry->state != ObjectState::Installed && !retry)))
            return result<void>::err(MakeError(ErrorCode::Closed, "start: invalid instance state: " + service_id));
        if (entry->op_in_progress)
            return result<void>::err(MakeError(ErrorCode::Overloaded, "instance operation in progress: " + service_id));
        if (entry->hooks_in_flight > 0 || entry->managed_tasks_in_flight > 0)
            return result<void>::err(MakeError(ErrorCode::Overloaded, "start: service has in-flight hooks or tasks"));
        auto desc_it = m_net->service_descriptions.find(service_id);
        service_has_http = desc_it != m_net->service_descriptions.end() && desc_it->second->has_http_routes;
    }

    /**
     * 先做全局 HTTP 路由冲突预检，再启动私有组件或执行 Service::OnStart；
     * 锁内仅收集不可变描述强引用，Include 与 Build 在锁外执行并捕获异常。
     */
    if (service_has_http && m_options.ListenHttpUri().has_value()) {
        std::vector<std::shared_ptr<const InboundDispatcher::ServiceDescription>> descs;
        {
            std::lock_guard lock(m_registry->Mutex());
            const auto services = m_registry->ListIdsByKindLocked(ObjectKind::Service);
            for (const auto& id : services) {
                const auto* e = m_registry->FindEntryLocked(id);
                if (!e)
                    continue;
                const bool is_target = (id == service_id);
                if (!is_target && (e->gate_closed || !e->http_published))
                    continue;
                auto desc_it = m_net->service_descriptions.find(id);
                if (desc_it == m_net->service_descriptions.end() || !desc_it->second->has_http_routes)
                    continue;
                descs.push_back(desc_it->second);
            }
        }
        try {
            bbt::infra::http::Router candidate;
            for (const auto& desc : descs)
                candidate.Include(desc->options.HttpPrefix(), desc->http_router);
            if (auto built = candidate.Build(); !built)
                return result<void>::err(std::move(built.error()));
        } catch (const std::exception& ex) {
            return result<void>::err(MakeError(
                ErrorCode::InternalError, std::string("start: HTTP route precheck failed: ") + ex.what()));
        } catch (...) {
            return result<void>::err(MakeError(
                ErrorCode::InternalError, "start: HTTP route precheck threw non-standard exception"));
        }
    }

    /* 收集所属私有组件并按依赖拓扑序排序。 */
    std::vector<ObjectHandle> owned_components;
    detail::Registry::ComponentDependencies deps;
    {
        std::lock_guard lock(m_registry->Mutex());
        deps = m_registry->ComponentDependenciesLocked();
        const auto order = m_registry->ComponentStartOrderLocked(deps);
        for (const auto& id : order) {
            const auto* e = m_registry->FindEntryLocked(id);
            if (!e || e->kind != ObjectKind::Component || e->owner_id != service_id)
                continue;
            if (e->state == ObjectState::StopIncomplete || e->state == ObjectState::UninstallIncomplete)
                return result<void>::err(MakeError(ErrorCode::Overloaded, "start: owned component has pending cleanup"));
            if (e->hooks_in_flight > 0 || e->managed_tasks_in_flight > 0)
                return result<void>::err(MakeError(ErrorCode::Overloaded, "start: owned component has in-flight hooks or tasks"));
            if (e->state != ObjectState::Running)
                owned_components.push_back(m_registry->MakeHandleLocked(*e));
        }
    }

    std::vector<ObjectId> started_components;
    for (const auto& comp : owned_components) {
        bool comp_entered = false;
        detail::ObserverEvents deferred_events;
        auto r = bbt_co_await _StartObject(comp, deadline, dependency_rejected, &comp_entered, &deferred_events);
        if (!r) {
            if (!comp_entered && started_components.empty()) {
                if (!deferred_events.empty())
                    bbt_co_await m_registry->CoDispatchEvents(std::move(deferred_events), deadline);
                return r;
            }
            return bbt_co_await _RollbackServiceSubtreeStart(
                service_id, started_components, comp.Id(), comp_entered, r.error(), deadline, std::move(deferred_events));
        }
        started_components.push_back(comp.Id());
    }

    bool svc_entered = false;
    detail::ObserverEvents deferred_events;
    auto svc_r = bbt_co_await _StartObject(service, deadline, dependency_rejected, &svc_entered, &deferred_events);
    if (!svc_r) {
        if (!svc_entered && started_components.empty()) {
            if (!deferred_events.empty())
                bbt_co_await m_registry->CoDispatchEvents(std::move(deferred_events), deadline);
            return svc_r;
        }
        return bbt_co_await _RollbackServiceSubtreeStart(
            service_id, started_components, service_id, svc_entered, svc_r.error(), deadline, std::move(deferred_events));
    }
    return result<void>::ok();
}

bbt_co_async result<void> CoApp::_StartObject(const ObjectHandle& handle, bbt::co::Deadline deadline,
                                              bool* dependency_rejected,
                                              bool* entered_start,
                                              detail::ObserverEvents* deferred_failure_events) {
    if (entered_start)
        *entered_start = false;
    const auto& id = handle.Id();
    constexpr const char* phase = "start";
    bool acquired = false;
    ObjectError interrupted{ErrorCode::InternalError, phase, {}};
    auto release = boost::scope::make_scope_exit([&]() noexcept {
        if (!acquired)
            return;
        std::shared_ptr<detail::RegistryEntry::StartGate> aborted;
        {
            std::lock_guard lk(m_registry->Mutex());
            auto& entry = *m_registry->FindEntryLocked(id);
            if (entry.state == ObjectState::Starting) {
                entry.start_hook_id = 0;
                aborted = std::move(entry.start_gate);
                entry.state = ObjectState::Failed;
                entry.last_error = std::move(interrupted);
                ++entry.revision;
            }
            m_registry->EndOpLocked(entry);
        }
        if (aborted)
            aborted->ready.Notify();
    });
    auto prepared = bbt_co_await _BeginObjectStart(handle, deadline, acquired, dependency_rejected);
    if (!prepared)
        return result<void>::err(std::move(prepared.error()));
    if (entered_start)
        *entered_start = true;
    const auto kind = prepared.value();

    auto outcome = bbt_co_await _RunHookCo(id, &ObjectBase::OnStart, phase, deadline);
    return bbt_co_await _FinishObjectStart(handle, deadline, kind, std::move(outcome), deferred_failure_events);
}

bbt_co_async result<ObjectKind> CoApp::_BeginObjectStart(const ObjectHandle& handle, bbt::co::Deadline deadline,
                                                         bool& acquired, bool* dependency_rejected) {
    std::unique_lock lk(m_registry->Mutex());
    auto resolved = m_registry->ResolveHandleLocked(handle);
    if (!resolved)
        return result<ObjectKind>::err(std::move(resolved.error()));
    auto* entry = resolved.value();
    const auto kind = entry->kind;
    if (kind != ObjectKind::Service && kind != ObjectKind::Component)
        return result<ObjectKind>::err(MakeError(ErrorCode::InvalidArgument, "expected a service or component instance"));
    if (entry->uninstall_required)
        return result<ObjectKind>::err(MakeError(ErrorCode::Closed, "start: object requires uninstall: " + handle.Id()));
    const bool retry = entry->state == ObjectState::Failed && entry->last_error && entry->last_error->phase == "start";
    const bool restart = entry->state == ObjectState::Stopped;
    if (!restart && (entry->gate_closed || (entry->state != ObjectState::Installed && !retry)))
        return result<ObjectKind>::err(MakeError(ErrorCode::Closed, "start: invalid instance state: " + handle.Id()));
    if (retry && (m_registry->HookInFlightLocked(*entry) || entry->managed_tasks_in_flight != 0))
        return result<ObjectKind>::err(MakeError(ErrorCode::Overloaded, "start: previous hook or tasks have not exited"));
    if (!m_registry->BeginOpLocked(*entry))
        return result<ObjectKind>::err(MakeError(ErrorCode::Overloaded, "instance operation in progress: " + handle.Id()));
    acquired = true;
    if (auto valid = m_registry->ValidateActivationLocked(*entry); !valid) {
        if (dependency_rejected)
            *dependency_rejected = true;
        return result<ObjectKind>::err(std::move(valid.error()));
    }
    if (restart) {
        entry->gate_closed = false;
        entry->stop_hook_done = false;
        entry->stop_signal.reset();
    }
    if (kind == ObjectKind::Service) {
        ++entry->dispatch_epoch;
        static_cast<CoServiceBase*>(entry->object.get())->_BindNetwork(m_net->runtime);
    }
    auto events = m_registry->SetStateLocked(*entry, ObjectState::Starting);
    lk.unlock();
    bbt_co_await m_registry->CoDispatchEvents(std::move(events), deadline);
    return result<ObjectKind>::ok(kind);
}

bbt_co_async result<void> CoApp::_FinishObjectStart(const ObjectHandle& handle, bbt::co::Deadline deadline,
                                                    ObjectKind kind, result<void> outcome,
                                                    detail::ObserverEvents* deferred_failure_events) {
    const auto& id = handle.Id();
    const bool on_start_succeeded = static_cast<bool>(outcome);
    if (kind == ObjectKind::Service) {
        bool has_http = false;
        bool rpc_published = false;
        std::string service_address;
        if (on_start_succeeded) {
            std::lock_guard lock(m_registry->Mutex());
            if (const auto* entry = m_registry->FindEntryLocked(id))
                service_address = entry->service_address;
            if (auto dispatcher = m_net->runtime->GetDispatcher()) {
                outcome = _PublishServiceLocked(id, *dispatcher);
                rpc_published = static_cast<bool>(outcome);
            }
            auto desc_it = m_net->service_descriptions.find(id);
            has_http = desc_it != m_net->service_descriptions.end() && desc_it->second->has_http_routes;
        }
        if (outcome && has_http)
            outcome = _PublishHttp(id);
        if (!outcome) {
            if (rpc_published && !service_address.empty())
                m_net->runtime->RemoveDispatch(service_address);
            if (!on_start_succeeded) {
                std::lock_guard lock(m_registry->Mutex());
                if (auto* entry = m_registry->FindEntryLocked(id))
                    static_cast<CoServiceBase*>(entry->object.get())->_BindNetwork({});
            } else {
                _RecordLifecycleFailure(id, handle.Generation(), "start", "publish", outcome.error());
                std::shared_ptr<detail::RegistryEntry::StartGate> aborted_gate;
                {
                    std::lock_guard lock(m_registry->Mutex());
                    if (auto* entry = m_registry->FindEntryLocked(id)) {
                        static_cast<CoServiceBase*>(entry->object.get())->_BindNetwork({});
                        entry->gate_closed = true;
                        entry->start_hook_id = 0;
                        aborted_gate = std::move(entry->start_gate);
                    }
                }
                if (aborted_gate) {
                    aborted_gate->committed.store(false, std::memory_order_release);
                    aborted_gate->ready.Notify();
                }
                m_registry->RequestObjectTaskStop(id);
                auto task_drain = bbt_co_await m_registry->DrainManagedTasks(id, deadline);
                result<void> comp_stop = task_drain ? bbt_co_await _RunHookCo(id, &ObjectBase::OnStop, "stop", deadline) : task_drain;
                bool still_busy = false;
                {
                    std::lock_guard lock(m_registry->Mutex());
                    if (const auto* entry = m_registry->FindEntryLocked(id))
                        still_busy = entry->hooks_in_flight > 0 || entry->managed_tasks_in_flight > 0;
                }
                if (!comp_stop || still_busy) {
                    Error rb_err = !comp_stop ? comp_stop.error() : MakeError(ErrorCode::TimedOut, "start_rollback: compensating OnStop still in flight");
                    _RecordLifecycleFailure(id, handle.Generation(), "start_rollback", "stop", rb_err);
                    {
                        std::lock_guard lock(m_registry->Mutex());
                        if (auto* entry = m_registry->FindEntryLocked(id)) {
                            entry->gate_closed = true;
                            entry->destroy_phase = "start_rollback";
                        }
                    }
                    if (deferred_failure_events) {
                        auto ev = m_registry->SetStateAndAbortStartGate(
                            id, ObjectState::StopIncomplete, ObjectError{rb_err.code, "start_rollback", {}});
                        deferred_failure_events->insert(deferred_failure_events->end(), ev.begin(), ev.end());
                    } else {
                        bbt_co_await m_registry->CoSetStateAndDispatch(
                            id, ObjectState::StopIncomplete, ObjectError{rb_err.code, "start_rollback", {}}, deadline);
                    }
                    return outcome;
                }
                {
                    std::lock_guard lock(m_registry->Mutex());
                    if (auto* entry = m_registry->FindEntryLocked(id)) {
                        entry->gate_closed = false;
                        entry->stop_hook_done = false;
                        entry->stop_signal.reset();
                    }
                }
                if (deferred_failure_events) {
                    auto ev = m_registry->SetStateAndAbortStartGate(
                        id, ObjectState::Failed, ObjectError{outcome.error().code, "start", {}});
                    deferred_failure_events->insert(deferred_failure_events->end(), ev.begin(), ev.end());
                } else {
                    bbt_co_await m_registry->CoSetStateAndDispatch(
                        id, ObjectState::Failed, ObjectError{outcome.error().code, "start", {}}, deadline);
                }
                return outcome;
            }
        }
    }
    if (!outcome) {
        _RecordLifecycleFailure(id, handle.Generation(), "start", "start", outcome.error());
        if (deferred_failure_events) {
            auto ev = m_registry->SetStateAndAbortStartGate(
                id, ObjectState::Failed, ObjectError{outcome.error().code, "start", {}});
            deferred_failure_events->insert(deferred_failure_events->end(), ev.begin(), ev.end());
        } else {
            bbt_co_await m_registry->CoSetStateAndDispatch(
                id, ObjectState::Failed, ObjectError{outcome.error().code, "start", {}});
        }
        (void)bbt_co_await m_registry->DrainManagedTasks(id, deadline);
        return outcome;
    }
    bbt_co_await m_registry->CoSetStateAndDispatch(id, ObjectState::Running, std::nullopt, deadline);
    return result<void>::ok();
}

std::vector<ObjectHandle> CoApp::_SnapshotStartBatch() {
    std::vector<ObjectHandle> objects;
    std::lock_guard lock(m_registry->Mutex());
    const auto services = m_registry->ListIdsLocked(ObjectKind::Service, ObjectState::Installed);
    for (const auto& id : services) {
        const auto* e = m_registry->FindEntryLocked(id);
        if (e && e->state == ObjectState::Installed)
            objects.push_back(m_registry->MakeHandleLocked(*e));
    }
    return objects;
}

bbt_co_async result<void> CoApp::_StartBatch(bbt::co::Deadline deadline, StartProgress& startup) {
    for (const auto& service : _SnapshotStartBatch()) {
        bool dependency_rejected = false;
        auto r = bbt_co_await _StartServiceSubtree(service, deadline, &dependency_rejected);
        if (r) {
            startup.started.push_back(service.Id());
        } else if (!dependency_rejected) {
            return r;
        } else if (!startup.dependency_error) {
            startup.dependency_error = std::move(r.error());
        }
    }
    return result<void>::ok();
}

void CoApp::_RecordLifecycleFailure(const ObjectId& id, std::uint64_t generation,
                                    const char* operation, const char* phase, const Error& error) {
    std::lock_guard lock(m_registry->Mutex());
    const bool keep_framework_message = std::string_view(phase) == "validate";
    m_registry->RecordFailure({id, generation, operation, phase, error.code,
                               std::chrono::system_clock::now(),
                               keep_framework_message ? error.message : std::string{}});
}

bbt_co_async result<void> CoApp::CoStart(const LifecycleOptions& life) {
    if (auto ctx = _CheckCoContext(); !ctx)
        return ctx;

    if (m_lifecycle_active.exchange(true, std::memory_order_acq_rel))
        return result<void>::err(MakeError(ErrorCode::Overloaded,
                                           "Start: lifecycle transition in progress"));
    LifecycleActiveGuard release{m_lifecycle_active};
    const AppState s = m_state.load();
    if (s == AppState::Stopped || s == AppState::StopIncomplete)
        return result<void>::err(MakeError(ErrorCode::Closed,
                                           "Start: app already stopped"));
    if (s != AppState::Created)
        return result<void>::err(MakeError(ErrorCode::Overloaded,
                                           "Start: app not in Created state"));
    if (auto r = m_options.Validate(); !r) {
        _RecordLifecycleFailure(m_self.Id(), 0, "start", "validate", r.error());
        return r;
    }

    const auto deadline = m_registry->ResolveDeadline(life);
    StartProgress startup;

    if (!m_net->host || _NeedsNetwork()) {
        if (auto r = _ValidateNetworkConfig(); !r) {
            _RecordLifecycleFailure(m_self.Id(), 0, "start", "validate", r.error());
            bbt_co_await _RollbackStart(startup.started, deadline);
            return r;
        }
    }

    _SetAppState(AppState::Starting);
    auto activation = bbt_co_await _StartBatch(deadline, startup);
    if (auto r = _PublishDispatch(); !r) {
        bbt_co_await _RollbackStart(startup.started, deadline);
        return r;
    }
    if (m_options.ListenHttpUri().has_value()) {
        if (auto r = _PublishHttp(); !r) {
            bbt_co_await _RollbackStart(startup.started, deadline);
            return r;
        }
    }
    if (!activation) {
        _SetAppState(AppState::Running);
        return activation;
    }

    if (m_net->host != nullptr && _NeedsNetwork()) {
        if (auto r = _ValidateNetworkConfig(); !r) {
            bbt_co_await _RollbackStart(startup.started, deadline);
            return r;
        }
        if (auto r = bbt_co_await _StartNetworkPhase(deadline); !r) {
            bbt_co_await _RollbackStart(startup.started, deadline);
            return r;
        }
    }
    _SetAppState(AppState::Running);
    if (startup.dependency_error)
        return result<void>::err(std::move(*startup.dependency_error));
    return result<void>::ok();
}

bbt_co_async result<void> CoApp::CoStop(const LifecycleOptions& life) {
    if (auto ctx = _CheckCoContext(); !ctx)
        return result<void>::err(std::move(ctx.error()));
    return bbt_co_await _StopImpl(life);
}

bbt_co_async result<void> CoApp::CoStopObject(const ObjectHandle& handle, const LifecycleOptions& life) {
    if (auto ctx = _CheckCoContext(); !ctx)
        return ctx;
    if (m_registry->IsInboundExecution() || m_registry->IsManagedTaskExecution())
        return result<void>::err(MakeError(ErrorCode::InvalidContext, "StopObject: execution cannot wait for its own drain"));
    if (m_lifecycle_active.exchange(true, std::memory_order_acq_rel))
        return result<void>::err(MakeError(ErrorCode::Overloaded, "app lifecycle transition in progress"));
    LifecycleActiveGuard release{m_lifecycle_active};
    ObjectKind kind;
    {
        std::lock_guard lock(m_registry->Mutex());
        auto resolved = m_registry->ResolveHandleLocked(handle);
        if (!resolved)
            return result<void>::err(std::move(resolved.error()));
        kind = resolved.value()->kind;
        if (kind != ObjectKind::Service)
            return result<void>::err(MakeError(ErrorCode::InvalidArgument,
                                               "CoStopObject: direct component lifecycle is forbidden; stop the owning service"));
        const auto st = resolved.value()->state;
        if (resolved.value()->uninstall_required ||
            st == ObjectState::InstallFailed ||
            st == ObjectState::Uninstalling ||
            st == ObjectState::UninstallIncomplete)
            return result<void>::err(MakeError(
                ErrorCode::InvalidArgument,
                "CoStopObject: service requires uninstall; finish with CoUninstall or CoStop"));
        if (st == ObjectState::Stopped)
            return result<void>::ok();
    }
    const auto deadline = m_registry->ResolveShutdownDeadline(life);
    return bbt_co_await _CloseService(handle.Id(), deadline, false);
}

bbt_co_async result<void> CoApp::_StopImpl(const LifecycleOptions& life) {
    if (m_registry->IsManagedTaskExecution())
        return result<void>::err(MakeError(ErrorCode::InvalidContext, "Stop: managed task cannot wait for its own drain"));
    if (m_registry->IsInboundExecution())
        return result<void>::err(MakeError(ErrorCode::InvalidContext, "Stop: inbound handler cannot wait for itself"));
    if (m_lifecycle_active.exchange(true, std::memory_order_acq_rel))
        return result<void>::err(MakeError(ErrorCode::Overloaded,
                                           "Stop: lifecycle transition in progress"));
    LifecycleActiveGuard release{m_lifecycle_active};
    const AppState s = m_state.load();
    if (s == AppState::Stopped)
        return result<void>::ok();

    {
        std::lock_guard<std::mutex> lk(m_registry->Mutex());
        _SetAppStateLocked(AppState::Stopping);
    }
    m_registry->RequestAllTaskStops();
    const auto deadline = m_registry->ResolveShutdownDeadline(life);

    bool network_closed = false;
    const auto reason = MakeError(ErrorCode::Closed, "framework app stopped");

    if (m_net->host != nullptr) {
        if (m_net->host->CloseReason() || (s == AppState::StopIncomplete && !m_net->network_published.load(std::memory_order_acquire))) {
            m_net->runtime->Release();
            if (!(bbt_co_await _CloseNetwork(deadline, reason))) {
                _SetAppState(AppState::StopIncomplete);
                return result<void>::ok();
            }
            network_closed = true;
        } else {
            m_net->host->StopAccepting();

            /**
             * P1-4：先限时排空 HTTP 入站（期间保持 RPC Client 出站可用，避免 Gateway
             * 在途 HTTP handler 的出站 RPC 被提前切断），再排空 RPC 入站。
             */
            if (auto http_drained = bbt_co_await m_net->host->WaitHttpHandlersDone(deadline); !http_drained) {
                LifecycleFailure f;
                f.object_id = Handle().Id();
                f.operation = "stop";
                f.phase = "wait_http_handlers_done";
                f.code = http_drained.error().code;
                f.at = std::chrono::system_clock::now();
                f.message = http_drained.error().message;
                {
                    std::lock_guard<std::mutex> lk(m_registry->Mutex());
                    m_registry->RecordFailure(std::move(f));
                }
                m_net->runtime->Release();
                m_net->host->Close(std::move(http_drained.error()));
                _SetAppState(AppState::StopIncomplete);
                return result<void>::ok();
            }
            if (auto drained = bbt_co_await m_net->host->WaitHandlersDone(deadline); !drained) {
                LifecycleFailure f;
                f.object_id = Handle().Id();
                f.operation = "stop";
                f.phase = "wait_handlers_done";
                f.code = drained.error().code;
                f.at = std::chrono::system_clock::now();
                f.message = drained.error().message;
                {
                    std::lock_guard<std::mutex> lk(m_registry->Mutex());
                    m_registry->RecordFailure(std::move(f));
                }
                m_net->runtime->Release();
                m_net->host->Close(std::move(drained.error()));
                _SetAppState(AppState::StopIncomplete);
                return result<void>::ok();
            }
        }
    }

    m_net->runtime->Release();
    bbt_co_await _StopAll(deadline);
    network_closed = network_closed || (bbt_co_await _CloseNetwork(deadline, reason));
    const bool incomplete = !network_closed || !m_registry->PendingCleanup().empty() || m_registry->HasLiveNonAppObjects();
    _SetAppState(incomplete ? AppState::StopIncomplete : AppState::Stopped);
    return result<void>::ok();
}

void CoApp::RequestShutdown() noexcept {
    m_shutdown->Request();
}

bbt_co_async result<void> CoApp::CoWaitShutdownRequest(
    const bbt::co::WaitOptions& wait) {
    if (auto ctx = _CheckCoContext(); !ctx)
        return ctx;
    const auto signal = m_shutdown;
    const auto outcome = [&] {
        if (signal->network_failure)
            return result<void>::err(MakeError(ErrorCode::RuntimeUnavailable,
                                               "network engine exited: " + signal->network_failure.message()));
        return result<void>::ok();
    };
    auto waiter = bbt::co::sync::CoWaiter::Create();
    {
        std::lock_guard<std::mutex> lock(signal->mutex);
        if (signal->waiter)
            return result<void>::err(MakeError(ErrorCode::Overloaded,
                                               "shutdown request already has a waiter"));
        if (signal->requested)
            return outcome();
        signal->waiter = waiter;
    }
    auto release = boost::scope::make_scope_exit([&] {
        std::lock_guard<std::mutex> lock(signal->mutex);
        signal->waiter.reset();
    });
    const auto status = bbt_co_await waiter->WaitWithCallback(wait, [signal, waiter] {
        std::lock_guard<std::mutex> lock(signal->mutex);
        if (signal->requested)
            waiter->Notify();
        return true;
    });
    if (status == bbt::co::WaitStatus::Completed) {
        std::lock_guard<std::mutex> lock(signal->mutex);
        return outcome();
    }
    if (status == bbt::co::WaitStatus::TimedOut)
        return result<void>::err(MakeError(ErrorCode::TimedOut, "shutdown request timed out"));
    if (status == bbt::co::WaitStatus::Cancelled)
        return result<void>::err(MakeError(ErrorCode::Cancelled, "shutdown request cancelled"));
    return result<void>::err(MakeError(ErrorCode::RuntimeUnavailable,
                                       "shutdown request wait unavailable"));
}

class CoApp::ComponentClosePass {
public:
    explicit ComponentClosePass(const detail::Registry::ComponentDependencies& deps)
        : m_deps(deps) {}

    void KeepDependencies(const ObjectId& id) {
        const auto it = m_deps.find(id);
        if (it == m_deps.end())
            return;
        for (const auto& dep : it->second) {
            if (m_kept.insert(dep).second)
                KeepDependencies(dep);
        }
    }

    void KeepSelfAndDependencies(const ObjectId& id) {
        m_kept.insert(id);
        KeepDependencies(id);
    }

    bbt_co_async std::optional<Error> Run(CoApp& app, const std::vector<ObjectId>& order,
                                          bbt::co::Deadline deadline, bool uninstall = false,
                                          bool retain = false,
                                          const ObjectId* cascade_owner_id = nullptr,
                                          bool record_pending_on_busy = false,
                                          detail::ObserverEvents* deferred_events = nullptr) {
        std::optional<Error> first_error;
        for (const auto& id : order) {
            if (m_kept.count(id))
                continue;
            auto r = bbt_co_await app._DestroyComponent(
                id, deadline, uninstall, retain, cascade_owner_id, record_pending_on_busy, deferred_events);
            if (!r) {
                KeepSelfAndDependencies(id);
                if (!first_error)
                    first_error = std::move(r.error());
            }
        }
        return first_error;
    }

    bbt_co_async std::optional<Error> RunScoped(CoApp& app, const std::vector<ObjectId>& order,
                                                bbt::co::Deadline deadline,
                                                const std::unordered_set<ObjectId>& settled_owners,
                                                bool record_pending_on_busy = false) {
        std::optional<Error> first_error;
        for (const auto& id : order) {
            if (m_kept.count(id))
                continue;
            ObjectId owner_id;
            bool has_owner = false;
            bool owner_settled = true;
            {
                std::lock_guard<std::mutex> lk(app.m_registry->Mutex());
                const auto* e = app.m_registry->FindEntryLocked(id);
                if (!e)
                    continue;
                if (app.m_registry->FindEntryLocked(e->owner_id)) {
                    owner_id = e->owner_id;
                    has_owner = true;
                    owner_settled = settled_owners.count(owner_id) != 0;
                }
            }
            if (!owner_settled) {
                KeepSelfAndDependencies(id);
                if (!first_error)
                    first_error = MakeError(ErrorCode::Overloaded, "component cleanup: service owner not settled");
                continue;
            }
            auto r = bbt_co_await app._DestroyComponent(
                id, deadline, false, false, has_owner ? &owner_id : nullptr, record_pending_on_busy);
            if (!r) {
                KeepSelfAndDependencies(id);
                if (!first_error)
                    first_error = std::move(r.error());
            }
        }
        return first_error;
    }

private:
    const detail::Registry::ComponentDependencies& m_deps;
    std::unordered_set<ObjectId> m_kept;
};

bbt_co_async result<void> CoApp::_RollbackServiceSubtreeStart(
    const ObjectId& service_id,
    const std::vector<ObjectId>& started_components,
    const ObjectId& failing_id,
    bool failing_entered_start,
    const Error& start_err,
    bbt::co::Deadline deadline,
    detail::ObserverEvents deferred_events) {
    bool retain_subtree_incomplete = false;
    if (failing_entered_start) {
        std::lock_guard lock(m_registry->Mutex());
        const auto* fe = m_registry->FindEntryLocked(failing_id);
        if (fe && (fe->hooks_in_flight > 0 || fe->managed_tasks_in_flight > 0 ||
                   fe->state == ObjectState::StopIncomplete))
            retain_subtree_incomplete = true;
    }

    auto seal_and_request_stop = [&](const Error& state_err,
                                     const ObjectId& rec_id,
                                     const char* rec_op,
                                     const char* rec_phase,
                                     const Error& rec_err) -> detail::ObserverEvents {
        std::vector<ObjectId> targets;
        std::unordered_set<ObjectId> seen;
        const auto add_target = [&](const ObjectId& id) {
            if (seen.insert(id).second)
                targets.push_back(id);
        };
        add_target(service_id);
        add_target(failing_id);
        for (const auto& cid : started_components)
            add_target(cid);

        std::vector<ObjectId> sealed_ids;
        detail::ObserverEvents events;
        {
            std::lock_guard lock(m_registry->Mutex());
            for (const auto& id : targets) {
                auto* e = m_registry->FindEntryLocked(id);
                if (!e || (id != service_id && e->state == ObjectState::Stopped))
                    continue;
                e->gate_closed = true;
                if (e->state != ObjectState::StopIncomplete) {
                    e->destroy_phase = "start_rollback";
                    auto ev = m_registry->SetStateLocked(
                        *e, ObjectState::StopIncomplete, ObjectError{state_err.code, "start_rollback", {}});
                    events.insert(events.end(), ev.begin(), ev.end());
                } else if (e->destroy_phase.empty()) {
                    e->destroy_phase = "start_rollback";
                }
                sealed_ids.push_back(id);
            }
            const auto* re = m_registry->FindEntryLocked(rec_id);
            m_registry->RecordFailure({rec_id, re ? re->generation : 0, rec_op, rec_phase, rec_err.code, std::chrono::system_clock::now(), {}});
        }

        /**
         * 先在锁内发布 gate_closed 再锁外通知 stop_signal，避免新提交任务漏收停止信号。
         */
        for (const auto& id : sealed_ids)
            m_registry->RequestObjectTaskStop(id);
        return events;
    };

    /**
     * hook 超时仍在运行或补偿停止失败：禁止销毁或停止它可能正在访问的依赖。
     * 先在锁内封门并置 StopIncomplete（含已热停的所属服务），再通知任务退出信号，最后统一派发事件。
     */
    if (retain_subtree_incomplete) {
        auto ev = seal_and_request_stop(start_err, failing_id, "start", "start_rollback", start_err);
        deferred_events.insert(deferred_events.end(), ev.begin(), ev.end());
        if (!deferred_events.empty())
            bbt_co_await m_registry->CoDispatchEvents(std::move(deferred_events), deadline);
        return result<void>::err(start_err);
    }

    detail::Registry::ComponentDependencies deps;
    {
        std::lock_guard lock(m_registry->Mutex());
        deps = m_registry->ComponentDependenciesLocked();
    }
    std::vector<ObjectId> reverse_started(started_components.rbegin(), started_components.rend());
    ComponentClosePass pass(deps);
    auto rollback_err = bbt_co_await pass.Run(
        *this, reverse_started, deadline, false, true, &service_id, false, &deferred_events);
    if (rollback_err) {
        auto ev = seal_and_request_stop(*rollback_err, service_id, "start_rollback", "stop", *rollback_err);
        deferred_events.insert(deferred_events.end(), ev.begin(), ev.end());
    }
    if (!deferred_events.empty())
        bbt_co_await m_registry->CoDispatchEvents(std::move(deferred_events), deadline);
    return result<void>::err(start_err);
}

namespace {

void ReleaseInterruptedClose(detail::Registry& registry, const ObjectId& id, ObjectState state) noexcept {
    std::lock_guard<std::mutex> lk(registry.Mutex());
    if (auto* e = registry.FindEntryByIdLocked(id)) {
        registry.EndOpLocked(*e);
        e->state = state;
    }
}

}

class CoApp::ServiceCloseBatch {
public:
    ServiceCloseBatch(detail::Registry& registry, ObjectState incomplete_state) noexcept
        : m_registry(registry), m_incomplete(incomplete_state) {}

    ServiceCloseBatch(const ServiceCloseBatch&) = delete;
    ServiceCloseBatch& operator=(const ServiceCloseBatch&) = delete;

    ~ServiceCloseBatch() noexcept {
        for (std::size_t i = m_next; i < m_pending.size(); ++i)
            ReleaseInterruptedClose(m_registry, m_pending[i], m_incomplete);
    }

    void Reserve(std::size_t count) {
        m_pending.reserve(count);
        m_ids.reserve(count);
    }

    void Add(ObjectId id) {
        m_ids.insert(id);
        m_pending.push_back(std::move(id));
    }

    const std::unordered_set<ObjectId>& Ids() const noexcept { return m_ids; }

    void MarkNextDone() noexcept {
        if (m_next < m_pending.size())
            ++m_next;
    }

    bbt_co_async bool FinishAll(CoApp& app, bbt::co::Deadline deadline, const char* operation) {
        bool all_ok = true;
        while (m_next < m_pending.size()) {
            const auto& id = m_pending[m_next];
            if (!(bbt_co_await app._FinishServicePhase(id, deadline, operation, m_incomplete)))
                all_ok = false;
            ++m_next;
        }
        return all_ok;
    }

private:
    detail::Registry& m_registry;
    ObjectState m_incomplete;
    std::vector<ObjectId> m_pending;
    std::unordered_set<ObjectId> m_ids;
    std::size_t m_next = 0;
};

bbt_co_async void CoApp::_RollbackStart(const std::vector<ObjectId>& started,
                                        bbt::co::Deadline deadline) noexcept {
    try {
        {
            std::lock_guard<std::mutex> lk(m_registry->Mutex());
            _SetAppStateLocked(AppState::Stopping);
        }
        m_registry->RequestAllTaskStops();
        m_net->runtime->Release();
        const bool network_closed = bbt_co_await _CloseNetwork(deadline, MakeError(ErrorCode::Closed, "framework start rolled back"));
        m_net->network_published.store(false, std::memory_order_release);
        if (!network_closed) {
            _SetAppState(AppState::StopIncomplete);
            return;
        }
        bbt_co_await _StopAll(deadline);
        const bool incomplete = !m_registry->PendingCleanup().empty() || m_registry->HasLiveNonAppObjects();
        _SetAppState(incomplete ? AppState::StopIncomplete : AppState::Stopped);
        (void)started;
    } catch (...) {
        _SetAppState(AppState::StopIncomplete);
    }
}

bbt_co_async void CoApp::_StopAll(bbt::co::Deadline deadline) {
    detail::Registry::ComponentDependencies deps;
    std::vector<ObjectId> svcs, scoped;
    {
        std::lock_guard<std::mutex> lk(m_registry->Mutex());
        svcs = m_registry->ListIdsByKindLocked(ObjectKind::Service);
        deps = m_registry->ComponentDependenciesLocked();
        const auto order = m_registry->ComponentStartOrderLocked(deps);
        for (auto it = order.rbegin(); it != order.rend(); ++it)
            scoped.push_back(*it);
    }

    ServiceCloseBatch batch(*m_registry, ObjectState::StopIncomplete);
    batch.Reserve(svcs.size());
    for (auto it = svcs.rbegin(); it != svcs.rend(); ++it)
        (void)bbt_co_await _StopServicePhase(*it, deadline, false, false, true, batch);
    ComponentClosePass pass(deps);
    (void)bbt_co_await pass.RunScoped(*this, scoped, deadline, batch.Ids(), true);
    (void)bbt_co_await batch.FinishAll(*this, deadline, "stop");
}

bbt_co_async void CoApp::_AbortDestroy(const ObjectId& id, const char* operation,
                                       const char* phase, const Error& err,
                                       ObjectState incomplete_state,
                                       detail::ObserverEvents* deferred_events) noexcept {
    try {
        detail::ObserverEvents events;
        {
            std::lock_guard<std::mutex> lk(m_registry->Mutex());
            auto* e = m_registry->FindEntryLocked(id);
            if (e) {
                m_registry->EndOpLocked(*e);
                e->state = incomplete_state;
                e->destroy_phase = phase;
                events = m_registry->SetStateLocked(*e, incomplete_state, ObjectError{err.code, phase, {}});
            }
            m_registry->RecordFailure(LifecycleFailure{id, e ? e->generation : 0, operation, phase, err.code, std::chrono::system_clock::now(), {}});
        }
        if (deferred_events)
            deferred_events->insert(deferred_events->end(), events.begin(), events.end());
        else
            bbt_co_await m_registry->CoDispatchEvents(std::move(events));
    } catch (...) {
        (void)0;
    }
}

bbt_co_async result<void> CoApp::_EnsureHookSettled(
    const ObjectId& id, result<void> (ObjectBase::*hook)(bbt::co::Deadline),
    const char* op_name, bbt::co::Deadline deadline,
    ObjectState incomplete_state,
    detail::ObserverEvents* deferred_events) {
    {
        auto r = bbt_co_await _RunHookCo(id, hook, "stop", deadline);
        if (!r) {
            Error err = std::move(r.error());
            bbt_co_await _AbortDestroy(id, op_name, "onstop", err, incomplete_state, deferred_events);
            return result<void>::err(std::move(err));
        }
    }
    {
        std::unique_lock<std::mutex> lk(m_registry->Mutex());
        auto* e = m_registry->FindEntryLocked(id);
        if (e && e->hooks_in_flight > 0) {
            Error err = MakeError(ErrorCode::TimedOut,
                                  std::string(op_name) + ": prior hook still in flight");
            lk.unlock();
            bbt_co_await _AbortDestroy(id, op_name, "hook_in_flight", err, incomplete_state, deferred_events);
            return result<void>::err(std::move(err));
        }
    }
    return result<void>::ok();
}

bbt_co_async result<void> CoApp::_FinishObject(const ObjectId& id, bbt::co::Deadline deadline,
                                               const char* operation, ObjectState incomplete) {
    if (auto drained = bbt_co_await m_registry->DrainInactiveObserversOf(id, deadline); !drained) {
        bbt_co_await _AbortDestroy(id, operation, "observer_drain", drained.error(), incomplete);
        return drained;
    }
    std::shared_ptr<void> obj;
    std::shared_ptr<const InboundDispatcher::ServiceDescription> desc;
    detail::ObserverEvents events;
    {
        std::unique_lock<std::mutex> lk(m_registry->Mutex());
        auto* e = m_registry->FindEntryLocked(id);
        if (e) {
            e->destroy_phase.clear();
            m_registry->EndOpLocked(*e);
            auto [o, ev] = m_registry->FinishDestroyLocked(*e);
            obj = std::move(o);
            events = std::move(ev);
        }
        if (auto it = m_net->service_descriptions.find(id); it != m_net->service_descriptions.end()) {
            desc = std::move(it->second);
            m_net->service_descriptions.erase(it);
        }
    }
    bbt_co_await m_registry->CoDispatchEvents(std::move(events), deadline);
    return result<void>::ok();
}

bbt_co_async result<void> CoApp::_DrainObject(const ObjectId& id, bbt::co::Deadline deadline,
                                              const char* operation, ObjectState incomplete,
                                              detail::ObserverEvents* deferred_events) {
    m_registry->RequestObjectTaskStop(id);
    if (auto r = bbt_co_await m_registry->DrainManagedTasks(id, deadline); !r) {
        bbt_co_await _AbortDestroy(id, operation, "task_drain", r.error(), incomplete, deferred_events);
        return r;
    }
    if (auto r = bbt_co_await m_registry->WaitHooksSettled(id, deadline); !r) {
        bbt_co_await _AbortDestroy(id, operation, "hook_in_flight", r.error(), incomplete, deferred_events);
        return r;
    }
    if (auto r = bbt_co_await m_registry->DrainObserversOf(id, deadline); !r) {
        bbt_co_await _AbortDestroy(id, operation, "observer_drain", r.error(), incomplete, deferred_events);
        return r;
    }
    return result<void>::ok();
}

bbt_co_async void CoApp::_FinishStop(const ObjectId& id, bbt::co::Deadline deadline) {
    detail::ObserverEvents events;
    {
        std::lock_guard lock(m_registry->Mutex());
        auto* entry = m_registry->FindEntryLocked(id);
        entry->destroy_phase.clear();
        m_registry->EndOpLocked(*entry);
        events = m_registry->SetStateLocked(*entry, ObjectState::Stopped);
    }
    bbt_co_await m_registry->CoDispatchEvents(std::move(events), deadline);
}

bbt_co_async result<void> CoApp::_DestroyComponent(const ObjectId& id,
                                                   bbt::co::Deadline deadline, bool uninstall, bool retain,
                                                   const ObjectId* cascade_owner_id,
                                                   bool record_pending_on_busy,
                                                   detail::ObserverEvents* deferred_events) {
    const char* operation = uninstall ? "uninstall" : "stop";
    const auto incomplete = uninstall ? ObjectState::UninstallIncomplete : ObjectState::StopIncomplete;
    bool acquired = false;
    auto release = boost::scope::make_scope_fail([&] {
        if (acquired)
            ReleaseInterruptedClose(*m_registry, id, incomplete);
    });
    {
        std::unique_lock<std::mutex> lk(m_registry->Mutex());
        auto* e = m_registry->FindEntryLocked(id);
        if (!e && !uninstall)
            return result<void>::ok();
        if (e && retain && e->state == ObjectState::Stopped)
            return result<void>::ok();
        auto r = m_registry->BeginDestroyLocked(id, retain, cascade_owner_id);
        if (!r) {
            if (!uninstall && record_pending_on_busy && e && e->op_in_progress && e->destroy_phase.empty())
                e->destroy_phase = operation;
            return result<void>::err(std::move(r.error()));
        }
        acquired = true;
        e->destroy_phase = operation;
        m_registry->RevokeObserversOfLocked(id);
        auto ev = m_registry->SetStateLocked(*e, uninstall ? ObjectState::Uninstalling : ObjectState::Stopping);
        lk.unlock();
        bbt_co_await m_registry->CoDispatchEvents(std::move(ev), deadline);
    }
    if (auto r = bbt_co_await _DrainObject(id, deadline, operation, incomplete, deferred_events); !r)
        return r;
    if (auto r = bbt_co_await _EnsureHookSettled(id, &ObjectBase::OnStop, operation, deadline, incomplete, deferred_events); !r)
        return r;
    if (retain) {
        bbt_co_await _FinishStop(id, deadline);
    } else {
        bool uninstall_hook_done = false;
        {
            std::lock_guard<std::mutex> lk(m_registry->Mutex());
            if (const auto* e = m_registry->FindEntryByIdLocked(id))
                uninstall_hook_done = e->uninstall_hook_done;
        }
        if (!uninstall_hook_done) {
            _RunVoidHook(id, &ObjectBase::OnUninstall, "uninstall");
            std::lock_guard<std::mutex> lk(m_registry->Mutex());
            if (auto* e = m_registry->FindEntryByIdLocked(id))
                e->uninstall_hook_done = true;
        }
        {
            std::lock_guard lk(m_registry->Mutex());
            m_registry->RemoveSubjectBindingsLocked(id);
        }
        return bbt_co_await _FinishObject(id, deadline, operation, incomplete);
    }
    return result<void>::ok();
}

template <class... Args>
bbt_co_async result<void> CoApp::_RunHookCo(
    const ObjectId& id, result<void> (ObjectBase::*hook)(Args...),
    const char* phase, bbt::co::Deadline deadline) {
    if (auto r = bbt_co_await m_registry->WaitHooksSettled(id, deadline); !r)
        return r;

    const auto slot = std::make_shared<HookCompletion>();
    {
        auto submitted = _SubmitHookCo(id, hook, phase, deadline, slot);
        if (!submitted)
            return result<void>::err(std::move(submitted.error()));
        if (!submitted.value())
            return result<void>::ok();
    }

    bbt::co::WaitOptions wait;
    wait.deadline = deadline;
    const auto status = bbt_co_await slot->waiter->WaitWithCallback(wait, [slot] {
        std::lock_guard lk(slot->mtx);
        if (slot->done)
            slot->waiter->Notify();
        return true;
    });
    return slot->FinishWait(status);
}

template <class... Args>
result<bool> CoApp::_SubmitHookCo(
    const ObjectId& id, result<void> (ObjectBase::*hook)(Args...),
    const char* phase, bbt::co::Deadline deadline, const std::shared_ptr<HookCompletion>& slot) {
    constexpr bool is_stop = sizeof...(Args) != 0;
    ObjectBase* object = nullptr;
    std::shared_ptr<void> owner;
    {
        std::unique_lock<std::mutex> lk(m_registry->Mutex());
        auto* e = m_registry->FindEntryLocked(id);
        if (!e || (is_stop && e->stop_hook_done))
            return result<bool>::ok(false);
        if constexpr (!is_stop) {
            if (e->kind == ObjectKind::Component && hook == &ObjectBase::OnStart)
                e->component_start_deadline = deadline;
        }
        object = ToObjectBase(*e);
        owner = e->object;
        ++e->hooks_in_flight;
    }

    try {
        bbtco_desc(phase) [object, hook, slot, reg = m_registry, id, hook_co = m_hook_co, owner = std::move(owner), deadline]() {
            const auto coroutine_id = bbt::co::GetLocalCoroutineId();
            hook_co->store(coroutine_id, std::memory_order_release);
            if constexpr (!is_stop) {
                if (hook == &ObjectBase::OnStart) {
                    std::lock_guard lock(reg->Mutex());
                    auto* entry = reg->FindEntryLocked(id);
                    if (entry && entry->state == ObjectState::Starting)
                        entry->start_hook_id = coroutine_id;
                }
            }
            auto r = RunHookCaught([&] {
                if constexpr (is_stop)
                    return bbt_co_await(object->*hook)(deadline);
                else
                    return bbt_co_await(object->*hook)();
            });
            hook_co->store(0, std::memory_order_release);
            reg->NoteHookSettled(id, is_stop && static_cast<bool>(r));
            slot->Publish(std::move(r));
        };
    } catch (const std::exception& e) {
        m_registry->NoteHookSettled(id);
        return result<bool>::err(MakeError(ErrorCode::RuntimeUnavailable,
                                           std::string("lifecycle: hook task regist failed: ") +
                                               e.what()));
    } catch (...) {
        m_registry->NoteHookSettled(id);
        return result<bool>::err(MakeError(ErrorCode::RuntimeUnavailable,
                                           "lifecycle: hook task regist failed (non-std)"));
    }

    return result<bool>::ok(true);
}

result<void> CoApp::_RunHook(
    const ObjectId& id, result<void> (ObjectBase::*hook)(),
    const char* phase) {
    ObjectBase* object = nullptr;
    std::shared_ptr<void> owner;
    {
        std::unique_lock<std::mutex> lk(m_registry->Mutex());
        auto* e = m_registry->FindEntryLocked(id);
        if (!e)
            return result<void>::ok();
        object = ToObjectBase(*e);
        owner = e->object;
        ++e->hooks_in_flight;
    }
    auto settled = boost::scope::make_scope_exit([&] {
        owner.reset();
        m_registry->NoteHookSettled(id);
    });
    auto r = RunHookCaught([&] { return (object->*hook)(); });
    if (!r) {
        LifecycleFailure f;
        f.object_id = id;
        f.operation = phase;
        f.phase = phase;
        f.code = r.error().code;
        f.at = std::chrono::system_clock::now();
        std::unique_lock<std::mutex> lk(m_registry->Mutex());
        if (const auto* e = m_registry->FindEntryLocked(id))
            f.generation = e->generation;
        m_registry->RecordFailure(std::move(f));
    }
    return r;
}

void CoApp::_RunVoidHook(
    const ObjectId& id, void (ObjectBase::*hook)(),
    const char* phase) noexcept {
    ObjectBase* object = nullptr;
    std::uint64_t generation = 0;
    std::shared_ptr<void> owner;
    {
        std::unique_lock<std::mutex> lk(m_registry->Mutex());
        auto* e = m_registry->FindEntryLocked(id);
        if (!e)
            return;
        object = ToObjectBase(*e);
        generation = e->generation;
        owner = e->object;
        ++e->hooks_in_flight;
    }
    auto settled = boost::scope::make_scope_exit([&] {
        owner.reset();
        m_registry->NoteHookSettled(id);
    });
    try {
        (object->*hook)();
    } catch (...) {
        LifecycleFailure f;
        f.object_id = id;
        f.generation = generation;
        f.operation = phase;
        f.phase = phase;
        f.code = ErrorCode::InternalError;
        f.at = std::chrono::system_clock::now();
        std::unique_lock<std::mutex> lk(m_registry->Mutex());
        m_registry->RecordFailure(std::move(f));
    }
}

std::string CoApp::_FindDependencyCycleLocked(const ObjectId& subject_id,
                                              const ObjectId& target_id) const {
    const auto deps = m_registry->ComponentDependenciesLocked();
    std::unordered_set<ObjectId> visited;
    std::vector<ObjectId> path{subject_id};
    std::function<bool(const ObjectId&)> reach = [&](const ObjectId& id) {
        path.push_back(id);
        if (id == subject_id)
            return true;
        if (visited.insert(id).second) {
            for (const auto& dep : deps.at(id)) {
                if (reach(dep))
                    return true;
            }
        }
        path.pop_back();
        return false;
    };
    if (!reach(target_id))
        return {};
    std::string chain;
    for (const auto& id : path) {
        if (!chain.empty())
            chain += " -> ";
        chain += m_registry->FindEntryLocked(id)->name;
    }
    return chain;
}

bbt_co_async result<ObjectHandle> CoApp::CoCreateService(std::string_view key, std::string name, ServiceOptions options) {
    DynamicServiceSpec spec(std::string(key), std::move(name));
    spec.SetOptions(std::move(options));
    return bbt_co_await CoCreateService(std::move(spec));
}

bbt_co_async result<ObjectHandle> CoApp::CoCreateService(TypeId id, std::string name, ServiceOptions options) {
    DynamicServiceSpec spec(id, std::move(name));
    spec.SetOptions(std::move(options));
    return bbt_co_await CoCreateService(std::move(spec));
}

bbt_co_async result<ObjectHandle> CoApp::CoCreateService(DynamicServiceSpec spec) {
    if (auto ctx = _CheckCoContext(); !ctx)
        return result<ObjectHandle>::err(std::move(ctx.error()));
    if (spec._Consumed()) {
        return result<ObjectHandle>::err(MakeError(
            ErrorCode::InvalidArgument, "CoCreateService: DynamicServiceSpec already consumed"));
    }
    return bbt_co_await _InstallServicePlan(spec._TakePlan());
}

bbt_co_async result<void> CoApp::_RollbackInstall(const std::vector<ObjectId>& comp_ids,
                                                  const std::unordered_set<ObjectId>& installed_components,
                                                  const ObjectId& service_id,
                                                  bool service_installed,
                                                  bbt::co::Deadline deadline) {
    {
        std::lock_guard lk(m_registry->Mutex());
        for (const auto& cid : comp_ids) {
            if (auto* ce = m_registry->FindEntryLocked(cid)) {
                ce->uninstall_required = true;
                m_registry->EndOpLocked(*ce);
                if (!installed_components.count(cid)) {
                    ce->stop_hook_done = true;
                    ce->uninstall_hook_done = true;
                }
            }
        }
        if (auto* se = m_registry->FindEntryLocked(service_id)) {
            se->uninstall_required = true;
            se->state = ObjectState::InstallFailed;
            m_registry->EndOpLocked(*se);
            if (!service_installed) {
                se->stop_hook_done = true;
                se->uninstall_hook_done = true;
            }
        }
    }
    return bbt_co_await _CloseService(service_id, deadline, true);
}

bbt_co_async result<ObjectHandle> CoApp::_InstallServicePlan(detail::ServiceAssemblyPlan plan) {
    using Installed = result<ObjectHandle>;
    if (plan.instance_name.empty())
        return Installed::err(MakeError(ErrorCode::InvalidArgument, "InstallService: empty instance name"));
    if (auto r = plan.options.Validate(); !r)
        return Installed::err(std::move(r.error()));
    if (IsStopState(m_state.load()))
        return Installed::err(MakeError(ErrorCode::Closed, "InstallService: app is stopping or stopped"));

    /* 解析服务类型（动态规格从目录查找；强类型规格读取可选目录元数据）。 */
    std::shared_ptr<const detail::RegisteredType> svc_reg;
    if (!plan.service_cpp_type) {
        auto found = plan.service_type_id.Valid() ? _GetType(plan.service_type_id) : _GetType(plan.service_type_key);
        if (!found)
            return Installed::err(std::move(found.error()));
        if (found.value()->info.kind != ObjectKind::Service)
            return Installed::err(MakeError(ErrorCode::InvalidArgument, "not a service type: '" + found.value()->info.type_key + "'"));
        svc_reg = found.value();
        plan.service_cpp_type = svc_reg->cpp_type;
        plan.make_service = svc_reg->make_service;
        plan.delete_service = svc_reg->delete_service;
        plan.build_methods = svc_reg->build_methods;
    } else {
        svc_reg = _FindRegisteredType(*plan.service_cpp_type);
    }
    const auto svc_type_info = svc_reg ? std::make_shared<const TypeInfo>(svc_reg->info) : nullptr;
    const detail::ConfigParser svc_parser = svc_reg ? svc_reg->parse : detail::ConfigParser{};

    /* 构建并校验 RPC 方法表。 */
    std::shared_ptr<const RpcMethodTable> table;
    try {
        table = std::make_shared<const RpcMethodTable>(plan.build_methods());
    } catch (const std::invalid_argument& e) {
        return Installed::err(MakeError(ErrorCode::InvalidArgument, std::string("InstallService: ") + e.what()));
    } catch (const std::exception& e) {
        return Installed::err(MakeError(ErrorCode::InternalError, std::string("InstallService: method table failed: ") + e.what()));
    }
    if (table->size() != 0 && plan.options.MaxInflight() == 0)
        return Installed::err(MakeError(ErrorCode::InvalidArgument, "InstallService: RPC methods require max_inflight > 0"));
    if (auto r = ValidateSerialKeying(*table, plan.options.Execution()); !r)
        return Installed::err(std::move(r.error()));

    if (plan.options.ServiceAddress().empty())
        plan.options.SetServiceAddress(plan.instance_name);

    /* 解析所有私有组件类型与静态角色约束。 */
    std::unordered_map<std::string, std::size_t> comp_index;
    std::vector<std::shared_ptr<const detail::RegisteredType>> comp_regs(plan.components.size());
    std::vector<std::shared_ptr<const TypeInfo>> comp_type_infos(plan.components.size());
    for (std::size_t i = 0; i < plan.components.size(); ++i) {
        auto& comp = plan.components[i];
        if (comp.role.empty())
            return Installed::err(MakeError(ErrorCode::InvalidArgument, "InstallService: empty component role/name"));
        if (!comp_index.emplace(comp.role, i).second)
            return Installed::err(MakeError(ErrorCode::InvalidArgument, "InstallService: duplicate component '" + comp.role + "'"));
        if (!comp.cpp_type) {
            auto found = comp.type_id.Valid() ? _GetType(comp.type_id) : _GetType(comp.type_key);
            if (!found)
                return Installed::err(std::move(found.error()));
            if (found.value()->info.kind != ObjectKind::Component)
                return Installed::err(MakeError(ErrorCode::InvalidArgument, "not a component type: '" + found.value()->info.type_key + "'"));
            comp_regs[i] = found.value();
            comp.cpp_type = found.value()->cpp_type;
            comp.destroy = found.value()->delete_component;
        } else {
            comp_regs[i] = _FindRegisteredType(*comp.cpp_type);
        }
        if (comp_regs[i])
            comp_type_infos[i] = std::make_shared<const TypeInfo>(comp_regs[i]->info);
        if (comp.bind_to_service && svc_type_info) {
            const DependencySpec* dep = nullptr;
            for (const auto& d : svc_type_info->dependencies) {
                if (d.role == comp.role) {
                    dep = &d;
                    break;
                }
            }
            if (!dep)
                return Installed::err(MakeError(ErrorCode::InvalidArgument, "InstallService: undeclared service role '" + comp.role + "'"));
            if ((dep->cpp_type && *dep->cpp_type != *comp.cpp_type) ||
                (!dep->type_key.empty() && (!comp_type_infos[i] || dep->type_key != comp_type_infos[i]->type_key)))
                return Installed::err(MakeError(ErrorCode::InvalidArgument, "InstallService: component type mismatch for role '" + comp.role + "'"));
        }
    }

    /**
     * 检查服务必需角色均已提供。
     */
    if (svc_type_info) {
        for (const auto& dep : svc_type_info->dependencies) {
            if (!dep.required)
                continue;
            auto it = comp_index.find(dep.role);
            if (it == comp_index.end() || !plan.components[it->second].bind_to_service)
                return Installed::err(MakeError(ErrorCode::InvalidArgument, "InstallService: missing required role '" + dep.role + "'"));
        }
    }

    /* 校验服务内组件→组件绑定与无环 DAG。 */
    std::set<std::pair<std::string, std::string>> seen_comp_bindings;
    for (const auto& b : plan.component_bindings) {
        if (b.dep_role.empty())
            return Installed::err(MakeError(ErrorCode::InvalidArgument, "InstallService: empty component dependency role"));
        auto sit = comp_index.find(b.subject_component);
        auto tit = comp_index.find(b.target_component);
        if (sit == comp_index.end() || tit == comp_index.end())
            return Installed::err(MakeError(ErrorCode::InvalidArgument, "InstallService: BindComponent references unknown component"));
        if (!seen_comp_bindings.emplace(b.subject_component, b.dep_role).second)
            return Installed::err(MakeError(ErrorCode::InvalidArgument, "InstallService: duplicate binding for component role '" + b.dep_role + "'"));
        if (comp_type_infos[sit->second]) {
            const auto subj_info = comp_type_infos[sit->second];
            std::optional<std::size_t> dep_idx;
            for (std::size_t di = 0; di < subj_info->dependencies.size(); ++di) {
                if (subj_info->dependencies[di].role == b.dep_role) {
                    dep_idx = di;
                    break;
                }
            }
            if (!dep_idx)
                return Installed::err(MakeError(ErrorCode::InvalidArgument, "InstallService: undeclared component role '" + b.dep_role + "'"));
            const auto& dep = subj_info->dependencies[*dep_idx];
            if ((dep.cpp_type && *dep.cpp_type != *plan.components[tit->second].cpp_type) ||
                (!dep.type_key.empty() && (!comp_type_infos[tit->second] || dep.type_key != comp_type_infos[tit->second]->type_key)))
                return Installed::err(MakeError(ErrorCode::InvalidArgument, "InstallService: target type mismatch for component role '" + b.dep_role + "'"));
        }
    }
    for (std::size_t i = 0; i < plan.components.size(); ++i) {
        if (!comp_type_infos[i])
            continue;
        for (const auto& dep : comp_type_infos[i]->dependencies) {
            if (dep.required && !seen_comp_bindings.count({plan.components[i].role, dep.role}))
                return Installed::err(MakeError(ErrorCode::InvalidArgument, "InstallService: component '" + plan.components[i].role + "' missing required role '" + dep.role + "'"));
        }
    }
    std::string cycle_chain;
    if (CheckPlanCycle(plan.components, plan.component_bindings, &cycle_chain))
        return Installed::err(MakeError(ErrorCode::InvalidArgument, "InstallService: dependency cycle: " + cycle_chain));

    /* 提前计算所需绑定数并在锁内校验重名、地址冲突与总额度（零登记前完成）。 */
    std::size_t required_bindings = plan.component_bindings.size();
    for (const auto& c : plan.components) {
        if (c.bind_to_service)
            ++required_bindings;
    }
    {
        std::lock_guard<std::mutex> lk(m_registry->Mutex());
        if (IsStopState(m_state.load()))
            return Installed::err(MakeError(ErrorCode::Closed, "InstallService: app is stopping or stopped"));
        if (m_registry->FindServiceLocked(plan.instance_name))
            return Installed::err(MakeError(ErrorCode::InvalidArgument, "InstallService: duplicate service '" + plan.instance_name + "'"));
        for (const auto& existing : m_net->service_descriptions) {
            if (existing.second->options.ServiceAddress() == plan.options.ServiceAddress())
                return Installed::err(MakeError(ErrorCode::InvalidArgument, "InstallService: duplicate service address '" + plan.options.ServiceAddress() + "'"));
        }
        if (m_registry->CountObjectsLocked() + 1 + plan.components.size() > m_registry->GetLimits().max_objects)
            return Installed::err(MakeError(ErrorCode::Overloaded, "registry: object limit reached"));
        if (m_registry->CountBindingsLocked() + required_bindings > m_registry->GetLimits().max_bindings)
            return Installed::err(MakeError(ErrorCode::Overloaded, "BindComponent: binding limit reached"));
    }

    /* 构造服务本体与私有组件（任一失败直接析构未登记对象，Registry 保持零变动）。 */
    std::shared_ptr<std::atomic<bool>> svc_armed;
    std::shared_ptr<void> svc_obj;
    CoServiceBase* raw_service = nullptr;
    try {
        svc_armed = std::make_shared<std::atomic<bool>>(false);
        auto built = plan.make_service(detail::ConstructKey{}, svc_parser, plan.options.Config());
        if (!built)
            return Installed::err(std::move(built.error()));
        raw_service = built.value();
        svc_obj = MakeManagedObjectOwner<ObjectKind::Service>(raw_service, plan.delete_service, svc_armed);
        raw_service->m_object_info = bbt::co::CreateObjectInfo("framework.CoService", plan.instance_name);
    } catch (const std::exception& e) {
        return Installed::err(MakeError(ErrorCode::InternalError, std::string("InstallService: construction failed: ") + e.what()));
    } catch (...) {
        return Installed::err(MakeError(ErrorCode::InternalError, "InstallService: construction failed (non-std)"));
    }

    /**
     * 校验服务声明允许的组件集合及 RoleMethod 绑定。
     */
    for (const auto& c : plan.components) {
        if (c.bind_to_service && !raw_service->_AllowsComponent(*c.cpp_type))
            return Installed::err(MakeError(ErrorCode::InvalidArgument,
                                            "InstallService: component type not declared in service for role '" + c.role + "'"));
    }
    {
        std::lock_guard lk(m_registry->Mutex());
        for (const auto& method : table->methods()) {
            if (!method.component_type)
                continue;
            if (auto r = _ValidateRoleTypeLocked(*raw_service, svc_type_info.get(), method.role, *method.component_type); !r)
                return Installed::err(std::move(r.error()));
            auto it = comp_index.find(method.role);
            if (it == comp_index.end() || !plan.components[it->second].bind_to_service ||
                *plan.components[it->second].cpp_type != *method.component_type)
                return Installed::err(MakeError(ErrorCode::InvalidArgument,
                                                "InstallService: RoleMethod role '" + method.role + "' is not bound with matching type"));
        }
    }

    std::vector<std::shared_ptr<std::atomic<bool>>> comp_armed(plan.components.size());
    std::vector<std::shared_ptr<void>> comp_objs(plan.components.size());
    for (std::size_t i = 0; i < plan.components.size(); ++i) {
        auto& comp = plan.components[i];
        try {
            comp_armed[i] = std::make_shared<std::atomic<bool>>(false);
            result<CoComponent*> built = comp.factory
                                             ? comp.factory->Create(detail::ConstructKey{})
                                             : comp_regs[i]->make_component(detail::ConstructKey{}, comp_regs[i]->parse, std::move(comp.config));
            if (!built)
                return Installed::err(std::move(built.error()));
            CoComponent* const raw = built.value();
            comp_objs[i] = MakeManagedObjectOwner<ObjectKind::Component>(raw, comp.destroy, comp_armed[i]);
            raw->m_object_info = bbt::co::CreateObjectInfo("framework.CoComponent", comp.role);
        } catch (const std::exception& e) {
            return Installed::err(MakeError(ErrorCode::InternalError, std::string("InstallComponent: construction failed: ") + e.what()));
        } catch (...) {
            return Installed::err(MakeError(ErrorCode::InternalError, "InstallComponent: construction failed (non-std)"));
        }
    }

    ServiceOptions stored_options = std::move(plan.options);
    stored_options.SetConfig({});
    auto description = std::make_shared<const InboundDispatcher::ServiceDescription>(
        stored_options, std::move(table));

    /* 原子登记整棵 Service + 私有组件子树并建立全部绑定边。 */
    ObjectId service_id;
    ObjectHandle svc_handle;
    std::vector<ObjectId> comp_ids(plan.components.size());
    detail::ObserverEvents install_events;
    std::vector<std::shared_ptr<void>> discarded_objs;
    {
        std::unique_lock<std::mutex> lk(m_registry->Mutex());
        if (IsStopState(m_state.load()))
            return Installed::err(MakeError(ErrorCode::Closed, "InstallService: app is stopping or stopped"));
        if (m_registry->FindServiceLocked(plan.instance_name))
            return Installed::err(MakeError(ErrorCode::InvalidArgument, "InstallService: duplicate service '" + plan.instance_name + "'"));
        for (const auto& existing : m_net->service_descriptions) {
            if (existing.second->options.ServiceAddress() == description->options.ServiceAddress())
                return Installed::err(MakeError(ErrorCode::InvalidArgument, "InstallService: duplicate service address '" + description->options.ServiceAddress() + "'"));
        }
        if (m_registry->CountObjectsLocked() + 1 + plan.components.size() > m_registry->GetLimits().max_objects)
            return Installed::err(MakeError(ErrorCode::Overloaded, "registry: object limit reached"));
        if (m_registry->CountBindingsLocked() + required_bindings > m_registry->GetLimits().max_bindings)
            return Installed::err(MakeError(ErrorCode::Overloaded, "BindComponent: binding limit reached"));

        std::vector<ObjectId> created_ids;
        created_ids.reserve(1 + plan.components.size());
        bool committed = false;
        auto rollback_uncommitted = boost::scope::make_scope_exit([&]() noexcept {
            if (committed)
                return;
            if (!service_id.empty())
                m_net->service_descriptions.erase(service_id);
            for (auto it = created_ids.rbegin(); it != created_ids.rend(); ++it) {
                if (auto* e = m_registry->FindEntryLocked(*it)) {
                    auto [obj, ev] = m_registry->FinishDestroyLocked(*e);
                    (void)ev;
                    discarded_objs.push_back(std::move(obj));
                }
            }
        });

        auto sr = m_registry->CreateEntryLocked(
            ObjectKind::Service,
            svc_type_info ? svc_type_info->type_key : plan.service_cpp_type->name(),
            plan.instance_name, {}, *plan.service_cpp_type, svc_obj, false, svc_type_info);
        if (!sr)
            return Installed::err(std::move(sr.error()));
        auto* se = sr.value();
        service_id = se->id;
        created_ids.push_back(service_id);
        se->service_address = description->options.ServiceAddress();
        m_registry->BeginOpLocked(*se);
        m_net->service_descriptions.emplace(service_id, description);
        svc_handle = m_registry->MakeHandleLocked(*se);

        for (std::size_t i = 0; i < plan.components.size(); ++i) {
            auto cr = m_registry->CreateEntryLocked(
                ObjectKind::Component,
                comp_type_infos[i] ? comp_type_infos[i]->type_key : plan.components[i].cpp_type->name(),
                plan.components[i].role, service_id, *plan.components[i].cpp_type, comp_objs[i], true, comp_type_infos[i]);
            if (!cr)
                return Installed::err(std::move(cr.error()));
            auto* ce = cr.value();
            comp_ids[i] = ce->id;
            created_ids.push_back(ce->id);
            m_registry->BeginOpLocked(*ce);
        }

        for (const auto& b : plan.component_bindings) {
            auto* subj = m_registry->FindEntryLocked(comp_ids[comp_index.at(b.subject_component)]);
            auto* tgt = m_registry->FindEntryLocked(comp_ids[comp_index.at(b.target_component)]);
            auto br = m_registry->BindLocked(*tgt, *subj, b.dep_role);
            if (!br)
                return Installed::err(std::move(br.error()));
        }
        for (std::size_t i = 0; i < plan.components.size(); ++i) {
            if (!plan.components[i].bind_to_service)
                continue;
            auto* tgt = m_registry->FindEntryLocked(comp_ids[i]);
            auto br = m_registry->BindLocked(*tgt, *se, plan.components[i].role);
            if (!br)
                return Installed::err(std::move(br.error()));
        }

        CommitEntity(ObjectKind::Service, *svc_armed);
        raw_service->_Bind(svc_handle);
        raw_service->_BindApp(m_net->self_app);
        auto ev = m_registry->SetStateLocked(*se, ObjectState::Installing);
        install_events.insert(install_events.end(), ev.begin(), ev.end());
        for (std::size_t i = 0; i < plan.components.size(); ++i) {
            CommitEntity(ObjectKind::Component, *comp_armed[i]);
            auto* ce = m_registry->FindEntryLocked(comp_ids[i]);
            auto chandle = m_registry->MakeHandleLocked(*ce);
            auto* raw_c = static_cast<CoComponent*>(ce->object.get());
            raw_c->_Bind(chandle);
            raw_c->_BindApp(m_net->self_app);
            auto cev = m_registry->SetStateLocked(*ce, ObjectState::Installing);
            install_events.insert(install_events.end(), cev.begin(), cev.end());
        }
        committed = true;

        lk.unlock();
        bbt_co_await m_registry->CoDispatchEvents(std::move(install_events));
    }
    discarded_objs.clear();
    svc_obj.reset();
    for (auto& co : comp_objs)
        co.reset();

    const auto rollback_deadline = m_registry->ResolveShutdownDeadline(description->options.Life());
    const auto topo = PlanTopoOrder(plan.components, plan.component_bindings);
    std::unordered_set<ObjectId> installed_components;
    bool service_installed = false;
    for (std::size_t idx : topo) {
        auto r = _RunHook(comp_ids[idx], &ObjectBase::OnInstall, "install");
        if (!r) {
            auto rb = bbt_co_await _RollbackInstall(comp_ids, installed_components, service_id, false, rollback_deadline);
            if (!rb)
                _RecordLifecycleFailure(service_id, svc_handle.Generation(), "install_rollback", "rollback", rb.error());
            return Installed::err(std::move(r.error()));
        }
        installed_components.insert(comp_ids[idx]);
    }

    if (auto r = _RunHook(service_id, &ObjectBase::OnInstall, "install"); !r) {
        auto rb = bbt_co_await _RollbackInstall(comp_ids, installed_components, service_id, false, rollback_deadline);
        if (!rb)
            _RecordLifecycleFailure(service_id, svc_handle.Generation(), "install_rollback", "rollback", rb.error());
        return Installed::err(std::move(r.error()));
    }
    service_installed = true;

    /* Install 期恰好调用一次 OnConfigureHttp，持有 owner 与 hooks_in_flight 护卫。 */
    bbt::infra::http::Router http_router;
    bool has_http = false;
    {
        CoServiceBase* service_ptr = nullptr;
        std::shared_ptr<void> service_owner;
        {
            std::lock_guard<std::mutex> lk(m_registry->Mutex());
            if (auto* se = m_registry->FindEntryLocked(service_id)) {
                service_ptr = static_cast<CoServiceBase*>(se->object.get());
                service_owner = se->object;
                ++se->hooks_in_flight;
            }
        }
        std::optional<Error> http_err;
        if (service_ptr) {
            auto settled = boost::scope::make_scope_exit([&]() noexcept {
                service_owner.reset();
                m_registry->NoteHookSettled(service_id);
            });
            service_ptr->m_default_http_config = false;
            try {
                service_ptr->OnConfigureHttp(http_router);
                has_http = !service_ptr->m_default_http_config;
            } catch (const std::exception& e) {
                http_err = MakeError(ErrorCode::InternalError, std::string("OnConfigureHttp threw: ") + e.what());
            } catch (...) {
                http_err = MakeError(ErrorCode::InternalError, "OnConfigureHttp threw (non-std)");
            }
        }
        if (!http_err && !has_http && !description->options.HttpPrefix().empty()) {
            http_err = MakeError(ErrorCode::InvalidArgument,
                                 "InstallService: http prefix configured but service registered no HTTP routes");
        }
        if (!http_err && has_http) {
            if (!m_options.ListenHttpUri().has_value()) {
                http_err = MakeError(ErrorCode::InvalidArgument,
                                     "InstallService: service registered HTTP routes but AppOptions::ListenHttp is not configured");
            } else if (description->options.Execution() == ExecutionPolicy::SerialByKey) {
                http_err = MakeError(ErrorCode::InvalidArgument,
                                     "InstallService: ExecutionPolicy::SerialByKey cannot be combined with HTTP routes");
            } else {
                bbt::infra::http::Router prefix_probe;
                prefix_probe.Include(description->options.HttpPrefix(), http_router);
                if (auto probe = prefix_probe.Build(); !probe)
                    http_err = std::move(probe.error());
            }
        }
        if (http_err) {
            _RecordLifecycleFailure(service_id, svc_handle.Generation(), "install", "http_configure", *http_err);
            auto rb = bbt_co_await _RollbackInstall(comp_ids, installed_components, service_id, service_installed, rollback_deadline);
            if (!rb)
                _RecordLifecycleFailure(service_id, svc_handle.Generation(), "install_rollback", "rollback", rb.error());
            return Installed::err(std::move(*http_err));
        }
    }

    detail::ObserverEvents installed_events;
    {
        std::unique_lock lk(m_registry->Mutex());
        if (has_http) {
            auto next_desc = std::make_shared<const InboundDispatcher::ServiceDescription>(
                description->options, description->table, true, std::move(http_router));
            m_net->service_descriptions[service_id] = std::move(next_desc);
        }
        for (const auto& cid : comp_ids) {
            if (auto* ce = m_registry->FindEntryLocked(cid)) {
                m_registry->EndOpLocked(*ce);
                auto ev = m_registry->SetStateLocked(*ce, ObjectState::Installed);
                installed_events.insert(installed_events.end(), ev.begin(), ev.end());
            }
        }
        if (auto* se = m_registry->FindEntryLocked(service_id)) {
            m_registry->EndOpLocked(*se);
            auto ev = m_registry->SetStateLocked(*se, ObjectState::Installed);
            installed_events.insert(installed_events.end(), ev.begin(), ev.end());
        }
        lk.unlock();
        bbt_co_await m_registry->CoDispatchEvents(std::move(installed_events));
    }
    return Installed::ok(std::move(svc_handle));
}

bbt_co_async result<void> CoApp::CoUninstall(const ObjectHandle& handle, const LifecycleOptions& life) {
    if (auto ctx = _CheckCoContext(); !ctx)
        return result<void>::err(std::move(ctx.error()));
    if (m_registry->IsInboundExecution() || m_registry->IsManagedTaskExecution())
        return result<void>::err(MakeError(ErrorCode::InvalidContext, "Uninstall: execution cannot wait for its own drain"));
    {
        std::lock_guard lk(m_registry->Mutex());
        auto resolved = m_registry->ResolveHandleLocked(handle);
        if (!resolved)
            return result<void>::err(std::move(resolved.error()));
        if (resolved.value()->kind != ObjectKind::Service)
            return result<void>::err(MakeError(ErrorCode::InvalidArgument,
                                               "CoUninstall: direct component lifecycle is forbidden; uninstall the owning service"));
    }
    const auto deadline = m_registry->ResolveDeadline(life);
    return bbt_co_await _CloseService(handle.Id(), deadline, true);
}

bbt_co_async result<void> CoApp::_StopServicePhase(const ObjectId& id, bbt::co::Deadline deadline,
                                                   bool uninstall, bool retain,
                                                   bool record_pending_on_busy,
                                                   ServiceCloseBatch& batch) {
    const char* operation = uninstall ? "uninstall" : "stop";
    const auto incomplete = uninstall ? ObjectState::UninstallIncomplete : ObjectState::StopIncomplete;
    bool acquired = false;
    auto release = boost::scope::make_scope_fail([&] {
        if (acquired)
            ReleaseInterruptedClose(*m_registry, id, incomplete);
    });
    bool has_http = false;
    {
        std::unique_lock<std::mutex> lk(m_registry->Mutex());
        auto r = m_registry->BeginDestroyLocked(id, retain);
        if (!r) {
            if (!uninstall && record_pending_on_busy) {
                if (auto* e = m_registry->FindEntryLocked(id); e && e->op_in_progress && e->destroy_phase.empty())
                    e->destroy_phase = operation;
            }
            return result<void>::err(std::move(r.error()));
        }
        acquired = true;
        auto* e = r.value();
        const auto service_address = e->service_address;
        e->destroy_phase = operation;
        if (uninstall)
            e->uninstall_required = true;
        m_registry->RevokeObserversOfLocked(id);
        auto ev = m_registry->SetStateLocked(*e, uninstall ? ObjectState::Uninstalling : ObjectState::Stopping);
        m_net->runtime->RemoveDispatch(service_address);
        auto desc_it = m_net->service_descriptions.find(id);
        has_http = desc_it != m_net->service_descriptions.end() && desc_it->second->has_http_routes;
        if (e->http_published) {
            e->http_published = false;
            if (has_http)
                ++m_net->http_route_version;
        }
        lk.unlock();
        bbt_co_await m_registry->CoDispatchEvents(std::move(ev), deadline);
    }

    if (has_http && !IsStopState(m_state.load())) {
        if (auto pub = _PublishHttp(); !pub) {
            bbt_co_await _AbortDestroy(id, operation, "publish_http", pub.error(), incomplete);
            acquired = false;
            return pub;
        }
    }

    if (auto r = bbt_co_await _DrainObject(id, deadline, operation, incomplete); !r) {
        acquired = false;
        return r;
    }
    {
        std::lock_guard lock(m_registry->Mutex());
        auto* entry = m_registry->FindEntryLocked(id);
        static_cast<CoServiceBase*>(entry->object.get())->_BindNetwork({});
    }
    if (auto r = bbt_co_await _EnsureHookSettled(id, &ObjectBase::OnStop, operation, deadline, incomplete); !r) {
        acquired = false;
        return r;
    }
    batch.Add(id);
    acquired = false;
    return result<void>::ok();
}

bbt_co_async result<void> CoApp::_FinishServicePhase(const ObjectId& id, bbt::co::Deadline deadline,
                                                     const char* operation, ObjectState incomplete_state,
                                                     std::optional<Error> owned_failure) {
    bool cascade_remains = false;
    bool uninstall_hook_done = false;
    {
        std::lock_guard<std::mutex> lk(m_registry->Mutex());
        for (const auto& component : m_registry->ListIdsByKindLocked(ObjectKind::Component)) {
            const auto* e = m_registry->FindEntryLocked(component);
            if (e && e->cascade_lifecycle && e->owner_id == id) {
                cascade_remains = true;
                break;
            }
        }
        if (const auto* e = m_registry->FindEntryLocked(id))
            uninstall_hook_done = e->uninstall_hook_done;
    }
    if (owned_failure || cascade_remains) {
        auto err = owned_failure
                       ? std::move(*owned_failure)
                       : MakeError(ErrorCode::Overloaded, "service cleanup: owned components remain");
        bbt_co_await _AbortDestroy(id, operation, "owned_components", err, incomplete_state);
        return result<void>::err(std::move(err));
    }
    if (!uninstall_hook_done) {
        _RunVoidHook(id, &ObjectBase::OnUninstall, "uninstall");
        std::lock_guard lk(m_registry->Mutex());
        if (auto* e = m_registry->FindEntryLocked(id))
            e->uninstall_hook_done = true;
    }
    {
        std::lock_guard lk(m_registry->Mutex());
        m_registry->RemoveSubjectBindingsLocked(id);
    }
    return bbt_co_await _FinishObject(id, deadline, operation, incomplete_state);
}

bbt_co_async result<void> CoApp::_CloseService(const ObjectId& id, bbt::co::Deadline deadline, bool uninstall) {
    const auto incomplete = uninstall ? ObjectState::UninstallIncomplete : ObjectState::StopIncomplete;
    const char* operation = uninstall ? "uninstall" : "stop";
    ServiceCloseBatch batch(*m_registry, incomplete);
    batch.Reserve(1);
    if (auto r = bbt_co_await _StopServicePhase(id, deadline, uninstall, !uninstall, false, batch); !r)
        return r;

    detail::Registry::ComponentDependencies deps;
    std::vector<ObjectId> owned;
    {
        std::lock_guard<std::mutex> lk(m_registry->Mutex());
        deps = m_registry->ComponentDependenciesLocked();
        const auto order = m_registry->ComponentStartOrderLocked(deps);
        for (auto it = order.rbegin(); it != order.rend(); ++it) {
            const auto* e = m_registry->FindEntryLocked(*it);
            if (e && e->cascade_lifecycle && e->owner_id == id)
                owned.push_back(*it);
        }
    }
    ComponentClosePass pass(deps);
    auto scoped_failure = bbt_co_await pass.Run(*this, owned, deadline, uninstall, !uninstall, &id);
    if (!uninstall) {
        if (scoped_failure) {
            bbt_co_await _AbortDestroy(id, operation, "owned_components", *scoped_failure, incomplete);
            batch.MarkNextDone();
            return result<void>::err(std::move(*scoped_failure));
        }
        bbt_co_await _FinishStop(id, deadline);
        batch.MarkNextDone();
        return result<void>::ok();
    }
    auto finish = bbt_co_await _FinishServicePhase(id, deadline, operation, incomplete, std::move(scoped_failure));
    batch.MarkNextDone();
    return finish;
}

bbt_co_async bool CoApp::_CloseNetwork(bbt::co::Deadline deadline, Error reason) {
    if (!m_net->host)
        return true;
    m_net->host->Close(std::move(reason));
    m_net->network_published.store(false, std::memory_order_release);
    auto closed = bbt_co_await m_net->host->CoWaitOwnersReleased(deadline);
    if (closed)
        return true;
    const auto handle = Handle();
    std::lock_guard<std::mutex> lk(m_registry->Mutex());
    m_registry->RecordFailure(LifecycleFailure{
        handle.Id(), handle.Generation(), "stop", "wait_protocol_owners", closed.error().code,
        std::chrono::system_clock::now(), closed.error().message});
    return false;
}

result<void> CoApp::_ValidateRoleTypeLocked(
    const CoServiceBase& service, const TypeInfo* type_info,
    std::string_view role, const std::type_info& type) const {
    if (role.empty())
        return result<void>::err(MakeError(
            ErrorCode::InvalidArgument, "publish: role name must not be empty"));
    const DependencySpec* dep = nullptr;
    if (type_info != nullptr) {
        for (const auto& d : type_info->dependencies) {
            if (d.role == role) {
                dep = &d;
                break;
            }
        }
        if (!dep)
            return result<void>::err(MakeError(
                ErrorCode::InvalidArgument,
                "publish: undeclared role '" + std::string(role) + "'"));
    }
    if (!service._AllowsComponent(type))
        return result<void>::err(MakeError(
            ErrorCode::InvalidArgument,
            "publish: service does not declare component capability for role '" +
                std::string(role) + "'"));
    if (dep != nullptr) {
        if (dep->cpp_type && *dep->cpp_type != type)
            return result<void>::err(MakeError(
                ErrorCode::InvalidArgument,
                "publish: component type mismatch for declared role '" +
                    std::string(role) + "'"));
        if (!dep->type_key.empty()) {
            const auto registered = _FindCppTypeLocked(type);
            if (!registered || registered->info.type_key != dep->type_key)
                return result<void>::err(MakeError(
                    ErrorCode::InvalidArgument,
                    "publish: component type_key mismatch for declared role '" +
                        std::string(role) + "'"));
        }
    }
    return result<void>::ok();
}

result<std::vector<PublishedMethodInfo>> CoApp::PublishedMethods(const ObjectHandle& service) const {
    using Snapshot = result<std::vector<PublishedMethodInfo>>;
    std::lock_guard<std::mutex> lk(m_registry->Mutex());
    auto resolved = m_registry->ResolveHandleLocked(service);
    if (!resolved)
        return Snapshot::err(std::move(resolved.error()));
    const auto* entry = resolved.value();
    if (entry->kind != ObjectKind::Service)
        return Snapshot::err(MakeError(
            ErrorCode::InvalidArgument, "PublishedMethods: handle must reference a Service"));
    const auto& descriptions = m_net->service_descriptions;
    auto desc_it = descriptions.find(entry->id);
    if (desc_it == descriptions.end())
        return Snapshot::err(MakeError(
            ErrorCode::NotFound, "PublishedMethods: service description not found"));
    const auto& table = *desc_it->second->table;
    return Snapshot::ok(CopyPublishedMethods(table, table.size()));
}

bbt_co_domain_only std::shared_ptr<detail::Registry> RegistryForTest(const CoApp& app) {
    return detail::CoAppTestAccess::GetRegistry(app);
}

bbt_co_domain_only std::shared_ptr<const bbt::infra::http::ServerHandler> HttpHandlerForTest(const CoApp& app) {
    return detail::CoAppTestAccess::GetHttpHandler(app);
}

bbt_co_domain_only void SetHttpPublishBuildHookForTest(CoApp& app, std::function<void()> hook) {
    detail::CoAppTestAccess::SetHttpPublishBuildHook(app, std::move(hook));
}

}
