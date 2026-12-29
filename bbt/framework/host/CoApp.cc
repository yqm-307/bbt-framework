/**
 * framework CoApp 生命周期与受管对象装配。
 *
 * 条目引用纪律：RegistryEntry* 只在「持锁取指针 + 同锁内读写」的同一临界区
 * 使用；任何锁外 hook/事件派发/析构都只携带 ObjectId 与对象 owner（
 * shared_ptr<void> 的 callback lease），回到锁内再 FindEntry 重查——deque
 * erase 会使全部指针/引用失效。
 *
 * 锁外业务代码访问纪律：owner 保证 C++ 对象寿命；绑定通知还需在锁内
 * 取得回调资格，保证收口等通知的真实终态，不能只靠 shared_ptr。
 */

#include <algorithm>
#include <atomic>
#include <chrono>
#include <functional>
#include <mutex>
#include <unordered_set>
#include <utility>
#include <stdexcept>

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
#include <bbt/framework/internal/RpcBridge.hpp>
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

bool IsActiveOrPausingState(ObjectState state) noexcept {
    return state == ObjectState::Starting || state == ObjectState::Running ||
           state == ObjectState::Pausing || state == ObjectState::Paused;
}

ObjectBase* ToObjectBase(ObjectKind kind, void* raw) noexcept {
    if (!raw)
        return nullptr;
    if (kind == ObjectKind::Service)
        return static_cast<CoServiceBase*>(raw);
    if (kind == ObjectKind::Component)
        return static_cast<CoComponent*>(raw);
    return nullptr;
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

/**
 * Registry 构造的公共尾（两个受控构造共用；业务 Registry 簿记先于网络装配）。
 */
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

CoApp::CoApp(AppOptions options, std::string name, std::shared_ptr<detail::HostGate> gate)
    : m_options(std::move(options)),
      m_object_info(bbt::co::CreateObjectInfo("framework.CoApp", std::move(name)))
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
      ,
      m_diag_flag(0)
#endif
      ,
      m_net(std::make_unique<NetworkState>()),
      m_shutdown(std::make_shared<ShutdownSignal>()) {
    m_registry = MakeRegistry(m_options);
    auto registered = _RegisterAppObject();
    if (!registered)
        throw std::runtime_error(registered.error().message);

    /**
     * 默认装配：真实网络宿主 + 入站线桥 + 默认出站。构造期只装配不联网
     * （Create/Start 在 CoStart 内）；InstallHandler/InstallRpcHandler 只存
     * 业务入口，此处安装是安全的；handler 闭包按值复制运行时状态的
     * shared_ptr，不借用宿主/CoApp 成员、不捕获 this（见
     * internal/AppRuntimeState.hpp 的寿命契约）。
     */
    m_net->default_host = std::make_shared<InfraHttpHost>(
        m_options.NetworkLimits(), m_options.ListenAddr(),
        m_options.LocalIdentity(), [signal = m_shutdown](std::error_code error) noexcept { signal->Request(error); },
        nullptr, std::move(gate));
    m_net->host = m_net->default_host;
    m_net->runtime = std::make_shared<AppRuntimeState>();
    InstallRpcAdmission(*m_net->default_host, m_net->runtime);
    m_net->runtime->default_egress = std::make_shared<RpcEgress>(m_net->default_host);
    m_net->runtime->rpc_policy = m_options.RpcPolicyPtr();
    m_net->runtime->dynamic_routes = m_options.DynamicRoutes();
    m_net->runtime->local_identity = m_options.LocalIdentity();
    for (const auto& r : m_options.StaticRoutes())
        /**
         * 重复名保先见，CoStart 校验拒绝
         */
        m_net->runtime->routes.emplace(r.service_name, r.address);
}

CoApp::CoApp(AppOptions options, CoAppSeam seam)
    : m_options(std::move(options)),
      m_object_info(bbt::co::CreateObjectInfo("framework.CoApp", "app"))
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
      ,
      m_diag_flag(0)
#endif
      ,
      m_net(std::make_unique<NetworkState>()),
      m_shutdown(std::make_shared<ShutdownSignal>()) {
    m_registry = MakeRegistry(m_options);
    auto registered = _RegisterAppObject();
    if (!registered)
        throw std::runtime_error(registered.error().message);

    /**
     * 测试缝装配：显式注入宿主与出站发送；路由/策略仍来自 AppOptions。
     */
    m_net->host = std::move(seam.host);
    m_net->seam_network_source = std::move(seam.network_source);
    m_net->seam_host = true;
    m_net->runtime = std::make_shared<AppRuntimeState>();
    m_net->runtime->seam_send = std::move(seam.rpc_send);
    m_net->runtime->rpc_policy = m_options.RpcPolicyPtr();
    m_net->runtime->dynamic_routes = m_options.DynamicRoutes();
    m_net->runtime->local_identity = m_options.LocalIdentity();
    for (const auto& r : m_options.StaticRoutes())
        m_net->runtime->routes.emplace(r.service_name, r.address);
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
    /**
     * 转发私有 dispatch_inbound：测试侧拿到真实 Dispatcher/RequestContext
     * 链路（envelope 校验 → 上下文落地 → 执行策略分发 → 回复封包），
     * 不绕过 InboundDispatcher 直接触 handler。
     */
    return bbt_co_await detail::CoAppTestAccess::Dispatch(app, request);
}

/**
 * 只释放自身 owner，不隐式执行 hook 或等待。
 */
CoApp::~CoApp() = default;

result<TypeId> CoApp::_RegisterType(detail::RegisteredType type) {
    const auto& key = type.info.type_key;
    if (key.empty())
        return result<TypeId>::err(MakeError(ErrorCode::InvalidArgument, "RegisterType: empty type key"));
    std::unordered_set<std::string_view> roles;
    for (const auto& dep : type.info.dependencies) {
        if (dep.role.empty() || !roles.insert(dep.role).second || (!dep.cpp_type && dep.type_key.empty()))
            return result<TypeId>::err(MakeError(ErrorCode::InvalidArgument,
                                                 "RegisterType '" + key + "': invalid or duplicate role '" + dep.role + "'"));
    }

    /* 工厂可能持有业务捕获；局部 owner 比锁先构造，失败时也在锁外析构。 */
    auto entry = std::make_shared<detail::RegisteredType>(std::move(type));
    const auto& entry_key = entry->info.type_key;
    std::lock_guard<std::mutex> lk(m_registry->Mutex());
    for (const auto& existing : m_net->types) {
        if (existing->info.type_key == entry_key || *existing->cpp_type == *entry->cpp_type)
            return result<TypeId>::err(MakeError(ErrorCode::InvalidArgument,
                                                 "RegisterType '" + entry_key + "': conflicts with '" + existing->info.type_key + "'"));
    }
    entry->info.id = TypeId{detail::Registry::NextTypeId()};
    m_net->types.push_back(entry);
    return result<TypeId>::ok(entry->info.id);
}

result<std::shared_ptr<const detail::RegisteredType>> CoApp::_GetType(std::string_view key) const {
    std::lock_guard<std::mutex> lk(m_registry->Mutex());
    for (const auto& type : m_net->types) {
        if (type->info.type_key == key)
            return result<std::shared_ptr<const detail::RegisteredType>>::ok(type);
    }
    return result<std::shared_ptr<const detail::RegisteredType>>::err(MakeError(
        ErrorCode::NotFound, "type key not registered: '" + std::string(key) + "'"));
}

result<std::shared_ptr<const detail::RegisteredType>> CoApp::_GetType(TypeId id) const {
    std::lock_guard<std::mutex> lk(m_registry->Mutex());
    for (const auto& type : m_net->types) {
        if (type->info.id == id)
            return result<std::shared_ptr<const detail::RegisteredType>>::ok(type);
    }
    return result<std::shared_ptr<const detail::RegisteredType>>::err(MakeError(
        ErrorCode::NotFound, "type ID not registered in this App: " + std::to_string(id.value)));
}

std::shared_ptr<const detail::RegisteredType> CoApp::_FindCppTypeLocked(const std::type_info& type) const {
    for (const auto& entry : m_net->types) {
        if (*entry->cpp_type == type)
            return entry;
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
    std::shared_ptr<InboundDispatcher> dispatcher;
    {
        std::lock_guard<std::mutex> lock(m_net->runtime->mtx);
        dispatcher = m_net->runtime->dispatcher;
    }
    return dispatcher ? dispatcher->Stats() : m_net->dispatcher_totals->Stats();
}

result<void> CoApp::_RegisterAppObject() {
    std::unique_lock<std::mutex> lk(m_registry->Mutex());
    auto r = m_registry->CreateEntryLocked(
        ObjectKind::App, "app", "", ComponentScope::App, {},
        typeid(CoApp), std::shared_ptr<void>{});
    if (!r)
        return result<void>::err(std::move(r.error()));
    auto* e = r.value();
    auto events = m_registry->SetStateLocked(*e, ObjectState::Running);
    m_self = m_registry->MakeHandleLocked(*e);
    lk.unlock();
    m_registry->DispatchEventsAsync(std::move(events));
    m_app_entry_registered = true;
    return result<void>::ok();
}

result<ObjectHandle> CoApp::FindService(std::string_view service) const {
    return _FindServiceImpl(service, nullptr);
}

result<ObjectHandle> CoApp::_FindServiceImpl(std::string_view service, const std::type_info* type) const {
    std::unique_lock<std::mutex> lk(m_registry->Mutex());
    auto* e = m_registry->FindServiceLocked(service);
    if (!e)
        return result<ObjectHandle>::err(MakeError(ErrorCode::NotFound,
                                                   "FindService: instance not found: '" + std::string(service) + "'"));
    if (type && *type != *e->object_type)
        return result<ObjectHandle>::err(MakeError(ErrorCode::InvalidArgument,
                                                   "FindService: instance has a different C++ type: '" + std::string(service) + "'"));
    return result<ObjectHandle>::ok(m_registry->MakeHandleLocked(*e));
}

result<ObjectHandle> CoApp::FindObject(const ObjectId& id) const {
    std::lock_guard lk(m_registry->Mutex());
    const auto* entry = m_registry->FindEntryLocked(id);
    if (!entry)
        return result<ObjectHandle>::err(MakeError(ErrorCode::NotFound, "object ID is stale or not in this App: " + id));
    return result<ObjectHandle>::ok(m_registry->MakeHandleLocked(*entry));
}

result<ObjectHandle> CoApp::_FindComponentImpl(
    const std::type_info* ctype, std::string_view name,
    const ComponentOptions& placement) const {
    ObjectId owner_id;
    std::lock_guard lk(m_registry->Mutex());
    if (auto r = _ValidateOwnerLocked(placement, &owner_id); !r)
        return result<ObjectHandle>::err(std::move(r.error()));
    if (!ctype) {
        auto found = m_registry->FindUntypedComponentLocked(placement.Scope(), owner_id, name);
        if (!found)
            return result<ObjectHandle>::err(std::move(found.error()));
        return result<ObjectHandle>::ok(m_registry->MakeHandleLocked(*found.value()));
    }
    auto* e = m_registry->FindComponentLocked(placement.Scope(), owner_id,
                                              *ctype, name);
    if (!e)
        return result<ObjectHandle>::err(MakeError(ErrorCode::NotFound,
                                                   "FindComponent: instance not found: '" + std::string(name) + "'"));
    return result<ObjectHandle>::ok(m_registry->MakeHandleLocked(*e));
}

result<ObjectHandle> CoApp::FindComponent(std::string_view name, const ComponentOptions& placement) const {
    return _FindComponentImpl(nullptr, name, placement);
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

bbt_co_async result<ObserverToken> CoApp::CoObserve(const ObjectHandle& observer,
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
    switch (state) {
    case AppState::Created:
        snapshot.state = ObjectState::Created;
        break;
    case AppState::Starting:
        snapshot.state = ObjectState::Starting;
        break;
    case AppState::Running:
        snapshot.state = ObjectState::Running;
        break;
    case AppState::Paused:
        snapshot.state = ObjectState::Paused;
        break;
    case AppState::Stopping:
        snapshot.state = ObjectState::Stopping;
        break;
    case AppState::StopIncomplete:
        snapshot.state = ObjectState::StopIncomplete;
        break;
    case AppState::Stopped:
        snapshot.state = ObjectState::Stopped;
        break;
    }
    snapshot.accepting = state == AppState::Running;
    snapshot.gate_closed = state == AppState::Stopping || state == AppState::StopIncomplete || state == AppState::Stopped;
}

}

result<ObjectRuntimeSnapshot> CoApp::InspectObject(const ObjectId& id) const {
    std::lock_guard publication_lock(m_net->publication_mutex);
    auto result = [&] {
        std::lock_guard lock(m_registry->Mutex());
        return m_registry->InspectObjectLocked(id);
    }();
    if (!result)
        return result;
    auto& snapshot = result.value();
    if (snapshot.kind == ObjectKind::App)
        SetAppObjectState(snapshot, State());
    else if (const auto it = m_net->service_descriptions.find(id); it != m_net->service_descriptions.end())
        CopyInspectedMethods(snapshot, *it->second->table);
    return result;
}

AppSnapshot CoApp::InspectApp() const {
    AppSnapshot snapshot;
    std::lock_guard publication_lock(m_net->publication_mutex);
    snapshot.state = State();
    snapshot.dispatcher = GetDispatcherStats();
    {
        std::lock_guard lock(m_registry->Mutex());
        m_registry->InspectAppLocked(snapshot);
    }
    for (auto& object : snapshot.objects) {
        if (object.kind == ObjectKind::App) {
            SetAppObjectState(object, snapshot.state);
            continue;
        }
        const auto description = m_net->service_descriptions.find(object.id);
        if (description == m_net->service_descriptions.end())
            continue;
        CopyInspectedMethods(object, *description->second->table);

        /* 分发明细按逻辑地址有序，未发布的服务不伪造零负载记录。 */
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
    if (m_hook_co->load(std::memory_order_acquire) == co ||
        m_registry->InBindingCallback(co))
        return result<void>::err(MakeError(ErrorCode::InvalidContext,
                                           "lifecycle: a lifecycle entry point called by its own hook would wait on itself"));
    return result<void>::ok();
}

/**
 * 宿主 hook 的一次结果交付槽：发布方锁内写一次
 * 结果与 done、锁外 Notify；调用协程按同一绝对 deadline 在 waiter
 * 上挂起（不阻塞 worker）。Notify 与「读取 done」的先后竞争由等待
 * 侧 on_registered 复查关闭（CoWaiter 对挂起前到达的 Notify 走
 * PENDING 早到路径，不丢唤醒）；等待超时返回后发布方仍可写槽——
 * 槽由发布方经 shared_ptr 保活。槽只做结果交付，迟到的任务仍负责完成本次操作。
 */
struct CoApp::HookCompletion {
    std::mutex mtx;
    bool done = false;
    result<void> rc = result<void>::ok();
    bbt::co::sync::CoWaiter::SPtr waiter =
        bbt::co::sync::CoWaiter::Create();

    /**
     * 发布终态：仅发布方调用一次；锁内写结果，锁外唤醒等待协程。
     */
    void Publish(result<void> r) {
        {
            std::lock_guard<std::mutex> lk(mtx);
            rc = std::move(r);
            done = true;
        }
        waiter->Notify();
    }

    /**
     * 取回结果（等待侧确认 Completed 后调用）。
     */
    result<void> Take() {
        std::lock_guard<std::mutex> lk(mtx);
        return std::move(rc);
    }

    result<void> FinishWait(bbt::co::WaitStatus status);
};

/**
 * 协程等待结果 → result：Completed 取回 hook 结果；TimedOut 记超时
 * 并返回（超时只结束等待：hook 协程与 hooks_in_flight 责任继续到
 * 真实终态）；Cancelled/InvalidContext/RuntimeUnavailable 如实透出。
 */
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

/**
 * 在受管协程内等待指定对象 hooks_in_flight 归零，deadline 与本次
 * 生命周期转换共享同一绝对时间。Completed → ok；TimedOut → 在途
 * hook 责任照旧保留，如实返回 TimedOut；其他状态如实映射。
 * 不重入在途 hook：只在「等待归零」语义上续等，hook 本身不被强杀。
 */
bbt_co_async result<void> WaitHooksSettledCo(
    const std::shared_ptr<detail::Registry>& reg, const ObjectId& id,
    bbt::co::Deadline deadline) {
    using WS = bbt::co::WaitStatus;
    WS ws;
    do {
        std::shared_ptr<bbt::co::sync::CoWaiter> w;
        {
            std::unique_lock<std::mutex> lk(reg->Mutex());
            auto* e = reg->FindEntryLocked(id);
            if (!e || e->hooks_in_flight == 0)
                return result<void>::ok();
            w = reg->HookSettledWaiterLocked(*e);
        }
        bbt::co::WaitOptions wo;
        wo.deadline = deadline;
        /**
         * on_registered 复查：若在「取 waiter → 登记等待」窗口内前序 hook
         * 已归零，自唤醒（PENDING 早到路径）避免空等到 deadline。
         */
        ws = bbt_co_await w->WaitWithCallback(wo, [reg, id, w] {
            bool settled = false;
            {
                std::lock_guard<std::mutex> lk(reg->Mutex());
                auto* e = reg->FindEntryLocked(id);
                settled = (!e || e->hooks_in_flight == 0);
            }
            if (settled)
                w->Notify();
            return true;
        });

        /**
         * 唤醒后复查计数：上一批归零的通知可能晚于下一批的接纳。
         */
    } while (ws == WS::Completed);
    switch (ws) {
    case WS::Completed:
        return result<void>::ok();
    case WS::TimedOut:
        return result<void>::err(MakeError(ErrorCode::TimedOut,
                                           "lifecycle: prior hook still in flight at deadline"));
    case WS::Cancelled:
        return result<void>::err(MakeError(ErrorCode::Cancelled,
                                           "lifecycle: hook-settle wait cancelled"));
    case WS::InvalidContext:
        return result<void>::err(MakeError(ErrorCode::InvalidContext,
                                           "lifecycle: hook-settle wait requires a managed coroutine"));
    case WS::AlreadyWaiting:
        return result<void>::err(MakeError(ErrorCode::Overloaded,
                                           "lifecycle: another coroutine is already waiting for this object’s hooks to settle"));
    case WS::RuntimeUnavailable:
        return result<void>::err(MakeError(ErrorCode::RuntimeUnavailable,
                                           "lifecycle: coroutine wait runtime unavailable"));
    }
    return result<void>::err(MakeError(ErrorCode::InternalError,
                                       "lifecycle: unknown wait status"));
}

/**
 * m_lifecycle_active 的 RAII 释放：任一出口（含提前 return）统一复位，
 * 避免在各分支手写 store(false)。
 */
struct LifecycleActiveGuard {
    std::atomic_bool& active;
    explicit LifecycleActiveGuard(std::atomic_bool& a) : active(a) {}
    ~LifecycleActiveGuard() { active.store(false, std::memory_order_release); }
};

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
    if (!m_net->default_host) {
        if (!m_net->host || !m_net->seam_network_source)
            return Source::err(MakeError(ErrorCode::RuntimeUnavailable, "no shared network source installed"));
        if (auto closed = m_net->host->CloseReason())
            return Source::err(std::move(*closed));
        return Source::ok(m_net->seam_network_source);
    }

    if (state == AppState::Starting) {
        if (auto created = m_net->default_host->Create(); !created)
            return Source::err(std::move(created.error()));
        m_net->network_needed.store(true);
        if (auto dialer = m_net->default_host->Dialer())
            return Source::ok(std::move(dialer));
        return Source::err(MakeError(ErrorCode::Closed, "shared dialer is closed"));
    }

    if (auto closed = m_net->default_host->CloseReason())
        return Source::err(std::move(*closed));
    if (!m_net->network_published) {
        if (auto valid = _ValidateNetworkConfig(); !valid)
            return Source::err(std::move(valid.error()));
        if (auto started = bbt_co_await _StartNetworkPhase(deadline); !started)
            return Source::err(std::move(started.error()));
    }
    auto engine = m_net->default_host->SharedEngine();
    if (!engine || engine->Phase() != bbt::infra::net::EnginePhase::Running)
        return Source::err(MakeError(ErrorCode::RuntimeUnavailable, "shared engine is not running"));
    return Source::ok(m_net->default_host->Dialer());
}

bbt_co_async result<void> CoApp::CoStartObject(const ObjectHandle& handle, const LifecycleOptions& life) {
    return bbt_co_await _TransitionOne(handle, life, ObjectTransition::Start);
}

bbt_co_async result<void> CoApp::CoPauseObject(const ObjectHandle& handle, const LifecycleOptions& life) {
    return bbt_co_await _TransitionOne(handle, life, ObjectTransition::Pause);
}

bbt_co_async result<void> CoApp::CoResumeObject(const ObjectHandle& handle, const LifecycleOptions& life) {
    return bbt_co_await _TransitionOne(handle, life, ObjectTransition::Resume);
}

bbt_co_async result<void> CoApp::_TransitionOne(const ObjectHandle& handle, const LifecycleOptions& life, ObjectTransition transition) {
    if (auto ctx = _CheckCoContext(); !ctx)
        return ctx;
    if (transition == ObjectTransition::Pause && m_registry->IsInboundExecution())
        return result<void>::err(MakeError(ErrorCode::InvalidContext, "Pause: inbound handler cannot wait for itself"));
    if (m_lifecycle_active.exchange(true, std::memory_order_acq_rel))
        return result<void>::err(MakeError(ErrorCode::Overloaded, "app lifecycle transition in progress"));
    LifecycleActiveGuard release{m_lifecycle_active};
    if (m_state.load() != AppState::Running)
        return result<void>::err(MakeError(ErrorCode::Closed, "object lifecycle requires a Running app"));
    const auto deadline = m_registry->ResolveDeadline(life);

    /*
     * 部分恢复路径中若对象已进入 Running 但延迟网络相位尚未发布（例如前次网络启动失败），
     * 允许再次调用 CoStartObject 重试网络相位，而不重复执行对象自身的 OnStart。
     */
    bool already_running_for_deferred_network = false;
    if (transition == ObjectTransition::Start &&
        m_net->host != nullptr && _NeedsNetwork() && !m_net->network_published) {
        std::lock_guard lock(m_registry->Mutex());
        if (auto resolved = m_registry->ResolveHandleLocked(handle); resolved) {
            const auto* entry = resolved.value();
            if ((entry->kind == ObjectKind::Service || entry->kind == ObjectKind::Component) &&
                !entry->gate_closed && entry->state == ObjectState::Running && !entry->op_in_progress)
                already_running_for_deferred_network = true;
        }
    }
    result<void> r = result<void>::ok();
    if (!already_running_for_deferred_network)
        r = bbt_co_await _TransitionObject(handle, deadline, transition);
    if (r && transition == ObjectTransition::Start &&
        m_net->host != nullptr && _NeedsNetwork() && !m_net->network_published) {
        if (auto valid = _ValidateNetworkConfig(); !valid)
            return valid;
        if (auto started = bbt_co_await _StartNetworkPhase(deadline); !started)
            return started;
    }
    return r;
}

bbt_co_async result<void> CoApp::_TransitionObject(const ObjectHandle& handle, bbt::co::Deadline deadline,
                                                   ObjectTransition transition, bool* dependency_rejected) {
    const auto& id = handle.Id();
    const bool start = transition == ObjectTransition::Start;
    const bool pause = transition == ObjectTransition::Pause;
    const char* phase = start ? "start" : pause ? "pause"
                                                : "resume";
    bool acquired = false;
    ObjectError interrupted{ErrorCode::InternalError, phase, {}};
    auto release = boost::scope::make_scope_exit([&]() noexcept {
        if (!acquired)
            return;
        std::shared_ptr<detail::RegistryEntry::StartGate> aborted;
        {
            std::lock_guard lk(m_registry->Mutex());
            auto& entry = *m_registry->FindEntryLocked(id);

            /**
             * 发布或失败记账抛出时仍须唤醒任务；正常路径在状态提交时已取走闸门。
             */
            if (start && entry.state == ObjectState::Starting) {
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
    auto prepared = bbt_co_await _BeginObjectTransition(handle, transition, phase, deadline, acquired, dependency_rejected);
    if (!prepared)
        return result<void>::err(std::move(prepared.error()));
    const auto kind = prepared.value();

    auto outcome = kind == ObjectKind::Component
                       ? bbt_co_await _RunHookCo(id, start ? &CoComponent::OnStart : pause ? &CoComponent::OnPause
                                                                                           : &CoComponent::OnResume,
                                                 phase, deadline)
                       : bbt_co_await _RunHookCo(id, start ? &CoServiceBase::OnStart : pause ? &CoServiceBase::OnPause
                                                                                             : &CoServiceBase::OnResume,
                                                 phase, deadline);
    return bbt_co_await _FinishObjectTransition(handle, transition, phase, deadline, kind, std::move(outcome));
}

bbt_co_async result<ObjectKind> CoApp::_BeginObjectTransition(const ObjectHandle& handle, ObjectTransition transition,
                                                              const char* phase, bbt::co::Deadline deadline,
                                                              bool& acquired, bool* dependency_rejected) {
    const bool start = transition == ObjectTransition::Start;
    const bool pause = transition == ObjectTransition::Pause;
    std::unique_lock lk(m_registry->Mutex());
    auto resolved = m_registry->ResolveHandleLocked(handle);
    if (!resolved)
        return result<ObjectKind>::err(std::move(resolved.error()));
    auto* entry = resolved.value();
    const auto kind = entry->kind;
    if (kind != ObjectKind::Service && kind != ObjectKind::Component)
        return result<ObjectKind>::err(MakeError(ErrorCode::InvalidArgument, "expected a service or component instance"));
    const auto expected = start ? ObjectState::Installed : pause ? ObjectState::Running
                                                                 : ObjectState::Paused;
    const bool retry = start && entry->state == ObjectState::Failed && entry->last_error && entry->last_error->phase == "start";
    const bool restart = start && kind == ObjectKind::Service && entry->state == ObjectState::Stopped;
    if (!restart && (entry->gate_closed || (entry->state != expected && !retry)))
        return result<ObjectKind>::err(MakeError(ErrorCode::Closed, std::string(phase) + ": invalid instance state: " + handle.Id()));
    if (retry && (m_registry->HookInFlightLocked(*entry) || entry->managed_tasks_in_flight != 0))
        return result<ObjectKind>::err(MakeError(ErrorCode::Overloaded, "start: previous hook or tasks have not exited"));
    if (!m_registry->BeginOpLocked(*entry))
        return result<ObjectKind>::err(MakeError(ErrorCode::Overloaded, "instance operation in progress: " + handle.Id()));
    acquired = true;
    if (!pause) {
        if (auto valid = m_registry->ValidateActivationLocked(*entry); !valid) {
            if (dependency_rejected)
                *dependency_rejected = true;
            return result<ObjectKind>::err(std::move(valid.error()));
        }
    }
    if (start || pause) {
        if (start && kind == ObjectKind::Service) {
            if (restart) {
                entry->gate_closed = false;
                entry->stop_hook_done = false;
                entry->stop_signal.reset();
            }
            ++entry->dispatch_epoch;
            static_cast<CoServiceBase*>(entry->object.get())->_BindNetwork(m_net->runtime);
        }
        auto events = m_registry->SetStateLocked(*entry, start ? ObjectState::Starting : ObjectState::Pausing);
        lk.unlock();
        bbt_co_await m_registry->CoDispatchEvents(std::move(events), deadline);
    }
    return result<ObjectKind>::ok(kind);
}

bbt_co_async result<void> CoApp::_FinishObjectTransition(const ObjectHandle& handle, ObjectTransition transition,
                                                         const char* phase, bbt::co::Deadline deadline,
                                                         ObjectKind kind, result<void> outcome) {
    const auto& id = handle.Id();
    if (transition == ObjectTransition::Start && kind == ObjectKind::Service) {
        if (outcome) {
            std::lock_guard lock(m_net->publication_mutex);
            if (auto dispatcher = m_net->runtime->GetDispatcher())
                outcome = _PublishService(id, *dispatcher);
        }
        if (!outcome) {
            std::lock_guard lock(m_registry->Mutex());
            auto* entry = m_registry->FindEntryLocked(id);
            static_cast<CoServiceBase*>(entry->object.get())->_BindNetwork({});
        }
    }
    if (!outcome) {
        _RecordLifecycleFailure(id, handle.Generation(), phase, phase, outcome.error());
        bbt_co_await m_registry->CoSetStateAndDispatch(
            id, ObjectState::Failed, ObjectError{outcome.error().code, phase, {}});
        if (transition == ObjectTransition::Start)
            (void)bbt_co_await m_registry->DrainManagedTasks(id, deadline);
        return outcome;
    }
    bbt_co_await m_registry->CoSetStateAndDispatch(
        id, transition == ObjectTransition::Pause ? ObjectState::Paused : ObjectState::Running,
        std::nullopt, deadline);
    return result<void>::ok();
}

std::vector<ObjectHandle> CoApp::_SnapshotTransitionBatch(ObjectTransition transition) {
    const bool pause = transition == ObjectTransition::Pause;
    const auto expected = pause ? ObjectState::Running : transition == ObjectTransition::Resume ? ObjectState::Paused
                                                                                                : ObjectState::Installed;
    std::vector<ObjectHandle> objects;
    std::lock_guard lock(m_registry->Mutex());
    const auto components = m_registry->ComponentStartOrderLocked(m_registry->ComponentDependenciesLocked());
    const auto services = m_registry->ListIdsLocked(ObjectKind::Service, expected);
    const auto append = [&](const ObjectId& id) {
        const auto* e = m_registry->FindEntryLocked(id);
        if (e->state == expected)
            objects.push_back(m_registry->MakeHandleLocked(*e));
    };
    if (pause) {
        for (const auto& id : services)
            append(id);
        for (auto it = components.rbegin(); it != components.rend(); ++it)
            append(*it);
    } else {
        for (const auto& id : components)
            append(id);
        for (const auto& id : services)
            append(id);
    }
    return objects;
}

bbt_co_async result<void> CoApp::_TransitionBatch(bbt::co::Deadline deadline, ObjectTransition transition,
                                                  StartProgress* startup) {
    for (const auto& object : _SnapshotTransitionBatch(transition)) {
        bool dependency_rejected = false;
        auto r = bbt_co_await _TransitionObject(object, deadline, transition, &dependency_rejected);
        if (r) {
            if (startup)
                startup->started.push_back(object.Id());
        } else if (!startup || !dependency_rejected) {
            return r;
        } else if (!startup->dependency_error) {
            startup->dependency_error = std::move(r.error());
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

    /**
     * 协程入口不得阻塞 worker 等转换锁：冲突转换进行中 → Busy。
     */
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

    if (m_net->host != nullptr && _NeedsNetwork()) {
        if (auto r = _ValidateNetworkConfig(); !r) {
            _RecordLifecycleFailure(m_self.Id(), 0, "start", "validate", r.error());
            bbt_co_await _RollbackStart(startup.started, deadline);
            return r;
        }
    }

    m_state.store(AppState::Starting);
    auto activation = bbt_co_await _TransitionBatch(deadline, ObjectTransition::Start, &startup);
    if (auto r = _PublishDispatch(); !r) {
        bbt_co_await _RollbackStart(startup.started, deadline);
        return r;
    }
    if (!activation) {
        m_state.store(AppState::Running);
        return activation;
    }

    /**
     * 分发表与网络相位分离；无监听也能调用已就绪的实例。
     */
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
    m_state.store(AppState::Running);
    if (startup.dependency_error)
        return result<void>::err(std::move(*startup.dependency_error));
    return result<void>::ok();
}

bbt_co_async result<void> CoApp::CoPause(const LifecycleOptions& life) {
    if (auto ctx = _CheckCoContext(); !ctx)
        return result<void>::err(std::move(ctx.error()));
    return bbt_co_await _PauseImpl(life);
}

bbt_co_async result<void> CoApp::_PauseImpl(const LifecycleOptions& life) {
    if (m_registry->IsInboundExecution())
        return result<void>::err(MakeError(ErrorCode::InvalidContext, "Pause: inbound handler cannot wait for itself"));
    if (m_lifecycle_active.exchange(true, std::memory_order_acq_rel))
        return result<void>::err(MakeError(ErrorCode::Overloaded,
                                           "Pause: lifecycle transition in progress"));
    LifecycleActiveGuard release{m_lifecycle_active};
    if (m_state.load() != AppState::Running)
        return result<void>::err(MakeError(ErrorCode::InvalidArgument,
                                           "Pause: app not Running"));
    auto outcome = bbt_co_await _TransitionBatch(m_registry->ResolveDeadline(life), ObjectTransition::Pause);
    if (outcome)
        m_state.store(AppState::Paused);
    return outcome;
}

bbt_co_async result<void> CoApp::CoResume(const LifecycleOptions& life) {
    if (auto ctx = _CheckCoContext(); !ctx)
        return result<void>::err(std::move(ctx.error()));
    return bbt_co_await _ResumeImpl(life);
}

bbt_co_async result<void> CoApp::_ResumeImpl(const LifecycleOptions& life) {
    if (m_lifecycle_active.exchange(true, std::memory_order_acq_rel))
        return result<void>::err(MakeError(ErrorCode::Overloaded,
                                           "Resume: lifecycle transition in progress"));
    LifecycleActiveGuard release{m_lifecycle_active};
    if (m_state.load() != AppState::Paused)
        return result<void>::err(MakeError(ErrorCode::InvalidArgument,
                                           "Resume: app not Paused"));
    auto outcome = bbt_co_await _TransitionBatch(m_registry->ResolveDeadline(life), ObjectTransition::Resume);
    if (outcome)
        m_state.store(AppState::Running);
    return outcome;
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
        if (resolved.value()->state == ObjectState::Stopped)
            return result<void>::ok();
        kind = resolved.value()->kind;
    }
    const auto deadline = m_registry->ResolveShutdownDeadline(life);
    if (kind == ObjectKind::Service)
        return bbt_co_await _CloseService(handle.Id(), deadline, false);
    if (kind == ObjectKind::Component)
        return bbt_co_await _DestroyComponent(handle.Id(), deadline, false, true);
    return result<void>::err(MakeError(ErrorCode::InvalidArgument, "StopObject: expected a service or component instance"));
}

bbt_co_async result<void> CoApp::_StopImpl(const LifecycleOptions& life) {
    if (m_registry->IsManagedTaskExecution())
        return result<void>::err(MakeError(ErrorCode::InvalidContext, "Stop: managed task cannot wait for its own drain"));
    if (m_registry->IsInboundExecution() || (m_net->host && m_net->host->IsCurrentHandler()))
        return result<void>::err(MakeError(ErrorCode::InvalidContext, "Stop: inbound handler cannot wait for itself"));
    if (m_lifecycle_active.exchange(true, std::memory_order_acq_rel))
        return result<void>::err(MakeError(ErrorCode::Overloaded,
                                           "Stop: lifecycle transition in progress"));
    LifecycleActiveGuard release{m_lifecycle_active};
    const AppState s = m_state.load();
    if (s == AppState::Stopped)
        return result<void>::ok();

    /**
     * 与绑定发布使用同一把锁，停止快照之后不会出现新依赖。
     */
    {
        std::lock_guard<std::mutex> lk(m_registry->Mutex());
        m_state.store(AppState::Stopping);
    }
    m_registry->RequestAllTaskStops();
    const auto deadline = m_registry->ResolveShutdownDeadline(life);

    /*
     * 网络收口先于业务对象：拒新接纳 → 等已接纳
     * handler 排空。本轮关闭的总期限是上方单一绝对 deadline（未显式
     * SetDeadline 时为 shutdown_budget）：排空与 _StopAll 的
     * 全部子步骤共享它，不得重置。排空被证实才允许继续对象收口；排空
     * 未被证实（预算耗尽/宿主 Close 打断/其他错误）→ 记失败项、撤销
     * 接纳并请求立即关闭，但**不销毁业务对象**：owner 与资源版本
     * 保留，App 置 StopIncomplete，允许再次以更晚期限 CoStop 推进
     * （真实排空责任不因超时消失）。
     */
    bool network_closed = false;
    const auto reason = MakeError(ErrorCode::Closed, "framework app stopped");

    /**
     * Close 打断后不能由业务对象的租约推断宿主在途归零（例如 HTTP handler
     * 不借 Service）。先用本轮期限确认协议 owner 与 handler 已释放，再清理业务对象。
     */
    if (m_net->host != nullptr) {
        if (m_net->host->CloseReason() || (s == AppState::StopIncomplete && !m_net->network_published)) {
            m_net->runtime->Release();
            if (!(bbt_co_await _CloseNetwork(deadline, reason))) {
                m_state.store(AppState::StopIncomplete);
                return result<void>::ok();
            }
            network_closed = true;
        } else {
            m_net->host->StopAccepting();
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
                m_state.store(AppState::StopIncomplete);
                return result<void>::ok();
            }
        }
    }

    m_net->runtime->Release();
    bbt_co_await _StopAll(deadline);
    network_closed = network_closed || (bbt_co_await _CloseNetwork(deadline, reason));
    const bool incomplete = !network_closed || !m_registry->PendingCleanup().empty();
    m_state.store(incomplete ? AppState::StopIncomplete : AppState::Stopped);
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

namespace {
bool ServiceOwnerReady(detail::Registry& registry, const ObjectId& id,
                       const std::vector<const ObjectId*>& ready);
}

class CoApp::ComponentClosePass {
public:
    explicit ComponentClosePass(const detail::Registry::ComponentDependencies& deps)
        : m_deps(deps) {}

    bbt_co_async std::optional<Error> Run(CoApp& app, const std::vector<ObjectId>& order,
                                          bbt::co::Deadline deadline, bool retain = false,
                                          const std::vector<const ObjectId*>* ready = nullptr) {
        std::optional<Error> first_error;
        for (const auto& id : order) {
            if (m_kept.count(id))
                continue;
            auto r = ready && !ServiceOwnerReady(*app.m_registry, id, *ready)
                         ? result<void>::err(MakeError(ErrorCode::Overloaded, "component cleanup: service owner not settled"))
                         : bbt_co_await app._DestroyComponent(id, deadline, false, retain);
            if (!r) {
                KeepDependencies(id);
                if (!first_error)
                    first_error = std::move(r.error());
            }
        }
        return first_error;
    }

private:
    void KeepDependencies(const ObjectId& id) {
        for (const auto& dep : m_deps.at(id)) {
            if (m_kept.insert(dep).second)
                KeepDependencies(dep);
        }
    }

    const detail::Registry::ComponentDependencies& m_deps;
    std::unordered_set<ObjectId> m_kept;
};

namespace {

/**
 * 只释放本次已取得的收口资格；回退异常不能让下一次 CoStop 永久 Busy。
 */
void ReleaseInterruptedClose(detail::Registry& registry, const ObjectId& id, ObjectState state) noexcept {
    try {
        std::lock_guard<std::mutex> lk(registry.Mutex());
        if (auto* e = registry.FindEntryLocked(id)) {
            registry.EndOpLocked(*e);
            e->state = state;
        }
    } catch (...) {
        (void)0;
    }
}

bool ServiceOwnerReady(detail::Registry& registry, const ObjectId& id,
                       const std::vector<const ObjectId*>& ready) {
    std::lock_guard<std::mutex> lk(registry.Mutex());
    const auto* e = registry.FindEntryLocked(id);
    return !e || e->scope != ComponentScope::Service || !registry.FindEntryLocked(e->owner_id) ||
           std::any_of(ready.begin(), ready.end(), [&](const ObjectId* owner) { return *owner == e->owner_id; });
}

}

/**
 * 与绑定发布共锁，在 Close 或业务 hook 运行前封住新绑定；异常路径不将未证实完成的回退标为 Stopped。
 */
bbt_co_async void CoApp::_RollbackStart(const std::vector<ObjectId>& started,
                                        bbt::co::Deadline deadline) noexcept {
    try {
        {
            std::lock_guard<std::mutex> lk(m_registry->Mutex());
            m_state.store(AppState::Stopping);
        }
        m_registry->RequestAllTaskStops();
        m_net->runtime->Release();
        const bool network_closed = bbt_co_await _CloseNetwork(deadline, MakeError(ErrorCode::Closed, "framework start rolled back"));
        m_net->network_published = false;
        if (started.empty()) {
            m_state.store(network_closed ? AppState::Stopped : AppState::StopIncomplete);
            return;
        }
        if (!network_closed) {
            m_state.store(AppState::StopIncomplete);
            return;
        }

        detail::Registry::ComponentDependencies deps;
        std::vector<ObjectId> services, components;
        {
            std::lock_guard<std::mutex> lk(m_registry->Mutex());
            const std::unordered_set<ObjectId> started_ids(started.begin(), started.end());
            deps = m_registry->ComponentDependenciesLocked();
            const auto order = m_registry->ComponentStartOrderLocked(deps);
            for (auto it = order.rbegin(); it != order.rend(); ++it)
                if (started_ids.count(*it))
                    components.push_back(*it);
            for (auto it = started.rbegin(); it != started.rend(); ++it) {
                const auto* entry = m_registry->FindEntryLocked(*it);
                if (entry && entry->kind == ObjectKind::Service)
                    services.push_back(*it);
            }
        }

        bool incomplete = false;
        std::vector<const ObjectId*> services_to_finish;
        services_to_finish.reserve(services.size());
        auto release = boost::scope::make_scope_fail([&] {
            for (const auto* id : services_to_finish)
                if (id)
                    ReleaseInterruptedClose(*m_registry, *id, ObjectState::StopIncomplete);
        });
        for (const auto& id : services) {
            if (bbt_co_await _DestroyService(id, deadline))
                services_to_finish.push_back(&id);
            else
                incomplete = true;
        }
        ComponentClosePass pass(deps);
        if (bbt_co_await pass.Run(*this, components, deadline, false, &services_to_finish))
            incomplete = true;
        for (auto*& id : services_to_finish) {
            if (!(bbt_co_await _FinishService(*id, deadline, "stop", ObjectState::StopIncomplete)))
                incomplete = true;
            id = nullptr;
        }
        m_state.store(incomplete ? AppState::StopIncomplete : AppState::Stopped);
    } catch (...) {
        m_state.store(AppState::StopIncomplete);
    }
}

/**
 * 同一依赖快照贯穿 scoped/App 两段，使 scoped 失败时仍保留共享依赖；
 * owner 尚有 hook 或并发卸载时不接管其 owned 组件。
 */
bbt_co_async void CoApp::_StopAll(bbt::co::Deadline deadline) {
    detail::Registry::ComponentDependencies deps;
    std::vector<ObjectId> svcs, scoped, app_scope;
    {
        std::lock_guard<std::mutex> lk(m_registry->Mutex());
        svcs = m_registry->ListIdsByKindLocked(ObjectKind::Service);
        deps = m_registry->ComponentDependenciesLocked();
        const auto order = m_registry->ComponentStartOrderLocked(deps);
        for (auto it = order.rbegin(); it != order.rend(); ++it) {
            const auto* e = m_registry->FindEntryLocked(*it);
            (e->scope == ComponentScope::App ? app_scope : scoped).push_back(*it);
        }
    }

    std::vector<const ObjectId*> services_to_finish;
    services_to_finish.reserve(svcs.size());
    auto release = boost::scope::make_scope_fail([&] {
        for (const auto* id : services_to_finish)
            if (id)
                ReleaseInterruptedClose(*m_registry, *id, ObjectState::StopIncomplete);
    });
    for (const auto& id : svcs) {
        if (bbt_co_await _DestroyService(id, deadline))
            services_to_finish.push_back(&id);
    }
    ComponentClosePass pass(deps);
    (void)bbt_co_await pass.Run(*this, scoped, deadline, false, &services_to_finish);
    for (auto*& id : services_to_finish) {
        (void)bbt_co_await _FinishService(*id, deadline, "stop", ObjectState::StopIncomplete);
        id = nullptr;
    }
    release.set_active(false);
    (void)bbt_co_await pass.Run(*this, app_scope, deadline);
}

/**
 * 收口步失败统一出口：记 LifecycleFailure、标 incomplete 态、EndOp 后返回。
 * owner/资源版本保留——incomplete 态对象可 Find、可再次收口；不在此销毁。
 */
bbt_co_async void CoApp::_AbortDestroy(const ObjectId& id, const char* operation,
                                       const char* phase, const Error& err,
                                       ObjectState incomplete_state) noexcept {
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
        bbt_co_await m_registry->CoDispatchEvents(std::move(events));
    } catch (...) {
        (void)0;
    }
}

/**
 * OnStop 与「前序 hook 已达真实终态」的统一收口步：OnStop 失败或仍有
 * hooks_in_flight 时经 abort 收尾。abort 负责 EndOp 与 incomplete 状态
 * 记录（各调用点操作名/状态不同，由参数带入）；返回 abort 产出的错误。
 */
template <class T>
bbt_co_async result<void> CoApp::_EnsureHookSettled(
    const ObjectId& id, result<void> (T::*hook)(bbt::co::Deadline),
    const char* op_name, bbt::co::Deadline deadline,
    ObjectState incomplete_state) {
    {
        auto r = bbt_co_await _RunHookCo(id, hook, "stop", deadline);
        if (!r) {
            Error err = std::move(r.error());
            bbt_co_await _AbortDestroy(id, op_name, "onstop", err, incomplete_state);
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
            bbt_co_await _AbortDestroy(id, op_name, "hook_in_flight", err, incomplete_state);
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
    }
    bbt_co_await m_registry->CoDispatchEvents(std::move(events), deadline);
    return result<void>::ok();
}

void CoApp::_NotifyBindingChanged(ObjectKind kind, ObjectBase* subj,
                                  const BindingEvent& be, const char* op) {
    try {
        if (kind == ObjectKind::Service)
            static_cast<CoServiceBase*>(subj)->OnBindingChanged(be);
        else if (kind == ObjectKind::Component)
            static_cast<CoComponent*>(subj)->OnBindingChanged(be);
    } catch (...) {
        LifecycleFailure f;
        f.object_id = be.subject_id;
        f.operation = op;
        f.phase = "binding_changed_hook";
        f.code = ErrorCode::InternalError;
        f.at = std::chrono::system_clock::now();
        f.message = "OnBindingChanged threw";
        std::unique_lock<std::mutex> lk(m_registry->Mutex());
        m_registry->RecordFailure(std::move(f));
    }
}

bbt_co_async result<void> CoApp::_DrainObject(const ObjectId& id, bbt::co::Deadline deadline,
                                              const char* operation, ObjectState incomplete) {
    m_registry->RequestObjectTaskStop(id);
    if (auto r = bbt_co_await m_registry->DrainManagedTasks(id, deadline); !r) {
        bbt_co_await _AbortDestroy(id, operation, "task_drain", r.error(), incomplete);
        return r;
    }
    if (auto r = bbt_co_await WaitHooksSettledCo(m_registry, id, deadline); !r) {
        bbt_co_await _AbortDestroy(id, operation, "hook_in_flight", r.error(), incomplete);
        return r;
    }
    if (auto r = bbt_co_await m_registry->DrainObserversOf(id, deadline); !r) {
        bbt_co_await _AbortDestroy(id, operation, "observer_drain", r.error(), incomplete);
        return r;
    }
    if (auto r = bbt_co_await m_registry->WaitBorrowsDrained(id, deadline); !r) {
        bbt_co_await _AbortDestroy(id, operation, "borrow_drain", r.error(), incomplete);
        return r;
    }
    if (auto r = bbt_co_await m_registry->DrainSubjectBorrows(id, deadline); !r) {
        bbt_co_await _AbortDestroy(id, operation, "borrow_drain", r.error(), incomplete);
        return r;
    }
    return result<void>::ok();
}

bbt_co_async void CoApp::_FinishStop(const ObjectId& id, bbt::co::Deadline deadline) {
    detail::ObserverEvents events;
    {
        std::lock_guard lock(m_registry->Mutex());
        auto* entry = m_registry->FindEntryLocked(id);
        m_registry->ReleaseCleanupDependenciesLocked(id);
        entry->destroy_phase.clear();
        m_registry->EndOpLocked(*entry);
        events = m_registry->SetStateLocked(*entry, ObjectState::Stopped);
    }
    bbt_co_await m_registry->CoDispatchEvents(std::move(events), deadline);
}

bbt_co_async result<void> CoApp::_DestroyService(const ObjectId& id,
                                                 bbt::co::Deadline deadline,
                                                 bool uninstall, bool retain) {
    const char* operation = uninstall ? "uninstall" : "stop";
    const auto incomplete = uninstall ? ObjectState::UninstallIncomplete : ObjectState::StopIncomplete;
    bool acquired = false;
    auto release = boost::scope::make_scope_fail([&] {
        if (acquired)
            ReleaseInterruptedClose(*m_registry, id, incomplete);
    });
    bool uninstall_hook_done;
    {
        std::unique_lock publication_lock(m_net->publication_mutex);
        std::unique_lock<std::mutex> lk(m_registry->Mutex());
        auto r = m_registry->BeginDestroyLocked(id);
        if (!r)
            return result<void>::err(std::move(r.error()));
        acquired = true;
        auto* e = r.value();
        const auto service_address = e->service_address;
        uninstall_hook_done = e->uninstall_hook_done;
        e->destroy_phase = operation;
        m_registry->RetireSubjectBindingsLocked(id);
        m_registry->RevokeObserversOfLocked(id);
        auto ev = m_registry->SetStateLocked(*e, uninstall ? ObjectState::Uninstalling : ObjectState::Stopping);
        lk.unlock();
        m_net->runtime->RemoveDispatch(service_address);
        publication_lock.unlock();
        bbt_co_await m_registry->CoDispatchEvents(std::move(ev), deadline);
    }

    if (auto r = bbt_co_await _DrainObject(id, deadline, operation, incomplete); !r)
        return r;
    {
        std::lock_guard lock(m_registry->Mutex());
        auto* entry = m_registry->FindEntryLocked(id);
        static_cast<CoServiceBase*>(entry->object.get())->_BindNetwork({});
    }
    if (auto r = bbt_co_await _EnsureHookSettled(id, &CoServiceBase::OnStop, operation, deadline, incomplete); !r)
        return r;
    if (!retain && !uninstall_hook_done) {
        _RunVoidHook(id, &CoServiceBase::OnUninstall, "uninstall");
        std::lock_guard lk(m_registry->Mutex());
        m_registry->FindEntryLocked(id)->uninstall_hook_done = true;
    }
    if (!retain) {
        std::lock_guard lk(m_registry->Mutex());
        m_registry->ReleaseCleanupDependenciesLocked(id);
    }
    return result<void>::ok();
}

bbt_co_async result<void> CoApp::_FinishService(const ObjectId& id, bbt::co::Deadline deadline, const char* operation,
                                                ObjectState incomplete_state) {
    {
        std::unique_lock<std::mutex> lk(m_registry->Mutex());
        for (const auto& component : m_registry->ListIdsByKindLocked(ObjectKind::Component)) {
            const auto* e = m_registry->FindEntryLocked(component);
            if (e->scope == ComponentScope::Service && e->cascade_lifecycle && e->owner_id == id) {
                lk.unlock();
                auto err = MakeError(ErrorCode::Overloaded, "service cleanup: owned components remain");
                bbt_co_await _AbortDestroy(id, operation, "owned_components", err, incomplete_state);
                return result<void>::err(std::move(err));
            }
        }
    }
    if (auto r = bbt_co_await _FinishObject(id, deadline, operation, incomplete_state); !r)
        return r;
    {
        std::lock_guard<std::mutex> lk(m_net->publication_mutex);
        m_net->service_descriptions.erase(id);
        m_net->pending_ordered_grants.erase(id);
    }
    return result<void>::ok();
}

bbt_co_async result<void> CoApp::_DestroyComponent(const ObjectId& id,
                                                   bbt::co::Deadline deadline, bool uninstall, bool retain) {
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
        auto r = m_registry->BeginDestroyLocked(id);
        if (!r) {
            if (!uninstall && e && e->op_in_progress && e->destroy_phase.empty())
                e->destroy_phase = operation;
            return result<void>::err(std::move(r.error()));
        }
        acquired = true;
        e->destroy_phase = operation;
        m_registry->RetireSubjectBindingsLocked(id);
        m_registry->RevokeObserversOfLocked(id);
        auto ev = m_registry->SetStateLocked(*e, uninstall ? ObjectState::Uninstalling : ObjectState::Stopping);
        lk.unlock();
        bbt_co_await m_registry->CoDispatchEvents(std::move(ev), deadline);
    }
    if (auto r = bbt_co_await _DrainObject(id, deadline, operation, incomplete); !r)
        return r;
    /**
     * OnStop + 前序 hook 终态检查：未达真实终态不跑 OnUninstall、
     * 不销毁（owner 保留）。
     */
    if (auto r = bbt_co_await _EnsureHookSettled(id, &CoComponent::OnStop, operation, deadline, incomplete); !r)
        return r;
    if (retain) {
        bbt_co_await _FinishStop(id, deadline);
    } else {
        _RunVoidHook(id, &CoComponent::OnUninstall, "uninstall");
        return bbt_co_await _FinishObject(id, deadline, operation, incomplete);
    }
    return result<void>::ok();
}

/**
 * ---- hook 驱动（按 id 查条目，锁内取对象 owner，锁外调用）----
 *
 * 生命周期 hook 在既有调度器内执行，共享调用方的绝对 deadline。
 * 任务持 Registry 与对象 owner（callback lease：object 一定先于任务结束
 * 才可能销毁）；超时结束等待，不悬空 App/对象引用。
 */

template <class T, class... Args>
bbt_co_async result<void> CoApp::_RunHookCo(
    const ObjectId& id, result<void> (T::*hook)(Args...),
    const char* phase, bbt::co::Deadline deadline) {
    /**
     * Co* 入口前序在途 hook：协程挂起续等至真实终态（同一绝对
     * deadline），不重入前序 hook。
     */
    if (auto r = bbt_co_await WaitHooksSettledCo(m_registry, id, deadline); !r)
        return r;

    const auto slot = std::make_shared<HookCompletion>();
    {
        auto submitted = _SubmitHookCo(id, hook, phase, deadline, slot);
        if (!submitted)
            return result<void>::err(std::move(submitted.error()));
        if (!submitted.value())
            return result<void>::ok();
    }

    /* 登记成功后复查 done，避免投递方先完成而丢失唤醒。 */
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

template <class T, class... Args>
result<bool> CoApp::_SubmitHookCo(
    const ObjectId& id, result<void> (T::*hook)(Args...),
    const char* phase, bbt::co::Deadline deadline, const std::shared_ptr<HookCompletion>& slot) {
    constexpr bool is_stop = sizeof...(Args) != 0;
    T* object = nullptr;
    std::shared_ptr<void> owner;
    {
        std::unique_lock<std::mutex> lk(m_registry->Mutex());

        auto* e = m_registry->FindEntryLocked(id);
        /**
         * 已消失：跳过
         */
        if (!e || (is_stop && e->stop_hook_done))
            return result<bool>::ok(false);
        if constexpr (std::is_same_v<T, CoComponent> && !is_stop) {
            if (hook == &CoComponent::OnStart)
                e->component_start_deadline = deadline;
        }
        object = static_cast<T*>(e->object.get());
        owner = e->object;
        ++e->hooks_in_flight;
    }

    /**
     * hook 投递给调度器的真实协程任务：任务体持有对象 owner（回调 lease），
     * 调用协程在 CoWaiter 上按同一 deadline 挂起等待；超时只结束等待，
     * hook 继续受管执行至真实终态。
     */
    try {
        bbtco_desc(phase) [object, hook, slot, reg = m_registry, id, hook_co = m_hook_co, owner = std::move(owner), deadline]() {
            const auto coroutine_id = bbt::co::GetLocalCoroutineId();
            hook_co->store(coroutine_id, std::memory_order_release);
            if constexpr (!is_stop) {
                if (hook == &T::OnStart) {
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

template <class T>
result<void> CoApp::_RunHook(
    const ObjectId& id, result<void> (T::*hook)(),
    const char* phase) {
    T* object = nullptr;
    /**
     * callback lease：锁外 hook 期保活对象
     */
    std::shared_ptr<void> owner;
    {
        std::unique_lock<std::mutex> lk(m_registry->Mutex());
        auto* e = m_registry->FindEntryLocked(id);
        /**
         * 已消失：跳过
         */
        if (!e)
            return result<void>::ok();
        object = static_cast<T*>(e->object.get());
        owner = e->object;
    }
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

template <class T>
void CoApp::_RunVoidHook(
    const ObjectId& id, void (T::*hook)(),
    const char* phase) noexcept {
    T* object = nullptr;
    std::uint64_t generation = 0;
    std::shared_ptr<void> owner;
    {
        std::unique_lock<std::mutex> lk(m_registry->Mutex());
        auto* e = m_registry->FindEntryLocked(id);
        if (!e)
            return;
        object = static_cast<T*>(e->object.get());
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
    } catch (const std::exception&) {
        LifecycleFailure f;
        f.object_id = id;
        f.generation = generation;
        f.operation = phase;
        f.phase = phase;
        f.code = ErrorCode::InternalError;
        f.at = std::chrono::system_clock::now();
        std::unique_lock<std::mutex> lk(m_registry->Mutex());
        m_registry->RecordFailure(std::move(f));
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

result<void> CoApp::_ValidateOwnerLocked(const ComponentOptions& placement,
                                         ObjectId* out_owner_id) const {
    out_owner_id->clear();
    const auto scope = placement.Scope();
    if (scope == ComponentScope::App) {
        if (placement.Owner().has_value())
            return result<void>::err(MakeError(ErrorCode::InvalidArgument,
                                               "ComponentOptions: App scope does not allow an explicit owner"));
        return result<void>::ok();
    }
    if (scope != ComponentScope::Service)
        return result<void>::err(MakeError(ErrorCode::InvalidArgument,
                                           "ComponentOptions: unknown scope"));
    if (!placement.Owner().has_value())
        return result<void>::err(MakeError(ErrorCode::InvalidArgument,
                                           "ComponentOptions: Service scope requires an explicit owner"));

    const ObjectHandle& owner = placement.Owner().value();
    auto resolved = m_registry->ResolveHandleLocked(owner);
    if (!resolved)
        return result<void>::err(std::move(resolved.error()));
    const auto* e = resolved.value();
    if (e->kind != ObjectKind::Service)
        return result<void>::err(MakeError(ErrorCode::InvalidArgument,
                                           "ComponentOptions: Service scope owner must be a Service"));
    *out_owner_id = owner.Id();
    return result<void>::ok();
}

/**
 * ---- 组件→组件依赖环 ----
 *
 * 依赖方向：subject（绑定发起方）依赖 target（被绑组件）。沿依赖边做
 * DFS：target 能回到 subject 即成环。在 m_registry->Mutex() 已持锁的
 * 临界区内调用（只读 m_entries/bindings，无锁外访问）。
 */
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

bbt_co_async result<ObjectHandle> CoApp::_InstallComponentImpl(
    const std::type_info& ctype, std::string name,
    const ComponentOptions& placement,
    const std::function<result<CoComponent*>(detail::ConstructKey)>& make,
    void (*destroy)(CoComponent*)) {
    using Installed = result<ObjectHandle>;
    if (name.empty())
        return Installed::err(MakeError(ErrorCode::InvalidArgument, "InstallComponent: empty instance name"));

    ObjectId owner_id;
    {
        std::lock_guard lk(m_registry->Mutex());
        if (auto r = _ValidateOwnerLocked(placement, &owner_id); !r)
            return Installed::err(std::move(r.error()));
    }

    std::shared_ptr<std::atomic<bool>> armed;
    std::shared_ptr<void> obj;
    try {
        armed = std::make_shared<std::atomic<bool>>(false);
        auto built = make(detail::ConstructKey{});
        if (!built)
            return Installed::err(std::move(built.error()));
        CoComponent* const raw = built.value();
        obj = MakeManagedObjectOwner<ObjectKind::Component>(raw, destroy, armed);
        raw->m_object_info = bbt::co::CreateObjectInfo("framework.CoComponent", name);
    } catch (const std::exception& e) {
        return Installed::err(MakeError(ErrorCode::InternalError,
                                        std::string("InstallComponent: construction failed: ") + e.what()));
    } catch (...) {
        return Installed::err(MakeError(ErrorCode::InternalError,
                                        "InstallComponent: construction failed (non-std)"));
    }

    ObjectId id;
    ObjectHandle handle;
    auto end_install = boost::scope::make_scope_exit([&] {
        if (!id.empty()) {
            std::lock_guard<std::mutex> lk(m_registry->Mutex());
            m_registry->EndOpLocked(*m_registry->FindEntryLocked(id));
        }
    });
    {
        std::unique_lock<std::mutex> lk(m_registry->Mutex());
        if (IsStopState(m_state.load()))
            return Installed::err(MakeError(ErrorCode::Closed, "InstallComponent: app is stopping or stopped"));
        if (placement.Owner()) {
            const auto* owner = m_registry->FindEntryLocked(owner_id);
            if (!owner || owner->generation != placement.Owner()->Generation() || owner->gate_closed)
                return Installed::err(MakeError(ErrorCode::Closed, "InstallComponent: scope owner is closing"));
        }
        if (m_registry->FindComponentLocked(placement.Scope(), owner_id,
                                            ctype, name))
            return Installed::err(MakeError(ErrorCode::InvalidArgument, "InstallComponent: duplicate component '" + name + "'"));
        const auto registered = _FindCppTypeLocked(ctype);
        const auto type_info = registered ? std::make_shared<const TypeInfo>(registered->info) : nullptr;
        auto r = m_registry->CreateEntryLocked(
            ObjectKind::Component, ctype.name(), name, placement.Scope(),
            owner_id, ctype, obj, placement.CascadeLifecycle(), type_info);
        if (!r)
            return Installed::err(std::move(r.error()));
        CommitEntity(ObjectKind::Component, *armed);
        auto* e = r.value();
        id = e->id;

        /**
         * 收口若遇到已登记而尚未结束的安装，保留条目供后续重试。
         */
        m_registry->BeginOpLocked(*e);
        handle = m_registry->MakeHandleLocked(*e);
        auto* const comp = static_cast<CoComponent*>(e->object.get());
        comp->_Bind(handle);
        comp->_BindApp(m_net->self_app);
        auto ev = m_registry->SetStateLocked(*e, ObjectState::Installing);
        lk.unlock();
        bbt_co_await m_registry->CoDispatchEvents(std::move(ev));
    }
    obj.reset();

    auto r = _RunHook(id, &CoComponent::OnInstall, "install");
    if (!r) {
        bbt_co_await m_registry->CoSetStateAndDispatch(
            id, ObjectState::InstallFailed,
            ObjectError{r.error().code, "install", {}});
        return Installed::err(std::move(r.error()));
    }
    bbt_co_await m_registry->CoSetStateAndDispatch(id, ObjectState::Installed);

    return Installed::ok(std::move(handle));
}

bbt_co_async result<ObjectHandle> CoApp::CoCreateComponent(
    std::string_view key, std::string name, std::any config,
    const ComponentOptions& placement) {
    if (auto ctx = _CheckCoContext(); !ctx)
        return result<ObjectHandle>::err(std::move(ctx.error()));
    return bbt_co_await _CreateComponentImpl(_GetType(key), std::move(name), std::move(config), placement);
}

bbt_co_async result<ObjectHandle> CoApp::CoCreateComponent(
    TypeId id, std::string name, std::any config,
    const ComponentOptions& placement) {
    if (auto ctx = _CheckCoContext(); !ctx)
        return result<ObjectHandle>::err(std::move(ctx.error()));
    return bbt_co_await _CreateComponentImpl(_GetType(id), std::move(name), std::move(config), placement);
}

bbt_co_async result<ObjectHandle> CoApp::_CreateComponentImpl(
    result<std::shared_ptr<const detail::RegisteredType>> type, std::string name, std::any config,
    const ComponentOptions& placement) {
    if (!type)
        return result<ObjectHandle>::err(std::move(type.error()));
    const auto& factory = *type.value();
    if (factory.info.kind != ObjectKind::Component)
        return result<ObjectHandle>::err(MakeError(ErrorCode::InvalidArgument, "not a component type: '" + factory.info.type_key + "'"));
    return bbt_co_await _InstallComponentImpl(*factory.cpp_type, std::move(name), placement, [&](detail::ConstructKey key) { return factory.make_component(key, factory.parse, std::move(config)); }, factory.delete_component);
}

bbt_co_async result<ObjectHandle> CoApp::CoCreateService(std::string_view key, std::string name, ServiceOptions options) {
    if (auto ctx = _CheckCoContext(); !ctx)
        return result<ObjectHandle>::err(std::move(ctx.error()));
    return bbt_co_await _CreateServiceImpl(_GetType(key), std::move(name), std::move(options));
}

bbt_co_async result<ObjectHandle> CoApp::CoCreateService(TypeId id, std::string name, ServiceOptions options) {
    if (auto ctx = _CheckCoContext(); !ctx)
        return result<ObjectHandle>::err(std::move(ctx.error()));
    return bbt_co_await _CreateServiceImpl(_GetType(id), std::move(name), std::move(options));
}

bbt_co_async result<ObjectHandle> CoApp::_CreateServiceImpl(
    result<std::shared_ptr<const detail::RegisteredType>> type, std::string name, ServiceOptions options) {
    if (!type)
        return result<ObjectHandle>::err(std::move(type.error()));
    if (type.value()->info.kind != ObjectKind::Service)
        return result<ObjectHandle>::err(MakeError(ErrorCode::InvalidArgument, "not a service type: '" + type.value()->info.type_key + "'"));
    return bbt_co_await _InstallServiceImpl(*type.value(), std::move(name), std::move(options));
}

bbt_co_async result<ObjectHandle> CoApp::_InstallServiceImpl(
    const detail::RegisteredType& type, std::string service_name, ServiceOptions options) {
    using Installed = result<ObjectHandle>;
    if (service_name.empty())
        return Installed::err(MakeError(ErrorCode::InvalidArgument, "InstallService: empty instance name"));
    if (auto r = options.Validate(); !r)
        return Installed::err(std::move(r.error()));
    if (IsStopState(m_state.load()))
        return Installed::err(MakeError(ErrorCode::Closed, "InstallService: app is stopping or stopped"));

    std::shared_ptr<const RpcMethodTable> table;
    try {
        table = std::make_shared<const RpcMethodTable>(type.build_methods());
    } catch (const std::invalid_argument& e) {
        return Installed::err(MakeError(ErrorCode::InvalidArgument, std::string("InstallService: ") + e.what()));
    } catch (const std::exception& e) {
        return Installed::err(MakeError(ErrorCode::InternalError, std::string("InstallService: method table failed: ") + e.what()));
    }
    if (table->size() != 0 && options.MaxInflight() == 0)
        return Installed::err(MakeError(ErrorCode::InvalidArgument, "InstallService: RPC methods require max_inflight > 0"));
    if (auto r = ValidateSerialKeying(*table, options.Execution()); !r)
        return Installed::err(std::move(r.error()));

    if (options.ServiceAddress().empty())
        options.SetServiceAddress(service_name);
    std::shared_ptr<std::atomic<bool>> armed;
    std::shared_ptr<void> obj;
    CoServiceBase* raw_service = nullptr;
    try {
        armed = std::make_shared<std::atomic<bool>>(false);
        auto built = type.make_service(detail::ConstructKey{}, type.parse, options.Config());
        if (!built)
            return Installed::err(std::move(built.error()));
        raw_service = built.value();
        obj = MakeManagedObjectOwner<ObjectKind::Service>(raw_service, type.delete_service, armed);
        raw_service->m_object_info = bbt::co::CreateObjectInfo("framework.CoService", service_name);
    } catch (const std::exception& e) {
        return Installed::err(MakeError(ErrorCode::InternalError,
                                        std::string("InstallService: construction failed: ") + e.what()));
    } catch (...) {
        return Installed::err(MakeError(ErrorCode::InternalError, "InstallService: construction failed (non-std)"));
    }
    options.SetConfig({});
    auto description = std::make_shared<InboundDispatcher::ServiceDescription>(
        InboundDispatcher::ServiceDescription{std::move(options), std::move(table), nullptr});
    const auto& service_options = description->options;

    ObjectId id;
    ObjectHandle svc_handle;
    auto end_install = boost::scope::make_scope_exit([&] {
        if (!id.empty()) {
            std::lock_guard lk(m_registry->Mutex());
            m_registry->EndOpLocked(*m_registry->FindEntryLocked(id));
        }
    });
    {
        std::unique_lock publication_lock(m_net->publication_mutex);
        std::unique_lock<std::mutex> lk(m_registry->Mutex());
        if (IsStopState(m_state.load()))
            return Installed::err(MakeError(ErrorCode::Closed, "InstallService: app is stopping or stopped"));
        if (m_registry->FindServiceLocked(service_name))
            return Installed::err(MakeError(ErrorCode::InvalidArgument, "InstallService: duplicate service '" + service_name + "'"));
        for (const auto& existing : m_net->service_descriptions)
            if (existing.second->options.ServiceAddress() == service_options.ServiceAddress())
                return Installed::err(MakeError(ErrorCode::InvalidArgument, "InstallService: duplicate service address '" + service_options.ServiceAddress() + "'"));
        const auto registered = _FindCppTypeLocked(*type.cpp_type);
        const auto type_info = registered ? std::make_shared<const TypeInfo>(registered->info) : nullptr;
        for (const auto& method : description->table->methods()) {
            if (!method.component_type)
                continue;
            if (auto r = _ValidateRoleTypeLocked(*raw_service, type_info.get(), method.role, *method.component_type); !r)
                return Installed::err(std::move(r.error()));
            for (const auto& binding : service_options.ComponentBindings())
                if (binding.role == method.role && *binding.component_type != *method.component_type)
                    return Installed::err(MakeError(ErrorCode::InvalidArgument, "InstallService: component binding has the wrong type for RPC role '" + method.role + "'"));
        }
        auto r = m_registry->CreateEntryLocked(
            ObjectKind::Service, type.info.type_key.empty() ? type.cpp_type->name() : type.info.type_key, service_name,
            ComponentScope::App, {}, *type.cpp_type, obj, false, type_info);
        if (!r)
            return Installed::err(std::move(r.error()));
        CommitEntity(ObjectKind::Service, *armed);
        auto* e = r.value();
        id = e->id;
        e->service_address = service_options.ServiceAddress();
        m_registry->BeginOpLocked(*e);
        m_net->service_descriptions.emplace(id, description);
        svc_handle = m_registry->MakeHandleLocked(*e);
        raw_service->_Bind(svc_handle);
        raw_service->_BindApp(m_net->self_app);
        auto ev = m_registry->SetStateLocked(*e, ObjectState::Installing);
        lk.unlock();
        publication_lock.unlock();
        bbt_co_await m_registry->CoDispatchEvents(std::move(ev));
    }

    if (auto r = bbt_co_await _ApplyServiceBindings(svc_handle, service_options.ComponentBindings(), service_options.Life());
        !r) {
        bbt_co_await m_registry->CoSetStateAndDispatch(
            id, ObjectState::InstallFailed,
            ObjectError{r.error().code, "install", {}});
        return Installed::err(std::move(r.error()));
    }

    auto r = _RunHook(id, &CoServiceBase::OnInstall, "install");
    if (!r) {
        bbt_co_await m_registry->CoSetStateAndDispatch(
            id, ObjectState::InstallFailed,
            ObjectError{r.error().code, "install", {}});
        return Installed::err(std::move(r.error()));
    }

    bbt_co_await m_registry->CoSetStateAndDispatch(id, ObjectState::Installed);
    return Installed::ok(std::move(svc_handle));
}

bbt_co_async result<void> CoApp::_ApplyServiceBindings(
    const ObjectHandle& svc_handle,
    const std::vector<detail::ComponentBindingDecl>& decls,
    const LifecycleOptions& life) {
    std::vector<const detail::ComponentBindingDecl*> done;
    const ComponentOptions shared;
    for (const auto& d : decls) {
        auto r = _BindNamedComponent(*d.component_type, svc_handle, d.role, d.name, shared, false);
        if (!r) {
            for (const auto* x : done)
                (void)bbt_co_await _UnbindComponentImpl(x->component_type, svc_handle, x->role, &shared, &life);
            return result<void>::err(std::move(r.error()));
        }
        done.push_back(&d);
    }
    return result<void>::ok();
}

bbt_co_async result<void> CoApp::CoUninstallById(const ObjectId& id, const LifecycleOptions& life) {
    if (auto ctx = _CheckCoContext(); !ctx)
        return result<void>::err(std::move(ctx.error()));
    auto handle = FindObject(id);
    if (!handle)
        return result<void>::err(std::move(handle.error()));
    return bbt_co_await CoUninstall(handle.value(), life);
}

bbt_co_async result<void> CoApp::CoUninstall(const ObjectHandle& handle, const LifecycleOptions& life) {
    if (auto ctx = _CheckCoContext(); !ctx)
        return result<void>::err(std::move(ctx.error()));
    if (m_registry->IsInboundExecution() || m_registry->IsManagedTaskExecution())
        return result<void>::err(MakeError(ErrorCode::InvalidContext, "Uninstall: execution cannot wait for its own drain"));
    ObjectKind kind;
    {
        std::lock_guard lk(m_registry->Mutex());
        auto resolved = m_registry->ResolveHandleLocked(handle);
        if (!resolved)
            return result<void>::err(std::move(resolved.error()));
        kind = resolved.value()->kind;
    }
    const auto deadline = m_registry->ResolveDeadline(life);
    if (kind == ObjectKind::Service)
        return bbt_co_await _CloseService(handle.Id(), deadline, true);
    if (kind == ObjectKind::Component)
        return bbt_co_await _DestroyComponent(handle.Id(), deadline, true);
    return result<void>::err(MakeError(ErrorCode::InvalidArgument, "Uninstall: expected a service or component instance"));
}

bbt_co_async result<void> CoApp::_CloseService(const ObjectId& id, bbt::co::Deadline deadline, bool uninstall) {
    const auto incomplete = uninstall ? ObjectState::UninstallIncomplete : ObjectState::StopIncomplete;
    const char* operation = uninstall ? "uninstall" : "stop";
    if (auto r = bbt_co_await _DestroyService(id, deadline, uninstall, !uninstall); !r)
        return r;
    auto release = boost::scope::make_scope_fail([&] {
        ReleaseInterruptedClose(*m_registry, id, incomplete);
    });

    detail::Registry::ComponentDependencies deps;
    std::vector<ObjectId> owned;
    {
        std::lock_guard<std::mutex> lk(m_registry->Mutex());
        deps = m_registry->ComponentDependenciesLocked();
        const auto order = m_registry->ComponentStartOrderLocked(deps);
        for (auto it = order.rbegin(); it != order.rend(); ++it) {
            const auto* e = m_registry->FindEntryLocked(*it);
            if (e->scope == ComponentScope::Service && e->cascade_lifecycle && e->owner_id == id)
                owned.push_back(*it);
        }
    }
    ComponentClosePass pass(deps);
    if (auto failure = bbt_co_await pass.Run(*this, owned, deadline, !uninstall)) {
        bbt_co_await _AbortDestroy(id, operation, "owned_components", *failure, incomplete);
        release.set_active(false);
        return result<void>::err(std::move(*failure));
    }
    auto finish_result = result<void>::ok();
    if (uninstall)
        finish_result = bbt_co_await _FinishService(id, deadline, operation, incomplete);
    else
        bbt_co_await _FinishStop(id, deadline);
    release.set_active(false);
    return finish_result;
}

namespace {
BindingEvent MakeBindingEvent(const detail::RegistryEntry& subject,
                              const detail::RegistryEntry& target,
                              std::string_view slot, std::uint64_t binding_generation,
                              bool bound) {
    BindingEvent event;
    event.subject_id = subject.id;
    event.subject_generation = subject.generation;
    event.target_id = target.id;
    event.generation = target.generation;
    event.binding_generation = binding_generation;
    event.slot = slot;
    event.bound = bound;
    event.revision = target.revision;
    event.observed_at = std::chrono::system_clock::now();
    return event;
}
}

result<detail::ComponentBindingSnapshot> CoApp::_BindNamedComponent(
    const std::type_info& ctype, const ObjectHandle& subject, std::string_view role,
    std::string_view target_name,
    const ComponentOptions& placement, bool replace) {
    return _BindRoleImpl(subject, role, replace, nullptr, &ctype, target_name, &placement);
}

bbt_co_async result<void> CoApp::CoBindRole(const ObjectHandle& subject, std::string_view role, const ObjectHandle& target) {
    if (auto ctx = _CheckCoContext(); !ctx)
        return ctx;
    auto bound = _BindRoleImpl(subject, role, false, &target);
    if (!bound)
        return result<void>::err(std::move(bound.error()));
    return result<void>::ok();
}

bbt_co_async result<void> CoApp::CoBindRoleById(
    const ObjectId& subject_id, std::string_view role, const ObjectId& target_id) {
    if (auto ctx = _CheckCoContext(); !ctx)
        return ctx;
    auto subject = FindObject(subject_id);
    if (!subject)
        return result<void>::err(std::move(subject.error()));
    auto target = FindObject(target_id);
    if (!target)
        return result<void>::err(std::move(target.error()));
    return bbt_co_await CoBindRole(subject.value(), role, target.value());
}

bbt_co_async result<void> CoApp::CoRebindRole(const ObjectHandle& subject, std::string_view role, const ObjectHandle& new_target) {
    if (auto ctx = _CheckCoContext(); !ctx)
        return ctx;
    auto bound = _BindRoleImpl(subject, role, true, &new_target);
    if (!bound)
        return result<void>::err(std::move(bound.error()));
    return result<void>::ok();
}

bbt_co_async result<void> CoApp::CoUnbindRole(const ObjectHandle& subject, std::string_view role, const LifecycleOptions& life) {
    if (auto ctx = _CheckCoContext(); !ctx)
        return ctx;
    return bbt_co_await _UnbindComponentImpl(nullptr, subject, role, nullptr, &life);
}

result<detail::ComponentBindingSnapshot> CoApp::_BindRoleImpl(
    const ObjectHandle& subject, std::string_view role, bool replace,
    const ObjectHandle* target_handle, const std::type_info* named_type,
    std::string_view target_name, const ComponentOptions* placement) {
    using BindResult = result<detail::ComponentBindingSnapshot>;

    detail::ComponentBindingSnapshot snapshot;
    BindingEvent bound;
    std::optional<BindingEvent> removed;
    const auto co = bbt::co::GetLocalCoroutineId();
    std::shared_ptr<void> subject_owner;
    ObjectKind subject_kind;
    auto release = boost::scope::make_scope_exit([&] {
        if (subject_owner)
            m_registry->ReleaseBindingCallback(bound.subject_id, co);
    });
    {
        std::lock_guard publication_lock(m_net->publication_mutex);
        std::lock_guard<std::mutex> lk(m_registry->Mutex());
        if (IsStopState(m_state.load()))
            return BindResult::err(MakeError(ErrorCode::Closed, "BindComponent: app is stopping or stopped"));
        if (role.empty())
            return BindResult::err(MakeError(ErrorCode::InvalidArgument, "BindRole: empty role"));
        auto resolved_subject = m_registry->ResolveHandleLocked(subject);
        if (!resolved_subject)
            return BindResult::err(std::move(resolved_subject.error()));
        auto* subj = resolved_subject.value();
        if (subj->kind == ObjectKind::App || !subj->object)
            return BindResult::err(MakeError(ErrorCode::InvalidArgument,
                                             "BindComponent: subject must be an object instance"));
        const auto service_allows = [&](const std::type_info& type) {
            return subj->kind != ObjectKind::Service ||
                   static_cast<CoServiceBase*>(subj->object.get())->_AllowsComponent(type);
        };
        const auto disallowed_type = [&] {
            return BindResult::err(MakeError(ErrorCode::InvalidArgument,
                                             "BindRole: component type is not in the service's allowed set for role '" + std::string(role) + "'"));
        };
        detail::RegistryEntry* target;
        if (target_handle) {
            auto resolved_target = m_registry->ResolveHandleLocked(*target_handle);
            if (!resolved_target)
                return BindResult::err(std::move(resolved_target.error()));
            target = resolved_target.value();
        } else {
            if (!service_allows(*named_type))
                return disallowed_type();
            ObjectId owner_id;
            if (auto r = _ValidateOwnerLocked(*placement, &owner_id); !r)
                return BindResult::err(std::move(r.error()));
            target = m_registry->FindComponentLocked(placement->Scope(), owner_id, *named_type, target_name);
            if (!target)
                return BindResult::err(MakeError(ErrorCode::NotFound, "BindRole: component instance not found: '" + std::string(target_name) + "'"));
        }
        if (target->kind != ObjectKind::Component || !target->object)
            return BindResult::err(MakeError(ErrorCode::InvalidArgument, "BindRole: target must be a component instance"));

        const auto* dependency = m_registry->FindDependencyLocked(*subj, role);
        if (subj->type_info) {
            if (!dependency)
                return BindResult::err(MakeError(ErrorCode::InvalidArgument, "BindRole: undeclared role '" + std::string(role) + "'"));
            if ((dependency->cpp_type && *dependency->cpp_type != *target->object_type) ||
                (!dependency->type_key.empty() &&
                 (!target->type_info || dependency->type_key != target->type_info->type_key)))
                return BindResult::err(MakeError(ErrorCode::InvalidArgument,
                                                 "BindRole: target '" + target->name + "' has the wrong type for role '" + std::string(role) + "'"));
        }
        if (subj->kind == ObjectKind::Service) {
            const auto description = m_net->service_descriptions.find(subj->id);
            if (description == m_net->service_descriptions.end())
                return BindResult::err(MakeError(ErrorCode::Closed, "BindRole: service is closed"));
            if (!description->second->table->AllowsRole(role, *target->object_type))
                return BindResult::err(MakeError(ErrorCode::InvalidArgument,
                                                 "BindRole: type conflicts with published role '" + std::string(role) + "'"));
        }
        if (IsActiveOrPausingState(subj->state) &&
            target->state != ObjectState::Running &&
            !(subj->state == ObjectState::Paused && target->state == ObjectState::Paused))
            return BindResult::err(MakeError(ErrorCode::InvalidArgument, "BindRole: target is not ready for role '" + std::string(role) + "'"));
        if (target_handle && !service_allows(*target->object_type))
            return disallowed_type();
        const auto owner_closed = [&](const detail::RegistryEntry& entry) {
            if (entry.scope == ComponentScope::App)
                return false;
            const auto* owner = m_registry->FindEntryLocked(entry.owner_id);
            return !owner || owner->gate_closed;
        };
        if (owner_closed(*subj) || owner_closed(*target))
            return BindResult::err(MakeError(ErrorCode::Closed, "BindComponent: scope owner is closing"));
        if (target->scope != ComponentScope::App && target->owner_id != subj->id &&
            (subj->kind != ObjectKind::Component || subj->scope != target->scope ||
             subj->owner_id != target->owner_id))
            return BindResult::err(MakeError(ErrorCode::InvalidArgument,
                                             "BindComponent: component is outside the subject's scope"));
        auto [previous, previous_binding] = m_registry->FindBindingLocked(subj->id, nullptr, role);
        if (!replace && previous)
            return BindResult::err(MakeError(ErrorCode::InvalidArgument,
                                             "BindRole: role already bound: '" + std::string(role) + "'"));
        if (replace && (!previous || (named_type && *previous->object_type != *named_type)))
            return BindResult::err(MakeError(ErrorCode::NotFound, "RebindRole: matching binding not found for role '" + std::string(role) + "'"));
        if (previous == target)
            return BindResult::err(MakeError(ErrorCode::InvalidArgument,
                                             "RebindRole: role already points to target '" + target->name + "'"));
        if (subj->kind == ObjectKind::Component) {
            auto cycle = _FindDependencyCycleLocked(subj->id, target->id);
            if (!cycle.empty())
                return BindResult::err(MakeError(ErrorCode::InvalidArgument, "BindRole: dependency cycle: " + cycle));
        }

        snapshot = m_registry->SnapshotBindingLocked(*target, 0);
        bound = MakeBindingEvent(*subj, *target, role, 0, true);
        if (previous)
            removed = MakeBindingEvent(*subj, *previous, role, previous_binding->generation, false);
        if (subj->gate_closed)
            return BindResult::err(MakeError(ErrorCode::Closed, "BindComponent: subject is closing"));
        m_registry->AcquireBindingCallbackLocked(*subj, co);
        subject_owner = subj->object;
        subject_kind = subj->kind;
        auto generation = m_registry->BindLocked(*target, *subj, role, previous, previous_binding);
        if (!generation)
            return BindResult::err(std::move(generation.error()));
        snapshot.binding_generation = generation.value();
        bound.binding_generation = generation.value();
    }
    if (removed)
        _NotifyBindingChanged(subject_kind, ToObjectBase(subject_kind, subject_owner.get()), *removed, "rebind");
    _NotifyBindingChanged(subject_kind, ToObjectBase(subject_kind, subject_owner.get()), bound, replace ? "rebind" : "bind");
    return BindResult::ok(std::move(snapshot));
}

bbt_co_async result<void> CoApp::_UnbindComponentImpl(
    const std::type_info* ctype, const ObjectHandle& subject,
    std::string_view slot, const ComponentOptions* placement,
    const LifecycleOptions* drain) {
    if (slot.empty())
        return result<void>::err(MakeError(ErrorCode::InvalidArgument, "UnbindRole: empty role"));

    BindingEvent removed;
    const auto co = bbt::co::GetLocalCoroutineId();
    std::shared_ptr<void> subject_owner;
    ObjectKind subject_kind;
    auto release = boost::scope::make_scope_exit([&] {
        if (subject_owner)
            m_registry->ReleaseBindingCallback(removed.subject_id, co);
    });
    const auto qualify_locked = [&](detail::RegistryEntry& subj) {
        if (!subj.gate_closed) {
            m_registry->AcquireBindingCallbackLocked(subj, co);
            subject_owner = subj.object;
            subject_kind = subj.kind;
        }
    };
    {
        std::lock_guard<std::mutex> lk(m_registry->Mutex());
        auto resolved = m_registry->ResolveHandleLocked(subject);
        if (!resolved)
            return result<void>::err(std::move(resolved.error()));
        auto* subj = resolved.value();
        if (subj->kind == ObjectKind::App || !subj->object)
            return result<void>::err(MakeError(ErrorCode::InvalidArgument,
                                               "UnbindComponent: subject must be an object instance"));

        if (placement) {
            ObjectId owner_id;
            if (auto r = _ValidateOwnerLocked(*placement, &owner_id); !r)
                return r;
        }

        /**
         * 先续等原代，避免超时后重试摘掉同角色的新绑定。
         */
        auto [target, binding] = drain
                                     ? m_registry->FindBindingLocked(subj->id, ctype, slot, placement, true)
                                     : std::pair<detail::RegistryEntry*, detail::Binding*>{};
        if (!target) {
            auto active = m_registry->FindBindingLocked(subj->id, ctype, slot, placement);
            target = active.first;
            binding = active.second;
            if (target && IsActiveOrPausingState(subj->state)) {
                const auto* dependency = m_registry->FindDependencyLocked(*subj, slot);
                if (dependency && dependency->required)
                    return result<void>::err(MakeError(ErrorCode::InvalidArgument,
                                                       "UnbindRole: replace required role '" + std::string(slot) + "' or stop its subject first"));
            }
        }
        if (!target)
            return result<void>::err(MakeError(ErrorCode::NotFound, "UnbindRole: binding not found for role '" + std::string(slot) + "'"));
        removed = MakeBindingEvent(*subj, *target, slot, binding->generation, false);
        if (!drain)
            qualify_locked(*subj);
        if (!binding->retiring)
            m_registry->RetireBindingLocked(*target, *binding, drain != nullptr);
    }

    if (drain) {
        auto r = bbt_co_await m_registry->WaitBindingDrained(removed.target_id, removed.subject_id,
                                                             removed.binding_generation,
                                                             m_registry->ResolveDeadline(*drain));
        std::lock_guard<std::mutex> lk(m_registry->Mutex());
        if (!r) {
            m_registry->RecordFailure(LifecycleFailure{
                removed.target_id, removed.generation, "unbind", "borrow_drain", r.error().code,
                std::chrono::system_clock::now(), r.error().message});
            return r;
        }
        auto* target = m_registry->FindEntryLocked(removed.target_id);

        /**
         * 排空期间收口可以接管旧代；封门后不得再取得新通知资格。
         */
        if (target && m_registry->EraseBindingLocked(*target, removed.subject_id,
                                                     removed.binding_generation)) {
            if (auto* subj = m_registry->FindEntryLocked(removed.subject_id))
                qualify_locked(*subj);
        }
    }
    if (subject_owner)
        _NotifyBindingChanged(subject_kind, ToObjectBase(subject_kind, subject_owner.get()), removed, "unbind");
    return result<void>::ok();
}

bbt_co_async bool CoApp::_CloseNetwork(bbt::co::Deadline deadline, Error reason) {
    if (!m_net->host)
        return true;
    if (!m_net->host->CloseReason())
        m_net->host->Close(std::move(reason));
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

result<detail::RegistryEntry*> CoApp::_ResolvePublicationServiceLocked(
    const ObjectHandle& service) const {
    auto resolved = m_registry->ResolveHandleLocked(service);
    if (!resolved)
        return result<detail::RegistryEntry*>::err(std::move(resolved.error()));
    auto* entry = resolved.value();
    if (entry->kind != ObjectKind::Service || !entry->object)
        return result<detail::RegistryEntry*>::err(MakeError(
            ErrorCode::InvalidArgument, "publish: handle must reference a Service"));
    if (entry->gate_closed ||
        entry->state == ObjectState::InstallFailed ||
        entry->state == ObjectState::Stopping ||
        entry->state == ObjectState::Stopped ||
        entry->state == ObjectState::StopIncomplete ||
        entry->state == ObjectState::Uninstalling ||
        entry->state == ObjectState::UninstallIncomplete ||
        entry->state == ObjectState::Destroyed)
        return result<detail::RegistryEntry*>::err(MakeError(
            ErrorCode::Closed, "publish: service is closed or stopping"));
    return result<detail::RegistryEntry*>::ok(entry);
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

void CoApp::_ReplaceServiceMethodsLocked(
    const detail::RegistryEntry& service,
    std::shared_ptr<const RpcMethodTable> table) {
    m_net->service_descriptions.at(service.id)->table = table;
    if (auto dispatcher = m_net->runtime->GetDispatcher())
        dispatcher->UpdateServiceMethods(service.service_address, std::move(table));
}

bbt_co_domain_only result<void> CoApp::_PublishComponentMethod(const ObjectHandle& service, RpcMethod method) {
    if (method.name.empty())
        return result<void>::err(MakeError(
            ErrorCode::InvalidArgument, "PublishComponentMethod: method name must not be empty"));
    if (method.role.empty() || !method.component_type)
        return result<void>::err(MakeError(
            ErrorCode::InvalidArgument, "PublishComponentMethod: role and component type are required"));

    std::lock_guard<std::mutex> publication_lock(m_net->publication_mutex);
    std::lock_guard<std::mutex> lk(m_registry->Mutex());
    auto resolved = _ResolvePublicationServiceLocked(service);
    if (!resolved)
        return result<void>::err(std::move(resolved.error()));
    auto* entry = resolved.value();
    auto desc_it = m_net->service_descriptions.find(entry->id);
    if (desc_it == m_net->service_descriptions.end())
        return result<void>::err(MakeError(
            ErrorCode::NotFound, "PublishComponentMethod: service description not found"));
    auto& desc = *desc_it->second;
    if (desc.options.MaxInflight() == 0)
        return result<void>::err(MakeError(
            ErrorCode::InvalidArgument,
            "PublishComponentMethod: published RPC methods require max_inflight > 0"));
    if (desc.options.Execution() == ExecutionPolicy::SerialByKey && !method.extract_key)
        return result<void>::err(MakeError(
            ErrorCode::InvalidArgument,
            "PublishComponentMethod: SerialByKey method requires key extractor: '" + method.name + "'"));
    if (!desc.table->AllowsRole(method.role, *method.component_type))
        return result<void>::err(MakeError(ErrorCode::InvalidArgument,
                                           "PublishComponentMethod: conflicting type for role '" + method.role + "'"));
    if (desc.table->find(method.name) != nullptr)
        return result<void>::err(MakeError(
            ErrorCode::InvalidArgument,
            "PublishComponentMethod: duplicate method name '" + method.name + "'"));

    const auto* svc = static_cast<const CoServiceBase*>(entry->object.get());
    if (auto valid = _ValidateRoleTypeLocked(*svc, entry->type_info.get(), method.role, *method.component_type); !valid)
        return valid;
    auto [bound_target, bound_edge] = m_registry->FindBindingLocked(entry->id, nullptr, method.role);
    (void)bound_edge;
    if (bound_target && bound_target->object_type && *bound_target->object_type != *method.component_type)
        return result<void>::err(MakeError(
            ErrorCode::InvalidArgument,
            "PublishComponentMethod: bound component has wrong type for role '" + method.role + "'"));

    auto next = std::make_shared<RpcMethodTable>(*desc.table);
    next->Add(std::move(method));
    _ReplaceServiceMethodsLocked(*entry, std::move(next));
    return result<void>::ok();
}

bbt_co_domain_only result<void> CoApp::UnpublishMethod(const ObjectHandle& service, std::string_view method_name) {
    if (auto ctx = _CheckCoContext(); !ctx)
        return ctx;
    if (method_name.empty())
        return result<void>::err(MakeError(
            ErrorCode::InvalidArgument, "UnpublishMethod: method name must not be empty"));

    std::lock_guard<std::mutex> publication_lock(m_net->publication_mutex);
    std::lock_guard<std::mutex> lk(m_registry->Mutex());
    auto resolved = _ResolvePublicationServiceLocked(service);
    if (!resolved)
        return result<void>::err(std::move(resolved.error()));
    auto* entry = resolved.value();
    auto desc_it = m_net->service_descriptions.find(entry->id);
    if (desc_it == m_net->service_descriptions.end())
        return result<void>::err(MakeError(
            ErrorCode::NotFound, "UnpublishMethod: service description not found"));

    auto next = std::make_shared<RpcMethodTable>(*desc_it->second->table);
    if (!next->Remove(method_name))
        return result<void>::err(MakeError(
            ErrorCode::NotFound,
            "UnpublishMethod: method not published: '" + std::string(method_name) + "'"));
    _ReplaceServiceMethodsLocked(*entry, std::move(next));
    return result<void>::ok();
}

result<std::vector<PublishedMethodInfo>> CoApp::PublishedMethods(const ObjectHandle& service) const {
    using Snapshot = result<std::vector<PublishedMethodInfo>>;
    std::lock_guard<std::mutex> publication_lock(m_net->publication_mutex);
    std::lock_guard<std::mutex> lk(m_registry->Mutex());
    auto resolved = m_registry->ResolveHandleLocked(service);
    if (!resolved)
        return Snapshot::err(std::move(resolved.error()));
    const auto* entry = resolved.value();
    if (entry->kind != ObjectKind::Service)
        return Snapshot::err(MakeError(
            ErrorCode::InvalidArgument, "PublishedMethods: handle must reference a Service"));
    auto desc_it = m_net->service_descriptions.find(entry->id);
    if (desc_it == m_net->service_descriptions.end())
        return Snapshot::err(MakeError(
            ErrorCode::NotFound, "PublishedMethods: service description not found"));
    const auto& table = *desc_it->second->table;
    return Snapshot::ok(CopyPublishedMethods(table, table.size()));
}

bbt_co_domain_only std::shared_ptr<detail::Registry> RegistryForTest(const CoApp& app) {
    return detail::CoAppTestAccess::GetRegistry(app);
}

}
