/**
 * @brief 在受管协程中安装组件和服务，管理它们的启动、绑定和停止。
 *
 * Co 接口在改动对象前检查协程上下文；其他线程可请求关闭或读取快照。没有配置监听地址时不启动网络宿主。
 * 停止或卸载会先拒绝新操作，再等待已有任务、入站和回调结束。超时后保留对象，可传入新期限重试。
 */
#pragma once

#include <any>
#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <type_traits>
#include <typeinfo>
#include <unordered_set>
#include <utility>
#include <vector>

#include <bbt/coroutine/syntax/Async.hpp>
#include <bbt/coroutine/object/interface/ICoObject.hpp>
#include <bbt/coroutine/object/CoRuntimeOnly.hpp>

#include <bbt/framework/Object.hpp>
#include <bbt/framework/Result.hpp>
#include <bbt/framework/Stats.hpp>
#include <bbt/framework/CoService.hpp>
#include <bbt/framework/ServiceSpec.hpp>
#include <bbt/framework/internal/MethodTable.hpp>
#include <bbt/framework/internal/Registry.hpp>

namespace bbt::infra::rpc {
class Request;
class Response;
}

namespace bbt::framework {

class InboundDispatcher;
struct CoAppSeam;
namespace detail {
class HostGate;
struct CoAppTestAccess;
}

/**
 * Registry 拥有业务对象；App self entry 与观察索引均不反向保活 App。
 */
class CoApp : public bbt::co::CoRuntimeOnly {
    friend class detail::Registry;
    friend class CoComponent;

    friend struct detail::CoAppTestAccess;

public:
    /**
     * @brief 创建并登记 App，返回强引用 owner；完整构造成功后才计入寿命统计。
     * @pre 必须在受管协程上下文调用（CoRuntimeOnly 强约束，构造期即检查）。
     * @param options 装配选项；AppOptions::Validate 在 Start 时强制校验。
     * @param name 观测名（CoObjectInfo.name；默认 "app"）。
     * @return shared_ptr<CoApp>（业务 owner 强引用边界）。
     */
    static std::shared_ptr<CoApp> Create(AppOptions options,
                                         std::string name = "app");

    /**
     * 只释放自身资源，不隐式执行生命周期 hook。
     */
    ~CoApp();

    CoApp(const CoApp&) = delete;
    CoApp& operator=(const CoApp&) = delete;

    /**
     * @brief 返回对象寿命内不变的 coroutine 身份。
     *
     * @return 随 App 存活的非拥有引用。
     */
    const bbt::co::CoObjectInfo& GetObjectInfo() const noexcept { return m_object_info; }

    /**
     * @brief 安装服务（默认实例名为 S::kServiceName；未显式设置 ServiceAddress 时默认使用实例名）。
     */
    template <class S>
    bbt_co_async result<ObjectHandle> CoInstallService(ServiceOptions options = {});

    /**
     * @brief 安装同型服务的独立实例；实例名在 App 内唯一。
     */
    template <class S>
    bbt_co_async result<ObjectHandle> CoInstallService(std::string instance_name, ServiceOptions options = {});

    /**
     * @brief 安装已拼装好的强类型服务规格（含全部私有组件与服务内依赖边）。
     */
    template <class S>
    bbt_co_async result<ObjectHandle> CoInstallService(ServiceSpec<S> spec);

    /**
     * @brief 注册服务类型及其角色、配置和方法表工厂，不创建实例。
     */
    template <class S>
    bbt_co_domain_only result<TypeId> RegisterServiceType(std::string type_key, ServiceTypeSpec spec = {});

    /**
     * @brief 注册组件类型及其角色、配置工厂，不创建实例。
     */
    template <class C>
    bbt_co_domain_only result<TypeId> RegisterComponentType(std::string type_key, ComponentTypeSpec spec = {});

    /**
     * @brief 读取本 App 中已注册类型的快照；未知或外 App 的标识返回 NotFound。
     */
    result<TypeInfo> FindType(std::string_view type_key) const;
    result<TypeInfo> FindType(TypeId id) const;

    /**
     * @brief 通过类型目录安装服务实例，沿用强类型安装的 hook 与错误语义。
     */
    bbt_co_async result<ObjectHandle> CoCreateService(
        std::string_view type_key, std::string instance_name, ServiceOptions options = {});
    bbt_co_async result<ObjectHandle> CoCreateService(
        TypeId type_id, std::string instance_name, ServiceOptions options = {});

    /**
     * @brief 通过动态服务规格原子安装服务及其全部私有组件。
     */
    bbt_co_async result<ObjectHandle> CoCreateService(DynamicServiceSpec spec);

    /**
     * @brief 卸载受管服务实例及其全部私有组件。直接传 Component 句柄返回 InvalidArgument。
     */
    bbt_co_async result<void> CoUninstall(const ObjectHandle& handle, const LifecycleOptions& life = {});

    /**
     * @brief 返回该实例的方法值快照，不持有服务、组件或活动方法表。
     */
    result<std::vector<PublishedMethodInfo>> PublishedMethods(const ObjectHandle& service) const;

    /**
     * @brief 激活单个已安装服务及其私有组件，或重试失败的启动。App 必须已 Running。
     *        直接传 Component 句柄返回 InvalidArgument。
     */
    bbt_co_async result<void> CoStartObject(const ObjectHandle& handle, const LifecycleOptions& life = {});

    /**
     * @brief 停止单个服务（先撤分发与 HTTP 路由，排空租约与任务），再逆拓扑停止其私有组件。
     *        直接传 Component 句柄返回 InvalidArgument。
     */
    bbt_co_async result<void> CoStopObject(const ObjectHandle& handle, const LifecycleOptions& life = {});

    /**
     * @brief 按服务名查非拥有句柄。
     * @param service 实例名（默认 kServiceName）。
     * @return 成功 ObjectHandle；未注册 NotFound。
     */
    result<ObjectHandle> FindService(std::string_view service) const;

    /**
     * @brief 按本 App 的实例 ID 查询；失效或外 App 的 ID 返回 NotFound。
     */
    result<ObjectHandle> FindObject(const ObjectId& id) const;

    /**
     * @brief 按所属服务句柄与组件角色/名称查私有组件非拥有句柄。
     */
    result<ObjectHandle> FindServiceComponent(const ObjectHandle& service, std::string_view role) const;

    template <class C>
    result<ObjectHandle> FindServiceComponent(const ObjectHandle& service, std::string_view role) const;

    /**
     * @brief 控制面按所属服务句柄与组件角色/名称获取私有组件强引用（仅限受管协程）。
     *
     * 持有返回的 shared_ptr 不阻塞 CoStop；关闭后再调用组件资源方法返回 Closed。
     */
    template <class C>
    result<std::shared_ptr<C>> GetServiceComponent(const ObjectHandle& service, std::string_view role) const;

    /**
     * @brief 借用已就绪的宿主出站拨号源（不隐式启动 Engine，不转移关闭权）。
     *        非协程返回 InvalidContext；未启用网络或未就绪返回 RuntimeUnavailable；关闭中返回 Closed。
     */
    bbt_co_async result<std::shared_ptr<bbt::infra::net::ISource>> BorrowNetworkSource();

    /**
     * @brief 订阅 target 的状态事件。
     * @param observer 观察者对象句柄（卸载时其 token 自动撤销）。
     * @param target 被观察对象句柄。两个句柄都必须属于本 App Registry。
     * @param callback 事件回调（锁外执行，载荷为 owning ObjectStateEvent；
     *        Revoke 后不再新派发，已派发的在途回调由 callback lease 排空。
     *        每订阅最多一个在途回调，App 总上限为观察者额度；超限不排队，直接丢弃并计数）。
     * @return 成功 ObserverToken（析构即 Revoke）；额度满/对象失效返回错误。
     */
    bbt_co_domain_only result<ObserverToken> CoObserve(const ObjectHandle& observer,
                                                       const ObjectHandle& target,
                                                       ObjectObserver callback);

    /**
     * @brief 本 App 在 Registry 中的非拥有句柄。
     */
    ObjectHandle Handle() const;

    /**
     * @brief 等待关闭请求；网络提前退出时以 Engine 错误唤醒。
     */
    bbt_co_async result<void> CoWaitShutdownRequest(
        const bbt::co::WaitOptions& wait = {});

    /**
     * @brief 默认宿主的实际绑定接入点（"host:port"）。
     *
     * 仅默认装配路径有值；未监听/测试缝 → 空串。
     */
    std::string BoundEndpoint() const;

    /**
     * @brief 受管协程启动入口：组件按依赖拓扑 OnStart，再 Service 按安装顺序 OnStart，
     *        随后发布分发表并按需启动网络相位。
     * @pre 必须在受管协程上下文调用；非协程上下文或 hook 内同协程自等待返回 InvalidContext。
     * @param life 生命周期选项；本步所有 hook 共享同一有限 deadline。
     * @return 全部成功 ok；已 Stopped/StopIncomplete 返回 Closed，非 Created 返回 Overloaded；
     *         首个 hook 失败原错误透出、该对象记 Failed，App 仍置 Running（部分启动诚实反映，
     *         后续经 CoStartObject 恢复时将补齐尚未启动的网络相位）。
     */
    bbt_co_async result<void> CoStart(const LifecycleOptions& life = {});

    /**
     * @brief 停止接收请求并等待在途请求结束，再依次清理服务及其私有组件。
     * 服务按逆序停止，组件按依赖的逆序停止。
     *
     * @return 不在受管协程中返回 InvalidContext；已有生命周期操作在进行则返回 Overloaded。
     * 返回 ok 后仍须检查 State()：Stopped 表示清理完成；网络未排空或仍有对象待清理时为 StopIncomplete，可用新期限重试。
     * 可通过 PendingCleanup 和 LifecycleFailures 查看原因。
     */
    bbt_co_async result<void> CoStop(const LifecycleOptions& life = {});
    /**
     * @brief 外部线程请求关闭（幂等、noexcept；唤醒 shutdown 等待，不执行 Stop）。
     */
    void RequestShutdown() noexcept;
    /**
     * @brief App 当前状态。
     */
    AppState State() const noexcept { return m_state.load(); }

    /**
     * @brief 从任意执行域读取当前登记实例的值快照；不要求开启诊断。
     *
     * @param id 本 App 签发的实例 ID。
     * @return 不含活动句柄的快照；实例未登记或已摘除时返回 NotFound。
     */
    result<ObjectRuntimeSnapshot> InspectObject(const ObjectId& id) const;

    /**
     * @brief 从任意执行域读取实例、排空责任和分发统计；不要求开启诊断。
     *
     * @return 独立值快照；App 状态和分发计数不承诺与 Registry 来自同一时刻。
     */
    AppSnapshot InspectApp() const;

    /**
     * @brief 查看尚未清理完的对象；只保留最近的记录。
     */
    std::vector<CleanupInfo> PendingCleanup() const;
    /**
     * @brief 生命周期失败记录快照（bounded ring）。
     */
    std::vector<LifecycleFailure> LifecycleFailures() const;

    /**
     * @brief 从任意执行域读取 Registry 存量与累计计数。
     *
     * @return 不持有业务对象的值快照。
     */
    RegistryStats GetRegistryStats() const noexcept;

    /**
     * @brief 从任意执行域读取入站分发快照。
     *
     * @return App 累计值与当前发布的服务明细，未发布时 active 为 false。
     */
    DispatcherStats GetDispatcherStats() const noexcept;

private:
    /**
     * @brief 受控构造：仅 Create 工厂可调用（private + friend 自身静态成员）。
     */
    static std::shared_ptr<CoApp> _Create(AppOptions options, std::string name, std::shared_ptr<detail::HostGate> gate);
    CoApp(AppOptions options, std::string name, std::shared_ptr<detail::HostGate> gate);
    /**
     * 测试缝构造：显式注入宿主与出站发送；仅 MakeCoAppForTest 可达。
     */
    CoApp(AppOptions options, CoAppSeam seam);

    result<TypeId> _RegisterType(detail::RegisteredType type);
    result<std::shared_ptr<const detail::RegisteredType>> _GetType(std::string_view key) const;
    result<std::shared_ptr<const detail::RegisteredType>> _GetType(TypeId id) const;
    std::shared_ptr<const detail::RegisteredType> _FindCppTypeLocked(const std::type_info& type) const;
    std::shared_ptr<const detail::RegisteredType> _FindRegisteredType(const std::type_info& type) const;

    /**
     * Service/Component 共用执行体，均以 ObjectBase 成员指针驱动。
     * 调度器执行的 hook 由任务持有 owner，调用方用 CoWaiter 挂起等待。
     */
    template <class... Args>
    bbt_co_async result<void> _RunHookCo(
        const ObjectId& id, result<void> (ObjectBase::*hook)(Args...),
        const char* phase, bbt::co::Deadline deadline);

    struct HookCompletion;
    template <class... Args>
    result<bool> _SubmitHookCo(const ObjectId& id, result<void> (ObjectBase::*hook)(Args...),
                               const char* phase, bbt::co::Deadline deadline,
                               const std::shared_ptr<HookCompletion>& slot);
    /**
     * 安装/卸载 hook 在已通过门禁的调用协程内、Registry 锁外执行。
     */
    result<void> _RunHook(
        const ObjectId& id, result<void> (ObjectBase::*hook)(),
        const char* phase);
    void _RunVoidHook(
        const ObjectId& id, void (ObjectBase::*hook)(),
        const char* phase) noexcept;

    /**
     * OnStop 执行 + 前序 hook 在途检查。成功 ok；失败/前序未达真实终态时
     * 经 _AbortDestroy 记录并完成收口失败收尾。
     */
    bbt_co_async result<void> _EnsureHookSettled(
        const ObjectId& id, result<void> (ObjectBase::*hook)(bbt::co::Deadline),
        const char* op_name, bbt::co::Deadline deadline,
        ObjectState incomplete_state,
        detail::ObserverEvents* deferred_events = nullptr);

    /**
     * 对象收口尾部：确认观察者已排空，再移除登记、派发事件并归还 owner。
     */
    bbt_co_async result<void> _FinishObject(const ObjectId& id, bbt::co::Deadline deadline,
                                            const char* operation, ObjectState incomplete);

    /**
     * 统一装配计划执行体：强类型与动态规格均归一化到此处。
     */
    bbt_co_async result<ObjectHandle> _InstallServicePlan(detail::ServiceAssemblyPlan plan);
    bbt_co_async result<void> _RollbackInstall(const std::vector<ObjectId>& comp_ids,
                                               const std::unordered_set<ObjectId>& installed_components,
                                               const ObjectId& service_id,
                                               bool service_installed,
                                               bbt::co::Deadline deadline);
    class ComponentClosePass;
    class ServiceCloseBatch;
    bbt_co_async result<void> _StopServicePhase(const ObjectId& id, bbt::co::Deadline deadline,
                                                bool uninstall, bool retain,
                                                bool record_pending_on_busy,
                                                ServiceCloseBatch& batch);
    bbt_co_async result<void> _FinishServicePhase(const ObjectId& id, bbt::co::Deadline deadline,
                                                  const char* operation, ObjectState incomplete_state,
                                                  std::optional<Error> owned_failure = std::nullopt);
    bbt_co_async result<void> _CloseService(const ObjectId& id, bbt::co::Deadline deadline,
                                            bool uninstall);
    result<ObjectHandle> _FindServiceImpl(std::string_view name, const std::type_info* type) const;

    template <class T, class Base>
    static result<Base*> _ConstructConfigured(detail::ConstructKey key, const detail::ConfigParser& parser, std::any config);

    template <class T, class Base, class Spec>
    static result<detail::RegisteredType> _MakeType(std::string type_key, Spec spec);

    result<std::shared_ptr<CoComponent>> _GetServiceComponentImpl(
        const ObjectHandle& service, const std::type_info& ctype, std::string_view role) const;
    result<ObjectHandle> _FindServiceComponentImpl(
        const ObjectHandle& service, const std::type_info* ctype, std::string_view role) const;

    struct StartProgress {
        std::vector<ObjectId> started;
        std::optional<Error> dependency_error;
    };
    bbt_co_async result<void> _StartServiceSubtree(const ObjectHandle& service, bbt::co::Deadline deadline,
                                                   bool* dependency_rejected = nullptr);
    bbt_co_async result<void> _RollbackServiceSubtreeStart(
        const ObjectId& service_id,
        const std::vector<ObjectId>& started_components,
        const ObjectId& failing_id,
        bool failing_entered_start,
        const Error& start_err,
        bbt::co::Deadline deadline,
        detail::ObserverEvents deferred_events = {});
    bbt_co_async result<void> _StartObject(const ObjectHandle& handle, bbt::co::Deadline deadline,
                                           bool* dependency_rejected = nullptr,
                                           bool* entered_start = nullptr,
                                           detail::ObserverEvents* deferred_failure_events = nullptr);
    bbt_co_async result<ObjectKind> _BeginObjectStart(const ObjectHandle& handle, bbt::co::Deadline deadline,
                                                      bool& acquired, bool* dependency_rejected);
    bbt_co_async result<void> _FinishObjectStart(const ObjectHandle& handle, bbt::co::Deadline deadline,
                                                 ObjectKind kind, result<void> outcome,
                                                 detail::ObserverEvents* deferred_failure_events = nullptr);
    std::vector<ObjectHandle> _SnapshotStartBatch();
    bbt_co_async result<void> _StartBatch(bbt::co::Deadline deadline, StartProgress& startup);
    void _RecordLifecycleFailure(const ObjectId& id, std::uint64_t generation,
                                 const char* operation, const char* phase, const Error& error);

    /**
     * 启动失败回退：对已启动对象（组件/服务）按逆序执行完整收口
     * （OnStop → OnUninstall → 销毁），不销毁失败对象与
     * 未启动对象；各步独立推进，失败只记 LifecycleFailure 不中断回退。
     */
    bbt_co_async void _RollbackStart(const std::vector<ObjectId>& started,
                                     bbt::co::Deadline deadline) noexcept;
    bbt_co_async result<void> _StopImpl(const LifecycleOptions& life);

    /**
     * run 前校验的对应物：listen/限额/身份/静态路由在启动网络宿主前校验，
     * 任何失败都在启动任何组件回退之前返回。
     */
    result<void> _ValidateNetworkConfig() const;
    bbt_co_async result<std::shared_ptr<bbt::infra::net::ISource>>
    _BorrowNetworkSourceForComponent(const ObjectHandle& subject);
    bbt_co_async result<std::shared_ptr<bbt::infra::net::ISource>>
    _BorrowNetworkSource(bbt::co::Deadline deadline);
    bool _NeedsNetwork() const noexcept;
    result<void> _PublishDispatch();
    result<void> _PublishHttp(const std::optional<ObjectId>& publish_service_id = std::nullopt);
    bbt_co_async result<void> _StartNetworkPhase(bbt::co::Deadline deadline);
    result<void> _PublishServiceLocked(const ObjectId& id, InboundDispatcher& dispatcher);
    result<void> _ValidateRoleTypeLocked(const CoServiceBase& service, const TypeInfo* type_info,
                                         std::string_view role, const std::type_info& type) const;
    bbt_co_async bool _CloseNetwork(bbt::co::Deadline deadline, Error reason);

    /**
     * 入站分发入口（机器面）：由宿主 RPC 接纳回调在
     * 受管协程内调用；未启动/已收束 → err(RuntimeUnavailable)。
     * 业务不直接调用本入口。
     */
    bbt_co_async result<bbt::infra::rpc::Response> dispatch_inbound(
        const bbt::infra::rpc::Request& request);

    /**
     * 上下文校验：Co 入口在非协程上下文 /
     * 生命周期 hook 执行中同协程再调生命周期入口 → InvalidContext。
     */
    result<void> _CheckCoContext() const;

    /**
     * Stop 逆序收口：按安装逆序停止服务，并按依赖逆拓扑停止各服务的私有组件。
     * 各分支独立推进，失败记 LifecycleFailure 并继续。
     */
    bbt_co_async void _StopAll(bbt::co::Deadline deadline);

    bbt_co_async result<void> _DestroyComponent(const ObjectId& id,
                                                bbt::co::Deadline deadline, bool uninstall = false, bool retain = false,
                                                const ObjectId* cascade_owner_id = nullptr,
                                                bool record_pending_on_busy = false,
                                                detail::ObserverEvents* deferred_events = nullptr);
    bbt_co_async result<void> _DrainObject(const ObjectId& id, bbt::co::Deadline deadline,
                                           const char* operation, ObjectState incomplete,
                                           detail::ObserverEvents* deferred_events = nullptr);
    bbt_co_async void _FinishStop(const ObjectId& id, bbt::co::Deadline deadline);

    /**
     * 记录清理失败的原因，标记未完成并结束本次操作。
     */
    bbt_co_async void _AbortDestroy(const ObjectId& id, const char* operation,
                                    const char* phase, const Error& err,
                                    ObjectState incomplete_state,
                                    detail::ObserverEvents* deferred_events = nullptr) noexcept;

    result<void> _RegisterAppObject();
    void _SetAppStateLocked(AppState state) noexcept;
    void _SetAppState(AppState state) noexcept;

    /**
     * owner 校验已移除：所有组件均随所属 Service 装配与校验。
     */
    std::string _FindDependencyCycleLocked(const ObjectId& subject_id,
                                           const ObjectId& target_id) const;

    const AppOptions m_options;
    const bbt::co::CoObjectInfo m_object_info;
    std::shared_ptr<detail::Registry> m_registry;
    std::atomic<AppState> m_state{AppState::Created};

    struct NetworkState;
    std::unique_ptr<NetworkState> m_net;
    std::atomic_bool m_lifecycle_active{false};
    ObjectHandle m_self;

    /**
     * 请求只置持久 flag 并通知单一 Co waiter，不执行 Stop。
     */
    struct ShutdownSignal;
    const std::shared_ptr<ShutdownSignal> m_shutdown;

    /**
     * 生命周期 hook 当前执行协程 id（0=无）：hook 内同协程再调生命周期
     * 入口据此判自等待 → InvalidContext。非协程上下文恒 0。
     */
    std::shared_ptr<std::atomic<std::uint64_t>> m_hook_co =
        std::make_shared<std::atomic<std::uint64_t>>(0);
};

}

#include <bbt/framework/__TCoApp.hpp>
