#pragma once

/**
 * @file Registry.hpp
 * @brief framework 受管对象注册表的内部机器面契约。
 *
 * 单一 Registry 实体统一簿记 Service/Actor/Component；每条目强持有对象，
 * 并记录 generation、状态与 binding。观察者注册和在途 lease 单独保存在
 * Registry 的 observer 表中。业务不可构造、不可 delete 受管对象，唯一
 * 创建/销毁路径是 Registry 的类型化入口（ConstructKey + protected/private
 * 析构 + Registry 友元）。
 *
 * 线程纪律：条目字段与 observer 表均在 m_mtx 下读写；用户 hook
 * （OnInstall/OnStart/OnStop/OnUninstall/OnCreate/OnDestroy/OnBindingChanged）
 * 与观察者回调在锁外执行——状态推进/回调快照在锁内形成，业务回调在锁外
 * 调用，锁内不等待业务。同一对象一次只允许一个进行中的控制面操作
 * （op_in_progress 互斥），并发 Install/Start/Stop/Uninstall/Unbind 冲突返回 Busy。
 */

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <type_traits>
#include <typeinfo>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include <bbt/coroutine/sync/CoWaiter.hpp>
#include <bbt/coroutine/sync/WaitTypes.hpp>
#include <bbt/coroutine/syntax/Async.hpp>

#include <bbt/framework/Address.hpp>
#include <bbt/framework/Object.hpp>
#include <bbt/framework/Result.hpp>
#include <bbt/framework/Stats.hpp>

#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
#include <bbt/framework/internal/DiagHooks.hpp>
#endif

namespace bbt::infra::net {
class ISource;
}

namespace bbt::framework {

class CoServiceBase;
class CoComponent;
class CoActor;
class CoApp;
class RpcMethodTable;

namespace detail {

using ConfigParser = std::function<result<std::any>(std::string_view)>;

struct RegisteredType {
    TypeInfo info;
    const std::type_info* cpp_type;
    ConfigParser parse;
    result<CoComponent*> (*make_component)(ConstructKey, const ConfigParser&, std::any) = nullptr;
    void (*delete_component)(CoComponent*) = nullptr;
    result<CoServiceBase*> (*make_service)(ConstructKey, const ConfigParser&, std::any) = nullptr;
    void (*delete_service)(CoServiceBase*) = nullptr;
    RpcMethodTable (*build_methods)() = nullptr;
};

/**
 * @brief 一条组件绑定的簿记：谁绑了、代际、是否还接受新借用。
 *
 * 条目存在且 `retiring` 为 false 时允许新借用通过绑定级校验；为 true 时
 * 拒绝新借用，保留条目供本绑定的旧借用归还。条目移除后该代绑定失效。
 */
struct Binding {
    ObjectId subject_id;
    std::uint64_t generation = 0;
    std::string slot;
    bool retiring = false;
    bool drain_requested = false;
    /**
     * 本 binding 的在途借用数（Unbind 只等自身）
     */
    std::size_t borrows = 0;

    /* 组件封门后，旧代不再可借，但关闭顺序仍依赖这条边。 */
    bool cleanup_dependency = false;
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
    diagnostics::detail::RelationToken diag_token{};
#endif
};

/**
 * @brief 一个受管对象的全部簿记。
 *
 * 对象本体经 `shared_ptr<void>` + 类型化 deleter 强持有。
 * 状态推进、绑定边与在途 lifecycle hook 计数在此记录中，
 * 读写受 Registry 的 `m_mtx` 保护。观察者记录及其在途回调计数单独保存在
 * Registry 的 observer 表中，同样由 `m_mtx` 保护。
 */
struct RegistryEntry {
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
    RegistryEntry() : m_diag_flag(0) {}

private:
    [[maybe_unused]] std::uint8_t m_diag_flag : 1;

public:
#endif
    ObjectId id;
    std::uint64_t generation = 0;
    ObjectKind kind = ObjectKind::Service;
    /**
     * Service：service name；Actor：actor type；Component：静态类型名
     */
    std::string type_name;
    /**
     * 逻辑名（service/component name；actor key）
     */
    std::string name;
    ComponentScope scope = ComponentScope::App;
    /**
     * Service/Actor scope 组件的宿主 id
     */
    ObjectId owner_id;
    ObjectState state = ObjectState::Created;
    std::optional<ObjectError> last_error;
    /**
     * 状态事件序号
     */
    std::uint64_t revision = 0;

    /**
     * 强持有（类型化 deleter）
     */
    std::shared_ptr<void> object;
    const std::type_info* object_type = nullptr;
    std::shared_ptr<const RegisteredType> registered_type;
    bool cascade_lifecycle = false;

    /**
     * 绑定与旧 Borrow 的计数独立于普通 shared_ptr。
     */
    std::vector<Binding> bindings;
    std::size_t component_borrows = 0;

    /* 入站执行租约是 hooks_in_flight 的子集，共用收口门。 */
    std::size_t exec_leases = 0;

    /**
     * 生命周期 hook、绑定通知和入站执行共用在途计数。
     * 超时不预扣，收口须等真实终态。
     */
    std::size_t hooks_in_flight = 0;

    std::size_t managed_tasks_in_flight = 0;
    std::shared_ptr<StopSignal> stop_signal;

    /* 仅在组件 OnStart 窗口内发放拨号源，复用调用方的绝对期限。 */
    std::optional<bbt::co::Deadline> component_start_deadline;

    /* 收口重试跳过已完成的 hook，包括等待超时后才成功的 OnStop。 */
    bool stop_hook_done = false;
    bool uninstall_hook_done = false;
    /**
     * 协程侧的「在途 hook 归零」等待位：宿主路径等 m_cv，Co* 入口不能
     * 在 worker 上 std::cv 阻塞，改在本 waiter 上挂起；任务体结束经
     * NoteHookSettled 在计数归零时 Notify。懒创建（仅协程等待时分配）。
     */
    std::shared_ptr<bbt::co::sync::CoWaiter> hook_settled_waiter;

    /**
     * 控制面互斥
     */
    bool op_in_progress = false;
    /**
     * 拒新 borrow/新 dispatch
     */
    bool gate_closed = false;
    /**
     * 诊断：收口相位
     */
    std::string destroy_phase;
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
    diagnostics::detail::RelationToken diag_token;
#endif
};

/**
 * @brief 一条观察者注册：谁在看哪个对象，以及它的在途回调租约。
 *
 * 状态变更先生成待派发事件快照；真正派发时在 `m_mtx` 下复查 active 并
 * 增加 `in_flight`，再于锁外调用回调。Revoke 在同一把锁下标记 inactive，
 * 并等待已取得 lease 的回调归零后移除注册记录。待派发快照只存 token id。
 */
struct ObserverRecord {
    std::uint64_t id = 0;
    ObjectId observer_id;
    std::uint64_t observer_generation = 0;
    ObjectId target_id;
    std::uint64_t target_generation = 0;
    ObjectObserver callback;
    bool active = true;
    /**
     * 在途 callback lease：DispatchEvents 在锁内 ++、回调归还后 --。
     * 「查 active + ++in_flight」与 Revoke 的「标 inactive + 等归零 +
     * 抹除」同受 m_mtx 串行化，无锁外窗口；回调执行期记录不可抹除。
     */
    std::size_t in_flight = 0;
};

using ObserverEvents = std::vector<std::pair<std::uint64_t, ObjectStateEvent>>;

/**
 * @brief 组件借用租约：析构时把 borrow 计数归还 Registry 并唤醒等待者。
 *
 * `ComponentBorrow<C>` 以 `shared_ptr<void>` 持有本租约。`BindingLease` 自身
 * 持有组件对象版本的 owner，并在析构时按 (component, subject, generation)
 * 归还 Registry 的 borrow 计数；借用存在期间对象版本存活，租约不保活 Registry。
 */
struct BindingLease {
    std::weak_ptr<Registry> reg_w;
    /**
     * borrow 持有实际对象版本，不保活 Registry。
     */
    std::shared_ptr<void> owner;
    ObjectId component_id;
    ObjectId subject_id;
    std::uint64_t binding_generation = 0;
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
    diagnostics::detail::RelationToken diag_token;
#endif
    ~BindingLease();
};

/**
 * @brief 受管对象注册表：Service/Actor/Component 的唯一创建、销毁与借用台账。
 *
 * 业务不能构造也不能 delete 受管对象——唯一入口是这里的类型化方法（配合
 * `ConstructKey`、protected/private 析构与 Registry 友元）。
 *
 * 条目字段与 observer 表均在 `m_mtx` 下读写。用户 hook 与观察者回调在锁外
 * 执行；状态推进和事件快照在锁内完成，锁内不等待业务。同一对象一次只允许
 * 一个进行中的控制面操作（`op_in_progress`）。
 */
class Registry : public std::enable_shared_from_this<Registry> {
public:
    /**
     * @brief 容量与预算上限；额度为 0 时不接纳对应资源。
     */
    struct Limits {
        std::size_t max_objects = 0;
        std::size_t max_bindings = 0;
        std::size_t max_observers = 0;
        std::size_t max_tasks = 0;
        std::chrono::milliseconds lifecycle_budget{0};
        std::chrono::milliseconds shutdown_budget{0};
    };

    explicit Registry(Limits limits) : m_limits(limits) {}
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
    ~Registry();
#else
    ~Registry() = default;
#endif
    Registry(const Registry&) = delete;
    Registry& operator=(const Registry&) = delete;

    const Limits& GetLimits() const noexcept { return m_limits; }
    bbt::co::Deadline DefaultDeadline() const {
        return std::chrono::steady_clock::now() + m_limits.lifecycle_budget;
    }
    bbt::co::Deadline ResolveDeadline(
        const LifecycleOptions& life) const {
        if (auto d = life.RawDeadline())
            return *d;
        return DefaultDeadline();
    }
    /**
     * 关闭收口的单轮总期限：显式 SetDeadline 优先使用，未显式设置时回填
     * shutdown_budget（而非 lifecycle_budget——后者服务普通生命周期步）。
     * 返回的是本轮唯一绝对 deadline，同一轮收口的各子步骤共享它、不得
     * 各自重置为新窗口。
     */
    bbt::co::Deadline ResolveShutdownDeadline(
        const LifecycleOptions& life) const {
        if (auto d = life.RawDeadline())
            return *d;
        return std::chrono::steady_clock::now() + m_limits.shutdown_budget;
    }
    bbt::co::Deadline DeadlineFromNow() const {
        return DefaultDeadline();
    }

    std::mutex& Mutex() noexcept { return m_mtx; }
    /**
     * hook 完成通知：hook 任务结束（正常或异常终态）时唤醒所有等待者
     * （borrow 归零通知共用 m_cv）。调用方已持 m_mtx 时经本方法等待：
     * 谓词在锁内复查，超时返回 false。宿主线程专用——协程内调用会阻塞
     * worker（协程路径不得经此等待，用 Busy 语义）。
     */
    template <class Pred>
    bool MutexCvWait(std::unique_lock<std::mutex>& lk,
                     bbt::co::Deadline deadline, Pred&& pred);

    /**
     * 锁内稳定迭代：返回全部条目的 ObjectId（指针/引用会随 erase 失效，
     * 跨锁使用只拿 id）。
     */
    std::vector<ObjectId> ListIdsLocked() const;
    /**
     * 按 kind+state 过滤的 id 列表（锁内快照）。
     */
    std::vector<ObjectId> ListIdsLocked(ObjectKind kind,
                                        ObjectState state) const;
    /**
     * 按 kind 过滤的 id 列表（不筛选 state）。
     */
    std::vector<ObjectId> ListIdsByKindLocked(ObjectKind kind) const;

    /**
     * ---- 条目生命周期（子类模板调用）----
     * 锁内登记新条目（id/generation 由 Registry 分配）。object 必须先构造
     * 完成（含类型化 deleter）；entry 初始状态 Installing（Actor 由调用方
     * 自行覆写语义）。
     */
    result<RegistryEntry*> CreateEntryLocked(
        ObjectKind kind, std::string type_name, std::string name,
        ComponentScope scope, ObjectId owner_id,
        const std::type_info& object_type, const std::shared_ptr<void>& object,
        bool cascade_lifecycle = false);

    result<TypeId> RegisterType(RegisteredType type);
    result<std::shared_ptr<const RegisteredType>> GetType(std::string_view key) const;
    result<std::shared_ptr<const RegisteredType>> GetType(TypeId id) const;
    std::shared_ptr<const RegisteredType> FindCppTypeLocked(const std::type_info& type) const;

    RegistryEntry* FindEntryLocked(std::string_view id);
    const RegistryEntry* FindEntryLocked(std::string_view id) const;
    /**
     * Service/Actor：按 (kind, type_name, name) 查；Component 按
     * (scope, owner_id, type, name) 查。
     */
    RegistryEntry* FindComponentLocked(ComponentScope scope,
                                       const ObjectId& owner_id,
                                       const std::type_info& type,
                                       std::string_view name);
    RegistryEntry* FindActorLocked(const std::string& type,
                                   const std::string& key);
    RegistryEntry* FindServiceLocked(std::string_view name);
    result<RegistryEntry*> FindUntypedComponentLocked(ComponentScope scope,
                                                      const ObjectId& owner_id,
                                                      std::string_view name);
    result<RegistryEntry*> ResolveHandleLocked(const ObjectHandle& handle);

    /**
     * 统一状态推进（锁内）：记录 revision/last_error 并收集目标观察者回调
     * 快照；返回待派发事件列表（锁外由 DispatchEvents 执行）。
     */
    ObserverEvents
    SetStateLocked(RegistryEntry& e, ObjectState s,
                   std::optional<ObjectError> err = std::nullopt);
    /**
     * 等价便捷形：按 id 查条目并 SetStateLocked；未找到时返回空。
     */
    ObserverEvents
    SetStateAndGetEvents(const ObjectId& id, ObjectState s,
                         std::optional<ObjectError> err = std::nullopt);
    void DispatchEvents(
        ObserverEvents events);

    /**
     * 控制面互斥：进入/退出一个对象的进行中的转换；进行中返回 Busy。
     */
    bool BeginOpLocked(RegistryEntry& e);
    void EndOpLocked(RegistryEntry& e);

    /**
     * ---- 观察 ----
     */
    result<ObserverToken> Observe(const ObjectHandle& observer,
                                  const ObjectHandle& target,
                                  ObjectObserver callback);
    /**
     * 逻辑撤销：标记 active=false，并阻塞至已取得 callback lease 的回调归零
     * 后抹除注册记录；尚未派发的事件快照会被跳过。
     */
    void RevokeObserver(std::uint64_t token_id) noexcept;
    bool ObserverActive(std::uint64_t token_id) const noexcept;
    /**
     * observer 对象卸载时撤销其全部 token。Locked 版供已持锁路径调用：
     * 只标记 inactive；调用方解锁后继续排空。
     */
    void RevokeObserversOfLocked(std::string_view observer_id);
    result<void> DrainObserversOf(const ObjectId& observer_id, bbt::co::Deadline deadline);
    /**
     * 排空并抹除指定对象的 inactive observer 记录（等其 in_flight 归零；
     * 调用方不得持 m_mtx）。已取得 lease 的回调在返回前完成；尚未派发的
     * 事件快照会被跳过。
     */
    void DrainInactiveObserversOf(const ObjectId& observer_id) noexcept;

    /**
     * ---- handle 观察面 ----
     * 句柄是否属于本 Registry（跨 App/Registry 句柄拒绝，不查对象是否存在）。
     */
    bool OwnsHandle(const ObjectHandle& h) const noexcept;
    result<ObjectInfo> Info(const ObjectHandle& h) const;
    bool HandleValid(const ObjectHandle& h) const noexcept;
    result<MailBox> MailBoxOf(const ObjectHandle& h) const;
    /**
     * Service/Actor 地址：Service → AppObjectAddress::Service(name)；
     * Actor → AppObjectAddress::Actor(type, key)。Component/App → InvalidArgument。
     */
    static result<AppObjectAddress> AddressOf(const RegistryEntry& e);

    /**
     * ---- 组件 binding / borrow ----
     * subject_id 为绑定发起方（Service/Actor/其他组件的 id；App scope 由
     * CoApp 直接绑定给 service 时 subject 为 service id）。subject_entry
     * 在同一临界区提供 subject gate 判定——已封口或销毁
     * 的 subject 不得再接纳新 binding（销毁只擦除 retiring 边，新增
     * active 边会留下指向已销毁 subject 的悬挂关系）。
     */
    std::pair<RegistryEntry*, Binding*> FindBindingLocked(
        const ObjectId& subject_id, const std::type_info* type,
        std::string_view slot, const ComponentOptions* placement = nullptr,
        bool pending_drain = false);
    const DependencySpec* FindDependencyLocked(const RegistryEntry& subject, std::string_view role) const;
    result<void> ValidateActivationLocked(const RegistryEntry& subject);
    ComponentBindingSnapshot SnapshotBindingLocked(const RegistryEntry& target,
                                                   std::uint64_t generation);
    result<std::uint64_t> BindLocked(RegistryEntry& target,
                                     const RegistryEntry& subject,
                                     std::string_view slot, RegistryEntry* previous,
                                     Binding* previous_binding);
    void RetireBindingLocked(RegistryEntry& target, Binding& binding, bool drain);
    void RetireSubjectBindingsLocked(const ObjectId& subject_id);
    void RetireTargetBindingsLocked(RegistryEntry& target);
    result<void> DrainSubjectBorrows(const ObjectId& subject_id,
                                     bbt::co::Deadline deadline);
    void ReleaseBorrow(const ObjectId& component_id,
                       const ObjectId& subject_id,
                       std::uint64_t binding_generation) noexcept;
    result<void> WaitBorrowsDrained(std::string_view component_id,
                                    bbt::co::Deadline deadline);
    result<void> WaitBindingDrained(const ObjectId& component_id,
                                    const ObjectId& subject_id,
                                    std::uint64_t binding_generation,
                                    bbt::co::Deadline deadline);
    bool EraseBindingLocked(RegistryEntry& target,
                            const ObjectId& subject_id, std::uint64_t generation);

    result<void> SpawnTask(const ObjectHandle& handle, std::string_view name,
                           std::function<void(ObjectStopToken)> task);
    void RequestObjectTaskStop(const ObjectId& id);
    void RequestAllTaskStops();
    result<void> DrainManagedTasks(const ObjectId& id, bbt::co::Deadline deadline);
    bool IsManagedTaskExecution();

    /**
     * ---- hook 执行簿记（锁内）----
     * 有 hook 在受管协程中尚未到达真实终态（超时只结束等待，不预扣）。
     */
    bool HookInFlightLocked(const RegistryEntry& e) const noexcept {
        return e.hooks_in_flight > 0;
    }
    /**
     * 协程等待位（懒创建）：Co* 入口遇前序在途 hook 时在其上挂起至归零；
     * 宿主路径仍走 m_cv（MutexCvWait），两等待域共享同一 hooks_in_flight。
     */
    std::shared_ptr<bbt::co::sync::CoWaiter>
    HookSettledWaiterLocked(RegistryEntry& e) {
        if (!e.hook_settled_waiter)
            e.hook_settled_waiter = bbt::co::sync::CoWaiter::Create();
        return e.hook_settled_waiter;
    }

    /**
     * hook 协程结束时由任务体归还：--hooks_in_flight 并唤醒等待者。
     */
    void NoteHookSettled(const ObjectId& id, bool stop_completed = false) noexcept;
    void AcquireBindingCallbackLocked(RegistryEntry& subject, std::uint64_t coroutine_id);
    void ReleaseBindingCallback(const ObjectId& id, std::uint64_t coroutine_id) noexcept;
    bool InBindingCallback(std::uint64_t coroutine_id);

    /**
     * 入站分发执行租约：与生命周期 hook 共用 hooks_in_flight 计数与
     * 收口等待（对象销毁路径经「等前序 hook 归零」自动覆盖在途分发）。
     * 条目不存在或 gate 已封（销毁中）→ false，调用方按 Closed 拒绝。
     */
    bool AcquireDispatchLease(const ObjectId& id);
    bool CanDispatch(const ObjectId& id);

    /**
     * 归还成功取得的分发租约，同时释放共用的在途责任。
     */
    void ReleaseDispatchLease(const ObjectId& id) noexcept;

    /**
     * 以当前执行协程判定是否正在执行入站业务；非协程上下文恒 false。
     */
    bool IsInboundExecution() const noexcept;

    /**
     * 句柄所属 Registry（weak 指针已失效时返回空）。
     */
    static std::shared_ptr<Registry> FromObjectHandle(const ObjectHandle& handle) noexcept;

    void SetNetworkOwner(const std::shared_ptr<CoApp>& app) { m_network_owner = app; }
    bbt_co_async result<std::shared_ptr<bbt::infra::net::ISource>> BorrowNetworkSource(const ObjectHandle& subject);

    /**
     * 入站业务执行 RAII：构造时在当前协程登记，析构时注销并释放 Registry
     * 强引用。registry 为空或当前不在协程上下文时登记为空操作。
     */
    class InboundExecutionGuard {
    public:
        explicit InboundExecutionGuard(std::shared_ptr<Registry> registry);
        ~InboundExecutionGuard() noexcept;
        InboundExecutionGuard(const InboundExecutionGuard&) = delete;
        InboundExecutionGuard& operator=(const InboundExecutionGuard&) = delete;

    private:
        std::shared_ptr<Registry> m_registry;
        std::uint64_t m_coroutine_id = 0;
    };

    /**
     * ---- 组件依赖拓扑（锁内计算，返回 id 顺序）----
     * 依赖边：binding.subject 是 Component 且 target 是本组件条目
     * （subject → target 读作 subject 依赖 target）。
     * 启动序：依赖先于使用者（DFS 后序，稳定按登记顺序）。
     * 环在 Bind 期拒绝；若仍残留（防御），环内节点按登记顺序附尾并返回
     * had_cycle=true。
     */
    using ComponentDependencies = std::unordered_map<ObjectId, std::vector<ObjectId>>;
    ComponentDependencies ComponentDependenciesLocked() const;
    std::vector<ObjectId> ComponentStartOrderLocked(const ComponentDependencies& deps, bool* had_cycle = nullptr) const;
    void ReleaseCleanupDependenciesLocked(const ObjectId& subject_id);

    /**
     * ---- Uninstall ----
     * 封 gate → 标 destroying/op → 供调用方随后锁外跑 OnStop/OnUninstall。
     * 组件仍有 active binding 或关闭顺序依赖 → Busy。
     */
    result<RegistryEntry*> BeginDestroyLocked(std::string_view id);
    /**
     * 从表中移除并发布 Destroyed；返回 (object, events)：object 由调用方
     * 锁外释放（业务析构不得在锁内执行），events 锁外派发。
     */
    std::pair<std::shared_ptr<void>,
              ObserverEvents>
    FinishDestroyLocked(RegistryEntry& e);

    /**
     * ---- 诊断 ----
     */
    std::vector<CleanupInfo> PendingCleanup() const;
    void RecordFailure(LifecycleFailure f);
    std::vector<LifecycleFailure> Failures() const;
    RegistryStats Stats() const noexcept;

    /**
     * ---- 子类使用的工具 ----
     */
    std::size_t CountObjectsLocked() const { return m_entries.size(); }
    std::size_t CountBindingsLocked() const;
    RegistryEntry* FindByTypeNameLocked(ObjectKind kind,
                                        std::string_view type_name);
    ObjectHandle MakeHandleLocked(const RegistryEntry& e);
    /**
     * 派发事件快照（按 id 查条目并 SetStateLocked→解锁由调用方
     * DispatchEvents 的二合一便捷形；内部先取快照再立即派发）。
     */
    void SetStateAndDispatch(const ObjectId& id, ObjectState s,
                             std::optional<ObjectError> err = std::nullopt);

    /**
     * 类型化构造/销毁：业务受管类（构造/析构 protected/private）把本类
     * 声明为 friend 后，此处成为唯一合法 new/delete 点。CoApp 的
     * Install 模板把原始调用转发到这两个静态成员，不在业务上下文
     * 直接 new/delete。
     * DeleteManaged 接受静态类型指针：受管对象的 owner 是
     * 「静态类型指针 + 本 deleter」的 shared_ptr，从该指针删除派生
     * 对象与业务类型如何布局无关（不经过 void* 反向 static_cast）。
     */
    template <class T>
    static T* NewManaged(ConstructKey k);
    template <class T, class Opt>
    static T* NewManaged(ConstructKey k, Opt&& options);
    template <class T>
    static void DeleteManaged(T* p) noexcept;

private:
    /* 创建 App 时安装一次；迟到的 hook 不得反向保活 App。 */
    std::weak_ptr<CoApp> m_network_owner;

    class WaitList {
    public:
        bbt::co::WaitStatus WaitUntilReady(std::mutex& mutex,
                                           const std::shared_ptr<bbt::co::sync::CoWaiter>& waiter,
                                           const std::function<bool()>& ready,
                                           const bbt::co::WaitOptions& options);

        /**
         * 接收修改谓词状态的同一把锁，保证摘除与状态更新之间没有登记插入。
         */
        void NotifyAll(std::unique_lock<std::mutex> lock, std::condition_variable* cv = nullptr);

    private:
        std::vector<std::shared_ptr<bbt::co::sync::CoWaiter>> m_waiters;
    };

    struct ManagedTask;
    void SettleManagedTask(const ObjectId& id, std::uint64_t coroutine_id) noexcept;
    void RecordTaskFailure(const ManagedTask& lease, const char* message) noexcept;
    friend struct StopSignal;

    result<void> _WaitCoDrain(WaitList& waiters, const std::function<bool()>& ready,
                              bbt::co::Deadline deadline, const char* context);
    void _RegisterInboundExecution(std::uint64_t coroutine_id);
    void _UnregisterInboundExecution(std::uint64_t coroutine_id) noexcept;
    bool _IsInboundExecution(std::uint64_t coroutine_id) const noexcept;
    void _NoteExecutionSettled(const ObjectId& id, bool stop_completed,
                               bool dispatch_lease) noexcept;
    /**
     * observer lease 排空等待（双域）：协程内挂起在 m_observer_waiters
     * 上的 CoWaiter，native 线程走 m_cv；谓词每次均在 m_mtx 内复查。
     * 供 noexcept 撤销路径使用——协程等待无期限（撤销终态唯一），
     * 等待通道异常时降级为让出后轮询，不吞责任也不死等断言。
     */
    bool _ObserversDrainedLocked(const ObjectId& observer_id) const;
    void _EraseInactiveObserversOf(const ObjectId& observer_id);
    void _WaitObserversDone(const std::function<bool()>& done) noexcept;
    WaitList m_borrow_waiters;
    WaitList m_observer_waiters;
    WaitList m_task_waiters;
    std::size_t m_managed_tasks_in_flight = 0;
    bool m_task_admission_closed = false;
    std::unordered_set<std::uint64_t> m_task_coroutines;
    static const char* KindPrefix(ObjectKind kind) noexcept;

    Limits m_limits;
    mutable std::mutex m_mtx;

    /* 按协程而非线程辨别重入，回调允许挂起。 */
    std::unordered_set<std::uint64_t> m_binding_callback_coroutines;

    /* 入站业务执行协程计数（按协程 id，支持嵌套登记），受 m_mtx 保护。 */
    std::unordered_map<std::uint64_t, std::size_t> m_inbound_coroutines;

    /**
     * borrow/lease 归零唤醒
     */
    std::condition_variable m_cv;
    std::deque<RegistryEntry> m_entries;
    std::vector<std::shared_ptr<const RegisteredType>> m_types;
    /**
     * id → deque 下标
     */
    std::unordered_map<std::string, std::size_t> m_index;
    std::map<std::uint64_t, ObserverRecord> m_observers;
    std::uint64_t m_next_observer_id = 1;
    std::uint64_t m_next_generation = 1;
    /**
     * bounded ring
     */
    std::deque<LifecycleFailure> m_failures;
    RegistryStats m_cumulative_stats;

    friend struct BindingLease;
    friend result<std::pair<std::shared_ptr<void>, CoComponent*>> BorrowImpl(
        const ObjectHandle&, std::uint64_t);
};

/**
 * 契约命名面：三个 Registry 是同一注册表的类型化视图别名（业务
 * `friend class fw::detail::ServiceRegistry` 即 friend 本 Registry）。
 */
using ServiceRegistry = Registry;
using ActorRegistry = Registry;
using ComponentRegistry = Registry;

}
}

#include <bbt/framework/internal/__TRegistry.hpp>
