/**
 * @brief 受管对象的标识、状态、句柄和组件绑定。
 * 对象由 CoApp 的注册表持有；复制句柄不会延长对象寿命。
 */
#pragma once

#include <bbt/coroutine/object/CoRuntimeOnly.hpp>

#include <any>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <typeinfo>
#include <utility>
#include <vector>

#include <bbt/coroutine/sync/WaitTypes.hpp>
#include <bbt/coroutine/syntax/Async.hpp>

#include <bbt/infra/common/NetworkTypes.hpp>

#include <bbt/framework/AppOptions.hpp>
#include <bbt/framework/DynamicRouteTable.hpp>
#include <bbt/framework/ExecutionPolicy.hpp>
#include <bbt/framework/Result.hpp>
#include <bbt/framework/RpcPolicy.hpp>

namespace bbt::framework {

/**
 * @brief 受管对象装配根；Registry 与受管对象的唯一创建/生命周期入口。
 */
class CoApp;
/**
 * @brief 能力组件基类（Component.hpp）。
 */
class CoComponent;

namespace detail {
class Registry;
struct StopSignal;
}

/**
 * @brief 受管任务的协作停止信号，不拥有对象，不代表任务已经退出。
 */
class ObjectStopToken {
public:
    /**
     * @brief 检查本对象是否已请求任务退出。
     */
    bool IsStopRequested() const noexcept;

    /**
     * @brief 在受管协程中等待停止请求。
     * @param deadline 本次等待的绝对期限。
     * @return Completed 表示收到停止请求；到期或取消仅结束本次等待。
     */
    bbt_co_async bbt::co::WaitStatus CoWaitStop(bbt::co::Deadline deadline = bbt::co::Deadline::max()) const;

private:
    explicit ObjectStopToken(std::shared_ptr<detail::StopSignal> signal) : m_signal(std::move(signal)) {}

    std::shared_ptr<detail::StopSignal> m_signal;
    friend class detail::Registry;
};

/**
 * @brief 受管对象的稳定逻辑标识；不是指针、fd 或协程 id。
 */
using ObjectId = std::string;

/**
 * @brief 受管对象生命周期状态。
 *
 * 状态推进由 Registry 在锁内完成并向观察者派发 ObjectStateEvent；
 * InstallFailed/Failed 是可 Find 的终前状态，不是自动回滚。
 */
enum class ObjectState {
    /**
     * 已构造登记、未开始安装 hook。
     */
    Created,
    /**
     * 登记完成、OnInstall/绑定装配进行中。
     */
    Installing,

    /**
     * OnInstall 成功，尚未激活。
     */
    Installed,
    /**
     * OnStart 进行中。
     */
    Starting,

    /**
     * 已启动，可派发与访问绑定组件。
     */
    Running,

    /**
     * 已拒新，等待暂停安全点确认。
     */
    Pausing,
    /**
     * OnPause 成功，拒新。
     */
    Paused,
    /**
     * 收口进行中。
     */
    Stopping,
    /**
     * 收口完成。
     */
    Stopped,
    /**
     * OnInstall 或声明绑定失败；仍可 Find/卸载。
     */
    InstallFailed,
    /**
     * OnStart/Pause/Resume 等运行期 hook 失败。
     */
    Failed,

    /**
     * Stop 超时或仍有收口责任；允许再次 Stop 推进。
     */
    StopIncomplete,
    /**
     * 卸载进行中。
     */
    Uninstalling,

    /**
     * 卸载超时或仍有未收口责任。
     */
    UninstallIncomplete,
    /**
     * 已从 Registry 移除并销毁。
     */
    Destroyed,
    /**
     * 观察端视角：句柄 generation 已失配。
     */
    Invalidated,
    /**
     * 无证据状态。
     */
    Unknown
};

/**
 * @brief 组件归属范围：App 共享或 Service 私有。
 */
enum class ComponentScope {
    App,
    Service
};

/**
 * @brief CoApp 自身生命周期状态。
 */
enum class AppState {
    /**
     * 已构造未启动。
     */
    Created,
    /**
     * Start 进行中。
     */
    Starting,
    /**
     * 已启动，接纳安装/绑定操作。
     */
    Running,
    /**
     * Pause 成功，拒新。
     */
    Paused,
    /**
     * Stop 收口进行中。
     */
    Stopping,
    /**
     * 收口未竟（pending cleanup），可再次 Stop 推进。
     */
    StopIncomplete,
    /**
     * 收口完成；Stop 后不能 Start。
     */
    Stopped
};

/**
 * @brief 受管对象类别。
 */
enum class ObjectKind {
    App,
    Service,
    Component
};

/**
 * @brief 类型目录标识；只能在签发它的 App 中解析。
 */
struct TypeId {
    std::uint64_t value = 0;

    constexpr bool Valid() const noexcept { return value != 0; }
    constexpr bool operator==(TypeId other) const noexcept { return value == other.value; }
    constexpr bool operator!=(TypeId other) const noexcept { return !(*this == other); }
    constexpr bool operator<(TypeId other) const noexcept { return value < other.value; }
};

/**
 * @brief 使用者声明的角色；类型键和 C++ 类型同时给出时均须匹配。
 */
struct DependencySpec {
    std::string role;
    std::string type_key;
    const std::type_info* cpp_type = nullptr;
    bool required = true;
};

/**
 * @brief 目录条目的独立快照，不持有工厂或实例。
 */
struct TypeInfo {
    TypeId id;
    std::string type_key;
    ObjectKind kind = ObjectKind::Component;
    std::vector<DependencySpec> dependencies;
};

namespace detail {

template <class Spec>
struct ObjectTypeSpec {
    std::vector<DependencySpec> dependencies;

    /**
     * @brief 声明启动前必须就绪的角色。可按 C++ 类型或类型键约束目标。
     */
    template <class Dep>
    Spec& RequireRole(std::string role) {
        return AddRole({std::move(role), {}, &typeid(Dep), true});
    }

    Spec& RequireRole(std::string role, std::string type_key) {
        return AddRole({std::move(role), std::move(type_key), nullptr, true});
    }

    /**
     * @brief 声明非必需的角色；如果绑定，仍须满足类型与作用域约束。
     */
    template <class Dep>
    Spec& OptionalRole(std::string role) {
        return AddRole({std::move(role), {}, &typeid(Dep), false});
    }

    Spec& OptionalRole(std::string role, std::string type_key) {
        return AddRole({std::move(role), std::move(type_key), nullptr, false});
    }

    /**
     * @brief 为文本配置安装解析器，Options 必须精确匹配受管类型的 Options。
     * 解析器在创建方协程中、Registry 锁外运行；不得保存传入的文本视图。
     */
    template <class Options>
    Spec& SetConfigParser(std::function<result<Options>(std::string_view)> parser) {
        static_assert(!std::is_pointer_v<Options> && std::is_copy_constructible_v<Options>);
        if (parser) {
            m_parse = [parse = std::move(parser)](std::string_view text) -> result<std::any> {
                auto parsed = parse(text);
                if (!parsed)
                    return result<std::any>::err(std::move(parsed.error()));
                return result<std::any>::ok(std::any(std::in_place_type<Options>, std::move(parsed.value())));
            };
            m_config_type = &typeid(Options);
        } else {
            m_parse = {};
            m_config_type = nullptr;
        }
        return static_cast<Spec&>(*this);
    }

private:
    Spec& AddRole(DependencySpec dep) {
        dependencies.push_back(std::move(dep));
        return static_cast<Spec&>(*this);
    }

    std::function<result<std::any>(std::string_view)> m_parse;
    const std::type_info* m_config_type = nullptr;
    friend class bbt::framework::CoApp;
};

}

/**
 * @brief 组件类型的依赖声明与可选的配置解析契约。
 */
struct ComponentTypeSpec : detail::ObjectTypeSpec<ComponentTypeSpec> {};

/**
 * @brief 服务类型的依赖声明与可选的配置解析契约。
 */
struct ServiceTypeSpec : detail::ObjectTypeSpec<ServiceTypeSpec> {};

class ObjectHandle;
class ObjectInfo;
class ObserverToken;
class ObjectBase;

namespace detail {
class Registry;
struct RegistryEntry;

/**
 * @brief 受控构造钥匙（passkey）。
 *
 * 只有 Registry 与装配根 CoApp 能构造/销毁受管对象；测试要构造受管类型，
 * 同样必须经 CoApp/Registry 走正式安装路径。私有构造显式提供（非
 * `= default`），使本类不是 aggregate，业务不能以
 * `detail::ConstructKey{}` 聚合初始化绕过受控创建。
 */
class ConstructKey {
private:
    ConstructKey() {}
    friend class Registry;
    friend class ::bbt::framework::CoApp;
};

/**
 * @brief 在服务冻结绑定表中解析并校验目标组件（供入站派发使用）。
 *
 * @param service 服务对象句柄。
 * @param type 目标组件类型。
 * @param role 角色名。
 * @return 成功返回目标组件非拥有指针；服务或组件未运行或已封门返回 Closed。
 */
bbt_co_domain_only result<CoComponent*> ResolveBoundComponentForDispatch(
    const ObjectHandle& service, const std::type_info& type, std::string_view role);
}

/**
 * @brief 最后一次错误的稳定摘要（不含原始异常文本）。
 */
struct ObjectError {
    /**
     * 稳定错误码。
     */
    ErrorCode code = ErrorCode::InternalError;
    /**
     * install/start/stop/uninstall/observe 等相位。
     */
    std::string phase;
    /**
     * 已脱敏说明。
     */
    std::string message;
};

/**
 * @brief 对象身份与状态的 owning 值快照。
 *
 * ObjectHandle::Info() 的唯一返回面，不携带对象指针、引用或 shared_ptr。
 */
struct ObjectInfo {
    /**
     * 稳定逻辑 id。
     */
    ObjectId id;
    /**
     * 对象代；句柄失配即失效。
     */
    std::uint64_t generation = 0;
    /**
     * 对象类别。
     */
    ObjectKind kind = ObjectKind::App;

    /* 服务或组件的类型名。 */
    std::string type_name;

    /* 服务或组件的实例名。 */
    std::string name;
    /**
     * 组件归属范围。
     */
    ComponentScope scope = ComponentScope::App;

    /* Service scope 组件的宿主 id；其余为空。 */
    ObjectId owner_id;
    /**
     * 观察时刻状态。
     */
    ObjectState state = ObjectState::Unknown;
    /**
     * 最近一次错误摘要。
     */
    std::optional<ObjectError> last_error;
    /**
     * 快照时间。
     */
    std::chrono::system_clock::time_point observed_at;
};

/**
 * @brief 观察事件类别：区分生命周期状态变更与组件轻量重载通知。
 */
enum class ObjectEventKind {
    StateChanged,
    Reloaded
};

/**
 * @brief 对象状态与重载事件（owning 值），Observe 回调的唯一载荷。
 *
 * Reloaded 事件在对象处于 Running 且未封门时原子生成（revision 递增、state 保持 Running），
 * 与 StateChanged 共用相同的锁外异步派发模型。
 */
struct ObjectStateEvent {
    /**
     * 事件对象 id。
     */
    ObjectId id;
    /**
     * 对象代。
     */
    std::uint64_t generation = 0;

    /* 新状态（Reloaded 事件保持 Running）。 */
    ObjectState state = ObjectState::Unknown;
    /**
     * 每对象单调递增事件序号。
     */
    std::uint64_t revision = 0;
    /**
     * 事件时间。
     */
    std::chrono::system_clock::time_point observed_at;

    /* 错误码和相位，不包含自由文本。 */
    std::optional<ObjectError> error;

    /* 事件类别。 */
    ObjectEventKind kind = ObjectEventKind::StateChanged;
};

/**
 * @brief 状态观察者回调签名；在锁外执行，抛异常被框架计数。
 */
using ObjectObserver = std::function<void(const ObjectStateEvent&)>;

/**
 * @brief 非拥有对象句柄。
 *
 * @par 职责
 * 携带 Registry 弱引用、id 和 generation，供查找与观察实例。
 *
 * @par 不负责
 * 不持有对象所有权；对象由 Registry 强持有并最终归 CoApp。
 * IsValid 只表示「对象仍登记且 generation 未变」，是观察值，不能据此随后
 * 解引用。控制面需通过 CoApp::GetComponent 取得强引用，服务/组件内部通过
 * GetComponent 从冻结绑定表直接取得组件指针。
 */
class ObjectHandle {
public:
    ObjectHandle() = default;

    /**
     * @brief 对象稳定逻辑 id。
     */
    const ObjectId& Id() const noexcept { return m_id; }
    /**
     * @brief 对象代。
     */
    std::uint64_t Generation() const noexcept { return m_generation; }
    /**
     * @brief 对象是否仍登记且 generation 未变（观察值，不代表可解引用）。
     * @return 有效返回 true；Registry 已关闭或对象失效返回 false。
     */
    bool IsValid() const noexcept;
    /**
     * @brief 取对象身份与状态快照；Registry 关闭返回 Closed。
     */
    result<ObjectInfo> Info() const;

    /**
     * @brief 对象类别。
     */
    ObjectKind Kind() const noexcept { return m_kind; }

private:
    ObjectHandle(std::weak_ptr<detail::Registry> reg, ObjectId id,
                 std::uint64_t generation, ObjectKind kind)
        : m_reg(std::move(reg)), m_id(std::move(id)), m_generation(generation), m_kind(kind) {}

    std::weak_ptr<detail::Registry> m_reg;
    ObjectId m_id;
    std::uint64_t m_generation = 0;
    ObjectKind m_kind = ObjectKind::App;

    friend class detail::Registry;
    friend class ObjectBase;
    friend class CoApp;
};

/**
 * @brief 观察订阅 token。
 *
 * 析构和移动赋值只逻辑撤销，不等待在途回调。需要确认排空时显式调用 CoRevoke。
 */
class ObserverToken : public bbt::co::CoRuntimeOnly {
public:
    ObserverToken() = default;
    ObserverToken(ObserverToken&& o) noexcept
        : m_reg(std::move(o.m_reg)), m_id(o.m_id) { o.m_id = 0; }
    ObserverToken& operator=(ObserverToken&& o) noexcept {
        if (this != &o) {
            Revoke();
            m_reg = std::move(o.m_reg);
            m_id = o.m_id;
            o.m_id = 0;
        }
        return *this;
    }
    ~ObserverToken() noexcept { Revoke(); }

    ObserverToken(const ObserverToken&) = delete;
    ObserverToken& operator=(const ObserverToken&) = delete;

    /**
     * @brief 停止派发新回调，不挂起、不等待在途回调；可从回调本身调用。
     */
    void Revoke() noexcept;

    /**
     * @brief 逻辑撤销并等已接纳的回调退出，直到同一绝对 deadline。
     *
     * 超时不恢复订阅；保留本 token 即可再次等待。域外或从本订阅的在途回调
     * 调用返回 InvalidContext，不撤销订阅。
     */
    bbt_co_async result<void> CoRevoke(bbt::co::Deadline deadline = bbt::co::Deadline::max());
    /**
     * @brief 订阅是否仍生效（Revoke 或 observer/target 卸载后为 false）。
     */
    bool IsActive() const noexcept;

private:
    ObserverToken(std::weak_ptr<detail::Registry> reg, std::uint64_t id)
        : m_reg(std::move(reg)), m_id(id) {}

    std::weak_ptr<detail::Registry> m_reg;
    std::uint64_t m_id = 0;

    friend class detail::Registry;
};

/**
 * @brief 生命周期操作的时限选项。
 *
 * 未显式设置 deadline 时由 App 的 lifecycle budget 回填。
 */
class LifecycleOptions {
public:
    /**
     * @brief 设置操作期限。
     */
    LifecycleOptions& SetDeadline(bbt::co::Deadline d) {
        m_deadline = d;
        return *this;
    }
    /**
     * @brief 已设 deadline 或 Deadline::max()。
     *
     * 调用方需要区分「未设」时用 RawDeadline()（Registry/CoApp 据此回填
     * App lifecycle budget）。
     */
    bbt::co::Deadline Deadline() const noexcept {
        return m_deadline.value_or(bbt::co::Deadline::max());
    }
    /**
     * @brief 未显式设置时返回空。
     */
    std::optional<bbt::co::Deadline> RawDeadline() const noexcept {
        return m_deadline;
    }

private:
    std::optional<bbt::co::Deadline> m_deadline;
};

/**
 * @brief 组件归属选项：scope 与（Service scope 必需的）owner。
 */
class ComponentOptions {
public:
    /**
     * @brief 设置归属范围（默认 App）。
     */
    ComponentOptions& SetScope(ComponentScope s) {
        m_scope = s;
        return *this;
    }

    /**
     * @brief 设置宿主对象（Service scope 必须；App scope 禁止）。
     */
    ComponentOptions& SetOwner(ObjectHandle owner) {
        m_owner = std::move(owner);
        return *this;
    }

    /**
     * @brief 设置是否随 owner 收口。私有组件默认随 owner；App 组件没有 owner。
     */
    ComponentOptions& SetCascadeLifecycle(bool enabled) {
        m_cascade_lifecycle = enabled;
        return *this;
    }

    bool CascadeLifecycle() const noexcept {
        return m_scope != ComponentScope::App && m_cascade_lifecycle;
    }
    /**
     * @brief 归属范围。
     */
    ComponentScope Scope() const noexcept { return m_scope; }
    /**
     * @brief 宿主句柄（未设为空）。
     */
    const std::optional<ObjectHandle>& Owner() const noexcept { return m_owner; }

private:
    ComponentScope m_scope = ComponentScope::App;
    std::optional<ObjectHandle> m_owner;
    bool m_cascade_lifecycle = true;
};

/**
 * @brief 服务级组件绑定声明（类型擦除值）。
 *
 * ServiceOptions::BindComponent<C>(name) 只声明「允许+指向已安装项」；
 * InstallService 展开时按声明做 BindComponent。
 */
namespace detail {
struct ComponentBindingDecl {
    /**
     * &typeid(C)
     */
    const std::type_info* component_type;
    /**
     * 组件逻辑名
     */
    std::string name;
    std::string role;
};
}

/**
 * @brief 接收端有序流授权的服务级上限（OrderedIngress 的装配来源）。
 *
 * enabled=false 时三项上限必须为 0；enabled=true 时三项必须为有限正值，
 * 且只允许 SerialByKey 服务（执行策略见 ServiceOptions::SetExecution）。
 */
struct OrderedIngressOptions {
    bool enabled = false;
    /**
     * 最大授权流数。
     */
    std::size_t max_ordered_streams = 0;
    /**
     * 终态缓存条目上限。
     */
    std::size_t max_cached_results = 0;
    /**
     * 终态缓存字节上限。
     */
    std::size_t max_cached_result_bytes = 0;
};

/**
 * @brief Service 安装选项。
 *
 * 有 RPC 方法才要求 max_inflight > 0；Concurrent 不创建串行队列，
 * SerialByKey 要求 MaxSerialKeys > 0 且
 * SerialQueueCapacity > 0；有序入口只允许 SerialByKey，启用时三项上限
 * 均为有限正值，禁用时均为 0。
 */
class ServiceOptions {
public:
    /**
     * @brief 设置服务构造配置；须精确匹配 S::Options，或由注册时的解析器解析文本。
     */
    ServiceOptions& SetConfig(std::any config) {
        m_config = std::move(config);
        return *this;
    }

    const std::any& Config() const noexcept { return m_config; }

    /**
     * @brief 设置 RPC 逻辑地址；空值使用服务实例名。
     */
    ServiceOptions& SetServiceAddress(std::string address) {
        m_service_address = std::move(address);
        return *this;
    }

    const std::string& ServiceAddress() const noexcept { return m_service_address; }

    /**
     * @brief 本服务安装/启动等生命周期步骤的时限选项。
     */
    ServiceOptions& SetLifecycleOptions(LifecycleOptions o) {
        m_life = o;
        return *this;
    }
    /**
     * @brief 执行策略（默认 Concurrent）。
     */
    ServiceOptions& SetExecution(ExecutionPolicy p) {
        m_execution = p;
        return *this;
    }

    /**
     * @brief 最大在途请求数（服务声明 RPC 方法时必须为正）。
     */
    ServiceOptions& SetMaxInflight(std::size_t n) {
        m_max_inflight = n;
        return *this;
    }

    /**
     * @brief 按 key 串行的最大 key 数（SerialByKey 必须为有限正值）。
     */
    ServiceOptions& SetMaxSerialKeys(std::size_t n) {
        m_max_serial_keys = n;
        return *this;
    }

    /**
     * @brief 串行队列容量（SerialByKey 必须为有限正值）。
     */
    ServiceOptions& SetSerialQueueCapacity(std::size_t n) {
        m_serial_queue_capacity = n;
        return *this;
    }

    /**
     * @brief 接收端有序流授权上限（只允许 SerialByKey）。
     */
    ServiceOptions& SetOrderedIngress(OrderedIngressOptions o) {
        m_ordered_ingress = o;
        return *this;
    }

    /**
     * @brief 声明本服务允许绑定组件 C（名 name）。
     * @tparam C 组件类型，应同时出现在 Service<Components...> 声明集合内。
     * @param name 目标组件逻辑名（指向已安装项）。
     */
    template <class C>
    ServiceOptions& BindComponent(std::string name);

    /**
     * @brief 安装时将共享组件实例绑定到指定角色。
     */
    template <class C>
    ServiceOptions& BindComponent(std::string role, std::string target_name);

    /**
     * @brief 生命周期选项。
     */
    const LifecycleOptions& Life() const noexcept { return m_life; }
    /**
     * @brief 执行策略。
     */
    ExecutionPolicy Execution() const noexcept { return m_execution; }
    /**
     * @brief 最大在途请求数。
     */
    std::size_t MaxInflight() const noexcept { return m_max_inflight; }
    /**
     * @brief 最大串行 key 数。
     */
    std::size_t MaxSerialKeys() const noexcept { return m_max_serial_keys; }
    /**
     * @brief 串行队列容量。
     */
    std::size_t SerialQueueCapacity() const noexcept {
        return m_serial_queue_capacity;
    }
    /**
     * @brief 有序入口授权上限。
     */
    const OrderedIngressOptions& OrderedIngress() const noexcept {
        return m_ordered_ingress;
    }
    /**
     * @brief 已声明的组件绑定列表。
     */
    const std::vector<detail::ComponentBindingDecl>& ComponentBindings()
        const noexcept { return m_component_bindings; }

    /**
     * @brief 校验选项（执行策略矩阵，见类注释）。
     */
    result<void> Validate() const;

private:
    LifecycleOptions m_life;
    ExecutionPolicy m_execution = ExecutionPolicy::Concurrent;
    std::any m_config;
    std::string m_service_address;
    /**
     * 0 = 未设；Install 校验 >0
     */
    std::size_t m_max_inflight = 0;
    std::size_t m_max_serial_keys = 0;
    std::size_t m_serial_queue_capacity = 0;
    OrderedIngressOptions m_ordered_ingress;
    std::vector<detail::ComponentBindingDecl> m_component_bindings;
};

/**
 * @brief 实例创建选项（本切片最小形态：仅 deadline）。
 */
class CreateOptions {
public:
    /**
     * @brief 设置创建期限。
     */
    CreateOptions& SetDeadline(bbt::co::Deadline d) {
        m_deadline = d;
        return *this;
    }
    /**
     * @brief 已设期限；未设为空。
     */
    std::optional<bbt::co::Deadline> Deadline() const noexcept {
        return m_deadline;
    }

private:
    std::optional<bbt::co::Deadline> m_deadline;
};

/**
 * @brief 尚未清理完的对象；PendingCleanup 返回最近的记录。
 */
struct CleanupInfo {
    /**
     * 对象 id。
     */
    ObjectId object_id;
    /**
     * 对象代。
     */
    std::uint64_t generation = 0;
    /**
     * 收口相位。
     */
    std::string phase;

    /* 尚未退出的受管任务数。 */
    std::size_t pending_tasks = 0;

    /* 尚未收口的 hook、入站执行和观察回调（含闭包析构）。 */
    std::size_t pending_callbacks = 0;
    /**
     * 稳定错误码。
     */
    ErrorCode code = ErrorCode::InternalError;
};

/**
 * @brief 生命周期失败记录（LifecycleFailures 的元素；bounded ring）。
 */
struct LifecycleFailure {
    /**
     * 对象 id。
     */
    ObjectId object_id;
    /**
     * 对象代。
     */
    std::uint64_t generation = 0;
    /**
     * 操作名（install/start/stop 等）。
     */
    std::string operation;
    /**
     * 失败相位。
     */
    std::string phase;
    /**
     * 稳定错误码。
     */
    ErrorCode code = ErrorCode::InternalError;
    /**
     * 发生时间。
     */
    std::chrono::system_clock::time_point at;
    /**
     * 本地脱敏说明。
     */
    std::string message;
};

}

#include <bbt/framework/__TObject.hpp>
