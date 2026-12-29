#pragma once
/**
 * @brief 服务共用的生命周期回调和出站 RPC 接口。业务从 CoService 派生。
 */

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <typeinfo>
#include <vector>

#include <bbt/coroutine/coroutine.hpp>

#include <bbt/framework/CallOptions.hpp>
#include <bbt/framework/CoRpc.hpp>
#include <bbt/framework/Object.hpp>
#include <bbt/framework/Result.hpp>
#include <bbt/framework/Route.hpp>
#include <bbt/framework/ServiceCaller.hpp>
#include <bbt/framework/internal/ObjectBase.hpp>

namespace bbt::framework {

class MonitorWriter;

/**
 * @brief Service 的类型擦除基类。
 *
 * @par 职责
 * 提供服务身份观察面、业务生命周期与绑定 hook 的默认实现、组件能力集合的运行时
 * 判定，以及 CoApp 绑定组件后回填的绑定表。
 *
 * @par 不负责
 * 不提供模板化的 GetComponent；类型化访问由 CoService<Components...> 负责。
 *
 * @par 约束
 * 业务通过 CoService<Components...> 派生使用，不得直接构造或销毁
 * CoServiceBase 派生对象。
 */
class CoServiceBase : public ObjectBase {
public:
    /**
     * @brief 返回本服务的非拥有对象句柄。
     */
    ObjectHandle Handle() const { return _ObjectHandle(); }
    /**
     * @brief 返回本服务当前身份与状态的值快照。
     */
    ObjectInfo Info() const;

    /**
     * @brief 发放可显式传给组件的出站能力；能力随该服务的接线状态生效。
     */
    ServiceCaller CreateServiceCaller() const { return ServiceCaller{Handle()}; }

protected:
    using ObjectBase::SpawnTask;

    /**
     * @brief 受控构造，只接受 Registry 发放的 ConstructKey。
     */
    explicit CoServiceBase(detail::ConstructKey) {}
    bbt_co_domain_only ~CoServiceBase() noexcept override = default;

    /**
     * @brief 按服务名和方法名发送请求，等待回复。custom 只传路由字段。
     * 在受管协程内使用 bbt_co_await；缺少父请求预算时须显式提供有限期限。
     *
     * @return 服务没有发送通道时返回 RuntimeUnavailable；域外调用返回 InvalidContext。
     * 期限、路由、发送和回复错误按实际原因返回。
     */
    bbt_co_async result<CoRpcResp> call(
        std::string_view service_name,
        std::string_view method_name,
        const CoRpcReq& request,
        const RouteFields& custom = {},
        const CallOptions& options = {});

    /**
     * @brief 发送 protobuf 请求并将回复解码为 Resp。
     * Req 和 Resp 都须提供 ProtoCodec；类型名取自各自的 protobuf descriptor。
     * 和接受 CoRpcReq 的重载一样，在受管请求的协程中用 bbt_co_await 调用。
     */
    template <class Req, class Resp>
    bbt_co_async result<Resp> call(
        std::string_view service_name,
        std::string_view method_name,
        const Req& request,
        const RouteFields& custom = {},
        const CallOptions& options = {});

    /**
     * OnInstall 和 OnUninstall 在发起操作的协程中同步执行。其他生命周期回调在受管协程中执行；
     * 等待超时不会取消正在执行的回调，框架会保留对象直到回调结束。
     */

    /**
     * @brief 安装钩子，在服务登记之后、Installed 之前执行。
     *
     * 调用点：CoApp::CoInstallService，在 ServiceOptions 声明的组件绑定展开
     * 之后运行。同步执行于宿主控制面，不得做 I/O。
     * 失败时服务进入 InstallFailed（仍可 Find/卸载），错误写入 last_error
     * 并记入 LifecycleFailures；之前已成功应用的声明绑定保持登记、
     * 不自动解绑（与契约「不返回全部回滚」一致）。
     *
     * @return 成功返回 ok；失败返回的错误即安装失败原因。
     */
    virtual result<void> OnInstall() { return result<void>::ok(); }

    /**
     * @brief 启动钩子。
     *
     * 由 CoStart 或 CoStartObject 调用，安装不启动服务。
     * 可用 SpawnTask 提交首个受管任务；任务在本次启动成功后才执行，不可在此等待。
     * 失败时服务进入 Failed，错误记入 LifecycleFailures。
     *
     * @return 成功返回 ok；失败返回的错误即启动失败原因。
     */
    bbt_co_async virtual result<void> OnStart() { return result<void>::ok(); }

    /**
     * @brief 新入站已关，协作确认服务到达暂停安全点。失败不进入 Paused。
     */
    bbt_co_async virtual result<void> OnPause() { return result<void>::ok(); }

    /**
     * @brief 恢复服务；返回成功后重开接纳。
     */
    bbt_co_async virtual result<void> OnResume() { return result<void>::ok(); }

    /**
     * @brief 停止应用或卸载服务时，在已有借用归还后调用。
     * @param deadline 本轮停止或卸载的绝对期限；重试使用新一轮的期限。
     * @return 失败时记录 LifecycleFailures 并保留服务，以便重试。
     */
    bbt_co_async virtual result<void> OnStop(bbt::co::Deadline deadline) {
        (void)deadline;
        return result<void>::ok();
    }
    /**
     * @brief 卸载钩子，在 OnStop 之后、服务登记移除前执行。
     *
     * 调用点：服务销毁路径（Stop 收口与 CoUninstallService）。无返回值；抛出的
     * 异常由框架捕获并记入 LifecycleFailures。
     */
    virtual void OnUninstall() {}

    /**
     * @brief 预留的监控回调；框架目前不会自动调用。
     */
    virtual void OnMonitorCollect(MonitorWriter&) {}
    /**
     * @brief 绑定生效后通知 bound=true；解绑要等所有借用归还后才通知 bound=false。
     * 回调在注册表锁外同步执行，框架保证当前对象活到回调结束。异常记入 LifecycleFailures，不撤销绑定或解绑。
     *
     * @param event 本次绑定变化的快照。
     */
    virtual void OnBindingChanged(const BindingEvent&) {}

    /**
     * @brief 判定类型是否属于派生模板声明的组件能力集合。
     *
     * 由 CoService<Components...> 展开 typeid 列表实现。
     *
     * @param t 待判定的组件类型。
     * @return 类型在声明集合内时返回 true。
     */
    virtual bool _AllowsComponent(const std::type_info& t) const noexcept = 0;

private:
    void _BindNetwork(const std::shared_ptr<AppRuntimeState>& runtime) { m_egress = runtime; }

    /* Registry 锁内读写；单次调用取强引用后释放锁。 */
    std::weak_ptr<AppRuntimeState> m_egress;

    friend class detail::Registry;
    friend class CoApp;
    friend class ServiceCaller;
};

}

#include <bbt/framework/internal/__TServiceBase.hpp>
