/**
 * @brief 业务组件的基类。CoApp 管理组件的生命周期，服务和其他组件通过借用使用它。
 */
#pragma once

#include <string>
#include <string_view>
#include <type_traits>
#include <typeinfo>

#include <bbt/coroutine/syntax/Async.hpp>
#include <bbt/framework/Object.hpp>
#include <bbt/framework/Result.hpp>
#include <bbt/framework/internal/ObjectBase.hpp>

namespace bbt::infra::net {
class ISource;
}

namespace bbt::framework {

class MonitorWriter;

/**
 * @brief 可由 CoApp 安装、启动和停止的组件。
 *
 * Handle() 不延长组件寿命；访问组件时须保留 Borrow() 返回的借用对象。
 * 通过 CoApp::CoInstallComponent 安装。派生类用 detail::ConstructKey 构造，析构函数不对外开放。
 */
class CoComponent : public ObjectBase {
public:
    /**
     * @brief 返回本组件的非拥有对象句柄。
     */
    ObjectHandle Handle() const { return _ObjectHandle(); }
    /**
     * @brief 返回本组件当前身份与状态的值快照。
     */
    ObjectInfo Info() const;

protected:
    using ObjectBase::SpawnTask;

    /**
     * @brief 受控构造，只接受 Registry 发放的 ConstructKey。
     */
    explicit CoComponent(detail::ConstructKey) {}
    bbt_co_domain_only ~CoComponent() noexcept override = default;

    /**
     * @brief 取本组件已绑定依赖的类型化句柄。
     *
     * 借用 Installed 依赖仅用于 OnInstall 装配窗口内的纯内存装配。
     *
     * @tparam C 依赖组件类型。
     * @param name 绑定槽位名。
     * @return 成功时返回指向当前实例的弱句柄；
     *         非协程返回 InvalidContext，name 未绑定返回 NotFound。lock() 只保活对象。
     */
    template <class C>
    result<ComponentHandle<C>> GetComponent(std::string_view name) const;

    /**
     * @brief 按绑定名借用组件。查找或借用失败时返回对应错误；返回的借用对象析构时归还组件。
     */
    template <class C>
    result<ComponentBorrow<C>> BorrowComponent(std::string_view name) const;

    /**
     * @brief 在 OnStart 的受管协程内借用所属 App 的出站拨号源，不取得网络关闭权。
     * 初次启动时只装配拨号源，CoStart 完成后才可拨号；热装时按本次启动期限等待就绪。
     *
     * @return 未安装或已关闭时返回 Closed，未配置拨号源时返回 RuntimeUnavailable。
     *         非协程或不在 OnStart 窗口时返回 InvalidContext。
     */
    bbt_co_async result<std::shared_ptr<bbt::infra::net::ISource>> BorrowNetworkSource() const;

    /**
     * @brief 安装钩子，在组件登记为 Installing 之后、Installed 之前执行。
     *
     * 调用点：CoApp::CoInstallComponent。在调用协程中同步执行，
     * 不得做 I/O。失败时组件进入 InstallFailed（仍可 Find/卸载，不自动回滚），
     * 错误写入 last_error 并记入 LifecycleFailures。
     * 装配窗口借用：本对象处于 Installing 期间，经 GetComponent 取得的依赖
     * 允许借 Installed 状态的组件做纯内存装配（Registry 按 subject 状态放行）。
     *
     * @return 成功返回 ok；失败返回的错误即安装失败原因。
     */
    virtual result<void> OnInstall() { return result<void>::ok(); }

    /**
     * @brief 启动钩子，组件先于服务启动，按依赖拓扑顺序执行。
     *
     * 由 CoStart 或 CoStartObject 调用，安装不启动组件。
     * 可用 SpawnTask 提交首个受管任务；任务在本次启动成功后才执行，不可在此等待。
     * 在受管协程中执行，可挂起；失败时组件进入 Failed，
     * 错误记入 LifecycleFailures。
     *
     * @return 成功返回 ok；失败返回的错误即启动失败原因。
     */
    bbt_co_async virtual result<void> OnStart() { return result<void>::ok(); }

    /**
     * @brief 新接纳已关，协作确认组件到达暂停安全点。失败不进入 Paused。
     */
    bbt_co_async virtual result<void> OnPause() { return result<void>::ok(); }

    /**
     * @brief 恢复组件；返回成功后重开接纳。
     */
    bbt_co_async virtual result<void> OnResume() { return result<void>::ok(); }

    /**
     * @brief 停止应用或卸载组件时，在受管协程中停止该组件。
     * @param deadline 本轮停止或卸载的绝对期限；重试使用新一轮的期限。
     * @return 失败时框架记录 LifecycleFailures 并保留组件，以便重试。
     */
    bbt_co_async virtual result<void> OnStop(bbt::co::Deadline deadline) {
        (void)deadline;
        return result<void>::ok();
    }
    /**
     * @brief OnStop 之后、移除组件之前调用。抛出的异常记入 LifecycleFailures。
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

private:
    friend class detail::Registry;
    friend class CoApp;
};

} // namespace bbt::framework

#include <bbt/framework/__TComponent.hpp>
