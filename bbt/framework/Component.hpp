/**
 * @brief 业务组件的基类。CoApp 管理组件的生命周期，服务和其他组件在冻结绑定后无锁访问。
 */
#pragma once

#include <functional>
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
 * Handle() 不延长组件寿命；组件在被引用期间受逆拓扑停服保护。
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
     * @brief 不获取 Registry 全局锁读取冻结绑定快照中的依赖组件指针。
     *
     * 成功命中路径不获取 Registry 全局锁、不做堆分配；返回的非拥有指针仅在本组件
     * 处于受保护的生命周期 hook、RPC 或受管任务执行期间有效。控制面应使用
     * CoApp::GetComponent<C>。
     *
     * @tparam C 依赖组件类型。
     * @param name 绑定角色名。
     * @return 成功返回非空组件指针；非协程返回 InvalidContext，
     *         name 未绑定返回 NotFound，类型不匹配返回 InvalidArgument。
     */
    template <class C>
    result<C*> GetComponent(std::string_view name) const;

    /**
     * @brief 查询本组件在框架生命周期内是否仍处于 Running 且未封门（允许提交重载）。
     */
    bool IsAcceptingReload() const noexcept;

    /**
     * @brief 在 Registry 锁内原子校验生命周期门禁与截止期限、提交快照切换，锁外执行收尾并派发 Reloaded 事件。
     *
     * @param commit_swap 锁内执行原子快照替换（不得阻塞或再次获取 Registry 锁）。
     * @param after_swap_unlocked 锁外执行的轻量收尾（例如逻辑 Close 旧客户端），早于 Reloaded 派发。
     * @param deadline 本轮提交与事件快速派发等待期限。
     * @return 成功返回 ok；未运行或已封门返回 Closed；锁内复查已超期返回 TimedOut（commit_swap 未调用）。
     */
    bbt_co_async result<void> CoCommitReload(
        std::function<void()> commit_swap,
        std::function<void()> after_swap_unlocked = {},
        bbt::co::Deadline deadline = bbt::co::Deadline::max());

    /**
     * @brief 在组件处于 Running 时向 CoObserve 订阅者派发轻量重载通知。
     *
     * 状态保持 Running 不变，revision 单调递增；回调在 Registry 锁外执行。
     * 非协程上下文、未运行或已封门时静默忽略。
     */
    bbt_co_async void NotifyReloaded(bbt::co::Deadline deadline = bbt::co::Deadline::max());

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

private:
    friend class detail::Registry;
    friend class CoApp;
};

} // namespace bbt::framework

#include <bbt/framework/__TComponent.hpp>
