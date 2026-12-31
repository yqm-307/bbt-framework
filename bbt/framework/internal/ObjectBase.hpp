#pragma once
/**
 * framework 受管对象身份基类（internal）。
 *
 * Component / ServiceBase / Actor 共用的身份簿记基：保存 Registry 回填的非拥有
 * ObjectHandle（weak Registry + id + generation），用它查当前绑定。
 * 这不是新的公共抽象层；业务经 Component / Service / Actor 使用它。
 */

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <typeinfo>
#include <utility>
#include <vector>

#include <bbt/coroutine/object/interface/ICoObject.hpp>
#include <bbt/coroutine/object/CoRuntimeOnly.hpp>
#include <bbt/coroutine/syntax/Async.hpp>
#include <bbt/framework/Object.hpp>

namespace bbt::framework {

class CoApp;
class CoComponent;
class InboundDispatcher;

namespace detail {

/**
 * @brief 对象自身的冻结绑定表项；经 COW 不可变快照发布。
 */
struct BoundComponentSlot : public bbt::co::CoRuntimeOnly {
    std::string role;
    const std::type_info* type = nullptr;
    CoComponent* component = nullptr;
};

/**
 * @brief 不可变绑定表快照；修改时在 Registry 锁内复制并原子替换。
 */
struct BoundComponentTable : public bbt::co::CoRuntimeOnly {
    std::vector<BoundComponentSlot> slots;
};

}

/**
 * @brief 受管对象的身份与簿记基类。
 *
 * @par 职责
 * 保存 Registry 在安装时回填的非拥有 ObjectHandle 以及冻结绑定表，
 * 为派生类的 Handle()/Info()/GetComponent() 提供共同实现。
 *
 * @par 不负责
 * 不拥有对象本体，也不推进生命周期。
 *
 * @par 约束
 * 不可复制、不可移动。析构为 protected 且 noexcept，对象只能经 Registry 的
 * 类型化 deleter 销毁。
 */
class ObjectBase : public bbt::co::CoRuntimeOnly {
public:
    ObjectBase(const ObjectBase&) = delete;
    ObjectBase& operator=(const ObjectBase&) = delete;

    /**
     * @brief 返回完整构造后由创建入口赋予的 coroutine 身份。
     *
     * @return 随对象存活的非拥有引用；业务构造期间尚未分配身份。
     */
    const bbt::co::CoObjectInfo& GetObjectInfo() const noexcept { return m_object_info; }

protected:
    ObjectBase() {
        bbt::co::RequireCoroutineContext();
    }
    bbt_co_domain_only virtual ~ObjectBase() noexcept = default;

    /**
     * 派生类公共 Handle()/Info() 的身份源（非拥有句柄）。
     */
    const ObjectHandle& _ObjectHandle() const noexcept { return m_handle; }
    ObjectInfo _ObjectInfo() const;

    /**
     * @brief 在本对象的 OnStart 中或 Running 期间提交受管任务。
     * OnStart 提交的任务先占配额，仅在本次启动成功后执行；启动失败则撤销，hook 内不可等它完成。
     * 关闭对象会通知任务退出并等待归还寿命租约。
     * @param task_name 非空诊断名。
     * @param task 回调自行响应停止信号，不能同步等待所属对象或 App 停止。
     * @return 成功表示已接纳，配额或调度失败不保留租约。
     */
    result<void> SpawnTask(std::string_view task_name, std::function<void(ObjectStopToken)> task);

    /**
     * Registry 在安装时回填非拥有身份（weak reg + id + generation）。
     */
    void _Bind(ObjectHandle handle) { m_handle = std::move(handle); }
    void _BindApp(std::weak_ptr<CoApp> app) noexcept { m_app = std::move(app); }
    std::shared_ptr<CoApp> _LockApp() const noexcept { return m_app.lock(); }

    /**
     * @brief 安装钩子，在对象登记为 Installing 之后、Installed 之前同步执行，不得做 I/O。
     */
    virtual result<void> OnInstall() { return result<void>::ok(); }

    /**
     * @brief 启动钩子，在受管协程中执行；失败时对象进入 Failed 并记录 LifecycleFailures。
     */
    bbt_co_async virtual result<void> OnStart() { return result<void>::ok(); }

    /**
     * @brief 新接纳已关，协作确认对象到达暂停安全点。失败不进入 Paused。
     */
    bbt_co_async virtual result<void> OnPause() { return result<void>::ok(); }

    /**
     * @brief 恢复对象；返回成功后重开接纳。
     */
    bbt_co_async virtual result<void> OnResume() { return result<void>::ok(); }

    /**
     * @brief 停止应用或卸载对象时，在受管协程中停止该对象。
     */
    bbt_co_async virtual result<void> OnStop(bbt::co::Deadline deadline) {
        (void)deadline;
        return result<void>::ok();
    }

    /**
     * @brief OnStop 之后、移除登记之前同步执行。抛出的异常记入 LifecycleFailures。
     */
    virtual void OnUninstall() {}

    static result<void> _CheckGetComponentContext();
    result<CoComponent*> _GetComponentLookup(
        const std::type_info& type, std::string_view role) const;

private:
    bbt::co::CoObjectInfo m_object_info;
    ObjectHandle m_handle;
    std::weak_ptr<CoApp> m_app;
    std::shared_ptr<const detail::BoundComponentTable> m_bound_components;

    friend class ::bbt::framework::CoApp;
    friend class InboundDispatcher;
    friend class detail::Registry;
};

}
