/**
 * framework 受管对象基类实现：身份观察与当前绑定查询。
 */

#include <mutex>

#include <bbt/framework/Component.hpp>
#include <bbt/framework/CoService.hpp>
#include <bbt/framework/internal/Registry.hpp>
#include <bbt/framework/internal/ServiceBase.hpp>

namespace bbt::framework {

ObjectInfo detail::ObjectBase::_ObjectInfo() const {
    auto r = m_handle.Info();
    if (r)
        return r.value();

    /* 对象已销毁或失效，保留原 id 和 generation。 */
    ObjectInfo info;
    info.id = m_handle.Id();
    info.generation = m_handle.Generation();
    info.state = ObjectState::Invalidated;
    info.observed_at = std::chrono::system_clock::now();
    return info;
}

result<void> detail::ObjectBase::_CheckGetComponentContext() {
    if (!bbt::co::IsInCoroutineContext())
        return result<void>::err(MakeError(
            ErrorCode::InvalidContext, "GetComponent requires coroutine context"));
    return result<void>::ok();
}

result<detail::ComponentBindingSnapshot>
detail::ObjectBase::_GetComponentLookup(const std::type_info& type,
                                        std::string_view name) const {
    if (auto registry = m_handle.m_reg.lock()) {
        std::lock_guard<std::mutex> lk(registry->Mutex());
        auto [component, binding] = registry->FindBindingLocked(m_handle.Id(), &type, name);
        if (component)
            return result<ComponentBindingSnapshot>::ok(
                registry->SnapshotBindingLocked(*component, binding->generation));
    }
    return result<ComponentBindingSnapshot>::err(MakeError(
        ErrorCode::NotFound,
        "GetComponent: component '" + std::string(name) + "' is not bound"));
}

ObjectInfo CoComponent::Info() const {
    return _ObjectInfo();
}

bbt_co_async result<std::shared_ptr<bbt::infra::net::ISource>> CoComponent::BorrowNetworkSource() const {
    using Source = result<std::shared_ptr<bbt::infra::net::ISource>>;
    if (!bbt::co::IsInCoroutineContext())
        return Source::err(MakeError(ErrorCode::InvalidContext, "network source requires a coroutine"));
    auto registry = detail::Registry::FromObjectHandle(_ObjectHandle());
    if (!registry)
        return Source::err(MakeError(ErrorCode::Closed, "component is not installed"));
    return bbt_co_await registry->BorrowNetworkSource(_ObjectHandle());
}

ObjectInfo CoServiceBase::Info() const {
    return _ObjectInfo();
}

}
