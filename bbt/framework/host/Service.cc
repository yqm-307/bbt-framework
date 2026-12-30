/**
 * framework 受管对象基类实现：身份观察、无锁绑定查找与轻量重载通知。
 */

#include <bbt/framework/CoApp.hpp>
#include <bbt/framework/Component.hpp>
#include <bbt/framework/CoService.hpp>
#include <bbt/framework/internal/Registry.hpp>
#include <bbt/framework/internal/ServiceBase.hpp>

namespace bbt::framework {

ObjectInfo ObjectBase::_ObjectInfo() const {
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

result<void> ObjectBase::_CheckGetComponentContext() {
    if (!bbt::co::IsInCoroutineContext())
        return result<void>::err(MakeError(
            ErrorCode::InvalidContext, "GetComponent requires coroutine context"));
    return result<void>::ok();
}

result<CoComponent*> ObjectBase::_GetComponentLookup(
    const std::type_info& type, std::string_view role) const {
    auto table = std::atomic_load(&m_bound_components);
    if (table) {
        for (const auto& slot : table->slots) {
            if (slot.role == role) {
                if (!slot.type || *slot.type != type)
                    return result<CoComponent*>::err(MakeError(
                        ErrorCode::InvalidArgument,
                        "GetComponent: component bound to role '" + std::string(role) + "' has the wrong type"));
                return result<CoComponent*>::ok(slot.component);
            }
        }
    }
    return result<CoComponent*>::err(MakeError(
        ErrorCode::NotFound,
        "GetComponent: component '" + std::string(role) + "' is not bound"));
}

ObjectInfo CoComponent::Info() const {
    return _ObjectInfo();
}

bool CoComponent::IsAcceptingReload() const noexcept {
    if (auto reg = detail::Registry::FromObjectHandle(_ObjectHandle()))
        return reg->IsAcceptingReload(_ObjectHandle());
    return false;
}

bbt_co_async result<void> CoComponent::CoCommitReload(
    std::function<void()> commit_swap,
    std::function<void()> after_swap_unlocked,
    bbt::co::Deadline deadline) {
    if (!bbt::co::IsInCoroutineContext())
        return result<void>::err(MakeError(ErrorCode::InvalidContext, "CoCommitReload requires coroutine context"));
    if (auto reg = detail::Registry::FromObjectHandle(_ObjectHandle()))
        return bbt_co_await reg->CoCommitReload(
            _ObjectHandle(), std::move(commit_swap), std::move(after_swap_unlocked), deadline);
    return result<void>::err(MakeError(ErrorCode::Closed, "CoCommitReload: registry closed"));
}

bbt_co_async void CoComponent::NotifyReloaded(bbt::co::Deadline deadline) {
    if (!bbt::co::IsInCoroutineContext())
        return;
    if (auto reg = detail::Registry::FromObjectHandle(_ObjectHandle()))
        bbt_co_await reg->CoNotifyReloaded(_ObjectHandle(), deadline);
}

bbt_co_async result<std::shared_ptr<bbt::infra::net::ISource>> CoComponent::BorrowNetworkSource() const {
    using Source = result<std::shared_ptr<bbt::infra::net::ISource>>;
    if (!bbt::co::IsInCoroutineContext())
        return Source::err(MakeError(ErrorCode::InvalidContext, "network source requires a coroutine"));
    auto app = _LockApp();
    if (!app)
        return Source::err(MakeError(ErrorCode::Closed, "network owner is closed"));
    return bbt_co_await app->_BorrowNetworkSourceForComponent(_ObjectHandle());
}

ObjectInfo CoServiceBase::Info() const {
    return _ObjectInfo();
}

}
