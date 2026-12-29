/**
 * framework 公共值层实现：Options 校验、ObjectHandle/ObserverToken 的
 * Registry 委托、AppObjectAddress 校验、ComponentBorrow 释放。
 */

#include <bbt/framework/Address.hpp>
#include <bbt/framework/Object.hpp>
#include <bbt/framework/CoService.hpp>
#include <bbt/framework/internal/Registry.hpp>

namespace bbt::framework {

/**
 * ---- Options::Validate ----
 */

result<void> ServiceOptions::Validate() const {
    if (m_execution == ExecutionPolicy::SerialByKey) {
        if (m_max_serial_keys == 0)
            return result<void>::err(MakeError(ErrorCode::InvalidArgument,
                                               "ServiceOptions: SerialByKey requires max_serial_keys > 0"));
        if (m_serial_queue_capacity == 0)
            return result<void>::err(MakeError(ErrorCode::InvalidArgument,
                                               "ServiceOptions: SerialByKey requires serial_queue_capacity > 0"));
    } else {
        if (m_max_serial_keys != 0 || m_serial_queue_capacity != 0)
            return result<void>::err(MakeError(ErrorCode::InvalidArgument,
                                               "ServiceOptions: Concurrent must not create serial queues"));
    }
    if (m_ordered_ingress.enabled) {
        if (m_execution != ExecutionPolicy::SerialByKey)
            return result<void>::err(MakeError(ErrorCode::InvalidArgument,
                                               "ServiceOptions: ordered_ingress only allowed with SerialByKey"));
        if (m_ordered_ingress.max_ordered_streams == 0 ||
            m_ordered_ingress.max_cached_results == 0 ||
            m_ordered_ingress.max_cached_result_bytes == 0)
            return result<void>::err(MakeError(ErrorCode::InvalidArgument,
                                               "ServiceOptions: ordered_ingress limits must be finite positive values"));
    } else if (m_ordered_ingress.max_ordered_streams != 0 ||
               m_ordered_ingress.max_cached_results != 0 ||
               m_ordered_ingress.max_cached_result_bytes != 0) {
        return result<void>::err(MakeError(ErrorCode::InvalidArgument,
                                           "ServiceOptions: disabled ordered_ingress requires all three limits to be 0"));
    }
    return result<void>::ok();
}

/**
 * ---- ObjectHandle ----
 */

bool ObjectHandle::IsValid() const noexcept {
    auto reg = m_reg.lock();
    if (!reg)
        return false;
    return reg->HandleValid(*this);
}

result<ObjectInfo> ObjectHandle::Info() const {
    auto reg = m_reg.lock();
    if (!reg)
        return result<ObjectInfo>::err(MakeError(ErrorCode::Closed,
                                                 "ObjectHandle: registry closed"));
    return reg->Info(*this);
}

/**
 * ---- ObserverToken ----
 */

void ObserverToken::Revoke() noexcept {
    if (m_id == 0)
        return;
    if (auto reg = m_reg.lock())
        reg->RevokeObserver(m_id);
}

bbt_co_async result<void> ObserverToken::CoRevoke(bbt::co::Deadline deadline) {
    if (!bbt::co::IsInCoroutineContext())
        return result<void>::err(MakeError(ErrorCode::InvalidContext, "observer revoke requires coroutine context"));
    if (m_id != 0) {
        if (auto reg = m_reg.lock())
            return bbt_co_await reg->CoRevokeObserver(m_id, deadline);
    }
    return result<void>::ok();
}

bool ObserverToken::IsActive() const noexcept {
    if (m_id == 0)
        return false;
    auto reg = m_reg.lock();
    if (!reg)
        return false;
    return reg->ObserverActive(m_id);
}

/**
 * ---- ComponentBorrow ----
 */

/**
 * _Release 为内联（见 Object.hpp）。
 */

/**
 * ---- ComponentHandle ----
 * IsValid/Borrow 需要 Registry 内部簿记；实现放在 Registry.cc
 * （模板成员函数的显式实例化也在那里做——业务只经 GetComponent/BindComponent
 * 获得实例化类型）。
 */

/**
 * ---- AppObjectAddress ----
 */

result<void> AppObjectAddress::Validate() const {
    if (m_service_name.empty())
        return result<void>::err(MakeError(ErrorCode::InvalidArgument,
                                           "AppObjectAddress: service name empty"));
    return result<void>::ok();
}

}
