/**
 * framework 公共值层实现：Options 校验与 ObjectHandle/ObserverToken 的 Registry 委托。
 */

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
    if (!m_http_prefix.empty()) {
        if (m_http_prefix.size() > 8192 || m_http_prefix.front() != '/' || m_http_prefix.back() == '/') {
            return result<void>::err(MakeError(
                ErrorCode::InvalidArgument,
                "ServiceOptions: http prefix must be empty or start with '/' and not end with '/'"));
        }
        std::size_t begin = 1;
        while (begin <= m_http_prefix.size()) {
            const auto end = m_http_prefix.find('/', begin);
            const auto part = std::string_view(m_http_prefix).substr(begin, end == std::string::npos ? std::string::npos : end - begin);
            if (part.empty() || part == "." || part == "..") {
                return result<void>::err(MakeError(
                    ErrorCode::InvalidArgument,
                    "ServiceOptions: http prefix contains invalid path segment"));
            }
            for (const unsigned char c : part) {
                const bool ok = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
                                (c >= '0' && c <= '9') || c == '-' || c == '_' ||
                                c == '.' || c == '~';
                if (!ok) {
                    return result<void>::err(MakeError(
                        ErrorCode::InvalidArgument,
                        "ServiceOptions: http prefix contains invalid character"));
                }
            }
            if (end == std::string::npos)
                break;
            begin = end + 1;
        }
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

}
