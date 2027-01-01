#include <bbt/framework/AppOptions.hpp>

#include <charconv>
#include <cstdint>
#include <system_error>

#include <bbt/framework/ProtocolIngress.hpp>

namespace bbt::framework {

namespace {

bbt::infra::ListenAddress ParseListenUri(const std::string& uri) {
    const auto colon = uri.rfind(':');
    if (colon == std::string::npos || colon == 0)
        return {};
    const char* first = uri.data() + colon + 1;
    const char* last = uri.data() + uri.size();
    std::uint16_t port = 0;
    const auto parsed = std::from_chars(first, last, port);
    if (parsed.ec == std::errc{} && parsed.ptr == last)
        return {uri.substr(0, colon), port};
    return {};
}

}

AppOptions& AppOptions::Listen(std::string uri) {
    m_listen = std::move(uri);
    m_listen_addr = ParseListenUri(*m_listen);
    return *this;
}

AppOptions& AppOptions::AddIngress(std::shared_ptr<IProtocolIngress> ingress) {
    m_ingresses.push_back(std::move(ingress));
    return *this;
}

AppOptions& AppOptions::SetAppLimits(AppLimits limits) {
    m_max_objects = limits.max_objects;
    m_max_bindings = limits.max_bindings;
    m_max_observers = limits.max_observers;
    m_max_tasks = limits.max_tasks;
    return *this;
}

result<void> AppOptions::Validate() const {
    if (m_max_objects == 0)
        return result<void>::err(MakeError(ErrorCode::InvalidArgument,
                                           "AppOptions: max_objects must be positive"));
    if (m_shutdown_budget.count() <= 0)
        return result<void>::err(MakeError(ErrorCode::InvalidArgument,
                                           "AppOptions: SetShutdownBudget must be a finite positive value"));
    if (m_lifecycle_budget.count() <= 0)
        return result<void>::err(MakeError(ErrorCode::InvalidArgument,
                                           "AppOptions: SetLifecycleBudget must be a finite positive value"));
    for (const auto& ingress : m_ingresses) {
        if (!ingress) {
            return result<void>::err(MakeError(ErrorCode::InvalidArgument,
                                               "AppOptions: ingress must not be null"));
        }
    }
    return result<void>::ok();
}

}
