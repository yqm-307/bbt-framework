#include <bbt/framework/internal/MethodTable.hpp>

namespace bbt::framework {

bbt_co_domain_only result<RpcMethod::Invoker> RpcMethod::BindForDispatch(const ObjectHandle& service) const {
    if (!component_type)
        return result<Invoker>::ok(invoke);
    auto resolved = detail::ResolveBoundComponentForDispatch(service, *component_type, role);
    if (!resolved)
        return result<Invoker>::err(std::move(resolved.error()));
    return result<Invoker>::ok([component = resolved.value(), call = invoke_component](
                                   CoServiceBase&, const std::vector<std::uint8_t>& payload) {
        return call(*component, payload);
    });
}

const RpcMethod* RpcMethodTable::find(std::string_view name) const noexcept {
    for (const auto& m : m_methods)
        if (m.name == name)
            return &m;
    return nullptr;
}

bool RpcMethodTable::AllowsRole(std::string_view role, const std::type_info& type) const noexcept {
    for (const auto& method : m_methods)
        if (method.component_type && method.role == role && *method.component_type != type)
            return false;
    return true;
}

void RpcMethodTable::Add(RpcMethod m) {
    if (m.name.empty())
        throw std::invalid_argument("method table: empty method name");
    if (find(m.name) != nullptr)
        throw std::invalid_argument(
            "method table: duplicate method '" + m.name + "'");
    if (m.component_type && !m.invoke_component)
        throw std::invalid_argument("method table: missing component handler");
    if (m.component_type && !AllowsRole(m.role, *m.component_type))
        throw std::invalid_argument("method table: conflicting type for role '" + m.role + "'");
    m_methods.push_back(std::move(m));
}

bool RpcMethodTable::Remove(std::string_view name) {
    for (auto it = m_methods.begin(); it != m_methods.end(); ++it) {
        if (it->name == name) {
            m_methods.erase(it);
            return true;
        }
    }
    return false;
}

bbt_co_domain_only result<void> ValidateSerialKeying(const RpcMethodTable& table,
                                                     ExecutionPolicy execution) {
    if (execution != ExecutionPolicy::SerialByKey)
        return result<void>::ok();
    for (const auto& m : table.methods()) {
        if (m.extract_key == nullptr)
            return result<void>::err(MakeError(ErrorCode::InvalidArgument,
                                               "SerialByKey method '" + m.name +
                                                   "' has no key extractor; declare via fw::KeyedMethodAt"));
    }
    return result<void>::ok();
}

}
