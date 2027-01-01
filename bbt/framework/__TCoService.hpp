#pragma once

#include <bbt/framework/CoService.hpp>

namespace bbt::framework {

template <class... Components>
CoService<Components...>::CoService(detail::ConstructKey key) : CoServiceBase(key) {}

template <class... Components>
bool CoService<Components...>::_AllowsComponent(const std::type_info& t) const noexcept {
    return ((t == typeid(Components)) || ...);
}

template <class... Components>
template <class C>
result<C*> CoService<Components...>::GetComponent(std::string_view name) const {
    static_assert(kAllowsComponent<C>,
                  "GetComponent: component type is not declared in CoService<Components...>");
    if (auto ctx = _CheckGetComponentContext(); !ctx)
        return result<C*>::err(std::move(ctx.error()));
    auto found = _GetComponentLookup(typeid(C), name);
    if (!found)
        return result<C*>::err(std::move(found.error()));
    return result<C*>::ok(static_cast<C*>(found.value()));
}

template <class S, class Enable>
std::string CoServiceStaticName<S, Enable>::Get() {
    return {};
}

template <class S>
std::string CoServiceStaticName<S, std::void_t<decltype(S::kServiceName)>>::Get() {
    return std::string(S::kServiceName);
}

}
