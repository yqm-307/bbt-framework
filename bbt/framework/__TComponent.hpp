#pragma once

#include <bbt/framework/Component.hpp>

namespace bbt::framework {

template <class C>
result<C*> CoComponent::GetComponent(std::string_view name) const {
    static_assert(std::is_base_of_v<CoComponent, C>,
                  "GetComponent: C must derive from CoComponent");
    if (auto ctx = _CheckGetComponentContext(); !ctx)
        return result<C*>::err(std::move(ctx.error()));
    auto found = _GetComponentLookup(typeid(C), name);
    if (!found)
        return result<C*>::err(std::move(found.error()));
    return result<C*>::ok(static_cast<C*>(found.value()));
}

}
