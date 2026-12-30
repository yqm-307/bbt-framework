#pragma once

namespace bbt::framework {

template <class C>
ServiceOptions& ServiceOptions::BindComponent(std::string name) {
    return BindComponent<C>(name, name);
}

template <class C>
ServiceOptions& ServiceOptions::BindComponent(std::string role, std::string target_name) {
    m_component_bindings.push_back(
        detail::ComponentBindingDecl{&typeid(C), std::move(target_name), std::move(role)});
    return *this;
}

}
