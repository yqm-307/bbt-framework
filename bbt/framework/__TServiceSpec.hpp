#pragma once

#include <bbt/framework/ServiceSpec.hpp>

#include <optional>

#include <bbt/framework/internal/Registry.hpp>

namespace bbt::framework {

namespace detail {

template <class C>
class TypedComponentFactory final : public ComponentFactory {
public:
    explicit TypedComponentFactory(typename C::Options options)
        : m_options(std::move(options)) {}

    result<CoComponent*> Create(ConstructKey key) override {
        if (!m_options.has_value()) {
            return result<CoComponent*>::err(MakeError(
                ErrorCode::InvalidArgument,
                "ServiceSpec: component options already consumed"));
        }
        typename C::Options opts = std::move(*m_options);
        m_options.reset();
        return result<CoComponent*>::ok(
            Registry::NewManaged<C>(key, std::move(opts)));
    }

private:
    std::optional<typename C::Options> m_options;
};

template <class S>
inline constexpr bool HasServiceConfigOptions_v = false;

template <class S, class = void>
struct ServiceConfigOptionsTrait {
    static constexpr bool value = false;
};

template <class S>
struct ServiceConfigOptionsTrait<S, std::void_t<typename S::Options>> {
    static constexpr bool value = true;
};

template <class S>
result<CoServiceBase*> ConstructTypedService(ConstructKey key, const ConfigParser& parser, std::any config) {
    using Made = result<CoServiceBase*>;
    if constexpr (ServiceConfigOptionsTrait<S>::value) {
        using Options = typename S::Options;
        if constexpr (std::is_pointer_v<Options>) {
            return Made::err(MakeError(ErrorCode::InvalidArgument, "raw pointers are not construction options"));
        } else {
            if (!config.has_value()) {
                if constexpr (std::is_default_constructible_v<Options>)
                    return Made::ok(Registry::NewManaged<S>(key, Options{}));
                return Made::err(MakeError(ErrorCode::InvalidArgument, "construction options are required"));
            }
            if (config.type() != typeid(Options) && parser) {
                auto parse = parser;
                auto parsed = [&]() -> result<std::any> {
                    if (const auto* text = std::any_cast<std::string>(&config))
                        return parse(*text);
                    if (const auto* text = std::any_cast<std::string_view>(&config))
                        return parse(*text);
                    return result<std::any>::err(MakeError(ErrorCode::InvalidArgument, "configuration must be exact Options or text"));
                }();
                if (!parsed)
                    return Made::err(std::move(parsed.error()));
                config = std::move(parsed.value());
            }
            if (auto* options = std::any_cast<Options>(&config))
                return Made::ok(Registry::NewManaged<S>(key, std::move(*options)));
            return Made::err(MakeError(ErrorCode::InvalidArgument, "configuration must match the registered Options type"));
        }
    } else {
        if (config.has_value())
            return Made::err(MakeError(ErrorCode::InvalidArgument, "this type does not accept construction options"));
        return Made::ok(Registry::NewManaged<S>(key));
    }
}

template <class C>
ComponentPlanEntry MakeTypedComponentEntry(std::string role, bool bind_to_service, typename C::Options options) {
    static_assert(std::is_base_of_v<CoComponent, C>,
                  "ServiceSpec: C must derive from CoComponent");
    static_assert(!std::is_default_constructible_v<C>,
                  "ServiceSpec: C constructor must accept only ConstructKey");
    static_assert(!std::is_destructible_v<C>,
                  "ServiceSpec: C destructor must be protected or private");
    static_assert(!std::is_pointer_v<typename C::Options>,
                  "ServiceSpec: raw pointers are not construction options");

    ComponentPlanEntry entry;
    entry.role = std::move(role);
    entry.bind_to_service = bind_to_service;
    entry.cpp_type = &typeid(C);
    entry.factory = std::make_unique<TypedComponentFactory<C>>(std::move(options));
    entry.destroy = [](CoComponent* p) {
        Registry::DeleteManaged<C>(static_cast<C*>(p));
    };
    return entry;
}

}

template <class S>
ServiceSpec<S>::ServiceSpec(std::string instance_name) {
    static_assert(std::is_base_of_v<CoServiceBase, S>,
                  "ServiceSpec: S must derive from CoService<...>");
    static_assert(!std::is_default_constructible_v<S>,
                  "ServiceSpec: S constructor must accept only ConstructKey");
    static_assert(!std::is_destructible_v<S>,
                  "ServiceSpec: S destructor must be protected or private");

    m_plan.service_cpp_type = &typeid(S);
    m_plan.instance_name = instance_name.empty() ? CoServiceStaticName<S>::Get() : std::move(instance_name);
    m_plan.make_service = &detail::ConstructTypedService<S>;
    m_plan.delete_service = [](CoServiceBase* p) {
        detail::Registry::DeleteManaged<S>(static_cast<S*>(p));
    };
    m_plan.build_methods = &BuildMethodTable<S>;
}

template <class S>
ServiceSpec<S>& ServiceSpec<S>::SetOptions(ServiceOptions options) {
    m_plan.options = std::move(options);
    return *this;
}

template <class S>
template <class C>
ServiceSpec<S>& ServiceSpec<S>::AddComponent(std::string role, typename C::Options options) {
    static_assert(S::template kAllowsComponent<C>,
                  "ServiceSpec::AddComponent: C is not declared in CoService<Components...>");
    m_plan.components.push_back(
        detail::MakeTypedComponentEntry<C>(std::move(role), true, std::move(options)));
    return *this;
}

template <class S>
template <class C>
ServiceSpec<S>& ServiceSpec<S>::AddSupportComponent(std::string name, typename C::Options options) {
    m_plan.components.push_back(
        detail::MakeTypedComponentEntry<C>(std::move(name), false, std::move(options)));
    return *this;
}

template <class S>
ServiceSpec<S>& ServiceSpec<S>::BindComponent(std::string subject_component,
                                              std::string dep_role,
                                              std::string target_component) {
    m_plan.component_bindings.push_back(
        detail::ComponentBindingPlan{std::move(subject_component),
                                     std::move(dep_role),
                                     std::move(target_component)});
    return *this;
}

template <class S>
detail::ServiceAssemblyPlan ServiceSpec<S>::_TakePlan() {
    m_consumed = true;
    return std::move(m_plan);
}

template <class S>
bool ServiceSpec<S>::_Consumed() const noexcept {
    return m_consumed;
}

inline DynamicServiceSpec::DynamicServiceSpec(std::string type_key, std::string instance_name) {
    m_plan.service_type_key = std::move(type_key);
    m_plan.instance_name = std::move(instance_name);
}

inline DynamicServiceSpec::DynamicServiceSpec(TypeId type_id, std::string instance_name) {
    m_plan.service_type_id = type_id;
    m_plan.instance_name = std::move(instance_name);
}

inline DynamicServiceSpec& DynamicServiceSpec::SetOptions(ServiceOptions options) {
    m_plan.options = std::move(options);
    return *this;
}

inline DynamicServiceSpec& DynamicServiceSpec::AddComponent(
    std::string role, std::string type_key, std::any config) {
    detail::ComponentPlanEntry entry;
    entry.role = std::move(role);
    entry.bind_to_service = true;
    entry.type_key = std::move(type_key);
    entry.config = std::move(config);
    m_plan.components.push_back(std::move(entry));
    return *this;
}

inline DynamicServiceSpec& DynamicServiceSpec::AddComponent(
    std::string role, TypeId type_id, std::any config) {
    detail::ComponentPlanEntry entry;
    entry.role = std::move(role);
    entry.bind_to_service = true;
    entry.type_id = type_id;
    entry.config = std::move(config);
    m_plan.components.push_back(std::move(entry));
    return *this;
}

inline DynamicServiceSpec& DynamicServiceSpec::AddSupportComponent(
    std::string name, std::string type_key, std::any config) {
    detail::ComponentPlanEntry entry;
    entry.role = std::move(name);
    entry.bind_to_service = false;
    entry.type_key = std::move(type_key);
    entry.config = std::move(config);
    m_plan.components.push_back(std::move(entry));
    return *this;
}

inline DynamicServiceSpec& DynamicServiceSpec::AddSupportComponent(
    std::string name, TypeId type_id, std::any config) {
    detail::ComponentPlanEntry entry;
    entry.role = std::move(name);
    entry.bind_to_service = false;
    entry.type_id = type_id;
    entry.config = std::move(config);
    m_plan.components.push_back(std::move(entry));
    return *this;
}

inline DynamicServiceSpec& DynamicServiceSpec::BindComponent(
    std::string subject_component, std::string dep_role, std::string target_component) {
    m_plan.component_bindings.push_back(
        detail::ComponentBindingPlan{std::move(subject_component),
                                     std::move(dep_role),
                                     std::move(target_component)});
    return *this;
}

inline detail::ServiceAssemblyPlan DynamicServiceSpec::_TakePlan() {
    m_consumed = true;
    return std::move(m_plan);
}

inline bool DynamicServiceSpec::_Consumed() const noexcept {
    return m_consumed;
}

}
