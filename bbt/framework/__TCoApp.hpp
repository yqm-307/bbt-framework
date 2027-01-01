#pragma once

#include <bbt/framework/CoApp.hpp>

namespace bbt::framework {

namespace detail {

template <class T, class = void>
inline constexpr bool HasConstructionOptions = false;

template <class T>
inline constexpr bool HasConstructionOptions<T, std::void_t<typename T::Options>> = true;

}

template <class T, class Base>
result<Base*> CoApp::_ConstructConfigured(detail::ConstructKey key, const detail::ConfigParser& parser, std::any config) {
    using Made = result<Base*>;
    if constexpr (detail::HasConstructionOptions<T>) {
        using Options = typename T::Options;
        if constexpr (std::is_pointer_v<Options>) {
            return Made::err(MakeError(ErrorCode::InvalidArgument, "raw pointers are not construction options"));
        } else {
            if (!config.has_value()) {
                if constexpr (std::is_default_constructible_v<Options>)
                    return Made::ok(detail::Registry::NewManaged<T>(key, Options{}));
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
                return Made::ok(detail::Registry::NewManaged<T>(key, std::move(*options)));
            return Made::err(MakeError(ErrorCode::InvalidArgument, "configuration must match the registered Options type"));
        }
    } else {
        if (config.has_value())
            return Made::err(MakeError(ErrorCode::InvalidArgument, "this type does not accept construction options"));
        return Made::ok(detail::Registry::NewManaged<T>(key));
    }
}

template <class T, class Base, class Spec>
result<detail::RegisteredType> CoApp::_MakeType(std::string type_key, Spec spec) {
    static_assert(std::is_base_of_v<Base, T>);
    static_assert(!std::is_default_constructible_v<T>);
    static_assert(!std::is_destructible_v<T>, "managed destructor must be protected or private");
    constexpr bool service = std::is_same_v<Base, CoServiceBase>;
    using Entry = result<detail::RegisteredType>;
    if (spec.m_config_type) {
        if constexpr (detail::HasConstructionOptions<T>) {
            if (*spec.m_config_type != typeid(typename T::Options))
                return Entry::err(MakeError(ErrorCode::InvalidArgument, "config parser Options mismatch for type '" + type_key + "'"));
        } else {
            return Entry::err(MakeError(ErrorCode::InvalidArgument, "config parser requires Options on type '" + type_key + "'"));
        }
    }
    detail::RegisteredType type{};
    type.info = {{}, std::move(type_key), service ? ObjectKind::Service : ObjectKind::Component, std::move(spec.dependencies)};
    type.cpp_type = &typeid(T);
    type.parse = std::move(spec.m_parse);
    const auto destroy = [](Base* object) { detail::Registry::DeleteManaged<T>(static_cast<T*>(object)); };
    if constexpr (service) {
        type.make_service = &_ConstructConfigured<T, Base>;
        type.delete_service = destroy;
        type.build_methods = &BuildMethodTable<T>;
    } else {
        type.make_component = &_ConstructConfigured<T, Base>;
        type.delete_component = destroy;
    }
    return Entry::ok(std::move(type));
}

template <class S>
bbt_co_domain_only result<TypeId> CoApp::RegisterServiceType(std::string type_key, ServiceTypeSpec spec) {
    if (auto ctx = _CheckCoContext(); !ctx)
        return result<TypeId>::err(std::move(ctx.error()));
    auto type = _MakeType<S, CoServiceBase>(std::move(type_key), std::move(spec));
    if (!type)
        return result<TypeId>::err(std::move(type.error()));
    return _RegisterType(std::move(type.value()));
}

template <class C>
bbt_co_domain_only result<TypeId> CoApp::RegisterComponentType(std::string type_key, ComponentTypeSpec spec) {
    if (auto ctx = _CheckCoContext(); !ctx)
        return result<TypeId>::err(std::move(ctx.error()));
    auto type = _MakeType<C, CoComponent>(std::move(type_key), std::move(spec));
    if (!type)
        return result<TypeId>::err(std::move(type.error()));
    return _RegisterType(std::move(type.value()));
}

template <class S>
bbt_co_async result<ObjectHandle> CoApp::CoInstallService(ServiceOptions options) {
    return bbt_co_await CoInstallService<S>(CoServiceStaticName<S>::Get(), std::move(options));
}

template <class S>
bbt_co_async result<ObjectHandle> CoApp::CoInstallService(std::string instance_name, ServiceOptions options) {
    ServiceSpec<S> spec(std::move(instance_name));
    spec.SetOptions(std::move(options));
    return bbt_co_await CoInstallService(std::move(spec));
}

template <class S>
bbt_co_async result<ObjectHandle> CoApp::CoInstallService(ServiceSpec<S> spec) {
    if (auto ctx = _CheckCoContext(); !ctx)
        return result<ObjectHandle>::err(std::move(ctx.error()));
    if (spec._Consumed()) {
        return result<ObjectHandle>::err(MakeError(
            ErrorCode::InvalidArgument, "CoInstallService: ServiceSpec already consumed"));
    }
    return bbt_co_await _InstallServicePlan(spec._TakePlan());
}

template <class C>
result<ObjectHandle> CoApp::FindServiceComponent(
    const ObjectHandle& service, std::string_view role) const {
    static_assert(std::is_base_of_v<CoComponent, C>,
                  "FindServiceComponent: C must derive from CoComponent");
    return _FindServiceComponentImpl(service, &typeid(C), role);
}

template <class C>
result<std::shared_ptr<C>> CoApp::GetServiceComponent(
    const ObjectHandle& service, std::string_view role) const {
    static_assert(std::is_base_of_v<CoComponent, C>,
                  "GetServiceComponent: C must derive from CoComponent");
    auto r = _GetServiceComponentImpl(service, typeid(C), role);
    if (!r)
        return result<std::shared_ptr<C>>::err(std::move(r.error()));
    return result<std::shared_ptr<C>>::ok(std::static_pointer_cast<C>(std::move(r.value())));
}

}
