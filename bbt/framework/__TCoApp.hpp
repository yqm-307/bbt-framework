#pragma once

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
result<TypeId> CoApp::RegisterServiceType(std::string type_key, ServiceTypeSpec spec) {
    auto type = _MakeType<S, CoServiceBase>(std::move(type_key), std::move(spec));
    if (!type)
        return result<TypeId>::err(std::move(type.error()));
    return m_registry->RegisterType(std::move(type.value()));
}

template <class C>
result<TypeId> CoApp::RegisterComponentType(std::string type_key, ComponentTypeSpec spec) {
    auto type = _MakeType<C, CoComponent>(std::move(type_key), std::move(spec));
    if (!type)
        return result<TypeId>::err(std::move(type.error()));
    return m_registry->RegisterType(std::move(type.value()));
}

template <class C>
bbt_co_async result<void> CoApp::CoInstallComponent(
    std::string name, typename C::Options options,
    const ComponentOptions& placement, const LifecycleOptions& life) {
    if (auto ctx = _CheckCoContext(); !ctx)
        return result<void>::err(std::move(ctx.error()));
    static_assert(std::is_base_of_v<CoComponent, C>,
                  "CoInstallComponent: C must derive from CoComponent");
    static_assert(!std::is_default_constructible_v<C>,
                  "CoInstallComponent: C constructor must accept only ConstructKey");
    static_assert(!std::is_destructible_v<C>,
                  "CoInstallComponent: C destructor must be protected or private");
    static_assert(!std::is_pointer_v<typename C::Options>, "raw pointers are not construction options");
    auto installed = _InstallComponentImpl(
        typeid(C), std::move(name), placement, life,
        [&options](detail::ConstructKey k) {
            return result<CoComponent*>::ok(detail::Registry::NewManaged<C>(k, std::move(options)));
        },
        [](CoComponent* p) { detail::Registry::DeleteManaged<C>(
                                 static_cast<C*>(p)); });
    if (!installed)
        return result<void>::err(std::move(installed.error()));
    return result<void>::ok();
}

template <class C>
bbt_co_async result<void> CoApp::CoUninstallComponent(
    std::string_view name, const ComponentOptions& placement,
    const LifecycleOptions& life) {
    if (auto ctx = _CheckCoContext(); !ctx)
        return result<void>::err(std::move(ctx.error()));
    static_assert(std::is_base_of_v<CoComponent, C>,
                  "CoUninstallComponent: C must derive from CoComponent");
    auto handle = FindComponent<C>(name, placement);
    if (!handle)
        return result<void>::err(std::move(handle.error()));
    return CoUninstall(handle.value(), life);
}

template <class S>
bbt_co_async result<void> CoApp::CoInstallService(ServiceOptions options) {
    return CoInstallService<S>(CoServiceStaticName<S>::Get(), std::move(options));
}

template <class S>
bbt_co_async result<void> CoApp::CoInstallService(std::string instance_name, ServiceOptions options) {
    if (auto ctx = _CheckCoContext(); !ctx)
        return result<void>::err(std::move(ctx.error()));
    std::shared_ptr<const detail::RegisteredType> registered;
    {
        std::lock_guard lk(m_registry->Mutex());
        registered = m_registry->FindCppTypeLocked(typeid(S));
    }
    auto installed = [&] {
        if (registered)
            return _InstallServiceImpl(*registered, std::move(instance_name), std::move(options));
        auto type = _MakeType<S, CoServiceBase>(CoServiceStaticName<S>::Get(), ServiceTypeSpec{});
        if (!type)
            return result<ObjectHandle>::err(std::move(type.error()));
        return _InstallServiceImpl(type.value(), std::move(instance_name), std::move(options));
    }();
    if (!installed)
        return result<void>::err(std::move(installed.error()));
    return result<void>::ok();
}

template <class S>
bbt_co_async result<void> CoApp::CoUninstallService(const LifecycleOptions& life) {
    if (auto ctx = _CheckCoContext(); !ctx)
        return result<void>::err(std::move(ctx.error()));
    static_assert(std::is_base_of_v<CoServiceBase, S>,
                  "CoUninstallService: S must derive from CoService<...>");
    std::string name = CoServiceStaticName<S>::Get();
    if (name.empty())
        return result<void>::err(MakeError(ErrorCode::InvalidArgument,
                                           "CoUninstallService: S must declare kServiceName"));
    auto handle = _FindServiceImpl(name, &typeid(S));
    if (!handle)
        return result<void>::err(std::move(handle.error()));
    return CoUninstall(handle.value(), life);
}

template <class A>
bbt_co_async result<void> CoApp::CoRegisterActorType(ActorOptions options) {
    if (auto ctx = _CheckCoContext(); !ctx)
        return result<void>::err(std::move(ctx.error()));
    static_assert(std::is_base_of_v<CoActor, A>,
                  "CoRegisterActorType: A must derive from CoActor");
    static_assert(!std::is_default_constructible_v<A>,
                  "CoRegisterActorType: A constructor must accept only ConstructKey");
    static_assert(!std::is_destructible_v<A>,
                  "CoRegisterActorType: A destructor must be protected or private");
    if (auto r = options.Validate(); !r)
        return r;

    std::string type = CoActorStaticName<A>::Get();
    if (type.empty())
        return result<void>::err(MakeError(ErrorCode::InvalidArgument,
                                           "CoInstallActor: A must declare a non-empty kActorType"));

    /**
     * 在有访问权的 Registry 中实例化构造与删除，保留原有编译期约束。
     */
    [[maybe_unused]] constexpr auto make =
        static_cast<A* (*)(detail::ConstructKey)>(&detail::Registry::NewManaged<A>);
    [[maybe_unused]] constexpr auto destroy = &detail::Registry::DeleteManaged<A>;
    using ActorBase = decltype(static_cast<CoActor*>(std::declval<A*>()));
    static_assert(std::is_same_v<decltype(static_cast<A*>(std::declval<ActorBase>())), A*>);
    return _RegisterActorType(typeid(A), std::move(type));
}

template <class A>
bbt_co_async result<void> CoApp::CoInstallActor(ActorOptions options) {
    return CoRegisterActorType<A>(std::move(options));
}

template <class A>
bbt_co_async result<void> CoApp::CoUninstallActor(const LifecycleOptions& life) {
    if (auto ctx = _CheckCoContext(); !ctx)
        return result<void>::err(std::move(ctx.error()));
    static_assert(std::is_base_of_v<CoActor, A>,
                  "CoUninstallActor: A must derive from CoActor");
    std::string type = CoActorStaticName<A>::Get();
    if (type.empty())
        return result<void>::err(MakeError(ErrorCode::InvalidArgument,
                                           "CoUninstallActor: A must declare kActorType"));
    return _UninstallActorTypeImpl(type, life);
}

template <class C>
result<ObjectHandle> CoApp::FindComponent(
    std::string_view name, const ComponentOptions& placement) const {
    static_assert(std::is_base_of_v<CoComponent, C>,
                  "FindComponent: C must derive from CoComponent");
    return _FindComponentImpl(&typeid(C), name, placement);
}

template <class C>
bbt_co_async result<ComponentHandle<C>> CoApp::CoBindComponent(
    const ObjectHandle& subject, std::string_view name,
    const ComponentOptions& placement, const LifecycleOptions& life) {
    return CoBindComponent<C>(subject, name, name, placement, life);
}

template <class C>
bbt_co_async result<ComponentHandle<C>> CoApp::CoBindComponent(
    const ObjectHandle& subject, std::string_view role, std::string_view target_name,
    const ComponentOptions& placement, const LifecycleOptions& life) {
    if (auto ctx = _CheckCoContext(); !ctx)
        return result<ComponentHandle<C>>::err(std::move(ctx.error()));
    static_assert(std::is_base_of_v<CoComponent, C>,
                  "CoBindComponent: C must derive from CoComponent");
    (void)life;
    auto r = _BindNamedComponent(typeid(C), subject, role, target_name, placement, false);
    if (!r)
        return result<ComponentHandle<C>>::err(std::move(r.error()));
    return result<ComponentHandle<C>>::ok(
        detail::MakeComponentHandle<C>(std::move(r.value())));
}

template <class C>
bbt_co_async result<ComponentHandle<C>> CoApp::CoRebindComponent(
    const ObjectHandle& subject, std::string_view slot, std::string_view target_name,
    const ComponentOptions& placement) {
    if (auto ctx = _CheckCoContext(); !ctx)
        return result<ComponentHandle<C>>::err(std::move(ctx.error()));
    static_assert(std::is_base_of_v<CoComponent, C>,
                  "CoRebindComponent: C must derive from CoComponent");
    auto r = _BindNamedComponent(typeid(C), subject, slot, target_name, placement, true);
    if (!r)
        return result<ComponentHandle<C>>::err(std::move(r.error()));
    return result<ComponentHandle<C>>::ok(
        detail::MakeComponentHandle<C>(std::move(r.value())));
}

template <class C>
bbt_co_async result<void> CoApp::CoUnbindComponent(
    const ObjectHandle& subject, std::string_view slot,
    const ComponentOptions& placement) {
    if (auto ctx = _CheckCoContext(); !ctx)
        return result<void>::err(std::move(ctx.error()));
    static_assert(std::is_base_of_v<CoComponent, C>,
                  "CoUnbindComponent: C must derive from CoComponent");
    return _UnbindComponentImpl(&typeid(C), subject, slot, &placement, nullptr);
}

template <class C>
bbt_co_async result<void> CoApp::CoUnbindComponent(
    const ObjectHandle& subject, std::string_view name,
    const ComponentOptions& placement, const LifecycleOptions& life) {
    if (auto ctx = _CheckCoContext(); !ctx)
        return result<void>::err(std::move(ctx.error()));
    static_assert(std::is_base_of_v<CoComponent, C>,
                  "CoUnbindComponent: C must derive from CoComponent");
    return _UnbindComponentImpl(&typeid(C), subject, name, &placement, &life);
}

}
