/**
 * @brief 先拼装 Service（及其私有组件与组件间依赖边），再一次性安装到 CoApp。
 *
 * ServiceSpec<S>（强类型）与 DynamicServiceSpec（动态类型目录）均为 move-only、
 * 单次消费的装配规格：构造时不做登记、不调用业务 hook；交由 CoApp::CoInstallService
 * 或 CoApp::CoCreateService 后统一归一化为内部装配计划执行全量预校验与原子安装。
 */
#pragma once

#include <any>
#include <functional>
#include <memory>
#include <string>
#include <type_traits>
#include <typeinfo>
#include <utility>
#include <vector>

#include <bbt/coroutine/object/CoRuntimeOnly.hpp>

#include <bbt/framework/CoService.hpp>
#include <bbt/framework/Component.hpp>
#include <bbt/framework/Object.hpp>
#include <bbt/framework/Result.hpp>
#include <bbt/framework/internal/MethodTable.hpp>

namespace bbt::framework {

class CoApp;

namespace detail {

/**
 * @brief move-only 组件构造工厂，确保组件 Options（含不可拷贝类型）单次消费。
 */
struct ComponentFactory : public bbt::co::CoRuntimeOnly {
    virtual ~ComponentFactory() = default;
    virtual result<CoComponent*> Create(ConstructKey key) = 0;
};

struct ComponentPlanEntry : public bbt::co::CoRuntimeOnly {
    std::string role;
    bool bind_to_service{true};
    std::string type_key;
    TypeId type_id{};
    const std::type_info* cpp_type = nullptr;
    std::any config;
    std::unique_ptr<ComponentFactory> factory;
    void (*destroy)(CoComponent*) = nullptr;
};

struct ComponentBindingPlan {
    std::string subject_component;
    std::string dep_role;
    std::string target_component;
};

struct ServiceAssemblyPlan : public bbt::co::CoRuntimeOnly {
    std::string service_type_key;
    TypeId service_type_id{};
    const std::type_info* service_cpp_type = nullptr;
    std::string instance_name;
    ServiceOptions options;
    result<CoServiceBase*> (*make_service)(ConstructKey, const ConfigParser&, std::any) = nullptr;
    void (*delete_service)(CoServiceBase*) = nullptr;
    RpcMethodTable (*build_methods)() = nullptr;
    std::vector<ComponentPlanEntry> components;
    std::vector<ComponentBindingPlan> component_bindings;
};

}

/**
 * @brief 强类型服务装配规格：在安装到 CoApp 前声明服务选项、私有组件与组件依赖。
 *
 * 严格 move-only、单次消费；所有组件均归属本服务私有，不支持跨服务共享运行期实例。
 */
template <class S>
class ServiceSpec : public bbt::co::CoRuntimeOnly {
public:
    explicit ServiceSpec(std::string instance_name = {});

    ServiceSpec(const ServiceSpec&) = delete;
    ServiceSpec& operator=(const ServiceSpec&) = delete;
    ServiceSpec(ServiceSpec&&) noexcept = default;
    ServiceSpec& operator=(ServiceSpec&&) noexcept = default;

    /**
     * @brief 设置服务运行选项（执行策略、并发上限、逻辑地址、HTTP 前缀与构造配置）。
     */
    ServiceSpec& SetOptions(ServiceOptions options);

    /**
     * @brief 添加服务直接使用的私有组件，并自动绑定 (service, role) -> component(role)。
     *
     * 编译期要求 C 在 S 继承的 CoService<Components...> 声明集合内。
     */
    template <class C>
    ServiceSpec& AddComponent(std::string role, typename C::Options options);

    /**
     * @brief 添加仅服务内部其他组件依赖的私有支撑组件（不直接绑定到 Service）。
     */
    template <class C>
    ServiceSpec& AddSupportComponent(std::string name, typename C::Options options);

    /**
     * @brief 声明同服务内组件间依赖边：(subject_component, dep_role) -> target_component。
     */
    ServiceSpec& BindComponent(std::string subject_component,
                               std::string dep_role,
                               std::string target_component);

private:
    detail::ServiceAssemblyPlan _TakePlan();
    bool _Consumed() const noexcept { return m_consumed; }

    detail::ServiceAssemblyPlan m_plan;
    bool m_consumed{false};
    friend class CoApp;
};

/**
 * @brief 动态类型目录服务装配规格：按已注册 type_key 或 TypeId 拼装服务与私有组件。
 *
 * 严格 move-only、单次消费；与 ServiceSpec<S> 共用同一内部校验与安装路径。
 */
class DynamicServiceSpec : public bbt::co::CoRuntimeOnly {
public:
    DynamicServiceSpec(std::string type_key, std::string instance_name);
    DynamicServiceSpec(TypeId type_id, std::string instance_name);

    DynamicServiceSpec(const DynamicServiceSpec&) = delete;
    DynamicServiceSpec& operator=(const DynamicServiceSpec&) = delete;
    DynamicServiceSpec(DynamicServiceSpec&&) noexcept = default;
    DynamicServiceSpec& operator=(DynamicServiceSpec&&) noexcept = default;

    DynamicServiceSpec& SetOptions(ServiceOptions options);

    DynamicServiceSpec& AddComponent(std::string role, std::string type_key, std::any config = {});
    DynamicServiceSpec& AddComponent(std::string role, TypeId type_id, std::any config = {});

    DynamicServiceSpec& AddSupportComponent(std::string name, std::string type_key, std::any config = {});
    DynamicServiceSpec& AddSupportComponent(std::string name, TypeId type_id, std::any config = {});

    DynamicServiceSpec& BindComponent(std::string subject_component,
                                      std::string dep_role,
                                      std::string target_component);

private:
    detail::ServiceAssemblyPlan _TakePlan();
    bool _Consumed() const noexcept { return m_consumed; }

    detail::ServiceAssemblyPlan m_plan;
    bool m_consumed{false};
    friend class CoApp;
};

}

#include <bbt/framework/__TServiceSpec.hpp>
