/**
 * @file MethodTable.hpp
 * @brief 把服务声明的 RPC 方法注册为可调用的处理函数。
 * KeyedMethodAt 从指定位置参数取 key。签名不受支持会编译失败；
 * 方法名为空或重复会在构建方法表时抛 std::invalid_argument。
 */
#pragma once

#include <cstdint>
#include <functional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <tuple>
#include <type_traits>
#include <typeinfo>
#include <utility>
#include <vector>

#include <bbt/infra/common/Codec.hpp>

#include <bbt/infra/common/PositionalCodec.hpp>

#include <bbt/coroutine/object/CoRuntimeOnly.hpp>

#include <bbt/framework/ExecutionPolicy.hpp>
#include <bbt/framework/CoRpc.hpp>
#include <bbt/framework/Component.hpp>
#include <bbt/framework/Result.hpp>
#include <bbt/framework/RpcMethods.hpp>
#include <bbt/framework/internal/ServiceBase.hpp>

namespace bbt::framework {

/**
 * @brief 服务方法直接调用；组件方法在接纳时绑定目标，执行时不再查角色。
 */
struct RpcMethod : public bbt::co::CoRuntimeOnly {
    using Invoker = std::function<result<std::vector<std::uint8_t>>(
        CoServiceBase&, const std::vector<std::uint8_t>&)>;
    using ComponentInvoker = result<std::vector<std::uint8_t>> (*)(
        CoComponent&, const std::vector<std::uint8_t>&);
    using KeyExtractor = std::function<result<std::string>(
        const std::vector<std::uint8_t>&)>;

    bbt_co_domain_only result<Invoker> BindForDispatch(const ObjectHandle& service) const;

    RpcMethod() = default;
    RpcMethod(std::string method_name, std::string req_schema, std::string resp_schema,
              Invoker invoker, KeyExtractor key_extractor = {}, std::string method_role = {},
              const std::type_info* comp_type = nullptr)
        : name(std::move(method_name)),
          request_schema(std::move(req_schema)),
          response_schema(std::move(resp_schema)),
          invoke(std::move(invoker)),
          extract_key(std::move(key_extractor)),
          role(std::move(method_role)),
          component_type(comp_type) {}

    std::string name;
    std::string request_schema;
    std::string response_schema;
    Invoker invoke;
    KeyExtractor extract_key;
    std::string role;
    const std::type_info* component_type = nullptr;
    ComponentInvoker invoke_component = nullptr;
};

/**
 * 单个服务实例的方法快照。发布后只读，变更时复制。
 */
class RpcMethodTable : public bbt::co::CoRuntimeOnly {
public:
    const RpcMethod* find(std::string_view name) const noexcept;
    bool AllowsRole(std::string_view role, const std::type_info& type) const noexcept;
    const std::vector<RpcMethod>& methods() const noexcept { return m_methods; }
    std::size_t size() const noexcept { return m_methods.size(); }

    /**
     * 构建期追加：空名/重名 → std::invalid_argument（启动期暴露）。
     */
    void Add(RpcMethod m);
    bool Remove(std::string_view name);

private:
    std::vector<RpcMethod> m_methods;
};

/**
 * 展开声明清单。空名和重名在构建期抛 std::invalid_argument。
 */
template <class... D>
bbt_co_domain_only RpcMethodTable BuildMethodTable(const detail::MethodList<D...>& list);

template <class T>
bbt_co_domain_only RpcMethodTable BuildMethodTable();

/**
 * 启动期校验——SerialByKey 服务的每个方法都必须经 KeyedMethodAt 安装
 * key 提取器。缺失 → err(InvalidArgument)，message 指明方法名。
 * Concurrent 不要求提取器；Concurrent 下声明 KeyedMethodAt 此处不拒绝。
 */
bbt_co_domain_only result<void> ValidateSerialKeying(const RpcMethodTable& table,
                                                     ExecutionPolicy execution);

}

#include <bbt/framework/internal/__TMethodTable.hpp>
