#pragma once
/**
 * @brief 业务服务从 CoService 派生，用模板参数列出允许绑定的组件类型。
 */

#include <string>
#include <string_view>
#include <type_traits>
#include <typeinfo>

#include <bbt/framework/Address.hpp>
#include <bbt/framework/Component.hpp>
#include <bbt/framework/Object.hpp>
#include <bbt/framework/Result.hpp>
#include <bbt/framework/internal/Registry.hpp>
#include <bbt/framework/internal/ServiceBase.hpp>

namespace bbt::framework {

class MonitorWriter;

/**
 * @brief 声明服务可以使用哪些组件。
 *
 * 模板参数不会创建或绑定组件；绑定在启动前冻结，运行期无锁查找。
 * 通过 CoApp::CoInstallService 安装。派生类用 detail::ConstructKey 构造，析构函数不对外开放。
 *
 * @tparam Components 服务允许绑定的组件类型。
 */
template <class... Components>
class CoService : public CoServiceBase {
public:
    /**
     * @brief 编译期判定 C 是否在本服务的组件声明集合内。
     */
    template <class C>
    static constexpr bool kAllowsComponent =
        (std::is_same_v<C, Components> || ...);

protected:
    /**
     * @brief 受控构造，只接受 Registry 发放的 ConstructKey。
     */
    explicit CoService(detail::ConstructKey key);
    ~CoService() noexcept override = default;

    /**
     * @brief 不获取 Registry 全局锁读取冻结绑定快照中的组件指针。
     *
     * 编译期要求 C 已在 Components... 中声明；成功命中路径不加 Registry 全局锁、
     * 不做堆分配（错误路径会构造诊断消息）。返回的非拥有指针在受保护的生命周期
     * hook、RPC 或受管任务执行期间有效；控制面应使用 CoApp::GetComponent<C>。
     *
     * @tparam C 组件类型，必须在 Components... 中声明。
     * @param name 绑定角色名。
     * @return 成功返回非空组件指针；非协程返回 InvalidContext，
     *         name 未绑定返回 NotFound，类型不匹配返回 InvalidArgument。
     */
    template <class C>
    result<C*> GetComponent(std::string_view name) const;

private:
    bool _AllowsComponent(const std::type_info& t) const noexcept override;

    friend class detail::Registry;
    friend class CoApp;
};

/**
 * @brief 读取 Service 类型声明的静态服务名 S::kServiceName。
 *
 * @tparam S Service 类型，可选声明 static constexpr std::string_view kServiceName。
 * @return 声明存在时返回其副本；缺失时返回空串，由安装校验处理。
 */
template <class S, class = void>
struct CoServiceStaticName {
    static std::string Get();
};

/**
 * @brief CoServiceStaticName 的偏特化：S 声明了 kServiceName 时取其值。
 */
template <class S>
struct CoServiceStaticName<S, std::void_t<decltype(S::kServiceName)>> {
    static std::string Get();
};

} // namespace bbt::framework

#include <bbt/framework/__TCoService.hpp>
