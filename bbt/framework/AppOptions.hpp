#pragma once
/** @brief 应用启动、生命周期和出站路由的装配选项。 */

#include <chrono>
#include <cstddef>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include <bbt/infra/common/NetworkTypes.hpp>

#include <bbt/framework/DynamicRouteTable.hpp>
#include <bbt/framework/Result.hpp>
#include <bbt/framework/RpcPolicy.hpp>

namespace bbt::framework {

/**
 * @brief 显式配置的静态出站路由（服务名 → "host:port" endpoint）。
 */
struct StaticRoute {
    std::string service_name;
    std::string address;
};

/**
 * @brief CoApp 的对象、绑定、观察订阅和受管任务额度。
 */
struct AppLimits {
    std::size_t max_objects = 256;
    std::size_t max_bindings = 512;
    std::size_t max_observers = 64;
    std::size_t max_tasks = 256;
};

/**
 * @brief CoApp 装配选项。
 *
 * 不启用网络的应用可使用默认值。绑定、观察与任务额度为 0 时禁用对应接纳。
 */
class AppOptions {
public:
    /**
     * @brief 配置监听地址："host:port"（port 0 = 随机端口）。格式非法时
     *        登记为空 host，由 CoStart 报告 InvalidArgument。
     */
    AppOptions& Listen(std::string uri);

    /**
     * @brief 配置 HTTP/1.1 入站监听地址："host:port"（port 0 = 随机端口）。
     *        单 Engine 与 Listen(RPC) 互斥，同时设置时 CoStart 返回 InvalidArgument。
     */
    AppOptions& ListenHttp(std::string uri);

    /**
     * @brief 设置 App 额度；对象额度包含 App 本身且必须为正。
     */
    AppOptions& SetAppLimits(AppLimits limits);
    /**
     * @brief 关闭收口总预算（须为正）。
     */
    AppOptions& SetShutdownBudget(std::chrono::milliseconds budget) {
        m_shutdown_budget = budget;
        return *this;
    }
    /**
     * @brief 各生命周期步骤默认预算（须为正；未显式 SetDeadline 时使用）。
     */
    AppOptions& SetLifecycleBudget(std::chrono::milliseconds budget) {
        m_lifecycle_budget = budget;
        return *this;
    }
    /**
     * @brief 配置静态出站路由（重复服务名以首次为准，CoStart 校验拒绝重复）。
     */
    AppOptions& AddRoute(std::string service, std::string endpoint) {
        m_static_routes.push_back(StaticRoute{std::move(service),
                                              std::move(endpoint)});
        return *this;
    }
    /**
     * @brief 会话身份（必填当配置了监听；trusted-network identity 不是认证凭据）。
     */
    AppOptions& SetLocalIdentity(std::string identity) {
        m_local_identity = std::move(identity);
        return *this;
    }
    /**
     * @brief 出站策略；nullptr 使用默认策略（App 持有至析构）。
     */
    AppOptions& SetRpcPolicy(std::shared_ptr<RpcPolicy> policy) {
        m_rpc_policy = std::move(policy);
        return *this;
    }
    /**
     * @brief 可选动态路由表：发现提供方发布快照，出站按逻辑服务名解析；
     *        已配置的服务名优先于静态路由且不回退。
     */
    AppOptions& SetDynamicRoutes(std::shared_ptr<DynamicRouteTable> table) {
        m_dynamic_routes = std::move(table);
        return *this;
    }
    /**
     * @brief 网络限额（帧上限/正文上限等；CoStart 校验）。
     */
    AppOptions& SetNetworkLimits(bbt::infra::NetworkLimits limits) {
        m_network_limits = std::move(limits);
        return *this;
    }

    /**
     * @brief 监听地址串（未设为空）。
     */
    const std::optional<std::string>& ListenUri() const noexcept { return m_listen; }
    /**
     * @brief 解析后的监听地址（host 非空即合法；port 0 = 随机端口）。
     */
    const bbt::infra::ListenAddress& ListenAddr() const noexcept {
        return m_listen_addr;
    }

    /**
     * @brief HTTP 入站监听地址串（未设为空）。
     */
    const std::optional<std::string>& ListenHttpUri() const noexcept { return m_listen_http; }

    /**
     * @brief 解析后的 HTTP 入站监听地址（host 非空即合法；port 0 = 随机端口）。
     */
    const bbt::infra::ListenAddress& ListenHttpAddr() const noexcept {
        return m_listen_http_addr;
    }
    /**
     * @brief 最大受管对象数。
     */
    std::size_t MaxObjects() const noexcept { return m_max_objects; }
    /**
     * @brief 最大绑定边数。
     */
    std::size_t MaxBindings() const noexcept { return m_max_bindings; }
    /**
     * @brief 最大观察订阅数。
     */
    std::size_t MaxObservers() const noexcept { return m_max_observers; }

    /**
     * @brief 最大在途受管任务数，包含等待调度和正在执行的任务。
     */
    std::size_t MaxTasks() const noexcept { return m_max_tasks; }
    /**
     * @brief 关闭收口预算。
     */
    std::chrono::milliseconds ShutdownBudget() const noexcept {
        return m_shutdown_budget;
    }
    /**
     * @brief 生命周期默认预算。
     */
    std::chrono::milliseconds LifecycleBudget() const noexcept {
        return m_lifecycle_budget;
    }
    /**
     * @brief 静态出站路由。
     */
    const std::vector<StaticRoute>& StaticRoutes() const noexcept {
        return m_static_routes;
    }
    /**
     * @brief 会话身份（未设为空）。
     */
    const std::string& LocalIdentity() const noexcept { return m_local_identity; }
    /**
     * @brief 出站策略（未设为空）。
     */
    const std::shared_ptr<RpcPolicy>& RpcPolicyPtr() const noexcept { return m_rpc_policy; }
    /**
     * @brief 动态路由表（未设为空）。
     */
    const std::shared_ptr<DynamicRouteTable>& DynamicRoutes() const noexcept {
        return m_dynamic_routes;
    }
    /**
     * @brief 网络限额。
     */
    const bbt::infra::NetworkLimits& NetworkLimits() const noexcept {
        return m_network_limits;
    }

    /**
     * @brief 校验对象额度和生命周期预算为正。
     */
    result<void> Validate() const;

private:
    std::optional<std::string> m_listen;
    bbt::infra::ListenAddress m_listen_addr{};
    std::optional<std::string> m_listen_http;
    bbt::infra::ListenAddress m_listen_http_addr{};
    std::vector<StaticRoute> m_static_routes;
    std::string m_local_identity;
    std::shared_ptr<RpcPolicy> m_rpc_policy;
    std::shared_ptr<DynamicRouteTable> m_dynamic_routes;
    bbt::infra::NetworkLimits m_network_limits;
    std::size_t m_max_objects = AppLimits{}.max_objects;
    std::size_t m_max_bindings = AppLimits{}.max_bindings;
    std::size_t m_max_observers = AppLimits{}.max_observers;
    std::size_t m_max_tasks = AppLimits{}.max_tasks;
    std::chrono::milliseconds m_shutdown_budget{5000};
    std::chrono::milliseconds m_lifecycle_budget{5000};
};

} // namespace bbt::framework
