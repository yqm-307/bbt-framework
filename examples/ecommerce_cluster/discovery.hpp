/**
 * @file discovery.hpp
 * @brief Consul 发现组件（应用侧组装，不属于框架核心）。
 *
 * 职责：
 * - 通过受管组件借用 CoApp 的网络源，不拥有 Engine；
 * 单一 owner 协程在自己的栈帧内创建、使用并释放专属 http::Client +
 * bbt::infra::consul::Client（infra 已验收的 adapter，不重写协议），查询与
 * 登记请求经受控请求队列借用给 owner 串行执行；
 * - 对每个 watch 的逻辑服务跑一个阻塞查询循环，把权威快照整体发布到
 * framework::DynamicRouteTable（出站数据面只读内存）；
 * - 可选自注册/注销：业务进程把自身监听端点登记为某个逻辑服务名。
 *
 * 不承担：业务路由策略、重试业务请求、TTL/业务健康判定（TCP check 只证明端口
 * 可达）、把发现结果写进框架核心。
 *
 * 边界：
 * - 注册中心只接受 loopback 数值地址（infra adapter 的 fail-closed 校验）；
 * - 查询失败不刷新新鲜度，也不清空 last-known-good；超过路由表陈旧边界后
 * 由 Resolve 显式失败（RuntimeUnavailable），绝不无限使用陈旧地址；
 * - owner 在退出前关闭并释放协议客户端；watcher 和 owner 各自持有发现状态。
 * CoStop 通过组件 OnStop 等待本轮关闭完成，不关闭借用的网络源。
 */
#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <deque>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <bbt/coroutine/sync/CoWaiter.hpp>
#include <bbt/coroutine/syntax/Async.hpp>
#include <bbt/infra/common/Result.hpp>
#include <bbt/infra/consul/Client.hpp>
#include <bbt/framework/Component.hpp>

#include <bbt/framework/DynamicRouteTable.hpp>

namespace ecommerce {

class ConsulDiscoveryComponent final : public std::enable_shared_from_this<ConsulDiscoveryComponent> {
public:
    /**
     * agent_url 形如 http://127.0.0.1:<port>；watch_services 为逻辑服务名列表。
     */
    struct Options {
        std::string agent_url;
        std::chrono::milliseconds request_timeout{3000};
        std::chrono::milliseconds query_wait{2000};
        std::vector<std::string> watch_services;
    };

    static bbt::infra::result<std::shared_ptr<ConsulDiscoveryComponent>> Create(
        Options options,
        std::shared_ptr<bbt::framework::DynamicRouteTable> table);

    ~ConsulDiscoveryComponent() noexcept;

    ConsulDiscoveryComponent(const ConsulDiscoveryComponent&) = delete;
    ConsulDiscoveryComponent& operator=(const ConsulDiscoveryComponent&) = delete;

    /**
     * 在 CoApp::CoStart 成功后拉起 owner 与 watcher，等到每个 watch 的首个
     * 权威快照。首轮失败时调用方不得发布 ready，仍须通过 CoStop 收口。
     */
    bbt_co_async bbt::infra::result<void> StartWatching();

    /**
     * 自注册（受管协程上下文）：成功后记住 instance id 供 DeregisterSelf 使用。
     */
    bbt_co_async bbt::infra::result<void> RegisterSelf(
        std::string service, std::string instance_id, std::string address,
        std::uint16_t port);

    /**
     * 注销本进程的登记（受管协程上下文，幂等）。
     */
    bbt_co_async bbt::infra::result<void> DeregisterSelf();

    /**
     * 关闭口（受管协程调用，幂等）：等待 watcher 全部退出、owner 关闭并释放
     * 协议对象后返回，并读取 owner 的完成结果；不关闭借用的宿主 Engine。
     */
    bbt_co_async bbt::infra::result<void> Close(bbt::co::Deadline deadline);
    bool IsClosed() const noexcept;

    /**
     * 观测口：某服务最近一次成功发布的 revision（0 表示尚无成功查询）。
     */
    std::uint64_t Revision(std::string_view service) const;

    /**
     * 观测口：最近一次查询/注册失败原因（成功后被清空）。
     */
    std::string LastError() const;

private:
    friend class ConsulDiscoveryResource;

    struct Watch {
        std::string service;

        /**
         * 下一轮请求使用的 Consul index
         */
        std::uint64_t index{0};
        std::uint64_t revision{0};

        /**
         * 上一次发布的 endpoint 串
         */
        std::vector<std::string> endpoints;
        bool first_done{false};
        bool first_ok{false};
        std::string first_error;
    };

    /**
     * 受控请求：owner 协程串行消费，调用协程等待完成结果。
     */
    struct Request {
        enum class Kind {
            Watch,
            Register,
            Deregister
        };

        Kind kind{Kind::Watch};
        std::string service;
        std::uint64_t index{0};
        bbt::infra::consul::ServiceRegistration registration;
        std::string instance_id;
        std::mutex mtx;
        bool done{false};
        std::optional<bbt::infra::result<void>> void_result;
        std::optional<bbt::infra::result<bbt::infra::consul::ServiceSnapshot>> snapshot_result;
        bbt::co::sync::CoWaiter::SPtr waiter;
    };

    ConsulDiscoveryComponent(Options options,
                             std::shared_ptr<bbt::framework::DynamicRouteTable> table);

    bbt_co_async void _RunClients();
    bbt_co_async bbt::infra::result<bbt::infra::consul::ServiceSnapshot> _WatchOnce(
        std::string service, std::uint64_t index);
    bbt_co_async bbt::infra::result<void> _RegisterOnce(
        bbt::infra::consul::ServiceRegistration registration);
    bbt_co_async bbt::infra::result<void> _DeregisterOnce(std::string instance_id);
    bbt::infra::result<void> _EnqueueRequest(const std::shared_ptr<Request>& request);
    bbt_co_async bbt::infra::result<void> _AwaitVoidRequest(
        const std::shared_ptr<Request>& request);
    bbt_co_async bbt::infra::result<bbt::infra::consul::ServiceSnapshot> _AwaitWatchRequest(
        const std::shared_ptr<Request>& request);
    bbt_co_async void _WatchLoop(std::size_t watch_index);
    void _SetLastError(std::string message);
    bbt_co_async void _SleepWhileActive(std::chrono::milliseconds budget);

    Options m_options;
    std::shared_ptr<bbt::framework::DynamicRouteTable> m_table;
    std::shared_ptr<bbt::infra::net::ISource> m_source;

    /* 保护 m_watches/m_requests/m_last_error/m_registered_id 与 owner 状态。 */
    mutable std::mutex m_mtx;
    std::vector<Watch> m_watches;
    std::deque<std::shared_ptr<Request>> m_requests;
    std::size_t m_watchers_active{0};
    std::string m_last_error;
    std::string m_registered_id;
    std::string m_registered_service;

    bbt::co::sync::CoWaiter m_owner_wake;
    bbt::co::sync::CoWaiter m_owner_start_wake;
    bbt::co::sync::CoWaiter m_owner_done_wake;
    bool m_owner_started{false};
    bool m_owner_ready{false};
    bool m_owner_start_done{false};
    std::optional<bbt::infra::result<void>> m_owner_start_result;
    bool m_owner_done{false};
    std::optional<bbt::infra::result<void>> m_owner_result;

    std::atomic<bool> m_stop{false};
    std::atomic<bool> m_closed{false};
    std::atomic<bool> m_started{false};
};

/**
 * @brief 把发现状态接入 App 生命周期；共享网络只在 OnStart 借用，拨号留到 CoStart 后。
 */
class ConsulDiscoveryResource final : public bbt::framework::CoComponent {
public:
    using Options = std::shared_ptr<ConsulDiscoveryComponent>;

    ConsulDiscoveryResource(bbt::framework::detail::ConstructKey key, Options discovery);

protected:
    ~ConsulDiscoveryResource() noexcept override = default;
    bbt_co_async bbt::framework::result<void> OnStart() override;
    bbt_co_async bbt::framework::result<void> OnStop(bbt::co::Deadline deadline) override;

private:
    friend class bbt::framework::detail::Registry;
    Options m_discovery;
};

}
