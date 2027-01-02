/**
 * @file HttpIngress.hpp
 * @brief 主动声明式 HTTP/1.1 协议入站扩展（bbt::framework_http）。
 *
 * 业务 Service 在 OnStart() 中调用 Publish(Handle(), prefix, std::move(router)) 挂载路由，
 * 在 OnStop() 中调用 Unpublish(Handle()) 摘除；即使忘记摘除，核心执行租约也会在停服后
 * 立即拒绝新请求（503），且后续重合成会自动修剪失效路由。
 */
#pragma once

#include <cstddef>
#include <functional>
#include <memory>
#include <optional>
#include <string>

#include <bbt/coroutine/sync/WaitTypes.hpp>
#include <bbt/coroutine/syntax/Async.hpp>
#include <bbt/infra/common/NetworkTypes.hpp>
#include <bbt/infra/http/Router.hpp>
#include <bbt/infra/http/Server.hpp>

#include <bbt/framework/ProtocolIngress.hpp>

namespace bbt::framework::ext::http {

namespace detail {
struct HttpIngressTestAccess;
}

/**
 * @brief HTTP 入站扩展监听配置。
 */
class IngressOptions {
public:
    IngressOptions& Listen(std::string uri);

    const std::optional<std::string>& ListenUri() const noexcept { return m_listen_uri; }
    const bbt::infra::ListenAddress& ListenAddr() const noexcept { return m_listen_addr; }

private:
    std::optional<std::string> m_listen_uri;
    bbt::infra::ListenAddress m_listen_addr{};
};

/**
 * @brief 基于 bbtools-infra 原生 HTTP/1.1 Server 的协议入站扩展。
 */
class HttpIngress final : public bbt::framework::IProtocolIngress {
public:
    static std::shared_ptr<HttpIngress> Create(IngressOptions options);

    ~HttpIngress() noexcept override;

    HttpIngress(const HttpIngress&) = delete;
    HttpIngress& operator=(const HttpIngress&) = delete;

    /**
     * @brief 为处于 Starting/Running 的服务发布或替换冻结 HTTP 路由（受代次租约与可选并发上限保护）。
     */
    bbt_co_domain_only result<void> Publish(const ObjectHandle& service,
                                            std::string prefix,
                                            bbt::infra::http::Router router,
                                            std::size_t max_inflight = 0);

    /**
     * @brief 摘除指定服务已发布的 HTTP 路由（幂等）。
     */
    bbt_co_domain_only result<void> Unpublish(const ObjectHandle& service);

    result<void> AttachRuntime(IngressRuntime runtime) override;
    result<void> ValidateConfig(const bbt::infra::NetworkLimits& limits) const override;
    std::optional<bbt::infra::ListenAddress> ListenAddress() const override;
    bbt_co_async result<void> Start(const IngressTransport& transport,
                                    bbt::co::Deadline deadline) override;
    void StopAccepting() noexcept override;
    bbt_co_async result<void> CoDrain(bbt::co::Deadline deadline) override;
    void Release() noexcept override;
    void Close(Error reason) noexcept override;
    bbt_co_async result<void> CoWaitReleased(bbt::co::Deadline deadline) override;
    std::string BoundEndpoint() const override;

private:
    explicit HttpIngress(IngressOptions options);

    struct Impl;
    std::shared_ptr<Impl> m_impl;

    friend struct detail::HttpIngressTestAccess;
};

namespace detail {

struct HttpIngressTestAccess {
    static std::shared_ptr<const bbt::infra::http::ServerHandler> CurrentHandler(
        const HttpIngress& ingress);
    static void SetPublishBuildHook(HttpIngress& ingress, std::function<void()> hook);
    static void InjectOwnerFault(HttpIngress& ingress, Error error);
    static bool HasServer(const HttpIngress& ingress);
    static bool OwnerReleased(const HttpIngress& ingress);
};

}

}
