#pragma once

#include <memory>
#include <utility>
#include <bbt/framework/Component.hpp>
#include <bbt/infra/net/Address.hpp>
#include <bbt/infra/redis/Client.hpp>

namespace bbt::framework {

/**
 * @brief 在多个服务间共享 Redis 客户端，拨号由所属 App 的宿主网络提供。
 * 组件启动只创建客户端；使用者在网络就绪后显式 Connect。
 */
class RedisNetResource final : public CoComponent {
public:
    /**
     * @brief Redis 目标地址和可选的连接握手配置。
     */
    class Options {
    public:
        /**
         * @brief 设置数值 IPv4 或 IPv6 地址。
         */
        Options& SetAddress(bbt::infra::net::Address address) {
            m_address = std::move(address);
            return *this;
        }

        /**
         * @brief 设置每次显式 Connect 时使用的握手配置。
         */
        Options& SetHandshake(bbt::infra::redis::RedisHandshake handshake) {
            m_handshake = std::move(handshake);
            return *this;
        }

        const bbt::infra::net::Address& Address() const noexcept { return m_address; }
        const bbt::infra::redis::RedisHandshake& Handshake() const noexcept { return m_handshake; }

    private:
        bbt::infra::net::Address m_address;
        bbt::infra::redis::RedisHandshake m_handshake;
    };

    /**
     * @brief 重载控制选项：截止期限与是否预建时先探活建连。
     */
    class ReloadOptions {
    public:
        /**
         * @brief 设置本次重载的绝对截止期限；默认 Deadline::max() 由组件采用有界默认期限。
         */
        ReloadOptions& SetDeadline(bbt::co::Deadline deadline) {
            m_deadline = deadline;
            return *this;
        }

        /**
         * @brief 设置切换前是否对候选客户端执行 Connect 探活（默认开启）。
         */
        ReloadOptions& SetVerifyConnect(bool enabled) {
            m_verify_connect = enabled;
            return *this;
        }

        bbt::co::Deadline Deadline() const noexcept { return m_deadline; }
        bool VerifyConnect() const noexcept { return m_verify_connect; }

    private:
        bbt::co::Deadline m_deadline = bbt::co::Deadline::max();
        bool m_verify_connect = true;
    };

    /**
     * @brief 仅 Registry 经 ConstructKey 安装组件。
     */
    RedisNetResource(detail::ConstructKey key, Options options);

    /**
     * @brief 获取当前生效客户端的共享指针快照；未开启或已停止时返回 Closed。
     *
     * 共享指针保活对象本体以避免 UAF，但不阻止 CoReload/OnStop 对旧客户端执行逻辑
     * Close；切换或停止后旧快照上的操作可能返回 Closed 或网络错误。业务不得擅自
     * 长期缓存或替代资源组件管理关闭权。
     */
    result<std::shared_ptr<bbt::infra::redis::CoRedisCli>> Client() const;

    /**
     * @brief 在受管协程中热重载 Redis 客户端配置。
     *
     * 执行顺序：预检状态与 deadline → 预建候选客户端（按需 Connect 探活）→ 复查期限
     * 与框架生命周期门禁并原子切换生效快照 → 锁外关闭旧客户端 → 触发 Reloaded 观察事件。
     * 并发重载返回 Overloaded，非协程返回 InvalidContext，未开启或停止中返回 Closed；
     * 预建、探活或超时失败保留旧连接不变。
     */
    bbt_co_async result<void> CoReload(Options options, ReloadOptions reload);
    bbt_co_async result<void> CoReload(Options options);

    /**
     * @brief 客户端未发布或已摘除时为 true；不反映宿主网络状态。
     */
    bool IsClosed() const noexcept;

protected:
    ~RedisNetResource() noexcept override;
    bbt_co_async result<void> OnStart() override;
    bbt_co_async result<void> OnStop(bbt::co::Deadline deadline) override;

private:
    struct ReloadGate;

    std::shared_ptr<bbt::infra::redis::CoRedisCli> LoadClient() const noexcept;
    void CloseClient() noexcept;

    const Options m_options;
    std::shared_ptr<ReloadGate> m_reload_gate;
    std::shared_ptr<bbt::infra::net::ISource> m_source;
    std::shared_ptr<bbt::infra::redis::CoRedisCli> m_client;

    friend class detail::Registry;
};

}
