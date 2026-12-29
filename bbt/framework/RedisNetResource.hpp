#pragma once

#include <functional>
#include <memory>
#include <type_traits>
#include <utility>
#include <bbt/framework/Component.hpp>
#include <bbt/infra/net/Address.hpp>
#include <bbt/infra/redis/Client.hpp>

namespace bbt::framework {
namespace detail {
template <class T>
struct RedisCallbackResult {
    using Type = result<T>;
};

template <class T>
struct RedisCallbackResult<result<T>> {
    using Type = result<T>;
};
}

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
     * @brief 仅 Registry 经 ConstructKey 安装组件。
     */
    RedisNetResource(detail::ConstructKey key, Options options);

    /**
     * @brief 在回调（含挂起期间）内保活客户端，仅借出引用，不转移关闭权。
     * 使用 Redis 协程操作时须处于受管协程；不得保存客户端引用、另起任务使用或关闭客户端。
     * @tparam Fn 接受 CoRedisCli&，返回 result<T>、独立拥有的值 T 或 void。
     * @param fn 在客户端已发布且未摘除时同步调用的回调。
     * @return result<T> 原样返回，普通值包装为 result<T>；未发布或已摘除时返回 Closed。
     */
    template <class Fn>
    bbt_co_async auto WithClient(Fn&& fn) {
        using Return = std::invoke_result_t<Fn, bbt::infra::redis::CoRedisCli&>;
        static_assert(!std::is_reference_v<Return>, "WithClient requires a value result");
        using Value = std::remove_cv_t<Return>;
        using Result = typename detail::RedisCallbackResult<Value>::Type;
        if (!bbt::co::IsInCoroutineContext())
            return Result::err(MakeError(ErrorCode::InvalidContext, "Redis WithClient requires coroutine context"));
        const auto client = LoadClient();
        if (!client)
            return Result::err(MakeError(ErrorCode::Closed, "Redis component is not open"));
        if constexpr (std::is_same_v<Value, Result>) {
            return std::invoke(std::forward<Fn>(fn), *client);
        } else if constexpr (std::is_void_v<Value>) {
            std::invoke(std::forward<Fn>(fn), *client);
            return Result::ok();
        } else {
            return Result::ok(std::invoke(std::forward<Fn>(fn), *client));
        }
    }

    /**
     * @brief 客户端未发布或已摘除时为 true；不反映宿主网络状态。
     */
    bool IsClosed() const noexcept;

protected:
    ~RedisNetResource() noexcept override;
    bbt_co_async result<void> OnStart() override;
    bbt_co_async result<void> OnStop(bbt::co::Deadline deadline) override;

private:
    std::shared_ptr<bbt::infra::redis::CoRedisCli> LoadClient() const noexcept;
    void CloseClient() noexcept;

    const Options m_options;
    std::shared_ptr<bbt::infra::redis::CoRedisCli> m_client;

    friend class detail::Registry;
};
}
