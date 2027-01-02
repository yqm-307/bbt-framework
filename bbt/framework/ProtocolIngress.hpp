/**
 * @file ProtocolIngress.hpp
 * @brief 极简协议无关入站契约：核心仅驱动传输生命周期与排空，不感知具体协议或服务路由。
 */
#pragma once

#include <cstdint>
#include <memory>
#include <optional>
#include <string>

#include <bbt/coroutine/object/CoRuntimeOnly.hpp>
#include <bbt/coroutine/sync/WaitTypes.hpp>
#include <bbt/coroutine/syntax/Async.hpp>
#include <bbt/infra/common/NetworkTypes.hpp>

#include <bbt/framework/Object.hpp>
#include <bbt/framework/Result.hpp>

namespace bbt::infra::net {
class IAcceptor;
}

namespace bbt::framework {

class IngressRuntime;

namespace detail {
struct IngressRuntimeAccess;
}

/**
 * @brief 服务发布路由时的只读代次快照。
 */
struct IngressPublishTarget {
    ObjectId service_id;
    std::uint64_t generation{0};
    std::uint64_t dispatch_epoch{0};
};

/**
 * @brief 单次入站请求的受管执行租约护卫（RAII，move-only，仅限受管协程域）。
 */
class IngressExecutionGuard : public bbt::co::CoRuntimeOnly {
public:
    IngressExecutionGuard() noexcept;
    ~IngressExecutionGuard() noexcept;

    IngressExecutionGuard(const IngressExecutionGuard&) = delete;
    IngressExecutionGuard& operator=(const IngressExecutionGuard&) = delete;
    IngressExecutionGuard(IngressExecutionGuard&& other) noexcept;
    IngressExecutionGuard& operator=(IngressExecutionGuard&& other) noexcept;

    explicit operator bool() const noexcept { return m_state != nullptr; }
    const Error& error() const noexcept { return m_error; }

private:
    struct State;

    explicit IngressExecutionGuard(std::unique_ptr<State> state) noexcept;
    explicit IngressExecutionGuard(Error error) noexcept;

    std::unique_ptr<State> m_state;
    Error m_error{};

    friend class IngressRuntime;
};

/**
 * @brief 核心向入站扩展提供的轻量运行时句柄（可安全值拷贝，不持有 CoApp this）。
 */
class IngressRuntime {
public:
    IngressRuntime() = default;

    /**
     * @brief 校验服务句柄归属与可发布状态（Starting/Running 且未封门），返回代次快照。
     */
    bbt_co_domain_only result<IngressPublishTarget> ResolvePublishTarget(
        const ObjectHandle& service) const;

    /**
     * @brief 校验服务句柄归属与目标代次（允许 Stopping/Stopped 等非激活态，供 Unpublish 幂等校验）。
     */
    bool OwnsServiceGeneration(const ObjectHandle& service,
                               std::uint64_t expected_generation) const noexcept;

    /**
     * @brief 查询指定代次的服务是否仍处于活跃接纳态，用于扩展重合成时修剪陈旧路由。
     */
    bool IsServiceActive(const ObjectId& service_id,
                         std::uint64_t generation,
                         std::uint64_t dispatch_epoch) const noexcept;

    /**
     * @brief 为指定代次服务获取入站执行租约与 RequestScope。
     */
    bbt_co_domain_only IngressExecutionGuard AcquireServiceExecution(
        const ObjectId& service_id,
        std::uint64_t generation,
        std::uint64_t dispatch_epoch,
        bbt::co::Deadline deadline,
        std::string peer_principal = {}) const;

    /**
     * @brief 协议 owner 异常退出时向宿主提交首因关闭，并返回宿主仲裁后的生效原因。
     */
    Error NotifyOwnerFailure(Error reason) const noexcept;

    explicit operator bool() const noexcept { return m_impl != nullptr; }

private:
    struct Impl;

    explicit IngressRuntime(std::shared_ptr<Impl> impl) noexcept
        : m_impl(std::move(impl)) {}

    std::shared_ptr<Impl> m_impl;

    friend struct detail::IngressRuntimeAccess;
};

/**
 * @brief 共享 Engine 进入 Running 后移交给扩展的传输角色与运行时句柄。
 */
struct IngressTransport {
    std::shared_ptr<bbt::infra::net::IAcceptor> acceptor;
    bbt::infra::NetworkLimits limits{};
    std::string bound_endpoint;
    IngressRuntime runtime;
};

/**
 * @brief 极简传输/排空接口：通过 AppOptions::AddIngress 注册到 CoApp。
 */
class IProtocolIngress {
public:
    virtual ~IProtocolIngress() = default;

    virtual result<void> AttachRuntime(IngressRuntime runtime) = 0;
    virtual result<void> ValidateConfig(const bbt::infra::NetworkLimits& limits) const = 0;
    virtual std::optional<bbt::infra::ListenAddress> ListenAddress() const = 0;
    bbt_co_async virtual result<void> Start(const IngressTransport& transport,
                                            bbt::co::Deadline deadline) = 0;
    virtual void StopAccepting() noexcept = 0;
    bbt_co_async virtual result<void> CoDrain(bbt::co::Deadline deadline) = 0;
    virtual void Release() noexcept = 0;
    virtual void Close(Error reason) noexcept = 0;
    bbt_co_async virtual result<void> CoWaitReleased(bbt::co::Deadline deadline) = 0;
    virtual std::string BoundEndpoint() const { return {}; }
};

}
