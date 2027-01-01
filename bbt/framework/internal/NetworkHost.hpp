/**
 * @file NetworkHost.hpp
 * @brief CoApp 在受管协程中装配、启动并排空网络协议。Engine Run 与物理回收不属于此接口。
 * Create 成功后，即使 Start 失败，也必须能依次调用 StopAccepting、WaitHandlersDone、Close。
 * WaitHandlersDone 超时返回 TimedOut；任何错误都不能当作请求已处理完。
 * StopAccepting 和 Close 均可重复调用且不抛异常。Close 不先等待排空；
 * Close 保留首因，可跨线程发布；CoWaitOwnersReleased 确认协议和在途业务已释放。
 */
#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <bbt/coroutine/sync/WaitTypes.hpp>
#include <bbt/coroutine/syntax/Async.hpp>
#include <bbt/infra/common/NetworkTypes.hpp>
#include <bbt/infra/rpc/Request.hpp>
#include <bbt/infra/rpc/Response.hpp>

#include <bbt/framework/ProtocolIngress.hpp>
#include <bbt/framework/Result.hpp>

namespace bbt::infra::net {
class ISource;
}

namespace bbt::framework {

class INetworkHost {
public:
    /**
     * @brief 业务入口必须在任何可挂起操作之前调用 on_dispatched（同步校验或入邮箱后）。
     *
     * local_attempt_id 只用于本地诊断关联；0 表示没有关联标识。
     */
    using RpcDispatch = std::function<result<bbt::infra::rpc::Response>(
        const bbt::infra::rpc::Request& request, const std::function<void()>& on_dispatched,
        std::uint64_t local_attempt_id)>;

    virtual ~INetworkHost() = default;

    /**
     * 创建网络组件（真实实现对应 InfraHttpHost::Create + 监听装配）。
     */
    virtual result<void> Create() = 0;

    /**
     * 启动组件并开始接纳。同一实例至多成功一次。
     */
    bbt_co_async virtual result<void> Start(bbt::co::Deadline deadline) = 0;

    /**
     * 停止新入站接纳；不取消已接纳 handler、不断开其回复路径。
     */
    virtual void StopAccepting() noexcept = 0;

    /**
     * 等已接纳 handler 结束（排空）。超时 → err(TimedOut)；宿主已被
     * Close 打断 → 立即返回关闭原因，不无限等。
     */
    bbt_co_async virtual result<void> WaitHandlersDone(
        bbt::co::Deadline deadline) = 0;

    /**
     * @brief 等已接纳的协议扩展入站 handler 排空完成；期间保持 RPC 出站 client 可用。
     */
    bbt_co_async virtual result<void> WaitIngressHandlersDone(bbt::co::Deadline deadline) {
        (void)deadline;
        return result<void>::ok();
    }

    /**
     * 发布立即关闭请求，不等待在途 handler 排空。
     */
    virtual void Close(bbt::infra::Error reason) noexcept = 0;

    /**
     * Close 后等待协议 owner 释放且在途请求归零；到期保留同一代供续等。
     */
    bbt_co_async virtual result<void> CoWaitOwnersReleased(bbt::co::Deadline deadline) = 0;

    /**
     * Close 发布的原因；未 Close 为空。排空等待用「原因是否存在」这个
     * 明确状态判断「排空被关闭打断」，不按具体 ErrorCode 猜测。
     */
    virtual std::optional<bbt::infra::Error> CloseReason() const noexcept = 0;

    /**
     * 安装入站 RPC 业务入口；仅默认宿主与需要入站测试的桩实现重写。
     */
    virtual void InstallRpcHandler(RpcDispatch handler) { (void)handler; }

    /**
     * 注入协议无关入站运行时句柄，供宿主在启动协议扩展时移交。
     */
    virtual void SetIngressRuntime(IngressRuntime runtime) { (void)runtime; }

    /**
     * @brief 仅保留已完成当前 CoApp 绑定校验的入站实例，防止失败回滚误关闭他宿主资源。
     */
    virtual void RetainOwnedIngresses(
        const std::vector<std::shared_ptr<IProtocolIngress>>& owned) {
        (void)owned;
    }

    /**
     * 经宿主唯一会话 owner 发起出站 RPC 调用。
     */
    bbt_co_async virtual result<bbt::infra::rpc::Response> RpcCall(
        std::string_view target, const bbt::infra::rpc::Request& request,
        const bbt::infra::CallOptions& options) {
        (void)target;
        (void)request;
        (void)options;
        return result<bbt::infra::rpc::Response>::err(MakeError(
            ErrorCode::RuntimeUnavailable, "CoApp: rpc_send egress not configured"));
    }

    /**
     * 返回实际绑定的监听端点；未监听或测试桩返回空字符串。
     */
    virtual std::string BoundEndpoint() const { return {}; }

    /**
     * 借用共享出站拨号源；不授予网络关闭权。
     */
    virtual result<std::shared_ptr<bbt::infra::net::ISource>> BorrowNetworkSource(bool app_starting) {
        (void)app_starting;
        return result<std::shared_ptr<bbt::infra::net::ISource>>::err(MakeError(
            ErrorCode::RuntimeUnavailable, "no shared network source installed"));
    }

    /**
     * 默认宿主按监听/路由配置决定是否启用协议层；测试缝宿主恒为 false。
     */
    virtual bool UsesDefaultProtocolGate() const noexcept { return false; }
};

} // namespace bbt::framework
