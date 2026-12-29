/**
 * @file NetworkHost.hpp
 * @brief CoApp 在受管协程中装配、启动并排空网络协议。Engine Run 与物理回收不属于此接口。
 * Create 成功后，即使 Start 失败，也必须能依次调用 StopAccepting、WaitHandlersDone、Close。
 * WaitHandlersDone 超时返回 TimedOut；任何错误都不能当作请求已处理完。
 * StopAccepting 和 Close 均可重复调用且不抛异常。Close 不先等待排空；
 * Close 保留首因，可跨线程发布；CoWaitOwnersReleased 确认协议和在途业务已释放。
 */
#pragma once

#include <memory>
#include <optional>

#include <bbt/coroutine/sync/WaitTypes.hpp>
#include <bbt/coroutine/syntax/Async.hpp>

#include <bbt/framework/Result.hpp>

namespace bbt::framework {

class INetworkHost {
public:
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
     * 发布立即关闭请求，不等待在途 handler 排空。
     */
    virtual void Close(bbt::infra::Error reason) noexcept = 0;

    /**
     * Close 后等待协议 owner 释放且在途请求归零；到期保留同一代供续等。
     */
    bbt_co_async virtual result<void> CoWaitOwnersReleased(bbt::co::Deadline deadline) = 0;
    virtual bool IsCurrentHandler() const { return false; }

    /**
     * Close 发布的原因；未 Close 为空。排空等待用「原因是否存在」这个
     * 明确状态判断「排空被关闭打断」，不按具体 ErrorCode 猜测。
     */
    virtual std::optional<bbt::infra::Error> CloseReason() const noexcept = 0;
};

} // namespace bbt::framework
