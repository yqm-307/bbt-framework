#pragma once
/**
 * @brief 为同一条有序请求流分配序号和重试票据。
 * 每个进程内同一条流只能有一个存活会话；跨进程的唯一性由部署方保证。
 * 可以预先领多张票，但首次使用必须按序号。丢弃尚未绑定的票会留下缺号，后面的票不能跳过它。
 */

#include <cstdint>
#include <memory>
#include <string>

#include <bbt/framework/CallOptions.hpp>
#include <bbt/framework/OrderedTypes.hpp>
#include <bbt/framework/Result.hpp>

namespace bbt::framework {

class OrderedSession : public bbt::co::CoRuntimeOnly, public std::enable_shared_from_this<OrderedSession> {
public:
    using SPtr = std::shared_ptr<OrderedSession>;

    ~OrderedSession();
    OrderedSession(const OrderedSession&) = delete;
    OrderedSession& operator=(const OrderedSession&) = delete;

    /**
     * 打开授权流的发送实例：同一完整 grant 已有存活会话时返回该共享
     * 会话；流标识相同但 grant 冲突 → err(RemoteError, domain_code=
     * StreamRejected)。域外调用返回 InvalidContext。
     */
    static result<SPtr> Open(const OrderedGrant& grant);

    /**
     * @brief 线程安全地分配序号和唯一请求编号。Open 创建的会话从 1 开始发号。
     * @return 域外调用返回 InvalidContext；序号用尽时返回 InternalError，不从头发号。
     */
    result<OrderedStamp> prepare();

    /**
     * @brief 首次发送时，把票据与服务、方法、Actor key、路由字段及请求字节绑定。
     * 同一张票可重试同一请求。
     * @return 跳号返回 SequenceGap，expected_sequence 给出下一张应使用的票号；
     * 重试时内容不同返回 SequenceConflict；不是此会话签发的票返回 InvalidArgument；
     * 域外调用返回 InvalidContext。
     */
    result<void> BindForSend(const OrderedStamp& stamp,
                             const OrderedTicket::BoundContent& content);

    /**
     * @brief 检查本会话的票是否已经绑定请求；返回 true 不表示对端已收到。其他会话的票返回 false。
     */
    bool IsTicketSent(const OrderedStamp& stamp) const;

    const OrderedGrant& grant() const noexcept { return grant_; }

private:
    friend result<SPtr> OpenOrderedSessionForTest(const OrderedGrant& grant,
                                                  std::uint64_t first_sequence);

    OrderedSession(OrderedGrant grant, std::uint64_t first_sequence);

    static result<SPtr> OpenImpl(const OrderedGrant& grant,
                                 std::uint64_t first_sequence);

    std::string MakeRequestId(std::uint64_t sequence) const;

    struct State;
    const OrderedGrant grant_;

    /* 进程内会话实例序号，用于构造 request_id。 */
    const std::uint64_t instance_id_;
    std::unique_ptr<State> state_;
};

}
