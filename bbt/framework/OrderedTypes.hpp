#pragma once
/**
 * @brief 有序 RPC 的授权信息、发送票据和错误码。
 */

#include <cstdint>
#include <memory>
#include <string>

#include <bbt/coroutine/object/CoRuntimeOnly.hpp>

namespace bbt::framework {

struct OrderedGrant {
    std::string service;
    std::string actor_key;
    std::string producer_id;
    std::string producer_epoch;
    std::string receiver_epoch;
    std::string peer_principal;
};

inline bool operator==(const OrderedGrant& a, const OrderedGrant& b) {
    return a.service == b.service &&
           a.actor_key == b.actor_key &&
           a.producer_id == b.producer_id &&
           a.producer_epoch == b.producer_epoch &&
           a.receiver_epoch == b.receiver_epoch &&
           a.peer_principal == b.peer_principal;
}
inline bool operator!=(const OrderedGrant& a, const OrderedGrant& b) {
    return !(a == b);
}

/**
 * 接收方按 service/actor/producer/epoch/receiver_epoch 匹配流标识；
 * 流标识相同但完整 grant 不同（如 peer_principal 不同）属冲突 grant
 * → StreamRejected。
 */
inline bool SameOrderedStreamId(const OrderedGrant& a, const OrderedGrant& b) {
    return a.service == b.service &&
           a.actor_key == b.actor_key &&
           a.producer_id == b.producer_id &&
           a.producer_epoch == b.producer_epoch &&
           a.receiver_epoch == b.receiver_epoch;
}

/* 有序错误统一为 RemoteError，domain_code 取下列常量之一。 */
inline constexpr const char* kOrderedErrorDomain = "framework.actor";

namespace ordered_domain_code {
inline constexpr const char* kSequenceGap = "SequenceGap";
inline constexpr const char* kInProgress = "InProgress";
inline constexpr const char* kSequenceConflict = "SequenceConflict";
inline constexpr const char* kResultExpired = "ResultExpired";
inline constexpr const char* kOrderedStampRequired = "OrderedStampRequired";
inline constexpr const char* kStreamRejected = "StreamRejected";
}

/**
 * @brief 一张票对应一个序号和一个请求编号。首次发送时记录请求内容，以后只能用它重试同一请求。
 */
class OrderedTicket : public bbt::co::CoRuntimeOnly {
public:
    /**
     * 首次发送时绑定的请求内容：
     * service/method、actor-key、custom 与编码后的请求字节。
     * custom 以编码后字节承载；字段级一致性即「同一请求」的判定。
     */
    struct BoundContent {
        std::string service;
        std::string method;
        std::string actor_key;
        std::string custom;
        std::string request_bytes;
    };

    OrderedTicket(std::uint64_t sequence, std::string request_id);
    ~OrderedTicket();

    OrderedTicket(const OrderedTicket&) = delete;
    OrderedTicket& operator=(const OrderedTicket&) = delete;

    std::uint64_t sequence() const noexcept { return sequence_; }
    const std::string& request_id() const noexcept { return request_id_; }

    /**
     * @brief 票据是否已绑定请求。丢弃未绑定的票会留下序号缺口，不会自动补号。
     */
    bool IsSent() const;

    /**
     * 发送路径调用：未绑定 → 记录内容并标记已发送，返回 true；
     * 已绑定 → 内容一致返回 true（允许重发同一请求），不一致返回
     * false（调用方本地拒绝为 SequenceConflict，不发出）。
     */
    bool BindOrCheck(const BoundContent& content);

    /**
     * 拷贝当前绑定内容；未绑定（未发送）返回 false。
     */
    bool BoundContentOf(BoundContent& out) const;

private:
    struct State;
    const std::uint64_t sequence_;
    const std::string request_id_;
    std::unique_ptr<State> state_;
};

}
