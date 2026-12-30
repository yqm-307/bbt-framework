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
 * @brief 有序发送票据的绑定内容定义；运行时票据状态由 OrderedStamp 内嵌持有。
 */
struct OrderedTicket : public bbt::co::CoRuntimeOnly {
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
};

}
