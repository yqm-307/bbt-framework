/**
 * @file DiagHooks.hpp
 * @brief 框架内部的窗口代次门控、关系状态更新与邮箱采样入口。
 */
#pragma once

#include <cstddef>
#include <cstdint>
#include <string_view>

#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
#include <atomic>
#endif

#include <bbt/framework/Diagnostics.hpp>

namespace bbt::framework::diagnostics::detail {

/**
 * @brief 非拥有的采样凭据；窗口或槽位复用后旧凭据无效。
 */
struct RelationToken {
    std::uint64_t generation{0};
    std::uint64_t record_gen{0};
    std::uint16_t shard{0};
    std::uint16_t slot{0};
    bool valid() const noexcept { return record_gen != 0; }
};

#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS

extern std::atomic<std::uint64_t> g_fw_diag_active_generation;

/**
 * @brief 取得观测所属的窗口代次；0 表示未采集，写入时须在分片锁内复核。
 */
inline std::uint64_t ActiveGeneration() noexcept {
    return g_fw_diag_active_generation.load(std::memory_order_acquire);
}

/**
 * @brief 在 expected_gen 窗口内尝试新建关系；仅成功时写入可选的 start_ns。
 */
RelationToken RecordRelationBegin(std::uint64_t expected_gen, RelationKind kind, RelationPhase phase,
                                  std::string_view entity_id, std::uint64_t entity_gen,
                                  std::string_view target_id, std::uint64_t target_gen,
                                  std::uint64_t binding_or_scope_token, std::uint64_t parent_token,
                                  std::uint64_t dispatch_co_id, std::uint64_t exec_co_id,
                                  std::string_view request_id, std::string_view actor_key,
                                  std::uint32_t queued_depth, bool shared_resource,
                                  std::uint64_t* start_ns = nullptr, std::uint64_t local_attempt_id = 0) noexcept;

void RecordRelationUpdate(const RelationToken& token, RelationPhase phase, std::uint64_t exec_co_id,
                          std::uint64_t enqueued_ns, std::uint32_t queued_depth, bool dispatch_exited) noexcept;
void RecordRelationEnd(const RelationToken& token, RelationPhase final_phase) noexcept;

std::size_t MailboxHotspotKeyHash(std::string_view service_name, std::uint64_t service_gen,
                                  std::string_view actor_key) noexcept;

/**
 * @brief 采样邮箱当前深度和 drain，成功时返回样本时间，否则返回 0。
 *
 * enqueued_ns 仅在出队时提供，用于计算等待时间。只有入队观测设置 count_enqueue。
 */
std::uint64_t RecordMailboxHotspotSample(std::uint64_t expected_gen, std::size_t key_hash,
                                         std::string_view service_name, std::uint64_t service_gen,
                                         std::string_view actor_key, std::uint32_t queued_depth,
                                         std::uint64_t drain_co_id, std::uint64_t enqueued_ns,
                                         bool count_enqueue) noexcept;

#else

inline constexpr std::uint64_t ActiveGeneration() noexcept {
    return 0;
}

inline RelationToken RecordRelationBegin(std::uint64_t, RelationKind, RelationPhase, std::string_view, std::uint64_t,
                                         std::string_view, std::uint64_t, std::uint64_t, std::uint64_t,
                                         std::uint64_t, std::uint64_t, std::string_view, std::string_view,
                                         std::uint32_t, bool, std::uint64_t* = nullptr, std::uint64_t = 0) noexcept {
    return {};
}
inline void RecordRelationUpdate(const RelationToken&, RelationPhase, std::uint64_t,
                                 std::uint64_t, std::uint32_t, bool) noexcept {}
inline void RecordRelationEnd(const RelationToken&, RelationPhase) noexcept {}
inline std::uint64_t RecordMailboxHotspotSample(std::uint64_t, std::size_t, std::string_view, std::uint64_t,
                                                std::string_view, std::uint32_t, std::uint64_t, std::uint64_t,
                                                bool) noexcept {
    return 0;
}

#endif

}
