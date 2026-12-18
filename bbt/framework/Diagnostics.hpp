/**
 * @file Diagnostics.hpp
 * @brief 查询框架本层的按需关系，不持有业务对象，也不控制其他层的采集。
 */
#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <vector>

namespace bbt::framework::diagnostics {

/**
 * @brief 诊断操作的结果；Busy 表示本次操作无法取得有界资源。
 */
enum class SwitchStatus : std::uint8_t {
    Ok,
    NotCompiled,
    InvalidArgument,
    Busy
};

/**
 * @brief 单个全局采集窗口的时长及每分片采样配额。
 */
struct EnableOptions {
    std::chrono::milliseconds duration{std::chrono::seconds{30}};
    std::uint32_t max_samples_per_sec_per_shard{4096};
};

/**
 * @brief 当前或最近一个窗口的状态；时间戳采用进程内单调时钟。
 */
struct ControlStatus {
    bool compiled{false};
    bool enabled{false};
    bool expired{false};
    std::uint64_t generation{0};
    std::uint64_t window_start_ns{0};
    std::uint64_t window_deadline_ns{0};
    std::uint64_t memory_budget_bytes{0};
    std::uint64_t memory_used_bytes{0};

    /* 跨窗口的进程累计值。 */
    std::uint64_t dropped_total{0};
};

/**
 * @brief 框架能独立观察的关系类型。
 */
enum class RelationKind : std::uint8_t {
    Unknown,
    EntityLifecycle,
    ComponentBinding,
    ComponentBorrow,
    MailboxTask,
    InboundDispatch,
    RequestScopeBinding,
    InboundHandoff
};

/**
 * @brief 关系当前阶段；分发退出不一定表示实际任务结束。
 */
enum class RelationPhase : std::uint8_t {
    Active,
    Retiring,
    Queued,
    Executing,
    DispatchExitedExecuting,
    Completed,
    Released,
    Destroyed,
    Failed,
    Cancelled
};

/**
 * @brief 限制单次查询工作量，并按本层标识过滤。
 */
struct QueryOptions {
    std::size_t max_items{100};
    std::chrono::milliseconds timeout{std::chrono::milliseconds{100}};
    std::optional<RelationKind> kind_filter;
    std::uint64_t coroutine_id_filter{0};

    /* 名称及代次过滤条件匹配同一个端点；空名称或 0 代次表示该项不限。 */
    std::string entity_name_filter;
    std::uint64_t entity_generation_filter{0};

    /* 0 表示不按本地尝试标识过滤关系。 */
    std::uint64_t local_attempt_id_filter{0};
};

/**
 * @brief 某采集窗口中的单条关系，实体和目标各有独立代次。
 */
struct RelationRecord {
    std::uint64_t generation{0};
    std::uint64_t record_gen{0};
    RelationKind kind{RelationKind::Unknown};
    RelationPhase phase{RelationPhase::Active};
    std::uint64_t entity_generation{0};
    std::uint64_t target_generation{0};
    std::uint64_t binding_or_scope_token{0};
    std::uint64_t parent_token{0};
    std::uint64_t dispatch_coroutine_id{0};
    std::uint64_t exec_coroutine_id{0};
    std::uint64_t start_ns{0};
    std::uint64_t updated_ns{0};
    std::uint64_t queue_wait_ns{0};
    std::uint32_t queued_depth{0};
    bool shared_resource{false};
    bool dispatch_exited{false};

    /* 文本标识保留至多 47 字节，末尾补 NUL。 */
    char entity_id[48]{};
    char target_id[48]{};
    char request_id[48]{};
    char actor_key[48]{};

    /* 0 表示没有可关联的本地尝试标识。 */
    std::uint64_t local_attempt_id{0};
};

/**
 * @brief 单个服务代次及 Actor 邮箱的采样汇总，不代表未采样事件。
 */
struct MailboxBacklogHotspot {
    std::string service_name;
    std::uint64_t service_generation{0};
    std::string actor_key;
    std::uint32_t current_queued{0};
    std::uint32_t peak_queued{0};
    std::uint64_t active_drain_coroutine_id{0};
    std::uint64_t max_queue_wait_ns{0};
    std::uint64_t total_queue_wait_ns{0};
    std::uint64_t enqueued_samples{0};
};

/**
 * @brief 单窗口的值快照；各分片不是同时采集，丢弃或截断时结果不完整。
 */
struct RelationSnapshot {
    SwitchStatus status{SwitchStatus::NotCompiled};
    std::uint64_t generation{0};
    std::uint64_t snapshot_ns{0};
    std::uint64_t window_duration_ns{0};

    /* 当前窗口存在时为跨窗口的进程累计值。 */
    std::uint64_t dropped_total{0};
    bool partial{false};
    bool timed_out{false};
    std::vector<RelationRecord> active_relations;
    std::vector<RelationRecord> recent_events;
    std::vector<MailboxBacklogHotspot> mailbox_hotspots;
};

#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS

/**
 * @brief 从任意执行域启用新窗口并使上一代失效。
 *
 * @param options 时长须为正且最多记 30 秒；采样配额为 0 时不采样。
 * @return 成功为 Ok；非法时长为 InvalidArgument；控制竞争或资源不可用为 Busy。
 */
SwitchStatus Enable(const EnableOptions& options = {}) noexcept;

/**
 * @brief 从任意执行域停采并隐藏该窗口的明细，保留已分配的空间供下次复用。
 *
 * @return 成功或已关闭为 Ok；控制操作竞争时返回 Busy。
 */
SwitchStatus Disable() noexcept;

/**
 * @brief 从任意执行域读取控制状态，并识别已到期的窗口。
 *
 * @return 不含明细的控制快照；首次启用前工作区使用量为 0。
 */
ControlStatus Status() noexcept;

/**
 * @brief 从任意执行域查询当前窗口；关闭或到期后不返回旧代明细。
 *
 * @param opts 总条数最多 100，汇总期限限于 0 至 100 ms。条数不足时先保留活跃关系，
 *             再保留邮箱热点和近期终态。名称过滤使用记录中的有限长度标识。
 * @return 无当前窗口时为 Ok 空快照；查询名额用尽时为 Busy。限制或丢弃导致的缺失通过 partial 报告。
 */
RelationSnapshot QueryRelations(const QueryOptions& opts = {}) noexcept;

#else

inline SwitchStatus Enable(const EnableOptions& = {}) noexcept {
    return SwitchStatus::NotCompiled;
}
inline SwitchStatus Disable() noexcept {
    return SwitchStatus::NotCompiled;
}
inline ControlStatus Status() noexcept {
    return {};
}
inline RelationSnapshot QueryRelations(const QueryOptions& = {}) noexcept {
    return {};
}

#endif

}
