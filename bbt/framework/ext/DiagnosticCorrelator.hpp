/**
 * @file DiagnosticCorrelator.hpp
 * @brief 通过独立扩展关联 coroutine、infra 与 framework 的诊断值快照。
 */
#pragma once

#include <bbt/coroutine/diagnostic/Diagnostics.hpp>
#include <bbt/framework/Diagnostics.hpp>
#include <bbt/infra/diagnostic/Diagnostics.hpp>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <vector>

namespace bbt::framework::ext::diagnostics {

/**
 * @brief 独立控制采集窗口的三层。
 */
enum class Layer : std::uint8_t {
    Coroutine,
    Infra,
    Framework
};

/**
 * @brief 层缺口的原因；到期的窗口归为 Disabled，并单列 expired。
 */
enum class LayerGapReason : std::uint8_t {
    NotCompiled,
    Disabled,
    Busy,
    Partial,
    TimedOut
};

/**
 * @brief 一层的窗口状态及本次读取覆盖范围。
 */
struct LayerAvailability {
    Layer layer;
    bool compiled{false};
    bool enabled{false};
    bool expired{false};
    bool partial{false};
    bool timed_out{false};
    std::uint64_t generation{0};
    std::uint64_t dropped_total{0};
    std::optional<LayerGapReason> gap_reason;
};

/**
 * @brief 查询限制；空字符串或 0 表示不限制对应标识。
 *
 * `max_items` 上限为每类明细最多 100 项；`timeout` 为实时查询共用的
 * `[0, 100] ms` 采集预算（离线关联不计时）。
 */
struct CorrelateQuery {
    std::size_t max_items{100};
    std::chrono::milliseconds timeout{std::chrono::milliseconds{100}};

    std::uint64_t local_attempt_id{0};
    std::string service_name;
    std::uint64_t service_generation{0};
    std::string actor_key;
    std::uint64_t coroutine_id{0};
    std::uint64_t lock_resource_id{0};
    std::uint64_t lock_resource_gen{0};
    std::uint64_t shared_resource_id{0};
};

/**
 * @brief 离线关联输入；时间戳必须来自同一进程的单调时钟。
 */
struct LayerSnapshots {
    bbt::coroutine::diagnostics::ControlStatus coroutine_status;
    bbt::coroutine::diagnostics::WaitSnapshot coroutine_waits;
    bbt::coroutine::diagnostics::WaitAnalysisReport coroutine_analysis;
    bbt::infra::diagnostics::ControlStatus infra_status;
    bbt::infra::diagnostics::RelationSnapshot infra_relations;
    bbt::framework::diagnostics::ControlStatus framework_status;
    bbt::framework::diagnostics::RelationSnapshot framework_relations;
};

/**
 * @brief 一次本地入站尝试及可证实的执行、等待和资源关系。
 */
struct CorrelatedAttempt {
    std::uint64_t local_attempt_id{0};
    std::string service_name;
    std::uint64_t service_generation{0};
    std::string actor_key;
    std::string request_id;
    std::uint64_t handler_coroutine_id{0};
    std::uint64_t dispatch_coroutine_id{0};
    std::uint64_t scope_token{0};
    std::uint64_t parent_scope_token{0};
    bool business_scope_exited{false};
    std::optional<bbt::infra::diagnostics::RelationRecord> infra_attempt;
    std::optional<bbt::framework::diagnostics::RelationRecord> handoff;
    std::optional<bbt::framework::diagnostics::RelationRecord> dispatch;
    std::optional<bbt::framework::diagnostics::RelationRecord> scope_binding;
    std::vector<bbt::coroutine::diagnostics::ActiveWaitRecord> active_waits;
    std::vector<bbt::coroutine::diagnostics::SuspectedWaitCycle> suspected_cycles;
    std::vector<bbt::coroutine::diagnostics::LockHotspotRecord> related_locks;
    std::vector<bbt::infra::diagnostics::RelationRecord> downstream_infra;
    std::vector<bbt::framework::diagnostics::RelationRecord> component_borrows;
};

/**
 * @brief 协程的框架归属；没有重叠的直接证据时 attributed 为 false，不继承父协程归属。
 */
struct ReverseCoroutineAttribution {
    std::uint64_t coroutine_id{0};
    bool attributed{false};
    std::string service_name;
    std::uint64_t service_generation{0};
    std::string actor_key;
    std::uint64_t local_attempt_id{0};
    std::uint64_t scope_token{0};
    std::uint64_t parent_scope_token{0};
    std::vector<bbt::coroutine::diagnostics::ActiveWaitRecord> active_waits;
};

/**
 * @brief 共享资源的一条使用关系，缺少归属证据时仍保留。
 */
struct SharedResourceUser {
    bbt::infra::diagnostics::RelationRecord infra_relation;
    bool attributed{false};
    std::string service_name;
    std::uint64_t service_generation{0};
    std::string actor_key;
    std::uint64_t local_attempt_id{0};
    std::uint64_t scope_token{0};
};

/**
 * @brief 一代共享资源按 (kind, resource_id, resource_gen) 汇总；计数不因 users 截断而减少。
 */
struct SharedResourceView {
    bbt::infra::diagnostics::RelationKind kind;
    std::uint64_t resource_id{0};
    std::uint64_t resource_gen{0};
    std::size_t active_borrowers{0};
    std::size_t queued_waiters{0};
    std::vector<SharedResourceUser> users;
};

/**
 * @brief 三层关联报告；存在缺口或明细被截断时为 partial。
 */
struct CorrelatedReport {
    bool partial{false};
    bool timed_out{false};

    /* 固定顺序为 Coroutine、Infra、Framework；missing_layers 列出有缺口的层。 */
    std::vector<LayerAvailability> layers;
    std::vector<Layer> missing_layers;

    std::vector<CorrelatedAttempt> attempts;
    std::vector<ReverseCoroutineAttribution> reverse_attributions;
    std::vector<SharedResourceView> shared_resources;
    std::vector<bbt::framework::diagnostics::MailboxBacklogHotspot> mailbox_hotspots;
};

/**
 * @brief 对值快照执行确定性的离线关联，不读时钟或运行时对象。
 *
 * @param snapshots 同一进程内采集的值快照。
 * @param query 标识过滤条件和明细上限；不使用 timeout。
 * @return 包含各层缺口及已知关联的值报告。
 */
CorrelatedReport CorrelateSnapshots(const LayerSnapshots& snapshots, const CorrelateQuery& query = {});

/**
 * @brief 在共用的单调时钟预算内尽力采集并关联，不启停采集窗口。
 *
 * @param query 明细上限、采集时限和标识过滤条件。
 * @return 值报告；预算用尽或诊断资源不足时返回已有结果并标记缺口。
 */
CorrelatedReport QueryCorrelated(const CorrelateQuery& query = {}) noexcept;

}
