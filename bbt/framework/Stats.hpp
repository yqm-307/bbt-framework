#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

#include <bbt/framework/Object.hpp>

namespace bbt::framework {

/**
 * @brief 进程内按实体类别累计的构造、实际析构与存量。
 *
 * 完整构造并成功登记后才计入；停止或摘除不等于析构。Actor 类型登记不计为实例。
 */
struct EntityLifecycleStats {
    std::uint64_t created_total{0};
    std::uint64_t destroyed_total{0};
    std::uint64_t alive{0};
    std::uint64_t peak_alive{0};
};

/**
 * @brief 从任意执行域读取指定类别的进程级寿命快照。
 *
 * @param kind 实体类别。
 * @return 同一时刻的计数；未知类别返回零值。
 */
EntityLifecycleStats GetEntityLifecycleStats(ObjectKind kind) noexcept;

/**
 * @brief 同类 Registry 条目存量，total 等于其余五个互斥状态桶之和。
 */
struct KindInventory {
    std::size_t total{0};
    std::size_t running{0};
    std::size_t stopped{0};

    /* Failed 与 InstallFailed。 */
    std::size_t failed{0};

    /* StopIncomplete 与 UninstallIncomplete。 */
    std::size_t incomplete{0};

    /* Created、Installing、Installed、Starting、Paused、Stopping、Uninstalling。 */
    std::size_t transitional{0};
};

/**
 * @brief 单个 Registry 的条目及从创建该 Registry 起累计的计数。
 */
struct RegistryStats {
    KindInventory apps;
    KindInventory services;
    KindInventory components;

    /* 含 Actor 类型登记条目。 */
    KindInventory actors;
    std::size_t active_bindings{0};
    std::size_t retiring_bindings{0};
    std::size_t active_borrows{0};
    std::size_t active_exec_leases{0};

    /* Registry 共用收口门的在途责任，含 active_exec_leases，不可相加。 */
    std::size_t hooks_in_flight{0};
    std::size_t active_observers{0};
    std::size_t observer_callbacks_inflight{0};
    std::uint64_t borrows_acquired_total{0};
    std::uint64_t borrows_released_total{0};
    std::uint64_t borrows_rejected_total{0};
    std::uint64_t exec_leases_acquired_total{0};
    std::uint64_t exec_leases_released_total{0};
    std::uint64_t exec_leases_rejected_total{0};
    std::uint64_t lifecycle_failures_recorded_total{0};
    std::uint64_t lifecycle_failures_dropped_total{0};
};

/**
 * @brief 单个邮箱的队列、执行状态及从创建邮箱起累计的任务数。
 *
 * queued 不含 executing。任务正常返回计 completed_total，抛异常计 failed_total；
 * 不检查任务承载的业务结果。
 */
struct MailboxStats {
    std::size_t capacity{0};
    std::size_t queued{0};
    std::size_t peak_queued{0};
    bool draining{false};
    bool executing{false};
    bool closed{false};
    std::uint64_t enqueued_total{0};
    std::uint64_t completed_total{0};
    std::uint64_t failed_total{0};
    std::uint64_t rejected_overloaded_total{0};
    std::uint64_t rejected_closed_total{0};
    std::uint64_t rejected_invalid_total{0};
    std::uint64_t rejected_runtime_unavailable_total{0};
};

/**
 * @brief 当前发布中单个服务安装代的分发与邮箱统计。
 *
 * admitted_total 计通过服务级在途上限的请求。每个已接纳请求最终只计入
 * completed_total（成功结果）或 error_total（错误结果或异常）之一；
 * cancelled_total 与 timed_out_total 是 error_total 的互斥子集。
 * 有序重放同样按结果计入成功或错误。拒绝计数按框架拒绝点统计：接纳前拒绝
 * 不计终态，接纳后拒绝仍计入 error_total。邮箱任务终态独立于请求终态。
 *
 * executing 仅统计已进入 method.invoke 且未退出的请求，peak_executing
 * 为其峰值，started_total 累计实际进入次数；排队、拒绝执行和有序重放
 * 不计入。等待者超时或取消后，仍在运行的 handler 继续计入 executing。
 */
struct ServiceDispatchStats {
    std::string service_name;
    std::size_t inflight{0};
    std::size_t peak_inflight{0};
    std::size_t executing{0};
    std::size_t peak_executing{0};
    std::size_t active_mailboxes{0};
    std::size_t queued_mailbox_items{0};
    bool closed{false};
    std::uint64_t admitted_total{0};
    std::uint64_t started_total{0};
    std::uint64_t completed_total{0};
    std::uint64_t error_total{0};
    std::uint64_t cancelled_total{0};
    std::uint64_t timed_out_total{0};
    std::uint64_t rejected_overloaded_total{0};
    std::uint64_t rejected_closed_total{0};
    std::uint64_t rejected_invalid_total{0};
    std::uint64_t ordered_replayed_total{0};
    std::uint64_t mailbox_enqueued_total{0};
    std::uint64_t mailbox_completed_total{0};
    std::uint64_t mailbox_failed_total{0};
    std::uint64_t mailbox_rejected_overloaded_total{0};
    std::uint64_t mailbox_rejected_closed_total{0};
};

/**
 * @brief App 寿命内的分发统计及当前发布的服务快照。
 *
 * 请求终态口径同 ServiceDispatchStats；累计值含已摘除服务和旧发布的迟到终态。
 * executing、peak_executing 和 started_total 也跨发布统计，包含旧发布中仍在运行的 handler。
 * 未发布时 active 为 false 且 services 为空，App 级统计仍可读取。
 * 各来源独立采样，不承诺同一时刻；分配明细失败时仅返回 App 级统计。
 */
struct DispatcherStats {
    bool active{false};
    std::size_t executing{0};
    std::size_t peak_executing{0};
    std::uint64_t invalid_envelope_total{0};
    std::uint64_t unknown_service_total{0};
    std::uint64_t admitted_total{0};
    std::uint64_t started_total{0};
    std::uint64_t completed_total{0};
    std::uint64_t error_total{0};
    std::uint64_t cancelled_total{0};
    std::uint64_t timed_out_total{0};
    std::uint64_t rejected_overloaded_total{0};
    std::uint64_t rejected_closed_total{0};
    std::uint64_t rejected_invalid_total{0};
    std::uint64_t ordered_replayed_total{0};
    std::vector<ServiceDispatchStats> services;
};

/**
 * @brief 进程内请求作用域的存量及累计次数，嵌套作用域分别计数。
 */
struct RequestScopeStats {
    std::size_t active_coroutines{0};
    std::size_t active_scopes{0};
    std::size_t peak_active_scopes{0};
    std::uint64_t entered_total{0};
    std::uint64_t exited_total{0};

    /* 上下文为空或调用方不在受管协程。 */
    std::uint64_t ignored_invalid_total{0};
};

/**
 * @brief 从任意执行域读取请求作用域的进程级快照。
 *
 * @return 同一时刻的存量和累计次数。
 */
RequestScopeStats GetRequestScopeStats() noexcept;

}
