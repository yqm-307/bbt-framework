#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include <bbt/coroutine/object/CoRuntimeOnly.hpp>
#include <bbt/framework/Object.hpp>
#include <bbt/framework/RpcMethods.hpp>

namespace bbt::framework {

/**
 * @brief 进程内按实体类别累计的构造、实际析构与存量。
 *
 * 完整构造并成功登记后才计入；停止或摘除不等于析构。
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
 * @return 各计数独立采样；并发更新时不保证来自同一时刻。未知类别返回零值。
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

    /* 因单订阅或全局在途额度耗尽而丢弃的事件数，按订阅分别计。 */
    std::uint64_t observer_events_dropped_total{0};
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
 * admitted_total 计通过在途上限且完成目标绑定的请求；组件借用失败不计接纳。
 * 每个已接纳请求最终只计入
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

    /* InspectApp 中的在途上限及每个串行邮箱的等候上限；非串行服务的后者为零。 */
    std::size_t max_inflight{0};
    std::size_t serial_queue_capacity{0};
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
 * @brief 一代角色绑定的独立值，退役后仍可报告尚未归还的借用。
 */
struct BindingSnapshot {
    std::string role;
    ObjectId target_id;
    std::uint64_t target_generation{0};
    std::uint64_t binding_generation{0};
    bool retiring{false};
    std::size_t active_borrows{0};
};

/**
 * @brief 单个登记实例的运行状态和当前收口责任，不保活对象。
 */
struct ObjectRuntimeSnapshot {
    ObjectId id;
    std::uint64_t generation{0};
    ObjectKind kind{ObjectKind::Component};
    std::string type_name;
    std::string name;

    /* 服务的逻辑发布地址；其他类别为空。 */
    std::string service_address;
    ObjectState state{ObjectState::Unknown};

    /* 运行态常规接纳门，不含装配借用特例和分发额度。 */
    bool accepting{false};
    bool gate_closed{false};

    /* 生命周期 hook 或绑定通知尚未返回；不含入站执行租约。 */
    bool hook_in_flight{false};

    /* 本组件收到的借用，按绑定是否退役分桶。 */
    std::size_t active_borrows{0};
    std::size_t retiring_borrows{0};
    std::size_t active_tasks{0};
    std::size_t active_exec_leases{0};

    /* 本对象订阅的在途观察回调及尚在析构的观察者闭包。 */
    std::size_t pending_callbacks{0};

    /* 本对象发起的绑定；已换绑但未排空的旧代也在其中。 */
    std::vector<BindingSnapshot> bindings;

    /* 方法角色经 bindings 中未退役的同名角色解析；每实例最多返回 256 项。 */
    std::vector<PublishedMethodInfo> published_methods;
    std::size_t published_methods_omitted{0};
    std::vector<std::string> blockers;

    /* 只复制错误码和相位，不复制自由文本。 */
    std::optional<ObjectError> last_error;
};

/**
 * @brief 不依赖高级诊断的 App 快照；分发和 Registry 独立采样。
 */
struct AppSnapshot {
    AppState state{AppState::Created};
    RegistryStats registry;
    DispatcherStats dispatcher;
    std::vector<ObjectRuntimeSnapshot> objects;
    std::vector<CleanupInfo> pending_cleanup;

    /* 来自有界失败记录；message 不对快照开放。 */
    std::vector<LifecycleFailure> lifecycle_failures;
};

static_assert(bbt::co::IsCrossDomainSafe_v<BindingSnapshot, ObjectRuntimeSnapshot, AppSnapshot>);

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
 * @return 各计数独立采样；并发进入或退出时不保证来自同一时刻。
 */
RequestScopeStats GetRequestScopeStats() noexcept;

}
