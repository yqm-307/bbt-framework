#pragma once

#include <cstddef>
#include <cstdint>
#include <deque>
#include <exception>
#include <functional>
#include <memory>
#include <mutex>

#include <bbt/framework/Result.hpp>
#include <bbt/framework/Stats.hpp>

#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
#include <string_view>

#include <bbt/framework/internal/DiagHooks.hpp>
#endif

namespace bbt::framework {

/**
 * @brief 按入队顺序逐个执行同一邮箱的任务。
 *
 * 任务在锁外执行；即使它挂起，同一邮箱也不会开始下一项，其他邮箱仍可继续。
 * 容量只计算等待项，不含正在执行的任务。满时返回 Overloaded，不等待也不挤掉旧任务。
 * Close 后不再接收新任务，已入队的继续执行。队列和 m_draining 共用一把锁，
 * 保证最多只有一个协程取任务；该协程持有邮箱直到队列清空。
 */
class ActorMailbox : public std::enable_shared_from_this<ActorMailbox> {
public:
    using Task = std::function<void()>;
    using SPtr = std::shared_ptr<ActorMailbox>;

    /**
     * handler 异常观测口：框架保证异常不外溢、drain 继续推进；
     * 装配层可挂指标/日志。hook 自身异常同样吞掉，不反向影响队列。
     */
    using ErrorHook = std::function<void(std::exception_ptr)>;

    /**
     * mailbox_capacity 为等待队列上限（不含执行中项），须 > 0；
     * 语义由 ValidateServiceOptions 在装配期把关，此处不重复校验。
     */
    static SPtr Create(std::size_t mailbox_capacity,
                       ErrorHook on_abnormal = nullptr);

#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS

    /**
     * @brief 在发布邮箱前设置诊断标识；发布后不再修改。
     *
     * @param service_name 服务名，邮箱内联保存前 47 字节。
     * @param service_gen 服务安装代次，未知时为 0。
     * @param actor_key 串行键，邮箱内联保存前 47 字节。
     */
    void SetDiagnosticIdentity(std::string_view service_name, std::uint64_t service_gen,
                               std::string_view actor_key) noexcept;
#endif

    /**
     * 接纳一条任务。按调用临界区先后定序；满 → err(Overloaded)；
     * 已 Close → err(Closed)；空任务 → err(InvalidArgument)；
     * 调度器不可用 → err(RuntimeUnavailable) 且不占有队列位。
     */
    result<void> TryEnqueue(Task task);

    /**
     * 仅停止接纳：已接纳的等待项仍由 drain 消费完（停机排空/取消语义
     * 由关闭序列负责，本组件不丢弃在途项）。
     */
    void Close();

    bool IsClosed() const;

    /**
     * 等待中项数（不含执行中）
     */
    std::size_t Pending() const;

    /**
     * mailbox_capacity
     */
    std::size_t Capacity() const;

    /**
     * 观测用：是否存在活跃 drain 协程
     */
    bool IsDraining() const;

    /**
     * @brief 从任意执行域读取同一锁内的邮箱快照。
     *
     * @return 等待队列、执行状态与累计任务数。
     */
    MailboxStats Stats() const noexcept;

private:
    ActorMailbox(std::size_t capacity, ErrorHook on_abnormal);

    /**
     * 唯一消费者，在协程上下文执行
     */
    void _Drain();

#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
    struct QueuedTask {
        Task task;
        diagnostics::detail::RelationToken diag_token{};
        std::uint64_t enqueued_ns{0};
        std::uint64_t diag_gen{0};
    };
#else
    using QueuedTask = Task;
#endif

    mutable std::mutex m_mtx;
    std::deque<QueuedTask> m_queue;
    bool m_draining = false;
    bool m_closed = false;
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
    [[maybe_unused]] std::uint8_t m_diag_flag : 1;
    char m_diag_service_name[48]{};
    char m_diag_actor_key[48]{};
    std::size_t m_diag_key_hash{0};
    std::uint64_t m_diag_service_gen{0};
    std::uint64_t m_diag_drain_gen{0};
    std::uint64_t m_diag_drain_co_id{0};
#endif
    std::size_t m_peak_queued{0};
    bool m_executing{false};
    std::uint64_t m_enqueued_total{0};
    std::uint64_t m_completed_total{0};
    std::uint64_t m_failed_total{0};
    std::uint64_t m_rejected_overloaded_total{0};
    std::uint64_t m_rejected_closed_total{0};
    std::uint64_t m_rejected_invalid_total{0};
    std::uint64_t m_rejected_runtime_unavailable_total{0};
    const std::size_t m_capacity;
    ErrorHook m_on_abnormal;
};

}
