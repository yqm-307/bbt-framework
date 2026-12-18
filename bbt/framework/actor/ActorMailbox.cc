#include <bbt/framework/internal/ActorMailbox.hpp>

#include <algorithm>
#include <utility>

#include <bbt/coroutine/coroutine.hpp>

namespace bbt::framework {

ActorMailbox::SPtr ActorMailbox::Create(std::size_t mailbox_capacity,
                                        ErrorHook on_abnormal) {
    return SPtr(new ActorMailbox(mailbox_capacity, std::move(on_abnormal)));
}

ActorMailbox::ActorMailbox(std::size_t capacity, ErrorHook on_abnormal)
    : m_capacity(capacity), m_on_abnormal(std::move(on_abnormal)) {}

result<void> ActorMailbox::TryEnqueue(Task task) {
    std::lock_guard<std::mutex> lock(m_mtx);
    if (!task) {
        ++m_rejected_invalid_total;
        return result<void>::err(MakeError(ErrorCode::InvalidArgument,
                                           "ActorMailbox::TryEnqueue: empty task"));
    }
    if (m_closed) {
        ++m_rejected_closed_total;
        return result<void>::err(MakeError(ErrorCode::Closed,
                                           "ActorMailbox is closed"));
    }
    if (m_queue.size() >= m_capacity) {
        ++m_rejected_overloaded_total;
        return result<void>::err(MakeError(ErrorCode::Overloaded,
                                           "ActorMailbox waiting queue full (mailbox_capacity)"));
    }
    m_queue.push_back(std::move(task));

    /**
     * 持锁注册唯一 drain；失败时撤销入队，不计入等待峰值。
     */
    if (!m_draining) {
        bool succ = false;
        bbtco_noexcept(&succ) [self = shared_from_this()]() {
            self->_Drain();
        };
        if (!succ) {
            task = std::move(m_queue.back());
            m_queue.pop_back();
            ++m_rejected_runtime_unavailable_total;
            return result<void>::err(MakeError(ErrorCode::RuntimeUnavailable,
                                               "ActorMailbox: coroutine scheduler unavailable"));
        }
        m_draining = true;
    }
    ++m_enqueued_total;
    m_peak_queued = std::max(m_peak_queued, m_queue.size());
    return result<void>::ok();
}

void ActorMailbox::Close() {
    std::lock_guard<std::mutex> lock(m_mtx);
    m_closed = true;
}

bool ActorMailbox::IsClosed() const {
    std::lock_guard<std::mutex> lock(m_mtx);
    return m_closed;
}

std::size_t ActorMailbox::Pending() const {
    std::lock_guard<std::mutex> lock(m_mtx);
    return m_queue.size();
}

std::size_t ActorMailbox::Capacity() const {
    return m_capacity;
}

bool ActorMailbox::IsDraining() const {
    std::lock_guard<std::mutex> lock(m_mtx);
    return m_draining;
}

MailboxStats ActorMailbox::Stats() const noexcept {
    std::lock_guard<std::mutex> lock(m_mtx);
    MailboxStats stats;
    stats.capacity = m_capacity;
    stats.queued = m_queue.size();
    stats.peak_queued = m_peak_queued;
    stats.draining = m_draining;
    stats.executing = m_executing;
    stats.closed = m_closed;
    stats.enqueued_total = m_enqueued_total;
    stats.completed_total = m_completed_total;
    stats.failed_total = m_failed_total;
    stats.rejected_overloaded_total = m_rejected_overloaded_total;
    stats.rejected_closed_total = m_rejected_closed_total;
    stats.rejected_invalid_total = m_rejected_invalid_total;
    stats.rejected_runtime_unavailable_total = m_rejected_runtime_unavailable_total;
    return stats;
}

/**
 * task 挂起时让出 worker，但仍持有执行资格，直到 task 返回或抛出。
 */
void ActorMailbox::_Drain() {
    for (;;) {
        Task task;
        {
            std::lock_guard<std::mutex> lock(m_mtx);
            if (m_queue.empty()) {
                m_draining = false;
                return;
            }
            task = std::move(m_queue.front());
            m_queue.pop_front();
            m_executing = true;
        }
        std::exception_ptr failure;
        try {
            task();
        } catch (...) {
            failure = std::current_exception();
        }
        {
            std::lock_guard<std::mutex> lock(m_mtx);
            m_executing = false;
            if (failure)
                ++m_failed_total;
            else
                ++m_completed_total;
        }
        if (failure && m_on_abnormal) {
            try {
                m_on_abnormal(failure);
            } catch (...) {
            }
        }
    }
}

}
