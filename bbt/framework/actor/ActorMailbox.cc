#include <bbt/framework/internal/ActorMailbox.hpp>

#include <algorithm>
#include <utility>

#include <bbt/coroutine/coroutine.hpp>

#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
#include <cstring>
#include <limits>

#include <boost/scope/scope_exit.hpp>
#endif

namespace bbt::framework {

#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
namespace {

namespace diag = diagnostics::detail;
using diagnostics::RelationKind;
using diagnostics::RelationPhase;

std::uint32_t SampleDepth(std::size_t size) noexcept {
    return static_cast<std::uint32_t>(std::min<std::size_t>(size, std::numeric_limits<std::uint32_t>::max()));
}

void CopyDiagnosticId(char (&dst)[48], std::string_view id) noexcept {
    const auto size = std::min(id.size(), sizeof(dst) - 1);
    if (size != 0)
        std::memcpy(dst, id.data(), size);
    dst[size] = '\0';
}

}

void ActorMailbox::SetDiagnosticIdentity(std::string_view service_name, std::uint64_t service_gen,
                                         std::string_view actor_key) noexcept {
    CopyDiagnosticId(m_diag_actor_key, actor_key);
    CopyDiagnosticId(m_diag_service_name, service_name);
    m_diag_service_gen = service_gen;
    m_diag_key_hash = diag::MailboxHotspotKeyHash(service_name, service_gen, actor_key);
}
#endif

ActorMailbox::SPtr ActorMailbox::Create(std::size_t mailbox_capacity,
                                        ErrorHook on_abnormal) {
    return SPtr(new ActorMailbox(mailbox_capacity, std::move(on_abnormal)));
}

ActorMailbox::ActorMailbox(std::size_t capacity, ErrorHook on_abnormal)
    :
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
      m_diag_flag(0),
#endif
      m_capacity(capacity),
      m_on_abnormal(std::move(on_abnormal)) {
}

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
    m_queue.push_back(QueuedTask{std::move(task)});

    /**
     * 持锁注册唯一 drain；失败时撤销入队，不计入等待峰值。
     */
    if (!m_draining) {
        bool succ = false;
        bbtco_noexcept(&succ) [self = shared_from_this()]() {
            self->_Drain();
        };
        if (!succ) {
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
            task = std::move(m_queue.back().task);
#else
            task = std::move(m_queue.back());
#endif
            m_queue.pop_back();
            ++m_rejected_runtime_unavailable_total;
            return result<void>::err(MakeError(ErrorCode::RuntimeUnavailable,
                                               "ActorMailbox: coroutine scheduler unavailable"));
        }
        m_draining = true;
    }
    ++m_enqueued_total;
    m_peak_queued = std::max(m_peak_queued, m_queue.size());
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
    if (const auto gen = diag::ActiveGeneration(); gen != 0) {
        auto& queued = m_queue.back();
        const auto depth = SampleDepth(m_queue.size());
        queued.diag_token = diag::RecordRelationBegin(
            gen, RelationKind::MailboxTask, RelationPhase::Queued, m_diag_service_name, m_diag_service_gen,
            {}, 0, 0, 0, 0, 0, {}, m_diag_actor_key, depth, false, &queued.enqueued_ns);
        if (m_diag_service_name[0] != '\0') {
            const auto sampled_ns = diag::RecordMailboxHotspotSample(
                gen, m_diag_key_hash, m_diag_service_name, m_diag_service_gen, m_diag_actor_key,
                depth, m_diag_drain_gen == gen ? m_diag_drain_co_id : 0, 0, true);
            if (queued.enqueued_ns == 0)
                queued.enqueued_ns = sampled_ns;
        }
        if (queued.enqueued_ns != 0)
            queued.diag_gen = gen;
    }
#endif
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
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
        diag::RelationToken diag_token;
#endif
        {
            std::lock_guard<std::mutex> lock(m_mtx);
            if (m_queue.empty()) {
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
                if (m_diag_drain_gen != 0 && m_diag_service_name[0] != '\0') {
                    diag::RecordMailboxHotspotSample(m_diag_drain_gen, m_diag_key_hash, m_diag_service_name,
                                                     m_diag_service_gen, m_diag_actor_key, 0, 0, 0, false);
                }
                m_diag_drain_gen = 0;
                m_diag_drain_co_id = 0;
#endif
                m_draining = false;
                return;
            }
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
            auto& queued = m_queue.front();
            task = std::move(queued.task);
            diag_token = queued.diag_token;
            if (queued.diag_gen != 0 && queued.diag_gen == diag::ActiveGeneration()) {
                m_diag_drain_gen = queued.diag_gen;
                m_diag_drain_co_id = bbt::coroutine::GetLocalCoroutineId();
                const auto depth = SampleDepth(m_queue.size() - 1);
                if (diag_token.valid())
                    diag::RecordRelationUpdate(diag_token, RelationPhase::Executing, m_diag_drain_co_id,
                                               queued.enqueued_ns, depth, false);
                if (m_diag_service_name[0] != '\0') {
                    diag::RecordMailboxHotspotSample(queued.diag_gen, m_diag_key_hash, m_diag_service_name,
                                                     m_diag_service_gen, m_diag_actor_key,
                                                     depth, m_diag_drain_co_id, queued.enqueued_ns, false);
                }
            }
#else
            task = std::move(m_queue.front());
#endif
            m_queue.pop_front();
            m_executing = true;
        }
        std::exception_ptr failure;
        try {
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
            auto complete = boost::scope::make_scope_exit([&]() noexcept {
                if (diag_token.valid())
                    diag::RecordRelationEnd(diag_token, RelationPhase::Completed);
            });
#endif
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
