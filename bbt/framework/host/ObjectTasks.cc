#include <bbt/framework/internal/Registry.hpp>

#include <boost/scope/scope_exit.hpp>
#include <bbt/coroutine/coroutine.hpp>
#include <bbt/framework/internal/ObjectBase.hpp>

namespace bbt::framework {
namespace detail {

struct StopSignal {
    void Request() noexcept {
        std::unique_lock lock(mutex);
        requested.store(true, std::memory_order_release);
        waiters.NotifyAll(std::move(lock));
    }

    bbt_co_async bbt::co::WaitStatus Wait(bbt::co::Deadline deadline) {
        bbt::co::WaitOptions options;
        options.deadline = deadline;
        return bbt_co_await waiters.WaitUntilReady(mutex, bbt::co::sync::CoWaiter::Create(), [&] { return requested.load(std::memory_order_relaxed); }, options);
    }

    std::atomic_bool requested{false};
    std::mutex mutex;
    Registry::WaitList waiters;
};

struct Registry::ManagedTask {
    void Settle() noexcept {
        auto registry = std::move(reg);
        if (!registry)
            return;

        /**
         * 业务闭包先于计数释放；Registry 经 managed_tasks_in_flight 排空门保活对象本体，
         * 不在跨调度器任务槽内额外保存类型擦除的对象 owner。
         */
        task = nullptr;
        registry->SettleManagedTask(id, coroutine_id);
    }

    ~ManagedTask() { Settle(); }

    ObjectId id;
    std::string name;
    std::function<void(ObjectStopToken)> task;
    std::uint64_t generation = 0;
    std::uint64_t coroutine_id = 0;
    std::shared_ptr<StopSignal> signal;
    std::shared_ptr<Registry> reg;
};

}

result<void> ObjectBase::SpawnTask(std::string_view name, std::function<void(ObjectStopToken)> task) {
    if (!bbt::co::IsInCoroutineContext())
        return result<void>::err(MakeError(ErrorCode::InvalidContext, "SpawnTask: requires a managed coroutine"));
    auto registry = detail::Registry::FromObjectHandle(m_handle);
    if (!registry)
        return result<void>::err(MakeError(ErrorCode::Closed, "SpawnTask: registry closed"));
    return registry->SpawnTask(m_handle, name, std::move(task));
}

namespace detail {

result<void> Registry::SpawnTask(const ObjectHandle& handle, std::string_view name,
                                 std::function<void(ObjectStopToken)> task) {
    if (!bbt::co::IsInCoroutineContext())
        return result<void>::err(MakeError(ErrorCode::InvalidContext, "SpawnTask: requires a managed coroutine"));
    if (name.empty() || !task)
        return result<void>::err(MakeError(ErrorCode::InvalidArgument, "SpawnTask: expected a name and callback"));

    try {
        auto lease = std::make_shared<ManagedTask>();
        std::shared_ptr<RegistryEntry::StartGate> startup;
        lease->id = handle.Id();
        lease->name = name;
        lease->task = std::move(task);
        {
            std::lock_guard lock(m_mtx);
            auto resolved = ResolveHandleLocked(handle);
            if (!resolved)
                return result<void>::err(std::move(resolved.error()));
            auto& e = *resolved.value();
            const bool starting = e.state == ObjectState::Starting && e.start_hook_id == bbt::co::GetLocalCoroutineId();
            if (m_task_admission_closed || e.gate_closed || (!starting && e.state != ObjectState::Running))
                return result<void>::err(MakeError(ErrorCode::Closed, "SpawnTask: object is not accepting tasks"));
            constexpr std::size_t max_tasks_per_object = 64;
            if (m_managed_tasks_in_flight >= m_limits.max_tasks || e.managed_tasks_in_flight >= max_tasks_per_object)
                return result<void>::err(MakeError(ErrorCode::Overloaded, "SpawnTask: task limit reached"));
            if (!e.stop_signal)
                e.stop_signal = std::make_shared<StopSignal>();
            if (starting) {
                if (!e.start_gate)
                    e.start_gate = std::make_shared<RegistryEntry::StartGate>();
                startup = e.start_gate;
            }
            lease->generation = e.generation;
            lease->signal = e.stop_signal;
            lease->reg = shared_from_this();
            ++e.managed_tasks_in_flight;
            ++m_managed_tasks_in_flight;
        }

        /**
         * 调度器销毁未执行的回调也会归还租约。投递抛出时，局部所有权在返回错误前回滚。
         */
        bbtco_desc("framework.object_task") [lease, startup = std::move(startup)]() {
            auto settle = boost::scope::make_scope_exit([&] { lease->Settle(); });
            try {
                if (startup) {
                    const auto status = bbt_co_await startup->ready.Wait();
                    if (status != bbt::co::WaitStatus::Completed) {
                        lease->reg->RecordTaskFailure(*lease, "start gate wait failed");
                        return;
                    }
                    if (!startup->committed.load(std::memory_order_acquire))
                        return;
                }
                {
                    std::lock_guard lock(lease->reg->m_mtx);
                    lease->reg->m_task_coroutines.insert(bbt::co::GetLocalCoroutineId());
                    lease->coroutine_id = bbt::co::GetLocalCoroutineId();
                }
                lease->task(ObjectStopToken(lease->signal));
            } catch (const std::exception&) {
                lease->reg->RecordTaskFailure(*lease, "task threw exception");
            } catch (...) {
                lease->reg->RecordTaskFailure(*lease, "task threw non-standard exception");
            }
        };
        return result<void>::ok();
    } catch (const std::exception& ex) {
        return result<void>::err(MakeError(ErrorCode::RuntimeUnavailable, std::string("SpawnTask: ") + ex.what()));
    } catch (...) {
        return result<void>::err(MakeError(ErrorCode::RuntimeUnavailable, "SpawnTask: submission failed"));
    }
}

void Registry::SettleManagedTask(const ObjectId& id, std::uint64_t coroutine_id) noexcept {
    std::unique_lock lock(m_mtx);
    if (coroutine_id != 0)
        m_task_coroutines.erase(coroutine_id);
    --m_managed_tasks_in_flight;
    auto* e = FindEntryLocked(id);
    if (e && --e->managed_tasks_in_flight == 0)
        m_task_waiters.NotifyAll(std::move(lock));
}

void Registry::RecordTaskFailure(const ManagedTask& lease, const char* message) noexcept {
    try {
        std::lock_guard lock(m_mtx);
        RecordFailure({lease.id, lease.generation, "task", "task", ErrorCode::InternalError,
                       std::chrono::system_clock::now(), lease.name + ": " + message});
    } catch (...) {
        (void)0;
    }
}

bool Registry::IsManagedTaskExecution() {
    std::lock_guard lock(m_mtx);
    return m_task_coroutines.count(bbt::co::GetLocalCoroutineId()) != 0;
}

void Registry::RequestObjectTaskStop(const ObjectId& id) {
    std::shared_ptr<StopSignal> signal;
    {
        std::lock_guard lock(m_mtx);
        if (auto* e = FindEntryLocked(id))
            signal = e->stop_signal;
    }
    if (signal)
        signal->Request();
}

void Registry::RequestAllTaskStops() {
    std::vector<std::shared_ptr<StopSignal>> signals;
    {
        std::lock_guard lock(m_mtx);
        m_task_admission_closed = true;
        for (const auto& e : m_entries)
            if (e.stop_signal)
                signals.push_back(e.stop_signal);
    }
    for (const auto& signal : signals)
        signal->Request();
}

bbt_co_async result<void> Registry::DrainManagedTasks(const ObjectId& id, bbt::co::Deadline deadline) {
    return bbt_co_await _WaitCoDrain(m_task_waiters, [&] {
        const auto* e = FindEntryLocked(id);
        return !e || e->managed_tasks_in_flight == 0; }, deadline, "managed tasks have not exited");
}

}

bool ObjectStopToken::IsStopRequested() const noexcept {
    return m_signal && m_signal->requested.load(std::memory_order_acquire);
}

bbt_co_async bbt::co::WaitStatus ObjectStopToken::CoWaitStop(bbt::co::Deadline deadline) const {
    if (!bbt::co::IsInCoroutineContext() || !m_signal)
        return bbt::co::WaitStatus::InvalidContext;
    const auto signal = m_signal;
    return bbt_co_await signal->Wait(deadline);
}

}
