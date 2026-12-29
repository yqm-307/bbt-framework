/**
 * framework 受管对象注册表实现（见 internal/Registry.hpp 头部纪律）。
 */

#include <algorithm>
#include <mutex>
#include <new>
#include <vector>

#include <boost/scope/scope_exit.hpp>

#include <bbt/coroutine/coroutine.hpp>

#include <bbt/framework/Component.hpp>
#include <bbt/framework/CoService.hpp>
#include <bbt/framework/internal/Registry.hpp>

namespace bbt::framework {
namespace detail {

namespace {

std::optional<ObjectError> CopyErrorMetadata(const std::optional<ObjectError>& error) {
    if (!error)
        return std::nullopt;
    return ObjectError{error->code, error->phase, {}};
}

const char* ErrorCodeName(ErrorCode code) noexcept {
    switch (code) {
    case ErrorCode::InvalidArgument:
        return "InvalidArgument";
    case ErrorCode::NotFound:
        return "NotFound";
    case ErrorCode::TimedOut:
        return "TimedOut";
    case ErrorCode::Cancelled:
        return "Cancelled";
    case ErrorCode::Overloaded:
        return "Overloaded";
    case ErrorCode::Closed:
        return "Closed";
    case ErrorCode::RuntimeUnavailable:
        return "RuntimeUnavailable";
    case ErrorCode::InvalidContext:
        return "InvalidContext";
    case ErrorCode::InternalError:
        return "InternalError";
    default:
        return "Error";
    }
}

std::string RedactFailureMessage(std::string_view operation, std::string_view phase, ErrorCode code) {
    std::string out;
    if (!operation.empty())
        out.append(operation);
    if (!phase.empty() && phase != operation) {
        if (!out.empty())
            out.push_back('/');
        out.append(phase);
    }
    if (out.empty())
        out = "lifecycle";
    out.append(": ");
    out.append(ErrorCodeName(code));
    return out;
}

constexpr std::chrono::milliseconds kObserverFastDispatchWindow{5};

}

struct Registry::ObserverDelivery {
    std::shared_ptr<Registry> reg;
    std::uint64_t token = 0;
    ObjectStateEvent ev;
    ObjectObserver callback;
    std::mutex mtx;
    bool done = false;
    std::atomic_bool lease_held{false};
    std::shared_ptr<bbt::co::sync::CoWaiter> waiter;

    /**
     * 幂等归还观察者租约：统一覆盖正常结束、异常退出、提交失败与未执行即销毁路径。
     * 业务闭包必须先于 _ReleaseObserver 析构，避免撤销排空后残留用户捕获。
     */
    void ReleaseLease() noexcept {
        if (!lease_held.exchange(false, std::memory_order_acq_rel))
            return;
        auto owner = std::move(reg);
        const auto tok = token;
        callback = nullptr;
        if (owner)
            owner->_ReleaseObserver(tok);
        Finish();
    }

    void Finish() noexcept {
        std::shared_ptr<bbt::co::sync::CoWaiter> to_notify;
        {
            std::lock_guard<std::mutex> lk(mtx);
            done = true;
            to_notify = waiter;
        }
        if (to_notify)
            to_notify->Notify();
    }

    ~ObserverDelivery() noexcept { ReleaseLease(); }
};

#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
namespace {

namespace diag = diagnostics::detail;
using diagnostics::RelationKind;
using diagnostics::RelationPhase;

void RecordBindingRetiring(const Binding& binding) noexcept {
    if (binding.diag_token.valid() && !binding.retiring)
        diag::RecordRelationUpdate(binding.diag_token, RelationPhase::Retiring, 0, 0, 0, false);
}

void EndBindingRelation(const Binding& binding) noexcept {
    if (binding.diag_token.valid())
        diag::RecordRelationEnd(binding.diag_token, RelationPhase::Released);
}

}

Registry::~Registry() {
    if (diag::ActiveGeneration() == 0)
        return;
    for (const auto& entry : m_entries) {
        for (const auto& binding : entry.bindings)
            EndBindingRelation(binding);
        if (entry.diag_token.valid())
            diag::RecordRelationEnd(entry.diag_token, RelationPhase::Destroyed);
    }
}
#endif

bbt_co_domain_only BindingLease::~BindingLease() noexcept {
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
    if (diag_token.valid())
        diag::RecordRelationEnd(diag_token, RelationPhase::Released);
#endif
    auto reg = reg_w.lock();
    if (!reg)
        return;
    reg->ReleaseBorrow(component_id, subject_id, binding_generation);
}

const char* Registry::KindPrefix(ObjectKind kind) noexcept {
    switch (kind) {
    case ObjectKind::App:
        return "app";
    case ObjectKind::Service:
        return "service";
    case ObjectKind::Component:
        return "component";
    }
    return "object";
}

namespace {

/**
 * 只签发不重复的进程内标识；对象与类型目录仍由各自 Registry 持有和解析。
 */
std::uint64_t IssueRegistryId() noexcept {
    static std::atomic<std::uint64_t> next{1};
    return next.fetch_add(1, std::memory_order_relaxed);
}

}

bbt_co_async bbt::co::WaitStatus Registry::WaitList::WaitUntilReady(std::mutex& mutex,
                                                                    const std::shared_ptr<bbt::co::sync::CoWaiter>& waiter,
                                                                    const std::function<bool()>& ready, const bbt::co::WaitOptions& options) {
    for (;;) {
        {
            std::lock_guard<std::mutex> lock(mutex);
            if (ready())
                return bbt::co::WaitStatus::Completed;
        }
        const auto status = bbt_co_await waiter->WaitWithCallback(options, [&] {
            bool done;
            {
                std::lock_guard<std::mutex> lock(mutex);
                m_waiters.push_back(waiter);

                /**
                 * 状态可能在协程登记前已变化，登记后须在同一临界区复查。
                 */
                done = ready();
            }
            if (done)
                waiter->Notify();
            return true;
        });
        {
            std::lock_guard<std::mutex> lock(mutex);
            m_waiters.erase(std::remove(m_waiters.begin(), m_waiters.end(), waiter),
                            m_waiters.end());
        }
        if (status != bbt::co::WaitStatus::Completed)
            return status;
    }
}

void Registry::WaitList::NotifyAll(std::unique_lock<std::mutex> lock) {
    decltype(m_waiters) waiters;
    waiters.swap(m_waiters);
    lock.unlock();
    for (const auto& waiter : waiters)
        waiter->Notify();
}

result<RegistryEntry*> Registry::CreateEntryLocked(
    ObjectKind kind, std::string type_name, std::string name,
    ComponentScope scope, ObjectId owner_id,
    const std::type_info& object_type, const std::shared_ptr<void>& object,
    bool cascade_lifecycle, std::shared_ptr<const TypeInfo> type_info) {
    if (CountObjectsLocked() >= m_limits.max_objects)
        return result<RegistryEntry*>::err(MakeError(ErrorCode::Overloaded,
                                                     "registry: object limit reached"));

    RegistryEntry e;
    e.id = std::string(KindPrefix(kind)) + ":" + std::to_string(IssueRegistryId());
    e.generation = m_next_generation++;
    e.kind = kind;
    e.type_name = std::move(type_name);
    e.name = std::move(name);
    e.scope = scope;
    e.owner_id = std::move(owner_id);
    e.state = ObjectState::Created;
    e.object = object;
    e.object_type = &object_type;
    e.type_info = std::move(type_info);
    if (e.type_info)
        e.type_name = e.type_info->type_key;
    e.cascade_lifecycle = cascade_lifecycle;

    m_entries.push_back(std::move(e));
    const std::size_t idx = m_entries.size() - 1;
    try {
        m_index.emplace(m_entries[idx].id, idx);
    } catch (...) {
        /**
         * caller retains object owner until this lock is released.
         */
        m_entries.pop_back();
        throw;
    }
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
    if (const auto diag_gen = diag::ActiveGeneration(); diag_gen != 0) {
        auto& entry = m_entries[idx];

        /**
         * 生命周期没有对端；用 target_id 保存对象类别。
         */
        entry.diag_token = diag::RecordRelationBegin(
            diag_gen, RelationKind::EntityLifecycle, RelationPhase::Active, entry.id, entry.generation,
            KindPrefix(entry.kind), 0, 0, 0, 0, 0, {}, {}, 0, false);
    }
#endif
    return result<RegistryEntry*>::ok(&m_entries[idx]);
}

std::uint64_t Registry::NextTypeId() noexcept {
    return IssueRegistryId();
}

RegistryEntry* Registry::FindEntryLocked(std::string_view id) {
    auto it = m_index.find(std::string(id));
    if (it == m_index.end())
        return nullptr;
    return &m_entries[it->second];
}

const RegistryEntry* Registry::FindEntryLocked(std::string_view id) const {
    auto it = m_index.find(std::string(id));
    if (it == m_index.end())
        return nullptr;
    return &m_entries[it->second];
}

RegistryEntry* Registry::FindComponentLocked(
    ComponentScope scope, const ObjectId& owner_id,
    const std::type_info& type, std::string_view name) {
    for (auto& e : m_entries) {
        if (e.kind != ObjectKind::Component)
            continue;
        if (e.scope != scope)
            continue;
        if (e.scope != ComponentScope::App && e.owner_id != owner_id)
            continue;
        if (*e.object_type != type)
            continue;
        if (e.name != name)
            continue;
        return &e;
    }
    return nullptr;
}

result<RegistryEntry*> Registry::FindUntypedComponentLocked(
    ComponentScope scope, const ObjectId& owner_id, std::string_view name) {
    RegistryEntry* match = nullptr;
    for (auto& e : m_entries) {
        if (e.kind != ObjectKind::Component || e.scope != scope || e.owner_id != owner_id || e.name != name)
            continue;
        if (match)
            return result<RegistryEntry*>::err(MakeError(ErrorCode::InvalidArgument,
                                                         "FindComponent: ambiguous instance '" + std::string(name) + "' (" + match->type_name + ", " + e.type_name + ")"));
        match = &e;
    }
    if (!match)
        return result<RegistryEntry*>::err(MakeError(ErrorCode::NotFound,
                                                     "FindComponent: instance not found: '" + std::string(name) + "'"));
    return result<RegistryEntry*>::ok(match);
}

RegistryEntry* Registry::FindServiceLocked(std::string_view name) {
    for (auto& e : m_entries) {
        if (e.kind == ObjectKind::Service && e.name == name)
            return &e;
    }
    return nullptr;
}

result<RegistryEntry*> Registry::ResolveHandleLocked(const ObjectHandle& handle) {
    if (!OwnsHandle(handle))
        return result<RegistryEntry*>::err(MakeError(ErrorCode::InvalidArgument, "object handle belongs to another or expired App"));
    auto* e = FindEntryLocked(handle.Id());
    if (!e || e->generation != handle.Generation())
        return result<RegistryEntry*>::err(MakeError(ErrorCode::NotFound, "stale object handle: " + handle.Id()));
    return result<RegistryEntry*>::ok(e);
}

RegistryEntry* Registry::FindByTypeNameLocked(ObjectKind kind,
                                              std::string_view type_name) {
    RegistryEntry* match = nullptr;
    for (auto& e : m_entries) {
        if (e.kind != kind || e.type_name != type_name)
            continue;
        if (match)
            return nullptr;
        match = &e;
    }
    return match;
}

std::size_t Registry::CountBindingsLocked() const {
    std::size_t n = 0;
    for (const auto& e : m_entries)
        n += e.bindings.size();
    return n;
}

ObjectHandle Registry::MakeHandleLocked(const RegistryEntry& e) {
    return ObjectHandle(weak_from_this(), e.id, e.generation, e.kind);
}

std::vector<ObjectId> Registry::ListIdsLocked() const {
    std::vector<ObjectId> out;
    out.reserve(m_entries.size());
    for (const auto& e : m_entries)
        out.push_back(e.id);
    return out;
}

std::vector<ObjectId> Registry::ListIdsLocked(ObjectKind kind,
                                              ObjectState state) const {
    std::vector<ObjectId> out;
    for (const auto& e : m_entries)
        if (e.kind == kind && e.state == state)
            out.push_back(e.id);
    return out;
}

std::vector<ObjectId> Registry::ListIdsByKindLocked(ObjectKind kind) const {
    std::vector<ObjectId> out;
    for (const auto& e : m_entries)
        if (e.kind == kind)
            out.push_back(e.id);
    return out;
}

/**
 * ---- 状态推进与事件 ----
 *
 * SetStateLocked 只标记 active token 的待派发意图；DispatchEvents 在锁外
 * 逐个获取 callback lease（在途回调计数）后执行回调——已撤销的 token 其
 * 已复制意图被丢弃，不执行业务代码；仍 active 的回调执行期间 Revoke 只
 * 等待 lease 归零，不撤销在途调用。
 */

ObserverEvents
Registry::SetStateLocked(RegistryEntry& e, ObjectState s,
                         std::optional<ObjectError> err) {
    if (err)
        e.last_error = CopyErrorMetadata(err);
    e.state = s;
    ++e.revision;
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
    if (e.diag_token.valid()) {
        if (s == ObjectState::Destroyed) {
            diag::RecordRelationEnd(e.diag_token, RelationPhase::Destroyed);
            e.diag_token = {};
        } else {
            const bool retiring = s == ObjectState::Stopping || s == ObjectState::StopIncomplete ||
                                  s == ObjectState::Stopped || s == ObjectState::Uninstalling ||
                                  s == ObjectState::UninstallIncomplete;
            diag::RecordRelationUpdate(e.diag_token, retiring ? RelationPhase::Retiring : RelationPhase::Active,
                                       0, 0, 0, false);
        }
    }
#endif

    std::optional<ObjectStateEvent> ev;
    ObserverEvents out;
    for (const auto& [tid, rec] : m_observers) {
        if (!rec.active)
            continue;
        if (rec.target_id != e.id || rec.target_generation != e.generation)
            continue;
        if (_ObserverAtCapacityLocked(rec)) {
            ++m_cumulative_stats.observer_events_dropped_total;
            continue;
        }

        /**
         * 观察快照分配失败只丢弃本条通知，不中断状态提交或启动任务唤醒。
         */
        try {
            if (!ev)
                ev.emplace(ObjectStateEvent{e.id, e.generation, s, e.revision,
                                            std::chrono::system_clock::now(), CopyErrorMetadata(e.last_error)});
            out.emplace_back(tid, *ev);
        } catch (const std::bad_alloc&) {
            ++m_cumulative_stats.observer_events_dropped_total;
        }
    }
    return out;
}

ObserverEvents
Registry::SetStateAndGetEvents(const ObjectId& id, ObjectState s,
                               std::optional<ObjectError> err) {
    auto* e = FindEntryLocked(id);
    /**
     * vector 空
     */
    if (!e)
        return {};
    return SetStateLocked(*e, s, std::move(err));
}

void Registry::SetObserverSubmitterForTest(ObserverSubmitter submitter) {
    std::lock_guard<std::mutex> lk(m_mtx);
    m_observer_submitter_for_test = std::move(submitter);
}

bool Registry::_ObserverAtCapacityLocked(const ObserverRecord& observer) const noexcept {
    return observer.in_flight.has_value() || m_observer_callbacks_inflight >= m_limits.max_observers;
}

std::vector<std::shared_ptr<Registry::ObserverDelivery>>
Registry::_SubmitObserverEvents(ObserverEvents events) noexcept {
    struct ObserverLeaseOwner {
        explicit ObserverLeaseOwner(std::shared_ptr<ObserverDelivery> j) noexcept
            : job(std::move(j)) {}
        ObserverLeaseOwner(const ObserverLeaseOwner&) = delete;
        ObserverLeaseOwner& operator=(const ObserverLeaseOwner&) = delete;
        ~ObserverLeaseOwner() noexcept {
            if (job)
                job->ReleaseLease();
        }
        std::shared_ptr<ObserverDelivery> job;
    };

    std::vector<std::shared_ptr<ObserverDelivery>> submitted;
    if (events.empty())
        return submitted;

    /**
     * 快速等待列表预分配失败不影响异步派发本身，也不得在 noexcept 路径触发 terminate。
     */
    try {
        submitted.reserve(events.size());
    } catch (...) {
        (void)0;
    }

    for (auto& event : events) {
        const auto token = event.first;
        auto& ev = event.second;
        bool leased = false;
        std::shared_ptr<ObserverDelivery> job;
        try {
            const ObjectObserver* registered = nullptr;
            ObserverSubmitter test_submitter;
            {
                std::lock_guard<std::mutex> lk(m_mtx);
                auto it = m_observers.find(token);
                if (it == m_observers.end() || !it->second.active)
                    continue;
                if (_ObserverAtCapacityLocked(it->second)) {
                    ++m_cumulative_stats.observer_events_dropped_total;
                    continue;
                }
                it->second.in_flight = 0;
                ++m_observer_callbacks_inflight;
                leased = true;
                registered = &it->second.callback;
                test_submitter = m_observer_submitter_for_test;
            }

            /**
             * 先分配所有权护卫再复制业务闭包，确保任意异常路径都不会先归还租约、后析构闭包。
             */
            job = std::make_shared<ObserverDelivery>();
            job->reg = shared_from_this();
            job->token = token;
            job->ev = std::move(ev);
            auto owner = std::make_shared<ObserverLeaseOwner>(job);
            job->lease_held.store(true, std::memory_order_release);
            leased = false;
            job->callback = *registered;

            auto run_delivery = [job, owner = std::move(owner)]() mutable {
                auto release = boost::scope::make_scope_exit([&]() noexcept {
                    job->ReleaseLease();
                });
                try {
                    {
                        std::lock_guard<std::mutex> lk(job->reg->m_mtx);
                        if (auto it = job->reg->m_observers.find(job->token); it != job->reg->m_observers.end())
                            it->second.in_flight = bbt::co::GetLocalCoroutineId();
                    }
                    job->callback(job->ev);
                } catch (...) {
                    std::lock_guard<std::mutex> lk(job->reg->m_mtx);
                    job->reg->RecordFailure(LifecycleFailure{
                        job->ev.id, job->ev.generation, "observe", "dispatch", ErrorCode::InternalError,
                        std::chrono::system_clock::now(), "observer callback threw"});
                }
            };

            bool enqueued = false;
            if (test_submitter) {
                enqueued = test_submitter(std::move(run_delivery));
            } else {
                bbtco_noexcept(&enqueued) [task = std::move(run_delivery)]() mutable {
                    task();
                };
            }
            if (!enqueued) {
                job->ReleaseLease();
                std::lock_guard<std::mutex> lk(m_mtx);
                ++m_cumulative_stats.observer_events_dropped_total;
                continue;
            }

            /**
             * 任务已入队，仅放弃加入可选快速等待列表，不视为丢弃。
             */
            try {
                submitted.push_back(std::move(job));
            } catch (...) {
                (void)0;
            }
        } catch (...) {
            if (job) {
                job->ReleaseLease();
                job->callback = nullptr;
                job->reg.reset();
            }
            if (leased)
                _ReleaseObserver(token);
            try {
                std::lock_guard<std::mutex> lk(m_mtx);
                ++m_cumulative_stats.observer_events_dropped_total;
                RecordFailure(LifecycleFailure{
                    ev.id, ev.generation, "observe", "dispatch", ErrorCode::InternalError,
                    std::chrono::system_clock::now(), "observer dispatch failed"});
            } catch (...) {
                (void)0;
            }
        }
    }
    return submitted;
}

void Registry::DispatchEventsAsync(ObserverEvents events) noexcept {
    (void)_SubmitObserverEvents(std::move(events));
}

bbt_co_async void Registry::CoDispatchEvents(ObserverEvents events,
                                             std::optional<bbt::co::Deadline> deadline) {
    auto submitted = _SubmitObserverEvents(std::move(events));
    if (submitted.empty() || !bbt::co::IsInCoroutineContext())
        return;

    const auto now = std::chrono::steady_clock::now();
    auto wait_until = now + kObserverFastDispatchWindow;
    if (deadline && *deadline < wait_until)
        wait_until = *deadline;
    if (wait_until <= now)
        return;

    for (const auto& job : submitted) {
        if (std::chrono::steady_clock::now() >= wait_until)
            break;
        {
            std::lock_guard<std::mutex> lk(job->mtx);
            if (job->done)
                continue;
            if (!job->waiter)
                job->waiter = bbt::co::sync::CoWaiter::Create();
        }
        bbt::co::WaitOptions opts;
        opts.deadline = wait_until;
        const auto st = bbt_co_await job->waiter->WaitWithCallback(opts, [job] {
            bool done;
            {
                std::lock_guard<std::mutex> lk(job->mtx);
                done = job->done;
            }
            if (done)
                job->waiter->Notify();
            return true;
        });
        if (st == bbt::co::WaitStatus::TimedOut || st == bbt::co::WaitStatus::Cancelled ||
            st == bbt::co::WaitStatus::InvalidContext || st == bbt::co::WaitStatus::RuntimeUnavailable)
            break;
    }
}

bbt_co_async void Registry::CoSetStateAndDispatch(const ObjectId& id, ObjectState s,
                                                  std::optional<ObjectError> err,
                                                  std::optional<bbt::co::Deadline> deadline) {
    ObserverEvents events;
    std::shared_ptr<RegistryEntry::StartGate> startup;
    {
        std::lock_guard<std::mutex> lk(m_mtx);
        auto* e = FindEntryLocked(id);
        if (!e)
            return;
        const bool starting = e->state == ObjectState::Starting;
        events = SetStateLocked(*e, s, std::move(err));
        if (starting) {
            e->start_hook_id = 0;
            startup = std::move(e->start_gate);
        }
    }
    if (startup) {
        startup->committed.store(s == ObjectState::Running, std::memory_order_release);
        startup->ready.Notify();
    }
    bbt_co_await CoDispatchEvents(std::move(events), deadline);
}

bool Registry::BeginOpLocked(RegistryEntry& e) {
    if (e.op_in_progress)
        return false;
    e.op_in_progress = true;
    return true;
}

void Registry::EndOpLocked(RegistryEntry& e) {
    e.op_in_progress = false;
}

/**
 * ---- 观察 ----
 *
 * 撤销和接纳回调共用一把锁。只有取得租约的派发可以越过撤销点继续执行。
 */
bbt_co_domain_only result<ObserverToken> Registry::Observe(const ObjectHandle& observer,
                                                           const ObjectHandle& target,
                                                           ObjectObserver callback) {
    if (!callback)
        return result<ObserverToken>::err(MakeError(ErrorCode::InvalidArgument,
                                                    "Observe: null callback"));
    if (observer.m_reg.lock().get() != this ||
        target.m_reg.lock().get() != this)
        return result<ObserverToken>::err(MakeError(ErrorCode::InvalidArgument,
                                                    "Observe: handle belongs to another registry"));

    std::lock_guard<std::mutex> lk(m_mtx);
    /**
     * 额度只计活跃订阅：撤销后记录已抹除，不留占位。
     */
    std::size_t active_count = 0;
    for (const auto& [tid, rec] : m_observers)
        if (rec.active)
            ++active_count;
    if (active_count >= m_limits.max_observers)
        return result<ObserverToken>::err(MakeError(ErrorCode::Overloaded,
                                                    "Observe: observer limit reached"));
    const RegistryEntry* obs = FindEntryLocked(observer.m_id);
    const RegistryEntry* tgt = FindEntryLocked(target.m_id);
    if (!obs || obs->generation != observer.m_generation)
        return result<ObserverToken>::err(MakeError(ErrorCode::NotFound,
                                                    "Observe: observer not found or generation stale"));
    if (obs->gate_closed)
        return result<ObserverToken>::err(MakeError(ErrorCode::Closed, "Observe: observer is closing"));
    if (!tgt || tgt->generation != target.m_generation)
        return result<ObserverToken>::err(MakeError(ErrorCode::NotFound,
                                                    "Observe: target not found or generation stale"));

    const std::uint64_t tid = m_next_observer_id++;
    ObserverRecord rec;
    rec.id = tid;
    rec.observer_id = observer.m_id;
    rec.observer_generation = observer.m_generation;
    rec.target_id = target.m_id;
    rec.target_generation = target.m_generation;
    rec.callback = std::move(callback);
    m_observers.emplace(tid, std::move(rec));
    return result<ObserverToken>::ok(
        ObserverToken(weak_from_this(), tid));
}

void Registry::RevokeObserver(std::uint64_t token_id) noexcept {
    std::unique_lock<std::mutex> lk(m_mtx);
    auto it = m_observers.find(token_id);
    if (it == m_observers.end())
        return;
    it->second.active = false;
    if (!it->second.in_flight && !it->second.retiring)
        _RetireObserverLocked(it, std::move(lk));
}

/**
 * 保留退役占位直到闭包析构结束，使排空不会与锁外销毁并发释放对象 owner。
 */
void Registry::_RetireObserverLocked(ObserverMap::iterator observer, std::unique_lock<std::mutex> lock) noexcept {
    observer->second.retiring = true;
    ObjectObserver callback;
    callback.swap(observer->second.callback);
    lock.unlock();
    callback = nullptr;
    lock.lock();
    m_observers.erase(observer);
    m_observer_waiters.NotifyAll(std::move(lock));
}

void Registry::_ReleaseObserver(std::uint64_t token_id) noexcept {
    std::unique_lock<std::mutex> lk(m_mtx);
    auto it = m_observers.find(token_id);
    auto& rec = it->second;
    rec.in_flight.reset();
    --m_observer_callbacks_inflight;
    if (!rec.active)
        _RetireObserverLocked(it, std::move(lk));
}

bbt_co_async result<void> Registry::CoRevokeObserver(std::uint64_t token_id, bbt::co::Deadline deadline) {
    const auto coroutine_id = bbt::co::GetLocalCoroutineId();
    if (coroutine_id == 0)
        return result<void>::err(MakeError(ErrorCode::InvalidContext, "observer revoke requires coroutine context"));
    {
        std::lock_guard<std::mutex> lk(m_mtx);
        const auto it = m_observers.find(token_id);
        if (it == m_observers.end())
            return result<void>::ok();
        if (it->second.in_flight == coroutine_id)
            return result<void>::err(MakeError(ErrorCode::InvalidContext, "observer callback cannot wait for itself"));
    }
    RevokeObserver(token_id);
    return bbt_co_await _WaitCoDrain(m_observer_waiters, [&] { return m_observers.find(token_id) == m_observers.end(); }, deadline, "observer revoke did not complete");
}

bool Registry::ObserverActive(std::uint64_t token_id) const noexcept {
    std::lock_guard<std::mutex> lk(m_mtx);
    auto it = m_observers.find(token_id);
    return it != m_observers.end() && it->second.active;
}

void Registry::RevokeObserversOfLocked(std::string_view observer_id) {
    for (auto& [tid, rec] : m_observers)
        if (rec.observer_id == observer_id)
            rec.active = false;
}

/**
 * 逐条摘出，闭包析构在锁外执行，避免析构回入 Registry 时死锁。
 */
void Registry::_EraseInactiveObserversOf(const ObjectId& observer_id) {
    for (;;) {
        std::unique_lock<std::mutex> lk(m_mtx);
        auto it = std::find_if(m_observers.begin(), m_observers.end(), [&](const auto& item) {
            const auto& rec = item.second;
            return rec.observer_id == observer_id && !rec.active && !rec.in_flight && !rec.retiring;
        });
        if (it == m_observers.end())
            return;
        _RetireObserverLocked(it, std::move(lk));
    }
}

bbt_co_async result<void> Registry::DrainObserversOf(const ObjectId& observer_id, bbt::co::Deadline deadline) {
    return bbt_co_await DrainInactiveObserversOf(observer_id, deadline);
}

bbt_co_async result<void> Registry::DrainInactiveObserversOf(const ObjectId& observer_id, bbt::co::Deadline deadline) {
    if (!bbt::co::IsInCoroutineContext())
        return result<void>::err(MakeError(ErrorCode::InvalidContext, "observer drain requires coroutine context"));
    _EraseInactiveObserversOf(observer_id);
    return bbt_co_await _WaitCoDrain(m_observer_waiters, [&] { return std::none_of(m_observers.begin(), m_observers.end(), [&](const auto& item) {
                                                                   return item.second.observer_id == observer_id && !item.second.active;
                                                               }); }, deadline, "observer drain did not complete");
}

bool Registry::OwnsHandle(const ObjectHandle& h) const noexcept {
    return h.m_reg.lock().get() == this;
}

result<ObjectInfo> Registry::Info(const ObjectHandle& h) const {
    std::lock_guard<std::mutex> lk(m_mtx);
    const RegistryEntry* e = FindEntryLocked(h.m_id);
    if (!e)
        return result<ObjectInfo>::err(MakeError(ErrorCode::NotFound,
                                                 "ObjectHandle: object destroyed: " + h.m_id));
    if (e->generation != h.m_generation)
        return result<ObjectInfo>::err(MakeError(ErrorCode::InvalidArgument,
                                                 "ObjectHandle: generation stale"));
    return result<ObjectInfo>::ok(ObjectInfo{
        e->id, e->generation, e->kind, e->type_name, e->name, e->scope,
        e->owner_id, e->state, e->last_error,
        std::chrono::system_clock::now()});
}

bool Registry::HandleValid(const ObjectHandle& h) const noexcept {
    std::lock_guard<std::mutex> lk(m_mtx);
    const RegistryEntry* e = FindEntryLocked(h.m_id);
    return e != nullptr && e->generation == h.m_generation &&
           e->state != ObjectState::Destroyed &&
           e->state != ObjectState::Invalidated;
}

std::pair<RegistryEntry*, Binding*> Registry::FindBindingLocked(
    const ObjectId& subject_id, const std::type_info* type,
    std::string_view slot, const ComponentOptions* placement, bool pending_drain) {
    for (auto& entry : m_entries) {
        if (entry.kind != ObjectKind::Component || (type && *entry.object_type != *type))
            continue;
        if (placement && (entry.scope != placement->Scope() ||
                          (placement->Owner() && entry.owner_id != placement->Owner()->Id())))
            continue;
        for (auto& binding : entry.bindings) {
            if (binding.subject_id == subject_id && binding.slot == slot &&
                (pending_drain ? binding.drain_requested : !binding.retiring))
                return {&entry, &binding};
        }
    }
    return {};
}

const DependencySpec* Registry::FindDependencyLocked(const RegistryEntry& subject, std::string_view role) const {
    if (subject.type_info) {
        for (const auto& dep : subject.type_info->dependencies) {
            if (dep.role == role)
                return &dep;
        }
    }
    return nullptr;
}

result<void> Registry::ValidateActivationLocked(const RegistryEntry& subject) {
    if (subject.type_info) {
        for (const auto& dep : subject.type_info->dependencies) {
            const auto [target, binding] = FindBindingLocked(subject.id, nullptr, dep.role);
            if (!target && dep.required)
                return result<void>::err(MakeError(ErrorCode::NotFound,
                                                   "Start '" + subject.name + "': missing dependency for role '" + dep.role + "'"));
        }
    }
    for (const auto& target : m_entries) {
        if (!target.gate_closed && target.state == ObjectState::Running)
            continue;
        for (const auto& binding : target.bindings)
            if (!binding.retiring && binding.subject_id == subject.id)
                return result<void>::err(MakeError(ErrorCode::NotFound,
                                                   "Start '" + subject.name + "': dependency '" + target.name + "' not ready for role '" + binding.slot + "'"));
    }
    return result<void>::ok();
}

bbt_co_domain_only ComponentBindingSnapshot Registry::SnapshotBindingLocked(
    const RegistryEntry& target, std::uint64_t generation) {
    return {MakeHandleLocked(target), std::static_pointer_cast<CoComponent>(target.object),
            generation};
}

result<std::uint64_t> Registry::BindLocked(RegistryEntry& target,
                                           const RegistryEntry& subject,
                                           std::string_view slot, RegistryEntry* previous,
                                           Binding* previous_binding) {
    using BindResult = result<std::uint64_t>;
    if (target.gate_closed)
        return BindResult::err(MakeError(ErrorCode::Closed,
                                         "BindComponent: component gate closed"));
    if (subject.gate_closed ||
        subject.state == ObjectState::Stopping || subject.state == ObjectState::Stopped ||
        subject.state == ObjectState::Uninstalling || subject.state == ObjectState::Destroyed ||
        subject.state == ObjectState::Invalidated || subject.state == ObjectState::StopIncomplete ||
        subject.state == ObjectState::UninstallIncomplete)
        return BindResult::err(MakeError(ErrorCode::Closed,
                                         "BindComponent: subject is closing"));

    /**
     * 只有同一临界区内可以立即回收的旧代，才能把配额让给新代。
     */
    if (CountBindingsLocked() >= m_limits.max_bindings &&
        (!previous_binding || previous_binding->borrows != 0))
        return BindResult::err(MakeError(ErrorCode::Overloaded,
                                         "BindComponent: binding limit reached"));

    const auto generation = m_next_generation++;
    target.bindings.push_back(Binding{subject.id, generation, std::string(slot)});
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
    if (const auto diag_gen = diag::ActiveGeneration(); diag_gen != 0)
        target.bindings.back().diag_token = diag::RecordRelationBegin(
            diag_gen, RelationKind::ComponentBinding, RelationPhase::Active, subject.id, subject.generation,
            target.id, target.generation, generation, 0, 0, 0, {}, {}, 0, false);
#endif

    /**
     * 新代插入可能抛异常，必须成功后再摘旧代；换绑的两条记录位于不同目标。
     */
    if (previous)
        RetireBindingLocked(*previous, *previous_binding, false);
    return BindResult::ok(generation);
}

void Registry::RetireBindingLocked(RegistryEntry& target, Binding& binding, bool drain) {
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
    RecordBindingRetiring(binding);
#endif
    binding.retiring = true;
    binding.drain_requested = drain;
    if (!drain && binding.borrows == 0)
        EraseBindingLocked(target, binding.subject_id, binding.generation);
}

void Registry::RetireSubjectBindingsLocked(const ObjectId& subject_id) {
    const auto kind = FindEntryLocked(subject_id)->kind;
    const bool preserve_order = kind == ObjectKind::Component || kind == ObjectKind::Service;
    for (auto& target : m_entries) {
        auto& bindings = target.bindings;
        for (auto& binding : bindings) {
            if (binding.subject_id == subject_id) {
                if (preserve_order && !binding.retiring)
                    binding.cleanup_dependency = true;
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
                RecordBindingRetiring(binding);
#endif
                binding.retiring = true;
                binding.drain_requested = false;
            }
        }
        bindings.erase(std::remove_if(bindings.begin(), bindings.end(), [&](const Binding& binding) {
                           const bool erase = binding.subject_id == subject_id && binding.borrows == 0 && !binding.cleanup_dependency;
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
                           if (erase)
                               EndBindingRelation(binding);
#endif
                           return erase;
                       }),
                       bindings.end());
    }
}

void Registry::RetireTargetBindingsLocked(RegistryEntry& target) {
    auto& bindings = target.bindings;
    for (auto& binding : bindings) {
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
        RecordBindingRetiring(binding);
#endif
        binding.retiring = true;
    }
    bindings.erase(std::remove_if(bindings.begin(), bindings.end(), [](const Binding& binding) {
                       const bool erase = !binding.drain_requested && binding.borrows == 0 && !binding.cleanup_dependency;
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
                       if (erase)
                           EndBindingRelation(binding);
#endif
                       return erase;
                   }),
                   bindings.end());
}

bbt_co_async result<void> Registry::DrainSubjectBorrows(const ObjectId& subject_id,
                                                        bbt::co::Deadline deadline) {
    return bbt_co_await _WaitCoDrain(m_borrow_waiters, [&] {
        for (const auto& target : m_entries) {
            for (const auto& binding : target.bindings) {
                if (binding.subject_id == subject_id && binding.borrows != 0)
                    return false;
            }
        }
        return true; }, deadline, "borrow wait did not complete");
}

void Registry::ReleaseBorrow(const ObjectId& component_id,
                             const ObjectId& subject_id,
                             std::uint64_t binding_generation) noexcept {
    std::unique_lock<std::mutex> lk(m_mtx);
    RegistryEntry* e = FindEntryLocked(component_id);
    if (!e)
        return;
    if (e->component_borrows > 0) {
        --e->component_borrows;
        ++m_cumulative_stats.borrows_released_total;
    }

    for (auto& b : e->bindings) {
        if (b.subject_id == subject_id && b.generation == binding_generation) {
            --b.borrows;
            if (b.retiring && !b.drain_requested && b.borrows == 0 && !b.cleanup_dependency)
                EraseBindingLocked(*e, subject_id, binding_generation);
            break;
        }
    }
    m_borrow_waiters.NotifyAll(std::move(lk));
}

bbt_co_async result<void> Registry::_WaitCoDrain(WaitList& waiters, const std::function<bool()>& ready,
                                                 bbt::co::Deadline deadline, const char* context) {
    if (!bbt::co::IsInCoroutineContext())
        return result<void>::err(MakeError(ErrorCode::InvalidContext,
                                           "drain requires coroutine context"));
    {
        std::lock_guard<std::mutex> lk(m_mtx);
        if (ready())
            return result<void>::ok();
    }
    bbt::co::WaitOptions wait;
    wait.deadline = deadline;
    const auto waiter = bbt::co::sync::CoWaiter::Create();
    const auto status = bbt_co_await waiters.WaitUntilReady(m_mtx, waiter, ready, wait);
    if (status == bbt::co::WaitStatus::Completed)
        return result<void>::ok();
    const auto code = status == bbt::co::WaitStatus::TimedOut
                          ? ErrorCode::TimedOut
                      : status == bbt::co::WaitStatus::Cancelled
                          ? ErrorCode::Cancelled
                          : ErrorCode::RuntimeUnavailable;
    return result<void>::err(MakeError(code, context));
}

bbt_co_async result<void> Registry::WaitBorrowsDrained(
    std::string_view component_id, bbt::co::Deadline deadline) {
    return bbt_co_await _WaitCoDrain(m_borrow_waiters, [&] {
        const auto* e = FindEntryLocked(component_id);
        return !e || e->component_borrows == 0; }, deadline, "borrow wait did not complete");
}

bbt_co_async result<void> Registry::WaitBindingDrained(
    const ObjectId& component_id, const ObjectId& subject_id,
    std::uint64_t binding_generation, bbt::co::Deadline deadline) {
    return bbt_co_await _WaitCoDrain(m_borrow_waiters, [&] {
        const auto* e = FindEntryLocked(component_id);
        if (!e)
            return true;
        for (const auto& b : e->bindings) {
            if (b.subject_id == subject_id && b.generation == binding_generation)
                return b.borrows == 0;
        }
        return true; }, deadline, "borrow wait did not complete");
}

bool Registry::EraseBindingLocked(RegistryEntry& target,
                                  const ObjectId& subject_id, std::uint64_t generation) {
    auto& bindings = target.bindings;
    auto binding = std::find_if(bindings.begin(), bindings.end(), [&](const Binding& b) {
        return b.generation == generation && b.subject_id == subject_id &&
               b.retiring && b.borrows == 0;
    });
    if (binding == bindings.end())
        return false;
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
    EndBindingRelation(*binding);
#endif
    bindings.erase(binding);
    return true;
}

void Registry::AcquireBindingCallbackLocked(RegistryEntry& subject, std::uint64_t coroutine_id) {
    m_binding_callback_coroutines.insert(coroutine_id);
    ++subject.hooks_in_flight;
}

void Registry::ReleaseBindingCallback(const ObjectId& id, std::uint64_t coroutine_id) noexcept {
    {
        std::lock_guard<std::mutex> lk(m_mtx);
        m_binding_callback_coroutines.erase(coroutine_id);
    }
    NoteHookSettled(id);
}

bool Registry::InBindingCallback(std::uint64_t coroutine_id) {
    std::lock_guard<std::mutex> lk(m_mtx);
    return m_binding_callback_coroutines.count(coroutine_id) != 0;
}

void Registry::NoteHookSettled(const ObjectId& id, bool stop_completed) noexcept {
    _NoteExecutionSettled(id, stop_completed, false);
}

void Registry::ReleaseDispatchLease(const ObjectId& id) noexcept {
    _NoteExecutionSettled(id, false, true);
}

void Registry::_NoteExecutionSettled(const ObjectId& id, bool stop_completed,
                                     bool dispatch_lease) noexcept {
    std::shared_ptr<bbt::co::sync::CoWaiter> w;
    {
        std::lock_guard<std::mutex> lk(m_mtx);
        auto* e = FindEntryLocked(id);
        if (dispatch_lease) {
            if (!e || e->exec_leases == 0)
                return;
            --e->exec_leases;
            ++m_cumulative_stats.exec_leases_released_total;
        }
        if (e && stop_completed)
            e->stop_hook_done = true;
        if (e && e->hooks_in_flight > 0)
            --e->hooks_in_flight;
        if (e && e->hooks_in_flight == 0) {
            e->component_start_deadline.reset();
            w = e->hook_settled_waiter;
        }
    }

    /**
     * Notify 可能触发调度器工作，不占用 Registry 临界区。
     */
    if (w)
        w->Notify();
}

bool Registry::CanDispatch(const ObjectId& id, std::uint64_t epoch) {
    std::lock_guard lock(m_mtx);
    const auto* e = FindEntryLocked(id);
    return e && e->dispatch_epoch == epoch && !e->gate_closed && e->state == ObjectState::Running;
}

bool Registry::AcquireDispatchLease(const ObjectId& id, std::uint64_t epoch) {
    std::lock_guard<std::mutex> lk(m_mtx);
    auto* e = FindEntryLocked(id);
    if (!e || e->dispatch_epoch != epoch || e->gate_closed || e->state != ObjectState::Running) {
        ++m_cumulative_stats.exec_leases_rejected_total;
        return false;
    }
    ++e->hooks_in_flight;
    ++e->exec_leases;
    ++m_cumulative_stats.exec_leases_acquired_total;
    return true;
}

void Registry::_RegisterInboundExecution(std::uint64_t coroutine_id) {
    if (coroutine_id == 0)
        return;
    std::lock_guard<std::mutex> lk(m_mtx);
    ++m_inbound_coroutines[coroutine_id];
}

void Registry::_UnregisterInboundExecution(std::uint64_t coroutine_id) noexcept {
    if (coroutine_id == 0)
        return;
    std::lock_guard<std::mutex> lk(m_mtx);
    auto it = m_inbound_coroutines.find(coroutine_id);
    if (it == m_inbound_coroutines.end())
        return;
    if (--it->second == 0)
        m_inbound_coroutines.erase(it);
}

bool Registry::_IsInboundExecution(std::uint64_t coroutine_id) const noexcept {
    if (coroutine_id == 0)
        return false;
    std::lock_guard<std::mutex> lk(m_mtx);
    return m_inbound_coroutines.find(coroutine_id) != m_inbound_coroutines.end();
}

bool Registry::IsInboundExecution() const noexcept {
    return _IsInboundExecution(bbt::co::GetLocalCoroutineId());
}

std::shared_ptr<Registry> Registry::FromObjectHandle(const ObjectHandle& handle) noexcept {
    return handle.m_reg.lock();
}

Registry::InboundExecutionGuard::InboundExecutionGuard(
    std::shared_ptr<Registry> registry)
    : m_registry(std::move(registry)) {
    if (!m_registry)
        return;
    m_coroutine_id = bbt::co::GetLocalCoroutineId();
    m_registry->_RegisterInboundExecution(m_coroutine_id);
}

Registry::InboundExecutionGuard::~InboundExecutionGuard() noexcept {
    if (m_registry)
        m_registry->_UnregisterInboundExecution(m_coroutine_id);
}

Registry::ComponentDependencies Registry::ComponentDependenciesLocked() const {
    ComponentDependencies deps;
    for (const auto& target : m_entries) {
        if (target.kind != ObjectKind::Component)
            continue;
        deps.try_emplace(target.id);
        for (const auto& binding : target.bindings) {
            if (binding.retiring && !binding.cleanup_dependency)
                continue;
            const auto* subject = FindEntryLocked(binding.subject_id);
            if (subject && subject->kind == ObjectKind::Component)
                deps[subject->id].push_back(target.id);
        }
    }
    return deps;
}

void Registry::ReleaseCleanupDependenciesLocked(const ObjectId& subject_id) {
    for (auto& target : m_entries) {
        auto& bindings = target.bindings;
        const auto end = std::remove_if(bindings.begin(), bindings.end(), [&](const Binding& binding) {
            const bool erase = binding.cleanup_dependency && binding.subject_id == subject_id;
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
            if (erase)
                EndBindingRelation(binding);
#endif
            return erase;
        });
        bindings.erase(end, bindings.end());
    }
}

std::vector<ObjectId> Registry::ComponentStartOrderLocked(
    const ComponentDependencies& deps, bool* had_cycle) const {
    std::vector<ObjectId> order;
    /**
     * 0=未访，1=栈中，2=完成
     */
    std::unordered_map<ObjectId, int> mark;
    bool cycle = false;
    std::function<void(const ObjectId&)> dfs = [&](const ObjectId& id) {
        mark[id] = 1;
        for (const auto& d : deps.at(id)) {
            const auto it = mark.find(d);
            if (it != mark.end() && it->second == 2)
                continue;
            if (it != mark.end() && it->second == 1) {
                cycle = true;
                continue;
            }
            /**
             * 目标非组件（防御）
             */
            if (deps.count(d) == 0)
                continue;
            dfs(d);
        }
        mark[id] = 2;
        order.push_back(id);
    };
    for (const auto& e : m_entries) {
        if (e.kind != ObjectKind::Component)
            continue;
        if (mark.count(e.id) == 0)
            dfs(e.id);
    }
    if (had_cycle)
        *had_cycle = cycle;
    return order;
}

result<RegistryEntry*> Registry::BeginDestroyLocked(std::string_view id) {
    RegistryEntry* e = FindEntryLocked(id);
    if (!e)
        return result<RegistryEntry*>::err(MakeError(ErrorCode::NotFound,
                                                     "BeginDestroy: object not found"));

    /**
     * 已摘除的普通旧代只需排空借用；关闭依赖必须等使用者收口。
     */
    const auto* owner = e->cascade_lifecycle ? FindEntryLocked(e->owner_id) : nullptr;
    if (e->kind == ObjectKind::Component &&
        std::any_of(e->bindings.begin(), e->bindings.end(),
                    [&](const Binding& binding) {
                        return !binding.retiring || (binding.cleanup_dependency &&
                                                     !(owner && owner->stop_hook_done && binding.subject_id == owner->id));
                    }))
        return result<RegistryEntry*>::err(MakeError(ErrorCode::Overloaded,
                                                     "UninstallComponent: active bindings or cleanup dependencies remain"));
    if (e->op_in_progress)
        return result<RegistryEntry*>::err(MakeError(ErrorCode::Overloaded,
                                                     "BeginDestroy: operation in progress"));

    e->gate_closed = true;
    e->op_in_progress = true;
    return result<RegistryEntry*>::ok(e);
}

std::pair<std::shared_ptr<void>,
          ObserverEvents>
Registry::FinishDestroyLocked(RegistryEntry& e) {
    auto events = SetStateLocked(e, ObjectState::Destroyed);
    if (e.kind == ObjectKind::Component)
        ReleaseCleanupDependenciesLocked(e.id);
    m_index.erase(e.id);
    auto it = m_entries.begin();
    for (; it != m_entries.end(); ++it) {
        if (it->id == e.id)
            break;
    }
    std::shared_ptr<void> obj;
    if (it != m_entries.end()) {
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
        for (const auto& binding : it->bindings)
            EndBindingRelation(binding);
#endif
        obj = std::move(it->object);
        m_entries.erase(it);
    }
    /**
     * deque 下标变化，整体重建索引。
     */
    m_index.clear();
    for (std::size_t i = 0; i < m_entries.size(); ++i)
        m_index.emplace(m_entries[i].id, i);
    return {std::move(obj), std::move(events)};
}

struct Registry::RuntimeActivity {
    std::size_t retiring_borrows{0};
    std::size_t outgoing_borrows{0};
    std::size_t observer_callbacks{0};
    bool owned_components_remain{false};
    std::vector<BindingSnapshot> bindings;
};

std::vector<Registry::RuntimeActivity> Registry::_CollectRuntimeActivityLocked(const RegistryEntry* only, bool include_bindings) const {
    std::vector<RuntimeActivity> activity(only ? 1 : m_entries.size());
    const auto for_id = [&](const ObjectId& id) -> RuntimeActivity* {
        if (only)
            return id == only->id ? &activity.front() : nullptr;
        const auto it = m_index.find(id);
        return it == m_index.end() ? nullptr : &activity[it->second];
    };

    for (std::size_t i = 0; i < m_entries.size(); ++i) {
        const auto& target = m_entries[i];
        auto* incoming = !only ? &activity[i] : (&target == only ? &activity.front() : nullptr);
        for (const auto& binding : target.bindings) {
            if (incoming && binding.retiring)
                incoming->retiring_borrows += binding.borrows;
            if (auto* subject = for_id(binding.subject_id)) {
                subject->outgoing_borrows += binding.borrows;
                if (include_bindings)
                    subject->bindings.push_back({binding.slot, target.id, target.generation,
                                                 binding.generation, binding.retiring, binding.borrows});
            }
        }
        if (target.kind == ObjectKind::Component && target.scope == ComponentScope::Service && target.cascade_lifecycle) {
            if (const auto* owner = FindEntryLocked(target.owner_id);
                owner && (owner->uninstall_hook_done || target.state != ObjectState::Stopped)) {
                if (auto* subject = for_id(target.owner_id))
                    subject->owned_components_remain = true;
            }
        }
    }
    for (const auto& [_, observer] : m_observers) {
        if (observer.in_flight || observer.retiring) {
            const auto* owner = FindEntryLocked(observer.observer_id);
            if (owner && owner->generation == observer.observer_generation) {
                if (auto* subject = for_id(owner->id))
                    ++subject->observer_callbacks;
            }
        }
    }
    return activity;
}

ObjectRuntimeSnapshot Registry::_MakeRuntimeSnapshotLocked(const RegistryEntry& e, RuntimeActivity activity) const {
    ObjectRuntimeSnapshot snapshot;
    snapshot.id = e.id;
    snapshot.generation = e.generation;
    snapshot.kind = e.kind;
    snapshot.type_name = e.type_name;
    snapshot.name = e.name;
    snapshot.service_address = e.service_address;
    snapshot.state = e.state;
    snapshot.accepting = !e.gate_closed && e.state == ObjectState::Running;
    snapshot.gate_closed = e.gate_closed;
    snapshot.hook_in_flight = e.hooks_in_flight > e.exec_leases;
    snapshot.active_borrows = e.component_borrows - activity.retiring_borrows;
    snapshot.retiring_borrows = activity.retiring_borrows;
    snapshot.active_tasks = e.managed_tasks_in_flight;
    snapshot.active_exec_leases = e.exec_leases;
    snapshot.pending_callbacks = activity.observer_callbacks;
    snapshot.bindings = std::move(activity.bindings);
    snapshot.last_error = CopyErrorMetadata(e.last_error);

    const auto add_count = [&](const char* label, std::size_t count) {
        if (count != 0)
            snapshot.blockers.push_back(label + std::to_string(count));
    };
    add_count("active_borrows=", snapshot.active_borrows);
    add_count("retiring_borrows=", snapshot.retiring_borrows);
    add_count("outgoing_borrows=", activity.outgoing_borrows);
    add_count("pending_tasks=", snapshot.active_tasks);
    add_count("active_exec_leases=", snapshot.active_exec_leases);
    add_count("pending_callbacks=", snapshot.pending_callbacks);
    if (snapshot.hook_in_flight)
        snapshot.blockers.emplace_back("hook_in_flight");
    if (activity.owned_components_remain &&
        (e.destroy_phase == "owned_components" || (e.stop_hook_done && !e.destroy_phase.empty())))
        snapshot.blockers.emplace_back("owned_components_remain");
    return snapshot;
}

void Registry::_AppendCleanup(const RegistryEntry& e, const RuntimeActivity& activity, std::vector<CleanupInfo>& out) {
    const auto borrows = e.component_borrows + activity.outgoing_borrows;
    const auto callbacks = e.hooks_in_flight + activity.observer_callbacks;
    if (borrows == 0 && callbacks == 0 && e.managed_tasks_in_flight == 0 && e.destroy_phase.empty() &&
        e.state != ObjectState::StopIncomplete && e.state != ObjectState::UninstallIncomplete)
        return;
    out.push_back({e.id, e.generation, e.destroy_phase, borrows, e.managed_tasks_in_flight,
                   callbacks, e.last_error ? e.last_error->code : ErrorCode::TimedOut});
}

result<ObjectRuntimeSnapshot> Registry::InspectObjectLocked(const ObjectId& id) const {
    const auto* entry = FindEntryLocked(id);
    if (!entry)
        return result<ObjectRuntimeSnapshot>::err(MakeError(ErrorCode::NotFound, "InspectObject: instance not registered"));
    auto activity = _CollectRuntimeActivityLocked(entry, true);
    return result<ObjectRuntimeSnapshot>::ok(_MakeRuntimeSnapshotLocked(*entry, std::move(activity.front())));
}

void Registry::InspectAppLocked(AppSnapshot& snapshot) const {
    snapshot.registry = _StatsLocked();
    auto activity = _CollectRuntimeActivityLocked(nullptr, true);
    snapshot.objects.reserve(m_entries.size());
    for (std::size_t i = 0; i < m_entries.size(); ++i) {
        _AppendCleanup(m_entries[i], activity[i], snapshot.pending_cleanup);
        snapshot.objects.push_back(_MakeRuntimeSnapshotLocked(m_entries[i], std::move(activity[i])));
    }
    snapshot.lifecycle_failures.reserve(m_failures.size());
    for (const auto& failure : m_failures)
        snapshot.lifecycle_failures.push_back({failure.object_id, failure.generation, failure.operation, failure.phase, failure.code, failure.at, {}});
}

std::vector<CleanupInfo> Registry::PendingCleanup() const {
    std::lock_guard<std::mutex> lk(m_mtx);
    const auto activity = _CollectRuntimeActivityLocked(nullptr, false);
    std::vector<CleanupInfo> out;
    for (std::size_t i = 0; i < m_entries.size(); ++i)
        _AppendCleanup(m_entries[i], activity[i], out);
    return out;
}

RegistryStats Registry::Stats() const noexcept {
    std::lock_guard<std::mutex> lk(m_mtx);
    return _StatsLocked();
}

RegistryStats Registry::_StatsLocked() const noexcept {
    auto stats = m_cumulative_stats;
    for (const auto& e : m_entries) {
        KindInventory* inventory = nullptr;
        switch (e.kind) {
        case ObjectKind::App:
            inventory = &stats.apps;
            break;
        case ObjectKind::Service:
            inventory = &stats.services;
            break;
        case ObjectKind::Component:
            inventory = &stats.components;
            break;
        }
        if (inventory) {
            ++inventory->total;
            switch (e.state) {
            case ObjectState::Running:
                ++inventory->running;
                break;
            case ObjectState::Stopped:
                ++inventory->stopped;
                break;
            case ObjectState::Failed:
            case ObjectState::InstallFailed:
                ++inventory->failed;
                break;
            case ObjectState::StopIncomplete:
            case ObjectState::UninstallIncomplete:
                ++inventory->incomplete;
                break;
            case ObjectState::Created:
            case ObjectState::Installing:
            case ObjectState::Installed:
            case ObjectState::Starting:
            case ObjectState::Pausing:
            case ObjectState::Paused:
            case ObjectState::Stopping:
            case ObjectState::Uninstalling:
                ++inventory->transitional;
                break;
            case ObjectState::Destroyed:
            case ObjectState::Invalidated:
            case ObjectState::Unknown:
                --inventory->total;
                break;
            }
        }
        for (const auto& binding : e.bindings) {
            if (binding.retiring)
                ++stats.retiring_bindings;
            else
                ++stats.active_bindings;
        }
        stats.active_borrows += e.component_borrows;
        stats.active_exec_leases += e.exec_leases;
        stats.hooks_in_flight += e.hooks_in_flight;
    }
    stats.observer_callbacks_inflight = m_observer_callbacks_inflight;
    for (const auto& [_, observer] : m_observers) {
        if (observer.active)
            ++stats.active_observers;
    }
    return stats;
}

/**
 * bounded ring：上限取 max_objects（超出丢弃并计 dropped）。
 * 持久诊断消息统一采用受控摘要，不保留业务异常原文或敏感载荷。
 */
void Registry::RecordFailure(LifecycleFailure f) {
    const std::size_t cap = m_limits.max_objects;
    if (cap == 0) {
        ++m_cumulative_stats.lifecycle_failures_dropped_total;
        return;
    }
    const bool keep_controlled_message =
        f.operation == "task" || f.operation == "observe" ||
        f.phase == "binding_changed_hook" || f.phase == "validate" ||
        f.phase == "wait_handlers_done";
    if (!keep_controlled_message)
        f.message = RedactFailureMessage(f.operation, f.phase, f.code);
    m_failures.push_back(std::move(f));
    ++m_cumulative_stats.lifecycle_failures_recorded_total;
    if (m_failures.size() > cap) {
        m_failures.pop_front();
        ++m_cumulative_stats.lifecycle_failures_dropped_total;
    }
}

std::vector<LifecycleFailure> Registry::Failures() const {
    std::lock_guard<std::mutex> lk(m_mtx);
    return std::vector<LifecycleFailure>(m_failures.begin(), m_failures.end());
}

/**
 * ---- BorrowImpl（ComponentHandle<C>::Borrow 的类型擦除半身）----
 *
 * 返回 CoComponent*（不擦为 void*）：派生类型 C 经
 * CoComponent*→C* static_cast 完成指针调整，多继承布局下不产生错误地址。
 */

bool IsComponentBound(const ObjectHandle& object, std::uint64_t generation) noexcept {
    auto registry = object.m_reg.lock();
    if (!registry)
        return false;
    std::lock_guard<std::mutex> lk(registry->Mutex());
    const auto* entry = registry->FindEntryLocked(object.Id());
    return entry && entry->generation == object.Generation() &&
           std::any_of(entry->bindings.begin(), entry->bindings.end(), [&](const Binding& b) {
               return b.generation == generation && !b.retiring;
           });
}

bbt_co_domain_only result<std::pair<std::shared_ptr<CoLeaseBase>, CoComponent*>> BorrowImpl(
    const ObjectHandle& object, std::uint64_t binding_generation) {
    using BorrowResult = result<std::pair<std::shared_ptr<CoLeaseBase>, CoComponent*>>;
    auto reg = Registry::FromObjectHandle(object);
    if (!reg)
        return BorrowResult::err(
            MakeError(ErrorCode::Closed, "Borrow: registry closed"));
    std::lock_guard<std::mutex> lk(reg->Mutex());
    const auto reject = [&](ErrorCode code, const char* message) {
        reg->RecordBorrowRejectedLocked();
        return BorrowResult::err(MakeError(code, message));
    };
    RegistryEntry* e = reg->FindEntryLocked(object.Id());
    if (!e)
        return reject(ErrorCode::Closed, "Borrow: object destroyed");
    if (e->generation != object.Generation())
        return reject(ErrorCode::Closed, "Borrow: generation stale");
    /**
     * subject 取自命中的边，确保借用计数归属于句柄对应的那一代绑定。
     */
    Binding* edge = nullptr;
    for (auto& b : e->bindings) {
        if (b.generation == binding_generation) {
            edge = &b;
            break;
        }
    }
    if (!edge || edge->retiring)
        return reject(ErrorCode::Closed, "Borrow: binding invalidated");

    return reg->AcquireBindingBorrowLocked(*e, *edge);
}

bbt_co_domain_only result<std::pair<std::shared_ptr<CoLeaseBase>, CoComponent*>> BorrowBoundComponent(
    const ObjectHandle& subject, const std::type_info& type, std::string_view role) {
    using BorrowResult = result<std::pair<std::shared_ptr<CoLeaseBase>, CoComponent*>>;
    auto reg = Registry::FromObjectHandle(subject);
    if (!reg)
        return BorrowResult::err(MakeError(ErrorCode::Closed, "Borrow: registry closed"));
    std::lock_guard lock(reg->Mutex());
    auto resolved = reg->ResolveHandleLocked(subject);
    if (!resolved)
        return BorrowResult::err(std::move(resolved.error()));
    if (resolved.value()->gate_closed)
        return BorrowResult::err(MakeError(ErrorCode::Closed, "Borrow: service gate closed"));
    auto [target, binding] = reg->FindBindingLocked(subject.Id(), nullptr, role);
    if (!target)
        return BorrowResult::err(MakeError(ErrorCode::NotFound, "Borrow: component role is not bound"));
    if (*target->object_type != type)
        return BorrowResult::err(MakeError(ErrorCode::InvalidArgument, "Borrow: bound component has the wrong type"));
    return reg->AcquireBindingBorrowLocked(*target, *binding);
}

bbt_co_domain_only result<std::pair<std::shared_ptr<CoLeaseBase>, CoComponent*>> Registry::AcquireBindingBorrowLocked(
    RegistryEntry& entry, Binding& binding) {
    using BorrowResult = result<std::pair<std::shared_ptr<CoLeaseBase>, CoComponent*>>;
    const auto reject = [&](ErrorCode code, const char* message) {
        ++m_cumulative_stats.borrows_rejected_total;
        return BorrowResult::err(MakeError(code, message));
    };
    auto* e = &entry;
    auto* edge = &binding;
    if (e->gate_closed)
        return reject(ErrorCode::Closed, "Borrow: component gate closed");

    /**
     * 装配窗口由 subject 状态推导：subject 正处于 Installing（OnInstall
     * 执行中）时允许借 Installed 依赖做纯内存装配。
     */
    const RegistryEntry* subj = FindEntryLocked(edge->subject_id);
    const bool installing_borrow =
        subj != nullptr && subj->state == ObjectState::Installing;

    /**
     * 对象状态门：Running 可借；OnInstall 装配窗口内 Installed 可借。
     */
    const ObjectState s = e->state;
    const bool state_ok =
        (s == ObjectState::Running) ||
        (installing_borrow && s == ObjectState::Installed);
    if (!state_ok) {
        ErrorCode code = ErrorCode::Closed;
        if (s == ObjectState::Installing || s == ObjectState::Starting ||
            s == ObjectState::Paused)
            code = ErrorCode::Overloaded;
        else if (s == ObjectState::Destroyed || s == ObjectState::Invalidated)
            code = ErrorCode::Closed;
        else if (s == ObjectState::InstallFailed || s == ObjectState::Failed)
            code = ErrorCode::Closed;
        else if (s == ObjectState::Created || s == ObjectState::Installed)
            /**
             * 未 Running 且非装配窗口
             */
            code = ErrorCode::Overloaded;
        return reject(code, "Borrow: component not borrowable in current state");
    }
    auto lease = std::make_shared<BindingLease>();
    lease->owner = e->object;
    lease->component_id = e->id;
    lease->subject_id = edge->subject_id;
    lease->binding_generation = edge->generation;
    ++e->component_borrows;
    ++edge->borrows;
    ++m_cumulative_stats.borrows_acquired_total;
    lease->reg_w = weak_from_this();
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
    if (const auto diag_gen = diag::ActiveGeneration(); diag_gen != 0)
        lease->diag_token = diag::RecordRelationBegin(
            diag_gen, RelationKind::ComponentBorrow, RelationPhase::Active, e->id, e->generation,
            edge->subject_id, subj ? subj->generation : 0, edge->generation, 0,
            0, bbt::co::GetLocalCoroutineId(), {}, {}, 0, e->scope == ComponentScope::App);
#endif
    return BorrowResult::ok(
        std::make_pair(std::shared_ptr<CoLeaseBase>(std::move(lease)),
                       static_cast<CoComponent*>(e->object.get())));
}

}
}
