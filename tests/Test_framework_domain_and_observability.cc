#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <future>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/coroutine/sync/CoSignal.hpp>
#include <bbt/framework/Framework.hpp>
#include <bbt/framework/internal/CoAppSeam.hpp>
#include <bbt/framework/internal/Registry.hpp>

namespace {

namespace fw = bbt::framework;
namespace co = bbt::co;
using Clock = std::chrono::steady_clock;
using Signal = co::sync::CoSignal;
using Code = fw::ErrorCode;
using namespace std::chrono_literals;

#define CHECK(condition)                                                         \
    do {                                                                         \
        if (!(condition)) {                                                      \
            std::fprintf(stderr, "%s:%d: %s\n", __func__, __LINE__, #condition); \
            std::exit(1);                                                        \
        }                                                                        \
    } while (false)

template <class T> void CheckError(const fw::result<T>& outcome, Code expected) {
    if (!outcome && outcome.error().code != expected)
        std::fprintf(stderr, "expected error %d, got %d: %s\n", static_cast<int>(expected),
                     static_cast<int>(outcome.error().code), outcome.error().message.c_str());
    CHECK(!outcome && outcome.error().code == expected);
}

template <class T> T Value(fw::result<T> outcome) {
    if (!outcome)
        std::fprintf(stderr, "%s\n", outcome.error().message.c_str());
    CHECK(outcome);
    return std::move(outcome.value());
}

bbt_co_async void Wait(Signal& signal) {
    co::WaitOptions wait;
    wait.deadline = Clock::now() + 4s;
    CHECK(bbt_co_await signal.Wait(wait) == co::WaitStatus::Completed);
}

fw::LifecycleOptions Deadline(std::chrono::milliseconds duration = 3s) {
    return fw::LifecycleOptions{}.SetDeadline(Clock::now() + duration);
}

struct Gate {
    Signal entered;
    Signal release;
};

class Cache final : public fw::CoComponent {
public:
    struct Options {
        int value;
        std::shared_ptr<Gate> call;
    };

    Cache(fw::detail::ConstructKey key, Options options) : CoComponent(key), m_options(std::move(options)) {}

    bbt_co_async fw::CoRpcResp Read(const fw::CoRpcReq& request) {
        if (Value(request.Parse<std::string>()) == "synthetic-request-body-stage6") {
            CHECK(m_options.call);
            m_options.call->entered.Notify();
            bbt_co_await Wait(m_options.call->release);
        }
        return fw::CoRpcResp::From(m_options.value);
    }

protected:
    ~Cache() noexcept override = default;
    friend class fw::detail::Registry;

private:
    Options m_options;
};

class Service final : public fw::CoService<Cache> {
public:
    static constexpr std::string_view kServiceName = "stage6-service";
    explicit Service(fw::detail::ConstructKey key) : CoService(key) {}
    auto CacheHandle() const { return Value(GetComponent<Cache>("cache")); }
    auto Caller() const { return CreateServiceCaller(); }
    using CoService::SpawnTask;

protected:
    ~Service() noexcept override = default;
    friend class fw::detail::Registry;
};

class Source final : public fw::CoService<> {
public:
    static constexpr std::string_view kServiceName = "stage6-source";
    explicit Source(fw::detail::ConstructKey key) : CoService(key) {}
    auto Caller() const { return CreateServiceCaller(); }

protected:
    ~Source() noexcept override = default;
    friend class fw::detail::Registry;
};

/**
 * 只用既有内部夹具借用非拥有指针；调用路径和观测均走实际产品入口。
 */
template <class T> T& Instance(fw::CoApp& app, const fw::ObjectHandle& handle) {
    auto registry = fw::RegistryForTest(app);
    std::lock_guard lock(registry->Mutex());
    const auto* entry = registry->FindEntryLocked(handle.Id());
    CHECK(entry && entry->object);
    return *static_cast<T*>(entry->object.get());
}

struct Fixture {
    explicit Fixture(fw::AppOptions options = {}) : app(fw::CoApp::Create(std::move(options))) {}

    std::shared_ptr<Gate> call = std::make_shared<Gate>();
    std::shared_ptr<fw::CoApp> app;
    fw::ObjectHandle service;
    fw::ObjectHandle source;
    fw::ObjectHandle old;
    fw::ObjectHandle next;

    bbt_co_async void Start() {
        fw::ServiceTypeSpec spec;
        spec.RequireRole<Cache>("cache").OptionalRole<Cache>("extra");
        const auto type = Value(app->RegisterServiceType<Service>("stage6-type", spec));
        service = Value(bbt_co_await app->CoCreateService(type, std::string(Service::kServiceName), fw::ServiceOptions{}.SetMaxInflight(1)));
        CHECK(bbt_co_await app->CoInstallService<Source>());
        source = Value(app->FindService(Source::kServiceName));
        CHECK(bbt_co_await app->CoInstallComponent<Cache>("old", Cache::Options{11, call}));
        CHECK(bbt_co_await app->CoInstallComponent<Cache>("next", Cache::Options{22, {}}));
        old = Value(app->FindComponent("old"));
        next = Value(app->FindComponent("next"));
        CHECK(bbt_co_await app->CoBindRole(service, "cache", old));
        CHECK(bbt_co_await app->CoStart());
        CHECK(app->PublishComponentMethod<&Cache::Read>(service, "cache", "read"));
    }

    bbt_co_async fw::result<fw::CoRpcResp> Call(bool hold = false) const {
        fw::CallOptions options;
        options.target = fw::CallTarget::Local();
        options.deadline = Clock::now() + 3s;
        const auto caller = Instance<Source>(*app, source).Caller();
        return bbt_co_await caller.Call(Service::kServiceName, "read",
                                        fw::CoRpcReq(fw::CoRpcResp::From(std::string(hold ? "synthetic-request-body-stage6" : "read")).payload()),
                                        {}, options);
    }
};

int ReadValue(fw::result<fw::CoRpcResp> reply) {
    return Value(fw::CoRpcReq(Value(std::move(reply)).payload()).Parse<int>());
}

void CheckDrained(const fw::CoApp& app) {
    const auto registry = app.GetRegistryStats();
    const auto dispatcher = app.GetDispatcherStats();
    CHECK(registry.active_borrows == 0 && registry.active_exec_leases == 0 && registry.observer_callbacks_inflight == 0);
    CHECK(registry.borrows_acquired_total == registry.borrows_released_total);
    CHECK(registry.exec_leases_acquired_total == registry.exec_leases_released_total);
    CHECK(dispatcher.executing == 0 && dispatcher.admitted_total == dispatcher.completed_total + dispatcher.error_total);
    CHECK(app.PendingCleanup().empty());
}

/**
 * 原生线程不取得活动对象的所有权；故意越域的调用使用协程端仍存活的引用。
 */
bbt_co_async void VerifyDomain() {
    Fixture f;
    bbt_co_await f.Start();
    CHECK(bbt_co_await f.app->CoInstallComponent<Cache>("standby", Cache::Options{33, {}}));
    const auto standby = Value(f.app->FindComponent("standby"));
    const auto handle = Instance<Service>(*f.app, f.service).CacheHandle();
    fw::OrderedGrant grant;
    grant.service = "svc";
    grant.actor_key = "actor";
    grant.producer_id = "producer";
    grant.producer_epoch = "producer-epoch";
    grant.receiver_epoch = "receiver-epoch";
    grant.peer_principal = "peer";
    {
        std::thread native([&] { CheckError(fw::OrderedSession::Open(grant), Code::InvalidContext); });
        native.join();
    }
    const auto session = Value(fw::OrderedSession::Open(grant));
    const auto first = Value(session->prepare());
    CHECK(first.sequence() == 1);
    fw::OrderedTicket::BoundContent content;
    content.service = grant.service;
    content.actor_key = grant.actor_key;
    content.method = "read";
    content.request_bytes = "different from rejected content";
    auto rejected = content;
    rejected.request_bytes = "rejected";

    /**
     * P1-06：已取得的活动 ComponentBorrow 在原生线程中也不得解引用。
     */
    {
        auto active_borrow = Value(handle.Borrow());
        CHECK(active_borrow.Valid() && active_borrow.TryGet() != nullptr);
        std::thread borrow_native([&] {
            CHECK(!co::IsInCoroutineContext());
            CHECK(active_borrow.TryGet() == nullptr);
            bool borrow_get_rejected = false;
            try {
                (void)active_borrow.Get();
            } catch (const std::logic_error&) {
                borrow_get_rejected = true;
            }
            CHECK(borrow_get_rejected);
        });
        borrow_native.join();
        CHECK(active_borrow.TryGet() != nullptr);
        active_borrow.Release();
    }
    const auto before = f.app->InspectApp();
    const auto object = Value(f.app->InspectObject(f.service.Id()));
    const auto standby_before = Value(f.app->InspectObject(standby.Id()));
    CHECK(standby_before.state == fw::ObjectState::Installed);
    std::optional<fw::AppSnapshot> retained;
    Signal native_done;
    std::promise<void> allow_shutdown;
    auto shutdown_allowed = allow_shutdown.get_future();
    std::thread native([&] {
        CHECK(!co::IsInCoroutineContext());
        CheckError(handle.Borrow(), Code::InvalidContext);
        CHECK(handle.lock() == nullptr);
        CheckError(session->prepare(), Code::InvalidContext);
        CheckError(session->BindForSend(first, rejected), Code::InvalidContext);
        CheckError(f.app->PublishComponentMethod<&Cache::Read>(f.service, "cache", "illegal"), Code::InvalidContext);
        CheckError(f.app->UnpublishMethod(f.service, "read"), Code::InvalidContext);
        CheckError(f.app->CoBindRole(f.service, "extra", f.next), Code::InvalidContext);
        CheckError(f.app->CoRebindRole(f.service, "cache", f.next), Code::InvalidContext);
        CheckError(f.app->CoStartObject(standby), Code::InvalidContext);
        CheckError(f.app->CoStopObject(f.service), Code::InvalidContext);
        CheckError(f.app->CoStop(), Code::InvalidContext);
        retained = f.app->InspectApp();
        const auto service = Value(f.app->InspectObject(f.service.Id()));
        const auto standby_after = Value(f.app->InspectObject(standby.Id()));
        const auto stats = f.app->GetRegistryStats();
        const auto dispatcher = f.app->GetDispatcherStats();
        CHECK(retained->state == before.state && service.state == object.state && standby_after.state == standby_before.state);
        CHECK(service.accepting && !service.gate_closed && service.bindings.size() == 1);
        CHECK(service.bindings[0].target_id == f.old.Id() && service.bindings[0].binding_generation == handle.BindingGeneration());
        CHECK(stats.active_borrows == 0 && stats.borrows_acquired_total == before.registry.borrows_acquired_total);
        CHECK(stats.borrows_rejected_total == before.registry.borrows_rejected_total && stats.active_bindings == before.registry.active_bindings);
        CHECK(dispatcher.admitted_total == before.dispatcher.admitted_total && dispatcher.active == before.dispatcher.active);
        CHECK(f.app->PendingCleanup().empty() && f.app->LifecycleFailures().empty());
        const auto methods = Value(f.app->PublishedMethods(f.service));
        CHECK(methods.size() == 1 && methods.front().method_name == "read");
        native_done.Notify();
        CHECK(shutdown_allowed.wait_for(4s) == std::future_status::ready);
        f.app->RequestShutdown();
    });
    bbt_co_await Wait(native_done);
    CHECK(!session->IsTicketSent(first));
    const auto second = Value(session->prepare());
    CHECK(second.sequence() == 2);
    CHECK(!session->BindForSend(second, content));
    CHECK(session->BindForSend(first, content) && session->BindForSend(second, content));
    CHECK(ReadValue(bbt_co_await f.Call()) == 11);
    CHECK(bbt_co_await f.app->CoStartObject(standby, Deadline()));
    CHECK(Value(f.app->InspectObject(standby.Id())).state == fw::ObjectState::Running);
    bbtco [&]() { allow_shutdown.set_value(); };
    co::WaitOptions wait;
    wait.deadline = Clock::now() + 3s;
    CHECK(bbt_co_await f.app->CoWaitShutdownRequest(wait));
    native.join();
    CHECK(bbt_co_await f.app->CoStop(Deadline()));
    CheckDrained(*f.app);
    CHECK(!f.service.IsValid() && retained->objects.size() == before.objects.size());
}

/**
 * 卸载独立目标触发真实事件；关闭订阅者要等回调并等其组件借用。
 */
bbt_co_async void VerifyDrain(bool uninstall) {
    Fixture f;
    bbt_co_await f.Start();
    auto borrow = Value(Instance<Service>(*f.app, f.service).CacheHandle().Borrow());
    const auto worker = std::this_thread::get_id();
    Gate observer;
    Signal event_done;
    auto token = Value(bbt_co_await f.app->CoObserve(f.service, f.next, [&](const fw::ObjectStateEvent&) {
        CHECK(std::this_thread::get_id() == worker);
        observer.entered.Notify();
        bbt_co_await Wait(observer.release);
    }));
    bbtco [&]() {
        CHECK(bbt_co_await f.app->CoUninstall(f.next, Deadline()));
        event_done.Notify();
    };
    bbt_co_await Wait(observer.entered);
    CHECK(f.app->GetRegistryStats().active_borrows == 1);
    CHECK(f.app->GetRegistryStats().observer_callbacks_inflight == 1);
    CheckError(bbt_co_await token.CoRevoke(Clock::now() + 25ms), Code::TimedOut);
    CHECK(f.app->GetRegistryStats().observer_callbacks_inflight == 1);

    /* 主协程先进入关闭，同一 worker 上排队的释放者随后才可执行。 */
    Signal released;
    bool close_returned = false;
    bbtco [&]() {
        CHECK(std::this_thread::get_id() == worker);
        CHECK(Value(f.app->InspectObject(f.service.Id())).gate_closed);
        CHECK(f.app->GetRegistryStats().active_borrows == 1);
        observer.release.Notify();
        bbt_co_await Wait(event_done);
        CHECK(bbt_co_await token.CoRevoke(Clock::now() + 2s));
        CHECK(!close_returned && f.app->GetRegistryStats().observer_callbacks_inflight == 0);
        CHECK(f.app->GetRegistryStats().active_borrows == 1);
        borrow.Release();
        released.Notify();
    };
    if (uninstall)
        CHECK(bbt_co_await f.app->CoUninstall(f.service, Deadline()));
    else
        CHECK(bbt_co_await f.app->CoStopObject(f.service, Deadline()));
    close_returned = true;
    bbt_co_await Wait(released);
    CHECK(bbt_co_await token.CoRevoke(Clock::now() + 2s));
    CHECK(uninstall ? !f.service.IsValid() : Value(f.service.Info()).state == fw::ObjectState::Stopped);
    CHECK(bbt_co_await f.app->CoStop(Deadline()));
    CheckDrained(*f.app);
}

void CheckLifecycle(fw::ObjectKind kind, fw::EntityLifecycleStats before, std::uint64_t count) {
    const auto after = fw::GetEntityLifecycleStats(kind);
    CHECK(after.created_total == before.created_total + count);
    CHECK(after.destroyed_total == before.destroyed_total + count);
    CHECK(after.alive == before.alive);
    CHECK(after.created_total == after.alive + after.destroyed_total);
}

bbt_co_async void VerifyCompetition() {
    const auto apps = fw::GetEntityLifecycleStats(fw::ObjectKind::App);
    const auto services = fw::GetEntityLifecycleStats(fw::ObjectKind::Service);
    const auto components = fw::GetEntityLifecycleStats(fw::ObjectKind::Component);
    {
        Fixture f;
        bbt_co_await f.Start();
        std::atomic<bool> done{false};
        std::atomic<unsigned> reads{0};
        Signal sampled;
        std::thread reader([&] {
            for (;;) {
                const auto snapshot = f.app->InspectApp();
                const auto registry = f.app->GetRegistryStats();
                const auto dispatcher = f.app->GetDispatcherStats();
                CHECK(snapshot.objects.size() <= 5 && registry.active_borrows <= 1 && registry.active_exec_leases <= 1);
                CHECK(dispatcher.executing <= 1);
                if (++reads == 16)
                    sampled.Notify();
                if (done)
                    break;
                std::this_thread::yield();
            }
        });
        Signal returned;
        bbtco [&]() {
            CHECK(ReadValue(bbt_co_await f.Call(true)) == 11);
            returned.Notify();
        };
        bbt_co_await Wait(f.call->entered);
        bbt_co_await Wait(sampled);
        const auto before = reads.load();
        std::atomic<unsigned> stopped_events{0};
        auto token = Value(bbt_co_await f.app->CoObserve(f.app->Handle(), f.service, [&](const fw::ObjectStateEvent& event) {
            if (event.state == fw::ObjectState::Stopped)
                ++stopped_events;
        }));
        CHECK(bbt_co_await f.app->CoRebindRole(f.service, "cache", f.next));
        auto temporary = Value(bbt_co_await f.app->CoObserve(f.source, f.service, [](const fw::ObjectStateEvent&) {}));
        CHECK(bbt_co_await temporary.CoRevoke(Clock::now() + 2s));
        CheckError(bbt_co_await f.Call(), Code::Overloaded);
        CHECK(bbt_co_await f.app->CoStop(Deadline(35ms)));
        CHECK(f.app->State() == fw::AppState::StopIncomplete);
        CHECK(!Value(f.app->InspectObject(f.service.Id())).accepting);
        CHECK(reads.load() > before);
        f.call->release.Notify();
        bbt_co_await Wait(returned);
        CHECK(bbt_co_await f.app->CoStop(Deadline()));
        done = true;
        reader.join();
        CHECK(stopped_events <= 1);
        CHECK(bbt_co_await token.CoRevoke(Clock::now() + 2s));
        CheckDrained(*f.app);
        const auto stats = f.app->GetDispatcherStats();
        CHECK(stats.admitted_total == 1 && stats.started_total == 1 && stats.completed_total == 1 && stats.error_total == 0);
        CHECK(stats.rejected_overloaded_total == 1);
        CHECK(f.app->State() == fw::AppState::Stopped);
        std::printf("concurrent native samples=%u, admitted=%llu, completed=%llu\n", reads.load(),
                    static_cast<unsigned long long>(stats.admitted_total), static_cast<unsigned long long>(stats.completed_total));
    }
    CheckLifecycle(fw::ObjectKind::App, apps, 1);
    CheckLifecycle(fw::ObjectKind::Service, services, 2);
    CheckLifecycle(fw::ObjectKind::Component, components, 2);
}

bool HasBlocker(const fw::ObjectRuntimeSnapshot& object, std::string_view prefix) {
    return std::any_of(object.blockers.begin(), object.blockers.end(), [&](const std::string& blocker) {
        return blocker.compare(0, prefix.size(), prefix) == 0;
    });
}

bbt_co_async void VerifyBlockers() {
    Fixture f;
    bbt_co_await f.Start();
    const auto original = Instance<Service>(*f.app, f.service).CacheHandle();
    auto borrow = Value(original.Borrow());
    Signal returned;
    bbtco [&]() {
        CHECK(ReadValue(bbt_co_await f.Call(true)) == 11);
        returned.Notify();
    };
    bbt_co_await Wait(f.call->entered);
    CHECK(bbt_co_await f.app->CoRebindRole(f.service, "cache", f.next));
    Gate task;
    CHECK(Instance<Service>(*f.app, f.service).SpawnTask("held-task", [&](fw::ObjectStopToken) {
        task.entered.Notify();
        bbt_co_await Wait(task.release);
    }));
    bbt_co_await Wait(task.entered);
    CheckError(bbt_co_await f.Call(), Code::Overloaded);
    const auto loaded = f.app->InspectApp();
    const auto service = std::find_if(loaded.dispatcher.services.begin(), loaded.dispatcher.services.end(),
                                      [](const auto& stats) { return stats.service_name == Service::kServiceName; });
    CHECK(service != loaded.dispatcher.services.end() && service->max_inflight == 1 && service->executing == 1);
    CHECK(service->serial_queue_capacity == 0 && service->queued_mailbox_items == 0);
    CHECK(service->rejected_overloaded_total == 1);
    f.call->release.Notify();
    bbt_co_await Wait(returned);

    const auto rebound = Value(f.app->InspectObject(f.service.Id()));
    const auto active = std::find_if(rebound.bindings.begin(), rebound.bindings.end(), [](const auto& binding) { return !binding.retiring; });
    CHECK(active != rebound.bindings.end() && active->role == "cache");
    CHECK(active->target_id == f.next.Id() && active->target_generation == f.next.Generation());
    CHECK(ReadValue(bbt_co_await f.Call()) == 22);

    unsigned incomplete_events = 0;
    auto observer = Value(bbt_co_await f.app->CoObserve(f.app->Handle(), f.service, [&](const fw::ObjectStateEvent& event) {
        if (event.state != fw::ObjectState::StopIncomplete)
            return;
        CHECK(event.id == f.service.Id() && event.generation == f.service.Generation());
        CHECK(event.error && event.error->code == Code::TimedOut && event.error->message.empty());
        ++incomplete_events;
    }));
    CheckError(bbt_co_await f.app->CoStopObject(f.service, Deadline(35ms)), Code::TimedOut);
    CHECK(incomplete_events == 1);
    const auto snapshot = f.app->InspectApp();
    const auto current = Value(f.app->InspectObject(f.service.Id()));
    const auto old = Value(f.app->InspectObject(f.old.Id()));
    CHECK(current.id == f.service.Id() && current.generation == f.service.Generation());
    CHECK(!current.accepting && current.gate_closed && current.state == fw::ObjectState::StopIncomplete);
    CHECK(current.active_tasks == 1 && HasBlocker(current, "pending_tasks=") && HasBlocker(current, "outgoing_borrows="));
    CHECK(old.retiring_borrows == 1 && HasBlocker(old, "retiring_borrows="));
    CHECK(current.published_methods.size() == 1 && current.published_methods[0].method_name == "read" && current.published_methods[0].role == "cache");
    CHECK(current.bindings.size() == 2);
    for (const auto& target : {f.old, f.next}) {
        const auto found = std::find_if(current.bindings.begin(), current.bindings.end(), [&](const auto& binding) {
            return binding.target_id == target.Id();
        });
        CHECK(found != current.bindings.end());
        const auto& binding = *found;
        CHECK(binding.role == "cache" && binding.target_id == target.Id() && binding.target_generation == target.Generation());
        if (target.Id() == f.old.Id())
            CHECK(binding.retiring && binding.binding_generation == original.BindingGeneration() && binding.active_borrows == 1);
        else
            CHECK(binding.binding_generation == active->binding_generation && binding.active_borrows == 0);
    }
    const auto cleanup = f.app->PendingCleanup();
    const auto blocked = [&](const auto& row) {
        return row.object_id == current.id && row.generation == current.generation && row.pending_borrows == 1 && row.pending_tasks == 1 && row.code == Code::TimedOut;
    };
    CHECK(std::count_if(cleanup.begin(), cleanup.end(), blocked) == 1);
    CHECK(std::count_if(snapshot.pending_cleanup.begin(), snapshot.pending_cleanup.end(), blocked) == 1);
    CHECK(f.app->GetDispatcherStats().rejected_overloaded_total == 1);
    task.release.Notify();
    borrow.Release();
    CHECK(bbt_co_await f.app->CoStopObject(f.service, Deadline()));
    CHECK(Value(f.app->InspectObject(f.service.Id())).blockers.empty());
    CHECK(Value(f.app->InspectObject(f.old.Id())).blockers.empty());
    CHECK(bbt_co_await observer.CoRevoke(Clock::now() + 2s));
    CHECK(bbt_co_await f.app->CoStop(Deadline()));
    CHECK(f.app->InspectApp().pending_cleanup.empty());
    CheckDrained(*f.app);
}

class FailingRedactionComponent final : public fw::CoComponent {
public:
    struct Options {
        bool throw_on_start = false;
        std::string secret;
    };

    FailingRedactionComponent(fw::detail::ConstructKey key, Options options)
        : CoComponent(key), m_options(std::move(options)) {}

protected:
    ~FailingRedactionComponent() noexcept override = default;
    bbt_co_async fw::result<void> OnStart() override {
        if (m_options.throw_on_start)
            throw std::runtime_error(m_options.secret);
        return fw::result<void>::err(fw::MakeError(Code::InvalidArgument, m_options.secret));
    }
    void OnUninstall() override {
        throw std::runtime_error(m_options.secret);
    }
    friend class fw::detail::Registry;

private:
    Options m_options;
};

bbt_co_async void VerifyRedaction() {
    Fixture f;
    bbt_co_await f.Start();
    constexpr std::string_view marker = "synthetic-credential-stage6";
    CHECK(Instance<Service>(*f.app, f.service).SpawnTask("throwing-task", [marker](fw::ObjectStopToken) {
        throw std::runtime_error(std::string(marker));
    }));
    CHECK(bbt_co_await f.app->CoInstallComponent<FailingRedactionComponent>(
        "err-hook", FailingRedactionComponent::Options{false, std::string(marker)}));
    CHECK(bbt_co_await f.app->CoInstallComponent<FailingRedactionComponent>(
        "throw-hook", FailingRedactionComponent::Options{true, std::string(marker)}));
    const auto err_h = Value(f.app->FindComponent<FailingRedactionComponent>("err-hook"));
    const auto throw_h = Value(f.app->FindComponent<FailingRedactionComponent>("throw-hook"));

    /* 直接返回给调用方的错误仍保留详情；持久诊断（Info/Inspect/LifecycleFailures）全部脱敏。 */
    const auto err_res = bbt_co_await f.app->CoStartObject(err_h, Deadline());
    CheckError(err_res, Code::InvalidArgument);
    CHECK(err_res.error().message.find(marker) != std::string::npos);
    const auto throw_res = bbt_co_await f.app->CoStartObject(throw_h, Deadline());
    CheckError(throw_res, Code::InternalError);
    CHECK(throw_res.error().message.find(marker) != std::string::npos);

    const auto check_no_leak = [&](const std::string& where, const std::string& text) {
        if (text.find(marker) != std::string::npos) {
            std::fprintf(stderr, "redaction leaked synthetic credential via %s: %s\n",
                         where.c_str(), text.c_str());
            CHECK(false);
        }
    };
    for (const auto& h : {err_h, throw_h}) {
        const auto info = Value(h.Info());
        CHECK(info.last_error.has_value());
        check_no_leak("ObjectHandle::Info.last_error", info.last_error->message);
        const auto insp = Value(f.app->InspectObject(h.Id()));
        CHECK(insp.last_error.has_value());
        check_no_leak("InspectObject.last_error", insp.last_error->message);
    }

    CHECK(bbt_co_await f.app->CoUninstall(err_h, Deadline()));
    CHECK(bbt_co_await f.app->CoUninstall(throw_h, Deadline()));
    CHECK(bbt_co_await f.app->CoStopObject(f.service, Deadline()));
    const auto snapshot = f.app->InspectApp();
    const auto direct = f.app->LifecycleFailures();
    const auto matches = [&](const auto& record) {
        return record.object_id == f.service.Id() && record.generation == f.service.Generation() &&
               record.phase == "task" && record.code == Code::InternalError;
    };
    CHECK(std::count_if(snapshot.lifecycle_failures.begin(), snapshot.lifecycle_failures.end(), matches) == 1);
    CHECK(std::count_if(direct.begin(), direct.end(), matches) == 1);
    for (const auto& row : snapshot.lifecycle_failures)
        check_no_leak("InspectApp.lifecycle_failures", row.message);
    for (const auto& row : direct)
        check_no_leak("LifecycleFailures", row.message);
    CHECK(bbt_co_await f.app->CoStop(Deadline()));
}

/**
 * 慢观察者不得阻塞触发事件的生命周期操作（按期限推进）；退役中的慢回调仍占用
 * 全局额度并导致超限丢弃计数，释放后经 CoRevoke 干净排空。
 */
bbt_co_async void VerifySlowObserver() {
    fw::AppLimits limits;
    limits.max_observers = 1;
    Fixture f(fw::AppOptions{}.SetAppLimits(limits));
    bbt_co_await f.Start();
    Gate observer;
    auto slow = Value(bbt_co_await f.app->CoObserve(f.app->Handle(), f.next, [&](const fw::ObjectStateEvent& event) {
        CHECK(event.id == f.next.Id() && event.generation == f.next.Generation());
        observer.entered.Notify();
        bbt_co_await Wait(observer.release);
    }));

    /* P1-01：触发卸载的原操作必须在短期限内直接完成，不得被慢观察者挂死。 */
    const auto uninstall_started = Clock::now();
    CHECK(bbt_co_await f.app->CoUninstall(f.next, Deadline(250ms)));
    CHECK(Clock::now() - uninstall_started < 200ms);
    bbt_co_await Wait(observer.entered);
    slow.Revoke();
    CHECK(f.app->GetRegistryStats().observer_callbacks_inflight == 1);
    std::atomic<unsigned> delivered{0};
    Signal other_delivered;
    auto other = Value(bbt_co_await f.app->CoObserve(f.app->Handle(), f.service, [&](const fw::ObjectStateEvent&) {
        delivered.fetch_add(1, std::memory_order_acq_rel);
        other_delivered.Notify();
    }));
    const auto dropped = f.app->GetRegistryStats().observer_events_dropped_total;
    for (int i = 0; i < 8; ++i) {
        CHECK(bbt_co_await f.app->CoPauseObject(f.service, Deadline()));
        CHECK(bbt_co_await f.app->CoResumeObject(f.service, Deadline()));
        CHECK(ReadValue(bbt_co_await f.Call()) == 11);
    }
    CHECK(f.app->GetRegistryStats().observer_callbacks_inflight == 1 &&
          delivered.load(std::memory_order_acquire) == 0);
    CHECK(f.app->GetRegistryStats().observer_events_dropped_total >= dropped + 16);
    observer.release.Notify();
    CHECK(bbt_co_await slow.CoRevoke(Clock::now() + 2s));
    CHECK(f.app->GetRegistryStats().observer_callbacks_inflight == 0);
    CHECK(bbt_co_await f.app->CoPauseObject(f.service, Deadline()));
    bbt_co_await Wait(other_delivered);
    CHECK(delivered.load(std::memory_order_acquire) > 0);
    CHECK(bbt_co_await f.app->CoResumeObject(f.service, Deadline()));
    CHECK(bbt_co_await other.CoRevoke(Clock::now() + 2s));

    /* 验证已接纳但未执行即被调度器销毁的观察者任务能幂等释放租约并析构业务闭包。 */
    auto reg = fw::detail::Registry::FromObjectHandle(f.app->Handle());
    CHECK(reg != nullptr);
    std::optional<std::function<void()>> held_delivery;
    reg->SetObserverSubmitterForTest([&](std::function<void()> task) {
        held_delivery = std::move(task);
        return true;
    });
    auto closure_marker = std::make_shared<int>(42);
    std::weak_ptr<int> closure_weak = closure_marker;
    auto drop_obs = Value(bbt_co_await f.app->CoObserve(
        f.app->Handle(), f.service, [marker = std::move(closure_marker)](const fw::ObjectStateEvent&) {
            (void)*marker;
        }));
    CHECK(bbt_co_await f.app->CoPauseObject(f.service, Deadline()));
    CHECK(held_delivery.has_value());
    CHECK(f.app->GetRegistryStats().observer_callbacks_inflight == 1);
    CHECK(!closure_weak.expired());
    drop_obs.Revoke();
    held_delivery.reset();
    CHECK(f.app->GetRegistryStats().observer_callbacks_inflight == 0);
    CHECK(closure_weak.expired());
    CHECK(bbt_co_await drop_obs.CoRevoke(Clock::now() + 2s));
    reg->SetObserverSubmitterForTest({});
    CHECK(bbt_co_await f.app->CoResumeObject(f.service, Deadline()));

    /**
     * 验证派发期业务闭包复制抛异常时先清闭包再归还租约，不泄漏在途计数且可立即排空。
     */
    struct ThrowOnDispatchCopy {
        std::shared_ptr<std::atomic<bool>> arm;
        std::shared_ptr<int> marker;
        ThrowOnDispatchCopy(std::shared_ptr<std::atomic<bool>> a, std::shared_ptr<int> m)
            : arm(std::move(a)), marker(std::move(m)) {}
        ThrowOnDispatchCopy(const ThrowOnDispatchCopy& other) : arm(other.arm), marker(other.marker) {
            if (arm && arm->load(std::memory_order_acquire))
                throw std::runtime_error("injected-observer-copy-failure");
        }
        ThrowOnDispatchCopy(ThrowOnDispatchCopy&&) noexcept = default;
        void operator()(const fw::ObjectStateEvent&) const { (void)*marker; }
    };
    auto copy_fail_arm = std::make_shared<std::atomic<bool>>(false);
    auto copy_fail_marker = std::make_shared<int>(7);
    std::weak_ptr<int> copy_fail_weak = copy_fail_marker;
    auto copy_fail_obs = Value(bbt_co_await f.app->CoObserve(
        f.app->Handle(), f.service,
        fw::ObjectObserver(ThrowOnDispatchCopy(copy_fail_arm, std::move(copy_fail_marker)))));
    copy_fail_arm->store(true, std::memory_order_release);
    const auto dropped_before_copy_fail = f.app->GetRegistryStats().observer_events_dropped_total;
    CHECK(bbt_co_await f.app->CoPauseObject(f.service, Deadline()));
    CHECK(f.app->GetRegistryStats().observer_callbacks_inflight == 0);
    CHECK(f.app->GetRegistryStats().observer_events_dropped_total > dropped_before_copy_fail);
    CHECK(bbt_co_await copy_fail_obs.CoRevoke(Clock::now() + 2s));
    CHECK(copy_fail_weak.expired());
    CHECK(bbt_co_await f.app->CoResumeObject(f.service, Deadline()));

    /* 验证自身状态转换（CoPauseObject）也不被目标上的慢观察者无限阻塞。 */
    Gate pause_observer;
    auto slow_pause = Value(bbt_co_await f.app->CoObserve(f.app->Handle(), f.service, [&](const fw::ObjectStateEvent&) {
        pause_observer.entered.Notify();
        bbt_co_await Wait(pause_observer.release);
    }));
    const auto pause_started = Clock::now();
    CHECK(bbt_co_await f.app->CoPauseObject(f.service, Deadline(250ms)));
    CHECK(Clock::now() - pause_started < 200ms);
    bbt_co_await Wait(pause_observer.entered);
    pause_observer.release.Notify();
    CHECK(bbt_co_await slow_pause.CoRevoke(Clock::now() + 2s));
    CHECK(bbt_co_await f.app->CoStop(Deadline()));
    CheckDrained(*f.app);
}

}

int bbtco_main(int argc, char** argv) {
    CHECK(argc == 3);
    const std::string_view mode(argv[1]);
    if (mode == "domain")
        bbt_co_await VerifyDomain();
    else if (mode == "stop" || mode == "uninstall")
        bbt_co_await VerifyDrain(mode == "uninstall");
    else if (mode == "competition")
        bbt_co_await VerifyCompetition();
    else if (mode == "blockers")
        bbt_co_await VerifyBlockers();
    else if (mode == "redaction")
        bbt_co_await VerifyRedaction();
    else if (mode == "slow-observer")
        bbt_co_await VerifySlowObserver();
    else
        CHECK(false);
    std::printf("%s: workers=%s passed\n", argv[1], argv[2]);
    return 0;
}

int main(int argc, char** argv) {
    if (argc != 3 || (std::string_view(argv[2]) != "1" && std::string_view(argv[2]) != "4"))
        return 2;
    co::RuntimeOptions options;
    options.initial_workers = std::string_view(argv[2]) == "1" ? 1 : 4;
    options.default_stack = co::StackRequest{256 * 1024, true};
    return co::RuntimeMain::RunWithArgs(argc, argv, &bbtco_main, nullptr, options).exit_code;
}
