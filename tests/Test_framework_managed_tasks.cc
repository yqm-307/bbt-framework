#include <atomic>
#include <chrono>
#include <cstdio>
#include <functional>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <utility>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/coroutine/sync/CoSignal.hpp>
#include <bbt/framework/Framework.hpp>
#include <bbt/framework/internal/CoAppSeam.hpp>
#include <bbt/framework/internal/Registry.hpp>

#include "TestNetworkHostStub.hpp"

namespace fw = bbt::framework;
namespace co = bbt::co;
using namespace std::chrono_literals;

namespace {

#define REQUIRE_TASK(expression)                                                   \
    do {                                                                           \
        if (!(expression))                                                         \
            throw std::runtime_error(std::to_string(__LINE__) + ": " #expression); \
    } while (false)

template <class Base> class TaskOwner final : public Base {
public:
    struct Options {};
    static constexpr std::string_view kServiceName = "local_tasks";
    explicit TaskOwner(fw::detail::ConstructKey key) : Base(key) {}
    TaskOwner(fw::detail::ConstructKey key, Options) : Base(key) {}
    using Base::SpawnTask;
    std::shared_ptr<std::atomic<int>> destroyed = std::make_shared<std::atomic<int>>(0);

protected:
    ~TaskOwner() noexcept override { ++*destroyed; }
    friend class fw::detail::Registry;
};

using LocalService = TaskOwner<fw::CoService<>>;
using AutonomousComponent = TaskOwner<fw::CoComponent>;

/**
 * 仅取得驱动测试方法所需的非拥有指针，避免测试夹具延长对象寿命。
 */
template <class T> T* GetOwner(fw::CoApp& app, const fw::ObjectHandle& handle) {
    auto registry = fw::RegistryForTest(app);
    std::lock_guard lock(registry->Mutex());
    const auto* entry = registry->FindEntryLocked(handle.Id());
    REQUIRE_TASK(entry && entry->object);
    return static_cast<T*>(entry->object.get());
}

template <class Predicate> bbt_co_async bool WaitUntil(Predicate predicate) {
    const auto end = std::chrono::steady_clock::now() + 3s;
    while (!predicate() && std::chrono::steady_clock::now() < end)
        bbtco_sleep(1);
    return predicate();
}

struct TaskGate {
    std::atomic<bool> entered{false};
    std::atomic<bool> notified{false};
    std::atomic<bool> release{false};
    std::atomic<bool> exited{false};

    bbt_co_async void Hold(fw::ObjectStopToken token) {
        entered = true;
        notified = bbt_co_await token.CoWaitStop(std::chrono::steady_clock::now() + 3s) == co::WaitStatus::Completed &&
                   token.IsStopRequested();
        if (bbt_co_await WaitUntil([&] { return release.load(); }))
            exited = true;
    }
};

fw::LifecycleOptions Deadline(std::chrono::milliseconds duration) {
    return fw::LifecycleOptions{}.SetDeadline(std::chrono::steady_clock::now() + duration);
}

fw::ObjectState StateOf(const fw::ObjectHandle& object) {
    const auto info = object.Info();
    REQUIRE_TASK(info);
    return info.value().state;
}

struct StartupTrace {
    bool fail_first{false};
    int attempts{0};
    int submissions{0};
    std::atomic<int> failed_runs{0};
    std::atomic<int> successful_runs{0};
    std::atomic<bool> entered_running{false};
    std::atomic<bool> resample{false};
    std::atomic<int> first_value{0};
    std::atomic<int> rebound_value{0};
    std::atomic<bool> stopped{false};
    std::function<void(fw::ObjectStopToken)> on_entered;
};

class SharedValue final : public fw::CoComponent {
public:
    struct Options {
        int value;
    };
    SharedValue(fw::detail::ConstructKey key, Options options) : CoComponent(key), m_value(options.value) {}
    int Value() const { return m_value; }

protected:
    ~SharedValue() noexcept override = default;

private:
    int m_value;
    friend class fw::detail::Registry;
};

template <class Base> class StartupOwner final : public Base {
public:
    struct Options {
        std::shared_ptr<StartupTrace> trace;
    };
    static constexpr std::string_view kServiceName = "startup-tasks";
    StartupOwner(fw::detail::ConstructKey key, Options options) : Base(key), m_trace(std::move(options.trace)) {}

protected:
    ~StartupOwner() noexcept override = default;

    bbt_co_async fw::result<void> OnStart() override {
        const auto trace = m_trace;
        const bool failing = ++trace->attempts == 1 && trace->fail_first;
        auto submitted = this->SpawnTask("first-task", [this, trace, failing](fw::ObjectStopToken token) {
            if (failing) {
                ++trace->failed_runs;
                return;
            }
            trace->entered_running = this->Info().state == fw::ObjectState::Running;
            ++trace->successful_runs;
            if (trace->on_entered)
                trace->on_entered(token);
            if constexpr (std::is_same_v<Base, fw::CoComponent>) {
                const auto sample = [this] {
                    auto borrowed = this->template BorrowComponent<SharedValue>("value");
                    return borrowed ? borrowed.value().Get().Value() : -1;
                };
                trace->first_value = sample();
                if (!trace->fail_first) {
                    bbt_co_await WaitUntil([&] { return trace->resample || token.IsStopRequested(); });
                    if (trace->resample)
                        trace->rebound_value = sample();
                }
            }
            const auto result = bbt_co_await token.CoWaitStop(std::chrono::steady_clock::now() + 6s);
            trace->stopped = result == co::WaitStatus::Completed && token.IsStopRequested();
        });
        if (!submitted)
            return submitted;
        ++trace->submissions;
        if (failing)
            return fw::result<void>::err(fw::MakeError(fw::ErrorCode::InvalidArgument, "intentional startup failure"));
        return fw::result<void>::ok();
    }

private:
    std::shared_ptr<StartupTrace> m_trace;
    friend class fw::detail::Registry;
};

bbt_co_async void VerifyPublicStartupTasks(bool fail_first) {
    using Service = StartupOwner<fw::CoService<>>;
    using Worker = StartupOwner<fw::CoComponent>;
    auto service_trace = std::make_shared<StartupTrace>();
    auto worker_trace = std::make_shared<StartupTrace>();
    service_trace->fail_first = worker_trace->fail_first = fail_first;

    fw::AppLimits limits;
    limits.max_tasks = 2;
    auto app = fw::CoApp::Create(fw::AppOptions{}.SetAppLimits(limits));
    REQUIRE_TASK(bbt_co_await app->CoInstallComponent<SharedValue>("old-value", SharedValue::Options{17}));
    REQUIRE_TASK(bbt_co_await app->CoInstallComponent<SharedValue>("next-value", SharedValue::Options{29}));
    const auto old = app->FindComponent<SharedValue>("old-value");
    const auto next = app->FindComponent<SharedValue>("next-value");
    REQUIRE_TASK(old && next);
    if (fail_first)
        REQUIRE_TASK(bbt_co_await app->CoStart());

    REQUIRE_TASK(bbt_co_await app->CoInstallService<Service>(fw::ServiceOptions{}.SetConfig(Service::Options{service_trace})));
    REQUIRE_TASK(bbt_co_await app->CoInstallComponent<Worker>("startup-worker", Worker::Options{worker_trace}));
    const auto service = app->FindService(Service::kServiceName);
    const auto worker = app->FindComponent<Worker>("startup-worker");
    REQUIRE_TASK(service && worker);
    REQUIRE_TASK(bbt_co_await app->CoBindRole(worker.value(), "value", old.value()));

    if (fail_first) {
        for (const auto& object : {service.value(), worker.value()}) {
            const auto failed = bbt_co_await app->CoStartObject(object);
            REQUIRE_TASK(!failed && failed.error().code == fw::ErrorCode::InvalidArgument);
            REQUIRE_TASK(StateOf(object) == fw::ObjectState::Failed);
            const auto snapshot = app->InspectObject(object.Id());
            REQUIRE_TASK(snapshot && snapshot.value().active_tasks == 0);
            REQUIRE_TASK(bbt_co_await app->CoStartObject(object));
        }
    } else {
        REQUIRE_TASK(bbt_co_await app->CoStart());
    }

    REQUIRE_TASK(app->BoundEndpoint().empty());
    REQUIRE_TASK(bbt_co_await WaitUntil([&] {
        return service_trace->successful_runs > 0 && worker_trace->first_value != 0;
    }));
    REQUIRE_TASK(worker_trace->first_value == 17);
    if (!fail_first) {
        REQUIRE_TASK(bbt_co_await app->CoRebindRole(worker.value(), "value", next.value()));
        worker_trace->resample = true;
        REQUIRE_TASK(bbt_co_await WaitUntil([&] { return worker_trace->rebound_value != 0; }));
        REQUIRE_TASK(worker_trace->rebound_value == 29);
        REQUIRE_TASK(StateOf(old.value()) == fw::ObjectState::Running);
    }
    REQUIRE_TASK(bbt_co_await app->CoStop(Deadline(2s)));
    for (const auto& trace : {service_trace, worker_trace}) {
        REQUIRE_TASK(trace->attempts == (fail_first ? 2 : 1));
        REQUIRE_TASK(trace->submissions == trace->attempts);
        REQUIRE_TASK(trace->successful_runs == 1 && trace->entered_running);
        REQUIRE_TASK(trace->failed_runs == 0);
        REQUIRE_TASK(trace->stopped);
    }
}

class RollbackHost final : public framework_test::NetworkHostStub {
public:
    co::sync::CoSignal task_entered;
    std::optional<fw::ObjectStopToken> stop_token;
    std::optional<bool> stop_requested_at_close;

    bbt_co_async fw::result<void> Start(co::Deadline deadline) override {
        co::WaitOptions wait;
        wait.deadline = deadline;
        if (bbt_co_await task_entered.Wait(wait) != co::WaitStatus::Completed)
            return fw::result<void>::err(fw::MakeError(fw::ErrorCode::TimedOut, "startup task did not enter"));
        return fw::result<void>::err(fw::MakeError(fw::ErrorCode::InternalError, "injected network start failure"));
    }

    void Close(fw::Error reason) noexcept override {
        if (!stop_requested_at_close.has_value())
            stop_requested_at_close = stop_token && stop_token->IsStopRequested();
        NetworkHostStub::Close(std::move(reason));
    }
};

bbt_co_async void VerifyRollbackStopsTasksBeforeNetworkClose() {
    using Service = StartupOwner<fw::CoService<>>;
    auto host = std::make_shared<RollbackHost>();
    auto trace = std::make_shared<StartupTrace>();
    trace->on_entered = [host](fw::ObjectStopToken token) {
        host->stop_token.emplace(std::move(token));
        host->task_entered.Notify();
    };
    auto app = fw::MakeCoAppForTest(
        fw::AppOptions{}
            .SetLocalIdentity("task-start-rollback")
            .SetNetworkLimits(bbt::infra::NetworkLimits{64, 64, 8192, 65536, 3s}),
        fw::CoAppSeam{host, {}});
    REQUIRE_TASK(bbt_co_await app->CoInstallService<Service>(fw::ServiceOptions{}.SetConfig(Service::Options{trace})));
    const auto outcome = bbt_co_await app->CoStart(Deadline(3s));
    REQUIRE_TASK(!outcome && outcome.error().code == fw::ErrorCode::InternalError);
    REQUIRE_TASK(outcome.error().message == "injected network start failure");

    /**
     * 必须在关闭网络前请求任务停止，不能靠后续对象收口补发。
     */
    REQUIRE_TASK(host->stop_requested_at_close.value_or(false));

    REQUIRE_TASK(trace->successful_runs == 1 && trace->entered_running && trace->stopped);
    REQUIRE_TASK(app->State() == fw::AppState::Stopped);
}

template <class Owner>
bbt_co_async void CheckTaskException(fw::CoApp& app, const fw::ObjectHandle& handle, Owner& owner,
                                     const char* task_name, const char* secret_payload) {
    REQUIRE_TASK(owner.SpawnTask(task_name, [secret_payload](fw::ObjectStopToken) { throw std::runtime_error(secret_payload); }));
    REQUIRE_TASK(bbt_co_await WaitUntil([&] {
        for (const auto& record : app.LifecycleFailures()) {
            if (record.object_id == handle.Id() && record.generation == handle.Generation() && record.phase == "task" &&
                record.code == fw::ErrorCode::InternalError &&
                record.message.find(task_name) != std::string::npos &&
                record.message.find(secret_payload) == std::string::npos)
                return true;
        }
        return false;
    }));
}

bbt_co_async void VerifyManagedTasks() {
    fw::AppLimits limits;
    limits.max_tasks = 2;
    auto app = fw::CoApp::Create(fw::AppOptions{}.SetAppLimits(limits));
    REQUIRE_TASK(bbt_co_await app->CoInstallService<LocalService>());
    REQUIRE_TASK(bbt_co_await app->CoInstallComponent<AutonomousComponent>("worker", AutonomousComponent::Options{}));
    REQUIRE_TASK(bbt_co_await app->CoInstallComponent<AutonomousComponent>("dependency", AutonomousComponent::Options{}));
    auto service = app->FindService(LocalService::kServiceName);
    auto worker = app->FindComponent<AutonomousComponent>("worker");
    auto dependency = app->FindComponent<AutonomousComponent>("dependency");
    REQUIRE_TASK(service && worker && dependency);
    REQUIRE_TASK(bbt_co_await app->CoBindComponent<AutonomousComponent>(worker.value(), "dependency"));
    REQUIRE_TASK(bbt_co_await app->CoStart());
    REQUIRE_TASK(app->BoundEndpoint().empty());
    auto* local = GetOwner<LocalService>(*app, service.value());
    auto* autonomous = GetOwner<AutonomousComponent>(*app, worker.value());
    auto local_destroyed = local->destroyed;
    auto worker_destroyed = autonomous->destroyed;
    auto dep_destroyed = GetOwner<AutonomousComponent>(*app, dependency.value())->destroyed;

    bbt_co_await CheckTaskException(*app, service.value(), *local, "throwing-local-task", "local task failure");
    bbt_co_await CheckTaskException(*app, worker.value(), *autonomous, "throwing-autonomous-task", "autonomous task failure");
    auto local_gate = std::make_shared<TaskGate>();
    auto worker_gate = std::make_shared<TaskGate>();
    REQUIRE_TASK(local->SpawnTask("hold-local", [local_gate](fw::ObjectStopToken token) { bbt_co_await local_gate->Hold(token); }));
    REQUIRE_TASK(autonomous->SpawnTask("hold-worker", [worker_gate](fw::ObjectStopToken token) { bbt_co_await worker_gate->Hold(token); }));
    REQUIRE_TASK(bbt_co_await WaitUntil([&] { return local_gate->entered && worker_gate->entered; }));
    auto unexpected = std::make_shared<std::atomic<bool>>(false);
    const auto rejected = [unexpected](fw::ObjectStopToken) { *unexpected = true; };
    auto full = autonomous->SpawnTask("full", rejected);
    REQUIRE_TASK(!full && full.error().code == fw::ErrorCode::Overloaded);

    auto stopping = bbt_co_await app->CoStopObject(service.value(), Deadline(50ms));
    REQUIRE_TASK(!stopping && stopping.error().code == fw::ErrorCode::TimedOut);
    REQUIRE_TASK(StateOf(service.value()) == fw::ObjectState::StopIncomplete);
    REQUIRE_TASK(bbt_co_await WaitUntil([&] { return local_gate->notified.load(); }));
    REQUIRE_TASK(!local_gate->exited && *local_destroyed == 0 && !worker_gate->notified);
    auto closed = local->SpawnTask("closed", rejected);
    REQUIRE_TASK(!closed && closed.error().code == fw::ErrorCode::Closed);
    local_gate->release = true;
    REQUIRE_TASK(bbt_co_await app->CoStopObject(service.value(), Deadline(2s)));
    REQUIRE_TASK(local_gate->exited && StateOf(service.value()) == fw::ObjectState::Stopped);
    REQUIRE_TASK(bbt_co_await app->CoUninstall(service.value(), Deadline(2s)));
    REQUIRE_TASK(!service.value().IsValid() && *local_destroyed == 1);

    auto accepted = std::make_shared<std::atomic<bool>>(false);
    REQUIRE_TASK(autonomous->SpawnTask("slot-reused", [accepted](fw::ObjectStopToken token) { *accepted = !token.IsStopRequested(); }));
    REQUIRE_TASK(bbt_co_await WaitUntil([&] { return accepted->load(); }));
    auto uninstalling = bbt_co_await app->CoUninstall(worker.value(), Deadline(50ms));
    REQUIRE_TASK(!uninstalling && uninstalling.error().code == fw::ErrorCode::TimedOut);
    REQUIRE_TASK(StateOf(worker.value()) == fw::ObjectState::UninstallIncomplete);
    REQUIRE_TASK(bbt_co_await WaitUntil([&] { return worker_gate->notified.load(); }));
    REQUIRE_TASK(!worker_gate->exited && *worker_destroyed == 0 && *dep_destroyed == 0);
    REQUIRE_TASK(StateOf(dependency.value()) == fw::ObjectState::Running);
    auto busy = bbt_co_await app->CoUninstall(dependency.value(), Deadline(50ms));
    REQUIRE_TASK(!busy && busy.error().code == fw::ErrorCode::Overloaded);
    closed = autonomous->SpawnTask("closed", rejected);
    REQUIRE_TASK(!closed && closed.error().code == fw::ErrorCode::Closed);
    worker_gate->release = true;
    REQUIRE_TASK(bbt_co_await app->CoUninstall(worker.value(), Deadline(2s)));
    REQUIRE_TASK(worker_gate->exited && !worker.value().IsValid() && *worker_destroyed == 1 && *dep_destroyed == 0);
    REQUIRE_TASK(!*unexpected);
    REQUIRE_TASK(bbt_co_await app->CoUninstall(dependency.value(), Deadline(2s)));
    REQUIRE_TASK(*dep_destroyed == 1);
    REQUIRE_TASK(bbt_co_await app->CoStop());
    REQUIRE_TASK(app->State() == fw::AppState::Stopped);
}

}

int bbtco_main() {
    try {
        bbt_co_await VerifyPublicStartupTasks(false);
        bbt_co_await VerifyPublicStartupTasks(true);
        bbt_co_await VerifyRollbackStopsTasksBeforeNetworkClose();
        bbt_co_await VerifyManagedTasks();
        std::puts("Managed task quotas, exception attribution, incomplete close and resumed destruction verified");
        return 0;
    } catch (const std::exception& error) {
        std::fprintf(stderr, "managed tasks: %s\n", error.what());
        return 1;
    }
}

BBTCO_MAIN_WITH_OPTIONS((co::RuntimeOptions{1, {}, {}}))
