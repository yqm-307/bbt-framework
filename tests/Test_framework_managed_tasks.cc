#include <atomic>
#include <chrono>
#include <cstdio>
#include <memory>
#include <stdexcept>
#include <string>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/framework/Framework.hpp>
#include <bbt/framework/internal/CoAppSeam.hpp>
#include <bbt/framework/internal/Registry.hpp>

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
        bbt_co_await VerifyManagedTasks();
        std::puts("Managed task quotas, exception attribution, incomplete close and resumed destruction verified");
        return 0;
    } catch (const std::exception& error) {
        std::fprintf(stderr, "managed tasks: %s\n", error.what());
        return 1;
    }
}

BBTCO_MAIN_WITH_OPTIONS((co::RuntimeOptions{1, {}, {}}))
