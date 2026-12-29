#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <fcntl.h>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <unistd.h>
#include <bbt/coroutine/coroutine.hpp>
#include <bbt/coroutine/sync/CoWaiter.hpp>
#include <bbt/framework/Framework.hpp>
#include <bbt/framework/HostRuntime.hpp>
#include <bbt/framework/internal/HostGate.hpp>
#include <bbt/infra/net/detail/EngineTestAccess.hpp>
#include <bbt/infra/net/detail/TestHooks.hpp>

namespace fw = bbt::framework;
namespace co = bbt::co;
namespace net = bbt::infra::net;
using namespace std::chrono_literals;

namespace {
std::thread::id g_main_thread;
std::atomic<int> g_runs{0};
std::atomic<bool> g_native_main{true};
std::atomic<bool> g_release_held_request{false};

/* 仅在 Run 期间借用观测，返回前锁内清空避免悬空。 */
std::mutex g_engine_mutex;
net::Engine* g_engine = nullptr;
std::error_code g_run_error;
net::EnginePhase g_run_phase{net::EnginePhase::Idle};
std::weak_ptr<net::Engine> g_pending_engine;
thread_local bool g_fail_on_wait = false;
std::atomic<bool> g_injected{false};
int g_hook_code = -1;

int Fail(const char* what) {
    std::fprintf(stderr, "probe failure: %s\n", what);
    return 90;
}

bool IsEngineRunning() {
    std::lock_guard lock(g_engine_mutex);
    return g_engine && g_engine->Phase() == net::EnginePhase::Running;
}

/**
 * 父进程为唯一写端，每阶段发 1 字节；经公开协程 fd 等待读入，不在原生主线程阻塞。
 */
bbt_co_async bool ReadCommand(char expected) {
    bbtco_wait_for(STDIN_FILENO, bbtco_emev_readable, 5000);
    char cmd{};
    return ::read(STDIN_FILENO, &cmd, 1) == 1 && cmd == expected;
}

class HotDependency final : public fw::CoComponent {
public:
    struct Options {};
    HotDependency(fw::detail::ConstructKey key, Options) : fw::CoComponent(key) {}

protected:
    ~HotDependency() noexcept override = default;
    friend class fw::detail::Registry;
};

template <int Reply> class ProbeService final : public fw::CoService<HotDependency> {
public:
    static inline std::optional<fw::ServiceCaller> hot_caller;
    static constexpr std::string_view kServiceName = Reply == 17 ? "probe.first" : "probe.second";
    explicit ProbeService(fw::detail::ConstructKey key) : fw::CoService<HotDependency>(key) {}
    fw::CoRpcResp Ping(fw::CoRpcReq) { return fw::CoRpcResp::From(std::int32_t{Reply}); }
    bbt_co_async fw::CoRpcResp Forward(fw::CoRpcReq request) {
        auto reply = bbt_co_await this->call("probe.peer", "ping", request);
        return reply ? std::move(reply.value()) : fw::CoRpcResp::Error(reply.error());
    }
    bbt_co_async fw::CoRpcResp Hold(fw::CoRpcReq) {
        std::puts("held-request-entered");
        const auto deadline = std::chrono::steady_clock::now() + 4s;
        while (!g_release_held_request.load() && std::chrono::steady_clock::now() < deadline)
            bbtco_sleep(1);
        if (!g_release_held_request.load())
            return fw::CoRpcResp::Error(fw::MakeError(fw::ErrorCode::TimedOut, "test did not release held request"));
        return fw::CoRpcResp::From(std::int32_t{Reply});
    }
    static constexpr auto kRpcMethods = fw::RpcMethods(fw::Method<&ProbeService::Ping>("ping"),
                                                       fw::Method<&ProbeService::Forward>("forward"),
                                                       fw::Method<&ProbeService::Hold>("hold"));

protected:
    ~ProbeService() noexcept override = default;

    fw::result<void> OnInstall() override {
        if constexpr (Reply == 41)
            hot_caller = this->CreateServiceCaller();
        return fw::result<void>::ok();
    }

    bbt_co_async fw::result<void> OnStart() override {
        if constexpr (Reply == -1)
            return fw::result<void>::err(fw::MakeError(fw::ErrorCode::InternalError, "injected hot service start failure"));
        return fw::result<void>::ok();
    }

private:
    friend class fw::detail::Registry;
};

/**
 * Return the execution count, so repeating a reply proves replay rather than re-execution.
 */
class ExistingOrderedService final : public fw::CoService<> {
public:
    static constexpr std::string_view kServiceName = "probe.ordered";

    explicit ExistingOrderedService(fw::detail::ConstructKey key) : CoService(key) {}

    fw::CoRpcResp Count(fw::CoRpcReq) { return fw::CoRpcResp::From(++m_hits); }

    static constexpr auto kRpcMethods = fw::RpcMethods(
        fw::KeyedMethodAt<&ExistingOrderedService::Count, std::int32_t>("count"));

protected:
    ~ExistingOrderedService() noexcept override = default;

private:
    std::atomic<std::int32_t> m_hits{0};
    friend class fw::detail::Registry;
};

bbt_co_async int RunHotServices(const std::shared_ptr<fw::CoApp>& app) {
    fw::ServiceTypeSpec spec;
    spec.RequireRole<HotDependency>("cache");
    auto good_type = app->RegisterServiceType<ProbeService<41>>("hot.good", spec);
    auto bad_type = app->RegisterServiceType<ProbeService<-1>>("hot.bad", spec);
    auto dep_type = app->RegisterComponentType<HotDependency>("hot.dependency");
    if (!good_type || !bad_type || !dep_type)
        return Fail("register hot types");
    const auto options = fw::ServiceOptions{}.SetMaxInflight(4);
    auto good = bbt_co_await app->CoCreateService(good_type.value(), "probe.hot", options);
    if (!good)
        return Fail(good.error().message.c_str());
    auto bad = bbt_co_await app->CoCreateService(bad_type.value(), "probe.failed", options);
    if (!bad)
        return Fail(bad.error().message.c_str());
    auto dep = bbt_co_await app->CoCreateComponent(dep_type.value(), "probe.cache", HotDependency::Options{});
    if (!dep)
        return Fail(dep.error().message.c_str());
    const auto state_is = [](const fw::result<fw::ObjectHandle>& object, fw::ObjectState state) {
        if (!object)
            return false;
        const auto info = object.value().Info();
        return info && info.value().state == state;
    };
    if (!state_is(good, fw::ObjectState::Installed) || !state_is(bad, fw::ObjectState::Installed) ||
        !state_is(dep, fw::ObjectState::Installed))
        return Fail("hot objects must remain Installed before explicit start");

    fw::OrderedGrant grant;
    grant.service = "probe.peer";
    grant.actor_key = "7";
    grant.producer_id = "hot-producer";
    grant.producer_epoch = "hot-origin";
    grant.receiver_epoch = "hot-destination";
    auto session = fw::OrderedSession::Open(grant);
    if (!session || !ProbeService<41>::hot_caller)
        return Fail("create hot service caller and ordered session");
    auto stamp = session.value()->prepare();
    auto request = fw::CoRpcReq::From(std::int32_t{7});
    if (!request || !stamp || stamp.value().sequence() != 1)
        return Fail("prepare first hot-service ticket");
    fw::CallOptions send_options;
    send_options.deadline = std::chrono::steady_clock::now() + 2s;
    auto pending = bbt_co_await ProbeService<41>::hot_caller->Call("probe.peer", "ping", request.value(), {}, send_options);
    if (pending || pending.error().code != fw::ErrorCode::RuntimeUnavailable)
        return Fail("Installed service allowed plain egress or returned the wrong error");
    send_options.ordered = stamp.value();
    auto pending_ordered = bbt_co_await ProbeService<41>::hot_caller->Call("probe.peer", "ping", request.value(), {}, send_options);
    if (pending_ordered || pending_ordered.error().code != fw::ErrorCode::RuntimeUnavailable || session.value()->IsTicketSent(stamp.value()))
        return Fail("Installed service must reject ordered egress before binding the ticket");

    std::puts("hot-installed");
    if (!(bbt_co_await ReadCommand('a')))
        return Fail("missing hot activation command");
    if (!(bbt_co_await app->CoBindRole(good.value(), "cache", dep.value())) ||
        !(bbt_co_await app->CoBindRole(bad.value(), "cache", dep.value())) ||
        !(bbt_co_await app->CoStartObject(dep.value())))
        return Fail("wire or start hot dependency");
    auto failed = bbt_co_await app->CoStartObject(bad.value());
    if (failed || failed.error().message.find("injected hot service start failure") == std::string::npos ||
        !state_is(bad, fw::ObjectState::Failed))
        return Fail("hot failure must be isolated in Failed");
    const auto failures = app->LifecycleFailures();
    if (std::none_of(failures.begin(), failures.end(), [&](const fw::LifecycleFailure& record) {
            return record.object_id == bad.value().Id() && record.generation == bad.value().Generation() &&
                   record.phase == "start" && record.code == fw::ErrorCode::InternalError;
        }))
        return Fail("missing start failure for exact hot object and generation");
    if (!(bbt_co_await app->CoStartObject(good.value())) || !state_is(good, fw::ObjectState::Running))
        return Fail("independent hot service failed to start");
    send_options.deadline = std::chrono::steady_clock::now() + 2s;
    auto sent = bbt_co_await ProbeService<41>::hot_caller->Call("probe.peer", "ping", request.value(), {}, send_options);
    if (!sent || !session.value()->IsTicketSent(stamp.value()))
        return Fail(sent ? "ticket remained unbound after successful send" : sent.error().message.c_str());
    auto value = fw::CoRpcReq(sent.value().payload()).Parse<std::int32_t>();
    if (!value || value.value() != 29)
        return Fail("hot ordered call did not return the peer result");
    std::printf("ordered-ticket-sent=%s\n", stamp.value().request_id().c_str());
    std::puts("hot-started failed-phase=start");
    if (!(bbt_co_await ReadCommand('x')) || !(bbt_co_await app->CoUninstall(bad.value())) ||
        app->FindService("probe.failed"))
        return Fail("failed hot service must be explicitly uninstallable");
    std::puts("failed-uninstalled");
    if (!(bbt_co_await ReadCommand('z')) || !(bbt_co_await app->CoStopObject(good.value())) ||
        !(bbt_co_await app->CoUninstall(good.value())) || app->FindService("probe.hot"))
        return Fail("stop and uninstall only the hot service");
    std::puts("hot-uninstalled");
    return 0;
}

bbt_co_async int RunServices(const std::shared_ptr<fw::CoApp>& app) {
    std::printf("ready=%s\n", app->BoundEndpoint().c_str());
    auto first = app->FindService("probe.first");
    if (!first || !(bbt_co_await ReadCommand('p')))
        return Fail("missing first service or pause command");
    auto paused = bbt_co_await app->CoPauseObject(first.value());
    if (!paused || first.value().Info().value().state != fw::ObjectState::Paused)
        return Fail("first service did not confirm its pause safe point");
    std::puts("first-paused");
    if (!(bbt_co_await ReadCommand('r')) || !(bbt_co_await app->CoResumeObject(first.value())))
        return Fail("first service resume failed");
    std::puts("first-resumed");
    if (!(bbt_co_await ReadCommand('t')) || !(bbt_co_await app->CoStopObject(first.value())) ||
        first.value().Info().value().state != fw::ObjectState::Stopped)
        return Fail("first service stop failed");
    std::puts("first-stopped");
    if (!(bbt_co_await ReadCommand('u')))
        return Fail("missing uninstall command");
    auto removed = bbt_co_await app->CoUninstallService<ProbeService<17>>();
    if (!removed || app->FindService("probe.first") || !app->FindService("probe.second"))
        return Fail(removed ? "service registry not updated" : removed.error().message.c_str());
    std::puts("first-uninstalled");
    if (!(bbt_co_await ReadCommand('h')))
        return Fail("missing hot install command");
    if (const auto status = bbt_co_await RunHotServices(app); status != 0)
        return status;
    g_release_held_request.store(true);
    if (!(bbt_co_await ReadCommand('s')))
        return Fail("missing stop command");
    auto stopped = bbt_co_await app->CoStop();
    if (!stopped || app->State() != fw::AppState::Stopped || !IsEngineRunning())
        return Fail("CoStop must reach AppState::Stopped while the Engine is still Running");
    std::puts("app-stopped-before-engine");
    return 0;
}

/**
 * 与 infra EngineCloseFinalizeRetry 同款的瞬时 Unbind 故障，直接作用在真实 Engine 上。
 */
bbt_co_async int RunPending() {
    auto engine = net::Engine::Create(nullptr);
    g_pending_engine = engine;
    net::EngineTestAccess::ArmFault(*engine, net::FaultPoint::Unbind);
    net::EngineConfig config;
    config.runtime_progress = net::RuntimeProgress::Independent;
    config.options.num_event_loop = 1;
    std::error_code error;
    config.listen_addresses.push_back(net::Address::Ip("127.0.0.1", 0, error));
    if (error || engine->EnableAcceptHandoff(8))
        return Fail("pending: configure listener/handoff");
    auto published = fw::detail::HostGate::RuntimeGate().Publish(engine, std::move(config));
    if (!published)
        return Fail(published.error().message.c_str());
    auto running = bbt_co_await engine->CoWaitRunning({std::chrono::steady_clock::now() + 10s});
    if (!running)
        return Fail(running.error().message.c_str());
    std::puts("pending-engine-running");

    /**
     * 在原生侧观测前释放主协程持有的强引用。
     */
    return 0;
}

bbt_co_async int ProbeMain(int argc, char** argv) {
    const std::string_view mode = argv[1];
    if (mode == "unpublished") {
        std::puts("main-return=42-no-publication");
        return 42;
    }
    if (mode == "pending")
        return bbt_co_await RunPending();

    const auto listen = (mode == "conflict" && argc == 3) ? std::string("127.0.0.1:") + argv[2] : "127.0.0.1:0";
    auto routes = std::make_shared<fw::DynamicRouteTable>();
    fw::AppLimits limits{64, 64, 64, 64};
    auto app = fw::CoApp::Create(fw::AppOptions{}
                                     .Listen(listen)
                                     .SetAppLimits(limits)
                                     .SetDynamicRoutes(routes)
                                     .SetNetworkLimits({64, 64, 16 * 1024, 64 * 1024, 3000ms})
                                     .SetLifecycleBudget(10s)
                                     .SetShutdownBudget(3s)
                                     .SetLocalIdentity("host-runtime-probe"),
                                 "host-runtime-probe");
    const auto service = fw::ServiceOptions{}.SetExecution(fw::ExecutionPolicy::Concurrent).SetMaxInflight(8);
    if (!(bbt_co_await app->CoInstallService<ProbeService<17>>(service)) ||
        !(bbt_co_await app->CoInstallService<ProbeService<29>>(service)))
        return Fail("install probe services");
    if (mode == "services") {
        auto ordered = service;
        ordered.SetExecution(fw::ExecutionPolicy::SerialByKey).SetMaxSerialKeys(4).SetSerialQueueCapacity(4).SetOrderedIngress({true, 4, 8, 8192});
        if (!(bbt_co_await app->CoInstallService<ExistingOrderedService>(ordered)))
            return Fail("install existing ordered service");
        fw::OrderedGrant grant;
        grant.service = "probe.ordered";
        grant.actor_key = "7";
        grant.producer_id = "existing-producer";
        grant.producer_epoch = "existing-origin";
        grant.receiver_epoch = "existing-destination";
        if (auto allowed = app->grant_ordered_stream(std::move(grant)); !allowed)
            return Fail(allowed.error().message.c_str());
    }
    auto started = bbt_co_await app->CoStart();
    if (mode == "conflict") {
        if (started)
            return Fail("CoStart succeeded on an occupied port");
        const auto cause = std::make_error_code(std::errc::address_in_use).message();
        std::printf("CoStart: %s\n", started.error().message.c_str());
        if (started.error().code == fw::ErrorCode::TimedOut || started.error().message.find(cause) == std::string::npos)
            return Fail("CoStart did not return the bind error");
        std::puts("main-observed-bind-failure");
        return 43;
    }
    if (!started)
        return Fail(started.error().message.c_str());
    if (mode == "services") {
        if (argc != 3 || !routes->Replace("probe.peer", 1, {argv[2]}))
            return Fail("configure outbound peer route");
        return bbt_co_await RunServices(app);
    }

    /**
     * 仅测试包装在等待登记回调里消费此 TLS 标志，避免依赖固定 sleep。
     */
    if (!IsEngineRunning())
        return Fail("early exit requires a running Engine");
    g_fail_on_wait = true;
    auto waited = bbt_co_await app->CoWaitShutdownRequest({std::chrono::steady_clock::now() + 10s});
    g_fail_on_wait = false;
    if (waited)
        return Fail("CoWaitShutdownRequest returned success after an Engine failure");
    std::printf("CoWaitShutdownRequest: %s\n", waited.error().message.c_str());
    if (!g_injected.load() || waited.error().code != fw::ErrorCode::RuntimeUnavailable || waited.error().message.empty())
        return Fail("missing injected failure or real shutdown error");
    std::puts("main-observed-network-failure");
    return 44;
}

int ObserveHook(co::HostHookContext& ctx) {
    g_hook_code = fw::HostHook(ctx);
    return g_hook_code;
}

}

/**
 * 仅对本探测程序启用 GNU ld --wrap，真实运行 Engine 并记录调用次数，不改产品库。
 */
#define REAL(symbol) REAL_IMPL(symbol)
#define REAL_IMPL(symbol) __real_##symbol
#define WRAP(symbol) WRAP_IMPL(symbol)
#define WRAP_IMPL(symbol) __wrap_##symbol

extern "C" std::error_code REAL(PROBE_RUN)(net::Engine*, const net::EngineConfig&);
extern "C" std::error_code WRAP(PROBE_RUN)(net::Engine* engine, const net::EngineConfig& config) {
    if (std::this_thread::get_id() != g_main_thread)
        g_native_main.store(false);
    const auto first = g_runs.fetch_add(1) == 0;
    if (first) {
        std::lock_guard lock(g_engine_mutex);
        g_engine = engine;
    }
    const auto error = REAL(PROBE_RUN)(engine, config);
    if (first) {
        std::lock_guard lock(g_engine_mutex);
        g_engine = nullptr;
        g_run_error = error;
        g_run_phase = engine->Phase();
    }
    return error;
}

using WaitCallback = std::function<bool()>;
extern "C" co::WaitStatus REAL(PROBE_WAIT)(co::sync::CoWaiter*, const co::WaitOptions&, const WaitCallback&, co::CoEventValue*);
extern "C" co::WaitStatus WRAP(PROBE_WAIT)(co::sync::CoWaiter* waiter, const co::WaitOptions& options,
                                           const WaitCallback& registered, co::CoEventValue* value) {
    if (!std::exchange(g_fail_on_wait, false))
        return REAL(PROBE_WAIT)(waiter, options, registered, value);
    return REAL(PROBE_WAIT)(waiter, options, [&] {
        const bool accepted = registered();
        if (accepted) {
            std::lock_guard lock(g_engine_mutex);
            const auto error = g_engine ? net::EngineTestAccess::InjectDriverFailure(*g_engine)
                                        : std::make_error_code(std::errc::operation_not_permitted);
            g_injected.store(!error);
            std::printf("shutdown-wait-registered fault=%s\n", error ? error.message().c_str() : "injected");
        }
        return accepted; }, value);
}

int main(int argc, char** argv) {
    std::setvbuf(stdout, nullptr, _IONBF, 0);
    if (argc < 2)
        return Fail("missing scenario");
    const std::string_view mode = argv[1];
    if (mode != "unpublished" && mode != "conflict" && mode != "early" && mode != "pending" && mode != "services")
        return Fail("unknown scenario");
    if (mode == "services" && ::fcntl(STDIN_FILENO, F_SETFL, O_NONBLOCK) == -1)
        return Fail("cannot set nonblocking command pipe");
    g_main_thread = std::this_thread::get_id();
    co::RuntimeOptions options;
    options.initial_workers = 4;
    options.default_stack = co::StackRequest{256 * 1024, true};
    const auto completed = co::RuntimeMain::RunWithSetupArgsAndHostHook(
        argc, argv, &fw::PrepareHostRuntime, &ProbeMain, &ObserveHook, options);
    const bool pending = fw::HasPendingEngine();
    std::printf("host=%d runs=%d native-main=%d pending=%d\n", g_hook_code, g_runs.load(), g_native_main.load(), pending);
    if (g_runs.load() != (mode == "unpublished" ? 0 : 1) || !g_native_main.load())
        return Fail("wrong Engine::Run count or execution thread");
    if (g_run_error)
        std::printf("run-error=%s\n", g_run_error.message().c_str());
    if (mode == "services" && (g_run_error || g_run_phase != net::EnginePhase::Stopped || pending))
        return Fail("normal shutdown did not physically stop the Engine");
    if (mode == "services")
        std::puts("engine-stopped");
    if (mode == "early" && (!g_run_error || !g_injected.load()))
        return Fail("Run did not report the driver failure");
    if (mode == "pending") {
        auto engine = g_pending_engine.lock();
        if (!pending || !engine || g_run_phase != net::EnginePhase::Closing || engine->Phase() != net::EnginePhase::Closing ||
            g_run_error != std::make_error_code(std::errc::io_error) || engine->LastError() != g_run_error)
            return Fail("first reclaim must retain the same Closing Engine and Unbind error");
        std::puts("first-reclaim=Closing owner-retained");
        const auto error = fw::FinalizePendingEngine();
        if (error || fw::HasPendingEngine() || engine->Phase() != net::EnginePhase::Stopped || engine->LastError() != g_run_error)
            return Fail(error ? error.message().c_str() : "retry did not stop the same Engine or lost first cause");
        engine.reset();
        if (!g_pending_engine.expired())
            return Fail("finalize reported no pending responsibility but still retains Engine");
        std::puts("retry-reclaim=Stopped owner-released pending=0");
    }
    return completed.exit_code;
}
