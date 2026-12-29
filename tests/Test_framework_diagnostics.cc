/**
 * @file Test_framework_diagnostics.cc
 * @brief 验证框架诊断的编译开关、窗口边界与真实关系生命周期；不启动网络。
 */

#define BOOST_TEST_MODULE framework.diagnostics
#include <boost/test/included/unit_test.hpp>

#include <bbt/framework/Diagnostics.hpp>

namespace diag = bbt::framework::diagnostics;

#ifndef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS

BOOST_AUTO_TEST_CASE(diagnostics_not_compiled) {
    BOOST_CHECK(diag::Enable() == diag::SwitchStatus::NotCompiled);
    BOOST_CHECK(diag::Disable() == diag::SwitchStatus::NotCompiled);
    BOOST_CHECK(diag::QueryRelations().status == diag::SwitchStatus::NotCompiled);
    const auto status = diag::Status();
    BOOST_TEST(!status.compiled);
    BOOST_TEST(!status.enabled);
    BOOST_TEST(status.memory_used_bytes == 0u);
}

#else

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <exception>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>
#include <tuple>
#include <utility>

#include <boost/scope/scope_exit.hpp>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/coroutine/sync/CoSignal.hpp>
#include <bbt/framework/Framework.hpp>
#include <bbt/framework/internal/ActorMailbox.hpp>
#include <bbt/framework/internal/CoAppSeam.hpp>
#include <bbt/framework/internal/InboundDispatcher.hpp>
#include "TestNetworkHostStub.hpp"
#include <bbt/framework/internal/Registry.hpp>
#include <bbt/framework/internal/RequestScope.hpp>

namespace fw = bbt::framework;
namespace co = bbt::co;
namespace inf = bbt::infra;
using namespace std::chrono_literals;

namespace {

using Clock = std::chrono::steady_clock;
constexpr auto kWait = 5s;
constexpr auto kWorkspaceLimit = 2 * 1024 * 1024u;

diag::ControlStatus cold_status;

/**
 * 在任何用例启用采集前取样，使冷启动断言不依赖 Boost.Test 的用例顺序。
 */
struct ColdStatusFixture {
    ColdStatusFixture() { cold_status = diag::Status(); }
};

struct CaptureWindow {
    ~CaptureWindow() { diag::Disable(); }
};

void StartScheduler() {
    if (!g_scheduler->IsInitialized()) {
        g_bbt_coroutine_config->m_cfg_static_thread_num = 2;
        g_bbt_coroutine_config->m_cfg_stack_size = 256 * 1024;
        g_scheduler->Start();
    }
}

/**
 * 宿主限时等受管协程完成并传播断言异常；超时不能释放任务借用的对象。
 */
template <class F>
void RunInManagedCoroutine(F fn) {
    StartScheduler();
    auto done = std::make_shared<std::promise<void>>();
    auto completed = done->get_future();
    bool submitted = false;
    g_scheduler->RegistCoroutineTask([done, fn = std::move(fn)]() mutable {
        try {
            fn();
            done->set_value();
        } catch (...) {
            done->set_exception(std::current_exception());
        }
    },
                                     submitted);
    BOOST_REQUIRE(submitted);
    if (completed.wait_for(3 * kWait) != std::future_status::ready)
        std::terminate();
    completed.get();
}

template <class Predicate>
bool WaitUntil(Predicate predicate) {
    const auto deadline = Clock::now() + kWait;
    while (!predicate()) {
        if (Clock::now() >= deadline)
            return false;
        std::this_thread::sleep_for(1ms);
    }
    return true;
}

std::shared_ptr<const fw::RequestContext> MakeCtx(std::string request_id) {
    auto ctx = std::make_shared<fw::RequestContext>();
    ctx->request_id = std::move(request_id);
    ctx->deadline = Clock::now() + kWait;
    return ctx;
}

diag::RelationSnapshot QueryKind(diag::RelationKind kind) {
    diag::QueryOptions opts;
    opts.kind_filter = kind;
    auto snapshot = diag::QueryRelations(opts);
    BOOST_REQUIRE(snapshot.status == diag::SwitchStatus::Ok);
    BOOST_REQUIRE(!snapshot.timed_out);
    BOOST_REQUIRE(snapshot.generation != 0);
    for (const auto& record : snapshot.active_relations)
        BOOST_CHECK(record.kind == kind);
    for (const auto& record : snapshot.recent_events)
        BOOST_CHECK(record.kind == kind);
    return snapshot;
}

diag::RelationSnapshot QueryAttempt(diag::RelationKind kind, std::uint64_t local_attempt_id) {
    diag::QueryOptions opts;
    opts.kind_filter = kind;
    opts.local_attempt_id_filter = local_attempt_id;
    auto snapshot = diag::QueryRelations(opts);
    const auto deadline = Clock::now() + kWait;
    while (snapshot.partial && Clock::now() < deadline) {
        bbtco_sleep(1);
        snapshot = diag::QueryRelations(opts);
    }
    BOOST_REQUIRE(snapshot.status == diag::SwitchStatus::Ok);
    BOOST_REQUIRE(!snapshot.timed_out);
    BOOST_REQUIRE(!snapshot.partial);
    BOOST_REQUIRE(snapshot.generation != 0);
    for (const auto& record : snapshot.active_relations) {
        BOOST_CHECK(record.kind == kind);
        BOOST_TEST(record.local_attempt_id == local_attempt_id);
    }
    for (const auto& record : snapshot.recent_events) {
        BOOST_CHECK(record.kind == kind);
        BOOST_TEST(record.local_attempt_id == local_attempt_id);
    }
    return snapshot;
}

using StubNetHost = framework_test::NetworkHostStub;

std::shared_ptr<fw::CoApp> MakeTestApp() {
    auto options = fw::AppOptions{}
                       .SetAppLimits({64, 64, 64})
                       .SetShutdownBudget(2000ms)
                       .SetLifecycleBudget(2000ms);
    return fw::CoApp::Create(std::move(options), "diagnostics-test");
}

class SharedComponent final : public fw::CoComponent {
public:
    struct Options {};
    explicit SharedComponent(fw::detail::ConstructKey key, Options)
        : fw::CoComponent(key) {}

protected:
    ~SharedComponent() noexcept override = default;

private:
    friend class fw::detail::Registry;
};

class Borrower final : public fw::CoService<SharedComponent> {
public:
    static constexpr std::string_view kServiceName = "borrower";
    explicit Borrower(fw::detail::ConstructKey key) : fw::CoService<SharedComponent>(key) {}

protected:
    ~Borrower() noexcept override = default;

private:
    friend class fw::detail::Registry;
};

struct DispatchGate {
    co::sync::CoSignal release;
    co::sync::CoSignal settled;

    /* 同一邮箱串行释放两个请求的执行租约。 */
    unsigned settled_count{0};
    std::atomic_bool entered_before_deadline{false};
    std::atomic_bool released_by_signal{false};
};

class GatedService final : public fw::CoService<> {
public:
    static constexpr std::string_view kServiceName = "gated";
    explicit GatedService(fw::detail::ConstructKey key) : fw::CoService<>(key) {}

    fw::CoRpcResp Hold(fw::CoRpcReq) {
        const auto ctx = fw::CurrentRequestContext();
        if (ctx && ctx.value()->request_id == "queued-timeout")
            return fw::CoRpcResp::From(std::tuple<>{});
        gate->entered_before_deadline = ctx && Clock::now() < ctx.value()->deadline;
        gate->released_by_signal = gate->release.Wait({Clock::now() + kWait}) == co::WaitStatus::Completed;
        return fw::CoRpcResp::From(std::tuple<>{});
    }

    static constexpr auto kRpcMethods = fw::RpcMethods(
        fw::KeyedMethodAt<&GatedService::Hold, std::string>("hold"));
    std::shared_ptr<DispatchGate> gate = std::make_shared<DispatchGate>();

protected:
    ~GatedService() noexcept override = default;

private:
    friend class fw::detail::Registry;
};

struct AttemptGate {
    co::sync::CoSignal first_entered;
    co::sync::CoSignal first_release;
    co::sync::CoSignal second_entered;
    co::sync::CoSignal second_release;
    co::sync::CoSignal child_finished;
    std::atomic<unsigned> calls{0};
    std::atomic<unsigned> released_leases{0};
    std::atomic_bool child_submitted{false};
    std::atomic_bool child_context_invalid{false};
    std::atomic<std::uint64_t> child_coroutine_id{0};
    co::sync::CoSignal all_leases_released;
};

struct AttemptOutcome {
    std::atomic_bool done{false};
    std::atomic_bool ok{false};
    std::atomic<int> error_code{0};
    co::sync::CoSignal finished;
};

class AttemptService final : public fw::CoService<> {
public:
    static constexpr std::string_view kServiceName = "attempt-service";
    explicit AttemptService(fw::detail::ConstructKey key) : fw::CoService<>(key) {}

    fw::CoRpcResp Hold(fw::CoRpcReq) {
        auto state = gate;
        if (state->calls.fetch_add(1, std::memory_order_relaxed) == 0) {
            bool submitted = false;
            g_scheduler->RegistCoroutineTask([state] {
                state->child_coroutine_id.store(bbt::co::GetLocalCoroutineId());
                const auto ctx = fw::CurrentRequestContext();
                state->child_context_invalid.store(!ctx && ctx.error().code == fw::ErrorCode::InvalidContext);
                state->child_finished.Notify();
            },
                                             submitted);
            state->child_submitted.store(submitted);
            if (!submitted)
                state->child_finished.Notify();
            state->child_finished.Wait({Clock::now() + kWait});
            state->first_entered.Notify();
            state->first_release.Wait({Clock::now() + kWait});
        } else {
            state->second_entered.Notify();
            state->second_release.Wait({Clock::now() + kWait});
        }
        return fw::CoRpcResp::From(std::tuple<>{});
    }

    static constexpr auto kRpcMethods = fw::RpcMethods(
        fw::KeyedMethodAt<&AttemptService::Hold, std::string>("hold"));
    std::shared_ptr<AttemptGate> gate = std::make_shared<AttemptGate>();

protected:
    ~AttemptService() noexcept override = default;

private:
    friend class fw::detail::Registry;
};

}

BOOST_TEST_GLOBAL_FIXTURE(ColdStatusFixture);

BOOST_AUTO_TEST_CASE(diagnostics_cold_start) {
    BOOST_TEST(cold_status.compiled);
    BOOST_TEST(!cold_status.enabled);
    BOOST_TEST(cold_status.memory_used_bytes == 0u);
}

BOOST_AUTO_TEST_CASE(window_control_and_workspace_reuse) {
    const CaptureWindow cleanup;
    BOOST_CHECK(diag::Enable({0ms}) == diag::SwitchStatus::InvalidArgument);
    BOOST_CHECK(diag::Enable({-1ms}) == diag::SwitchStatus::InvalidArgument);
    BOOST_TEST(!diag::Status().enabled);

    BOOST_REQUIRE(diag::Enable({60s}) == diag::SwitchStatus::Ok);
    const auto first = diag::Status();
    BOOST_TEST(first.enabled);
    BOOST_REQUIRE_GT(first.window_deadline_ns, first.window_start_ns);
    const auto max_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(30s).count();
    BOOST_TEST(first.window_deadline_ns - first.window_start_ns <= static_cast<std::uint64_t>(max_ns));
    BOOST_TEST(first.memory_used_bytes > 0u);
    BOOST_TEST(first.memory_used_bytes <= kWorkspaceLimit);

    RunInManagedCoroutine([] {
        fw::RequestScope scope(MakeCtx("old-window"));
    });
    const auto recorded = QueryKind(diag::RelationKind::RequestScopeBinding);
    BOOST_REQUIRE_EQUAL(recorded.recent_events.size(), 1u);

    BOOST_CHECK(diag::Enable() == diag::SwitchStatus::Busy);
    BOOST_TEST(diag::Status().generation == first.generation);
    BOOST_REQUIRE(diag::Disable() == diag::SwitchStatus::Ok);
    const auto disabled = diag::QueryRelations();
    BOOST_CHECK(disabled.status == diag::SwitchStatus::Ok);
    BOOST_TEST(disabled.generation == 0u);
    BOOST_TEST(disabled.active_relations.empty());
    BOOST_TEST(disabled.recent_events.empty());
    BOOST_TEST(disabled.mailbox_hotspots.empty());

    auto generation = first.generation;
    for (int i = 0; i < 4; ++i) {
        BOOST_REQUIRE(diag::Enable() == diag::SwitchStatus::Ok);
        const auto enabled = diag::Status();
        BOOST_TEST(enabled.generation > generation);
        BOOST_TEST(enabled.memory_used_bytes <= kWorkspaceLimit);
        BOOST_TEST(enabled.memory_used_bytes == first.memory_used_bytes);
        generation = enabled.generation;
        BOOST_REQUIRE(diag::Disable() == diag::SwitchStatus::Ok);
        const auto stopped = diag::Status();
        BOOST_TEST(!stopped.enabled);
        BOOST_TEST(stopped.memory_used_bytes == first.memory_used_bytes);
    }
}

BOOST_AUTO_TEST_CASE(request_scope_parent_and_immediate_release) {
    const CaptureWindow cleanup;
    BOOST_REQUIRE(diag::Enable() == diag::SwitchStatus::Ok);
    RunInManagedCoroutine([] {
        constexpr auto kind = diag::RelationKind::RequestScopeBinding;
        {
            fw::RequestScope outer(MakeCtx("outer"));
            const auto before = QueryKind(kind);
            BOOST_REQUIRE_EQUAL(before.active_relations.size(), 1u);
            const auto outer_token = before.active_relations.front().binding_or_scope_token;
            BOOST_REQUIRE_NE(outer_token, 0u);
            {
                fw::RequestScope inner(MakeCtx("inner"));
                const auto nested = QueryKind(kind);
                BOOST_REQUIRE_EQUAL(nested.active_relations.size(), 2u);
                const auto child = std::find_if(nested.active_relations.begin(), nested.active_relations.end(),
                                                [](const auto& record) { return std::string_view(record.request_id) == "inner"; });
                BOOST_REQUIRE(child != nested.active_relations.end());
                BOOST_TEST(child->parent_token == outer_token);
            }
            const auto after_inner = QueryKind(kind);
            BOOST_REQUIRE_EQUAL(after_inner.active_relations.size(), 1u);
            BOOST_TEST(after_inner.active_relations.front().binding_or_scope_token == outer_token);
        }
        BOOST_TEST(QueryKind(kind).active_relations.empty());
    });
}

BOOST_AUTO_TEST_CASE(zero_quota_admits_no_samples) {
    const CaptureWindow cleanup;
    StartScheduler();
    BOOST_REQUIRE(diag::Enable({30s, 0}) == diag::SwitchStatus::Ok);
    auto mailbox = fw::ActorMailbox::Create(1);
    mailbox->SetDiagnosticIdentity("mailbox-service", 1, "actor");
    BOOST_REQUIRE(mailbox->TryEnqueue([] {}));
    BOOST_REQUIRE(WaitUntil([&] { return !mailbox->IsDraining(); }));

    const auto snapshot = QueryKind(diag::RelationKind::MailboxTask);
    BOOST_CHECK(snapshot.active_relations.empty() && snapshot.recent_events.empty() && snapshot.mailbox_hotspots.empty());
}

BOOST_AUTO_TEST_CASE(mailbox_backlog_keeps_peak_after_drain) {
    const CaptureWindow cleanup;
    StartScheduler();
    BOOST_REQUIRE(diag::Enable() == diag::SwitchStatus::Ok);
    auto mailbox = fw::ActorMailbox::Create(4);
    mailbox->SetDiagnosticIdentity("mailbox-service", 1, "actor");
    auto gate = std::make_shared<co::sync::CoSignal>();
    auto entered = std::make_shared<std::promise<void>>();
    auto started = entered->get_future();
    auto gate_status = std::make_shared<std::promise<co::WaitStatus>>();
    auto released = gate_status->get_future();
    const auto release_on_exit = boost::scope::make_scope_exit([gate]() noexcept { gate->Notify(); });
    BOOST_REQUIRE(mailbox->TryEnqueue([gate, entered, gate_status] {
        entered->set_value();
        gate_status->set_value(gate->Wait({Clock::now() + kWait}));
    }));
    BOOST_REQUIRE(started.wait_for(kWait) == std::future_status::ready);
    for (int i = 0; i < 3; ++i)
        BOOST_REQUIRE(mailbox->TryEnqueue([] {}));

    constexpr auto kind = diag::RelationKind::MailboxTask;
    const auto queued = QueryKind(kind);
    BOOST_REQUIRE_EQUAL(queued.active_relations.size(), 4u);
    BOOST_REQUIRE_EQUAL(queued.mailbox_hotspots.size(), 1u);
    const auto& hotspot = queued.mailbox_hotspots.front();
    BOOST_TEST(hotspot.service_name == "mailbox-service");
    BOOST_TEST(hotspot.actor_key == "actor");
    BOOST_TEST(hotspot.current_queued == 3u);
    BOOST_TEST(hotspot.peak_queued >= 3u);
    BOOST_TEST(hotspot.active_drain_coroutine_id != 0u);

    gate->Notify();
    BOOST_REQUIRE(WaitUntil([&] { return !mailbox->IsDraining(); }));
    BOOST_REQUIRE(released.wait_for(0ms) == std::future_status::ready);
    BOOST_CHECK(released.get() == co::WaitStatus::Completed);
    BOOST_TEST(mailbox->Stats().completed_total == 4u);
    const auto drained = QueryKind(kind);
    BOOST_TEST(drained.active_relations.empty());
    BOOST_REQUIRE_EQUAL(drained.mailbox_hotspots.size(), 1u);
    const auto& history = drained.mailbox_hotspots.front();
    BOOST_TEST(history.current_queued == 0u);
    BOOST_TEST(history.active_drain_coroutine_id == 0u);
    BOOST_TEST(history.peak_queued == hotspot.peak_queued);
}

BOOST_AUTO_TEST_CASE(component_reinstall_keeps_generations_distinct) {
    const CaptureWindow cleanup;
    BOOST_REQUIRE(diag::Enable() == diag::SwitchStatus::Ok);
    RunInManagedCoroutine([] {
        auto app = MakeTestApp();
        BOOST_REQUIRE(app);
        BOOST_REQUIRE(bbt_co_await app->CoInstallComponent<SharedComponent>("shared", {}));
        BOOST_REQUIRE(bbt_co_await app->CoInstallService<Borrower>(fw::ServiceOptions{}.SetMaxInflight(4)));
        BOOST_REQUIRE(bbt_co_await app->CoStart());
        const auto borrower = app->FindService("borrower");
        BOOST_REQUIRE(borrower);
        constexpr auto kind = diag::RelationKind::ComponentBorrow;

        const auto bind_shared = [&] {
            return bbt_co_await app->CoBindComponent<SharedComponent>(borrower.value(), "shared");
        };
        const auto first = bind_shared();
        BOOST_REQUIRE(first);
        std::uint64_t old_generation = 0;
        {
            const auto borrow = first.value().Borrow();
            BOOST_REQUIRE(borrow);
            const auto active = QueryKind(kind);
            BOOST_REQUIRE_EQUAL(active.active_relations.size(), 1u);
            const auto& relation = active.active_relations.front();
            BOOST_TEST(relation.shared_resource);
            old_generation = relation.entity_generation;
            BOOST_REQUIRE_NE(old_generation, 0u);
        }
        BOOST_TEST(QueryKind(kind).active_relations.empty());
        BOOST_REQUIRE(bbt_co_await app->CoUnbindComponent<SharedComponent>(borrower.value(), "shared"));
        BOOST_REQUIRE(bbt_co_await app->CoUninstallComponent<SharedComponent>("shared"));
        BOOST_REQUIRE(bbt_co_await app->CoInstallComponent<SharedComponent>("shared", {}));
        auto reinstalled = app->FindComponent<SharedComponent>("shared");
        BOOST_REQUIRE(reinstalled);
        BOOST_REQUIRE(bbt_co_await app->CoStartObject(reinstalled.value()));
        const auto second = bind_shared();
        BOOST_REQUIRE(second);
        {
            const auto borrow = second.value().Borrow();
            BOOST_REQUIRE(borrow);
            const auto unfiltered = QueryKind(kind);
            BOOST_REQUIRE_EQUAL(unfiltered.active_relations.size(), 1u);
            const auto new_generation = unfiltered.active_relations.front().entity_generation;
            BOOST_CHECK_GT(new_generation, old_generation);
            BOOST_REQUIRE_EQUAL(unfiltered.recent_events.size(), 1u);
            BOOST_TEST(unfiltered.recent_events.front().entity_generation == old_generation);

            diag::QueryOptions opts;
            opts.kind_filter = kind;
            opts.entity_generation_filter = new_generation;
            const auto filtered = diag::QueryRelations(opts);
            BOOST_CHECK(filtered.status == diag::SwitchStatus::Ok);
            BOOST_REQUIRE(!filtered.timed_out);
            BOOST_REQUIRE_EQUAL(filtered.active_relations.size(), 1u);
            BOOST_TEST(filtered.active_relations.front().entity_generation == new_generation);
            BOOST_TEST(filtered.recent_events.empty());
        }
        BOOST_REQUIRE(bbt_co_await app->CoStop());
    });
}

BOOST_AUTO_TEST_CASE(actor_dispatch_timeout_keeps_running_relation_until_exit) {
    const CaptureWindow cleanup;
    BOOST_REQUIRE(diag::Enable() == diag::SwitchStatus::Ok);
    RunInManagedCoroutine([] {
        auto app = MakeTestApp();
        BOOST_REQUIRE(app);
        const auto options = fw::ServiceOptions{}.SetExecution(fw::ExecutionPolicy::SerialByKey)
                                 .SetMaxInflight(4).SetMaxSerialKeys(4).SetSerialQueueCapacity(4);
        BOOST_REQUIRE(bbt_co_await app->CoInstallService<GatedService>(options));
        auto registry = fw::RegistryForTest(*app);
        std::shared_ptr<void> owner;
        std::uint64_t service_generation = 0;
        {
            std::lock_guard lock(registry->Mutex());
            const auto* entry = registry->FindByTypeNameLocked(fw::ObjectKind::Service, GatedService::kServiceName);
            BOOST_REQUIRE(entry != nullptr);
            owner = entry->object;
            service_generation = entry->generation;
        }
        auto* service = static_cast<GatedService*>(owner.get());
        auto gate = service->gate;
        const auto release_on_exit = boost::scope::make_scope_exit([gate]() noexcept { gate->release.Notify(); });
        auto description = std::make_shared<const fw::InboundDispatcher::ServiceDescription>(
            fw::InboundDispatcher::ServiceDescription{
                options, std::make_shared<const fw::RpcMethodTable>(fw::BuildMethodTable<GatedService>()), {}});
        fw::InboundDispatcher::ServiceTarget target{};
        target.instance = service;
        target.service_generation = service_generation;

        /**
         * 用执行租约的退出点确认关系已收口，并让超时后的任务继续持有受管实例。
         */
        target.lease_release = [owner, gate] {
            if (++gate->settled_count == 2)
                gate->settled.Notify();
        };
        std::map<std::string, fw::InboundDispatcher::ServiceBinding> services;
        services.emplace(GatedService::kServiceName, fw::InboundDispatcher::ServiceBinding{std::move(description), std::move(target)});
        fw::InboundDispatcher dispatcher(std::move(services));

        const auto payload = fw::CoRpcReq::From(std::tuple{std::string("actor")});
        BOOST_REQUIRE(payload);
        inf::rpc::Request request;
        request.SetService(std::string(GatedService::kServiceName)).SetMethod("hold")
            .SetRequestId("timed-out").SetRequestSchema(std::string(fw::kCoRpcPositionalSchema))
            .SetResponseSchema(std::string(fw::kCoRpcPositionalSchema))
            .SetReply(inf::rpc::ReplyMode::Required).SetTraffic(inf::rpc::TrafficClass::Actor)
            .SetPayload(payload.value().payload());
        inf::rpc::RequestContext incoming;
        incoming.deadline = Clock::now() + 1s;
        inf::rpc::detail::RequestContextAccess::Set(request, std::move(incoming));

        const auto result = dispatcher.Dispatch(request);
        constexpr auto kind = diag::RelationKind::InboundDispatch;
        const auto timed_out = QueryKind(kind);

        BOOST_REQUIRE(!result);
        BOOST_CHECK(result.error().code == fw::ErrorCode::TimedOut);
        BOOST_REQUIRE_EQUAL(timed_out.active_relations.size(), 1u);
        const auto& running = timed_out.active_relations.front();
        BOOST_TEST(std::string_view(running.request_id) == "timed-out");
        BOOST_TEST(running.exec_coroutine_id != 0u);
        BOOST_TEST(running.dispatch_exited);
        BOOST_CHECK(running.phase == diag::RelationPhase::DispatchExitedExecuting);

        request.SetRequestId("queued-timeout");
        inf::rpc::RequestContext queued_incoming;
        queued_incoming.deadline = Clock::now() + 200ms;
        inf::rpc::detail::RequestContextAccess::Set(request, std::move(queued_incoming));
        const auto queued_result = dispatcher.Dispatch(request);
        BOOST_REQUIRE(!queued_result);
        BOOST_REQUIRE(queued_result.error().code == fw::ErrorCode::TimedOut);
        const auto queued_snapshot = QueryKind(kind);
        const auto queued = std::find_if(queued_snapshot.active_relations.begin(), queued_snapshot.active_relations.end(),
                                         [](const auto& record) { return std::string_view(record.request_id) == "queued-timeout"; });
        BOOST_REQUIRE(queued != queued_snapshot.active_relations.end());
        BOOST_CHECK(queued->phase == diag::RelationPhase::Queued && queued->dispatch_exited);

        gate->release.Notify();
        BOOST_REQUIRE(gate->settled.Wait({Clock::now() + kWait}) == co::WaitStatus::Completed);
        BOOST_TEST(gate->entered_before_deadline.load());
        BOOST_TEST(gate->released_by_signal.load());

        /* 租约释放后邮箱仍可能写入同一分片；等完整快照，不重试关系断言。 */
        auto settled = QueryKind(kind);
        const auto deadline = Clock::now() + kWait;
        while (settled.partial && Clock::now() < deadline) {
            bbtco_sleep(1);
            settled = QueryKind(kind);
        }
        BOOST_REQUIRE(!settled.partial);
        BOOST_TEST(settled.active_relations.empty());
        BOOST_REQUIRE_EQUAL(settled.recent_events.size(), 2u);
        const auto finished = std::find_if(settled.recent_events.begin(), settled.recent_events.end(),
                                           [&](const auto& record) { return record.record_gen == running.record_gen; });
        BOOST_REQUIRE(finished != settled.recent_events.end());
        BOOST_CHECK(finished->phase == diag::RelationPhase::Completed);
    });
}

BOOST_AUTO_TEST_CASE(dispatch_local_attempt_id_and_actor_serial_child_scope) {
    const CaptureWindow cleanup;
    BOOST_REQUIRE(diag::Enable() == diag::SwitchStatus::Ok);
    RunInManagedCoroutine([] {
        auto app = MakeTestApp();
        BOOST_REQUIRE(app);
        const auto options = fw::ServiceOptions{}.SetExecution(fw::ExecutionPolicy::SerialByKey)
                                 .SetMaxInflight(4).SetMaxSerialKeys(4).SetSerialQueueCapacity(4);
        BOOST_REQUIRE(bbt_co_await app->CoInstallService<AttemptService>(options));
        auto registry = fw::RegistryForTest(*app);
        std::shared_ptr<void> owner;
        std::uint64_t service_generation = 0;
        {
            std::lock_guard lock(registry->Mutex());
            const auto* entry = registry->FindByTypeNameLocked(fw::ObjectKind::Service, AttemptService::kServiceName);
            BOOST_REQUIRE(entry != nullptr);
            owner = entry->object;
            service_generation = entry->generation;
        }
        auto* service = static_cast<AttemptService*>(owner.get());
        auto gate = service->gate;
        const auto release_on_exit = boost::scope::make_scope_exit([gate]() noexcept {
            gate->first_release.Notify();
            gate->second_release.Notify();
            gate->child_finished.Notify();
        });
        auto description = std::make_shared<const fw::InboundDispatcher::ServiceDescription>(
            fw::InboundDispatcher::ServiceDescription{
                options, std::make_shared<const fw::RpcMethodTable>(fw::BuildMethodTable<AttemptService>()), {}});
        fw::InboundDispatcher::ServiceTarget target{};
        target.instance = service;
        target.service_generation = service_generation;
        target.lease_release = [owner, gate] {
            if (gate->released_leases.fetch_add(1, std::memory_order_relaxed) + 1 == 2)
                gate->all_leases_released.Notify();
        };
        std::map<std::string, fw::InboundDispatcher::ServiceBinding> services;
        services.emplace(AttemptService::kServiceName, fw::InboundDispatcher::ServiceBinding{std::move(description), std::move(target)});
        auto dispatcher = std::make_shared<fw::InboundDispatcher>(std::move(services));

        const auto payload = fw::CoRpcReq::From(std::tuple{std::string("actor")});
        BOOST_REQUIRE(payload);
        auto request = std::make_shared<inf::rpc::Request>();
        request->SetService(std::string(AttemptService::kServiceName)).SetMethod("hold")
            .SetRequestId("same-wire-id").SetRequestSchema(std::string(fw::kCoRpcPositionalSchema))
            .SetResponseSchema(std::string(fw::kCoRpcPositionalSchema))
            .SetReply(inf::rpc::ReplyMode::Required).SetTraffic(inf::rpc::TrafficClass::Actor)
            .SetPayload(payload.value().payload());
        inf::rpc::RequestContext incoming;
        incoming.deadline = Clock::now() + 2 * kWait;
        inf::rpc::detail::RequestContextAccess::Set(*request, std::move(incoming));

        constexpr std::uint64_t kFirstAttempt = 41;
        constexpr std::uint64_t kSecondAttempt = 42;
        constexpr std::string_view kWireId = "same-wire-id";
        auto first_outcome = std::make_shared<AttemptOutcome>();
        auto second_outcome = std::make_shared<AttemptOutcome>();
        const auto launch = [dispatcher, request](std::uint64_t local_attempt_id,
                                                   const std::shared_ptr<AttemptOutcome>& outcome) {
            bool submitted = false;
            g_scheduler->RegistCoroutineTask([dispatcher, request, local_attempt_id, outcome] {
                const auto result = dispatcher->Dispatch(*request, {}, local_attempt_id);
                if (result)
                    outcome->ok.store(true);
                else
                    outcome->error_code.store(static_cast<int>(result.error().code));
                outcome->done.store(true);
                outcome->finished.Notify();
            }, submitted);
            BOOST_REQUIRE(submitted);
        };
        launch(kFirstAttempt, first_outcome);
        BOOST_REQUIRE(gate->first_entered.Wait({Clock::now() + kWait}) == co::WaitStatus::Completed);
        launch(kSecondAttempt, second_outcome);

        constexpr auto dispatch_kind = diag::RelationKind::InboundDispatch;
        const auto wait_for_second_queued = [&] {
            const auto deadline = Clock::now() + kWait;
            while (Clock::now() < deadline) {
                diag::QueryOptions opts;
                opts.kind_filter = dispatch_kind;
                opts.local_attempt_id_filter = kSecondAttempt;
                const auto snapshot = diag::QueryRelations(opts);
                if (snapshot.status == diag::SwitchStatus::Ok && !snapshot.timed_out && !snapshot.partial &&
                    snapshot.active_relations.size() == 1 &&
                    snapshot.active_relations.front().phase == diag::RelationPhase::Queued)
                    return true;
                bbtco_sleep(1);
            }
            return false;
        };
        BOOST_REQUIRE(wait_for_second_queued());

        const auto first_dispatch = QueryAttempt(dispatch_kind, kFirstAttempt);
        BOOST_REQUIRE_EQUAL(first_dispatch.active_relations.size(), 1u);
        const auto& first_dispatch_record = first_dispatch.active_relations.front();
        BOOST_CHECK(first_dispatch_record.phase == diag::RelationPhase::Executing);
        BOOST_TEST(first_dispatch_record.local_attempt_id == kFirstAttempt);
        BOOST_TEST(std::string_view(first_dispatch_record.request_id) == kWireId);
        BOOST_TEST(std::string_view(first_dispatch_record.entity_id) == AttemptService::kServiceName);
        BOOST_TEST(first_dispatch_record.entity_generation == service_generation);
        BOOST_TEST(std::string_view(first_dispatch_record.actor_key) == "actor");
        BOOST_TEST(first_dispatch_record.dispatch_coroutine_id != 0u);
        BOOST_TEST(first_dispatch_record.exec_coroutine_id != 0u);
        BOOST_TEST(first_dispatch_record.exec_coroutine_id != first_dispatch_record.dispatch_coroutine_id);

        constexpr auto scope_kind = diag::RelationKind::RequestScopeBinding;
        const auto first_scope = QueryAttempt(scope_kind, kFirstAttempt);
        BOOST_REQUIRE_EQUAL(first_scope.active_relations.size(), 1u);
        const auto& first_scope_record = first_scope.active_relations.front();
        BOOST_TEST(first_scope_record.local_attempt_id == kFirstAttempt);
        BOOST_TEST(std::string_view(first_scope_record.request_id) == kWireId);
        BOOST_TEST(std::string_view(first_scope_record.entity_id) == AttemptService::kServiceName);
        BOOST_TEST(first_scope_record.entity_generation == service_generation);
        BOOST_TEST(std::string_view(first_scope_record.actor_key) == "actor");
        BOOST_TEST(first_scope_record.exec_coroutine_id == first_dispatch_record.exec_coroutine_id);
        BOOST_TEST(first_scope_record.binding_or_scope_token != 0u);
        const auto first_scope_token = first_scope_record.binding_or_scope_token;

        const auto second_dispatch = QueryAttempt(dispatch_kind, kSecondAttempt);
        BOOST_REQUIRE_EQUAL(second_dispatch.active_relations.size(), 1u);
        const auto& second_dispatch_queued = second_dispatch.active_relations.front();
        BOOST_CHECK(second_dispatch_queued.phase == diag::RelationPhase::Queued);
        BOOST_TEST(second_dispatch_queued.local_attempt_id == kSecondAttempt);
        BOOST_TEST(std::string_view(second_dispatch_queued.request_id) == kWireId);
        BOOST_TEST(std::string_view(second_dispatch_queued.entity_id) == AttemptService::kServiceName);
        BOOST_TEST(second_dispatch_queued.entity_generation == service_generation);
        BOOST_TEST(std::string_view(second_dispatch_queued.actor_key) == "actor");

        const auto second_scope_queued = QueryAttempt(scope_kind, kSecondAttempt);
        BOOST_CHECK(second_scope_queued.active_relations.empty());
        BOOST_CHECK(second_scope_queued.recent_events.empty());

        diag::QueryOptions all_dispatches_opts;
        all_dispatches_opts.kind_filter = dispatch_kind;
        const auto all_dispatches = diag::QueryRelations(all_dispatches_opts);
        BOOST_REQUIRE(all_dispatches.status == diag::SwitchStatus::Ok);
        BOOST_REQUIRE(!all_dispatches.timed_out);
        BOOST_REQUIRE(!all_dispatches.partial);
        BOOST_REQUIRE_EQUAL(all_dispatches.active_relations.size(), 2u);
        for (const auto& record : all_dispatches.active_relations) {
            BOOST_TEST(std::string_view(record.request_id) == kWireId);
            BOOST_CHECK(record.local_attempt_id == kFirstAttempt || record.local_attempt_id == kSecondAttempt);
        }

        BOOST_TEST(gate->child_submitted.load());
        BOOST_TEST(gate->child_context_invalid.load());
        const auto child_co_id = gate->child_coroutine_id.load();
        BOOST_TEST(child_co_id != 0u);
        BOOST_TEST(child_co_id != first_dispatch_record.exec_coroutine_id);
        BOOST_TEST(child_co_id != first_dispatch_record.dispatch_coroutine_id);
        BOOST_TEST(child_co_id != first_scope_record.exec_coroutine_id);
        diag::QueryOptions child_opts;
        child_opts.coroutine_id_filter = child_co_id;
        const auto child_relations = diag::QueryRelations(child_opts);
        BOOST_REQUIRE(child_relations.status == diag::SwitchStatus::Ok);
        BOOST_REQUIRE(!child_relations.timed_out);
        BOOST_REQUIRE(!child_relations.partial);
        BOOST_CHECK(child_relations.active_relations.empty());
        BOOST_CHECK(child_relations.recent_events.empty());
        BOOST_TEST(first_scope_token != 0u);

        bbtco_sleep(1);
        gate->first_release.Notify();
        BOOST_REQUIRE(gate->second_entered.Wait({Clock::now() + kWait}) == co::WaitStatus::Completed);

        const auto second_dispatch_exec = QueryAttempt(dispatch_kind, kSecondAttempt);
        BOOST_REQUIRE_EQUAL(second_dispatch_exec.active_relations.size(), 1u);
        const auto& second_dispatch_record = second_dispatch_exec.active_relations.front();
        BOOST_CHECK(second_dispatch_record.phase == diag::RelationPhase::Executing);
        BOOST_TEST(second_dispatch_record.local_attempt_id == kSecondAttempt);
        BOOST_TEST(second_dispatch_record.queue_wait_ns > 0u);
        BOOST_TEST(std::string_view(second_dispatch_record.request_id) == kWireId);
        BOOST_TEST(std::string_view(second_dispatch_record.entity_id) == AttemptService::kServiceName);
        BOOST_TEST(second_dispatch_record.entity_generation == service_generation);
        BOOST_TEST(std::string_view(second_dispatch_record.actor_key) == "actor");

        const auto second_scope_exec = QueryAttempt(scope_kind, kSecondAttempt);
        BOOST_REQUIRE_EQUAL(second_scope_exec.active_relations.size(), 1u);
        const auto& second_scope_record = second_scope_exec.active_relations.front();
        BOOST_TEST(second_scope_record.local_attempt_id == kSecondAttempt);
        BOOST_TEST(second_scope_record.exec_coroutine_id == second_dispatch_record.exec_coroutine_id);
        BOOST_TEST(second_scope_record.binding_or_scope_token != 0u);
        BOOST_TEST(second_scope_record.binding_or_scope_token != first_scope_token);
        BOOST_TEST(std::string_view(second_scope_record.request_id) == kWireId);
        BOOST_TEST(std::string_view(second_scope_record.entity_id) == AttemptService::kServiceName);
        BOOST_TEST(second_scope_record.entity_generation == service_generation);
        BOOST_TEST(std::string_view(second_scope_record.actor_key) == "actor");

        gate->second_release.Notify();
        BOOST_REQUIRE(second_outcome->finished.Wait({Clock::now() + kWait}) == co::WaitStatus::Completed);
        BOOST_REQUIRE(first_outcome->finished.Wait({Clock::now() + kWait}) == co::WaitStatus::Completed);
        BOOST_REQUIRE(first_outcome->done.load());
        BOOST_REQUIRE(second_outcome->done.load());
        BOOST_TEST(first_outcome->ok.load());
        BOOST_TEST(second_outcome->ok.load());
        BOOST_REQUIRE(gate->all_leases_released.Wait({Clock::now() + kWait}) == co::WaitStatus::Completed);

        const auto completed_first_scope = QueryAttempt(scope_kind, kFirstAttempt);
        BOOST_CHECK(completed_first_scope.active_relations.empty());
        BOOST_REQUIRE_EQUAL(completed_first_scope.recent_events.size(), 1u);
        BOOST_TEST(completed_first_scope.recent_events.front().local_attempt_id == kFirstAttempt);
        BOOST_TEST(completed_first_scope.recent_events.front().binding_or_scope_token == first_scope_token);
        BOOST_CHECK(completed_first_scope.recent_events.front().phase == diag::RelationPhase::Released);

        const auto completed_second_scope = QueryAttempt(scope_kind, kSecondAttempt);
        BOOST_CHECK(completed_second_scope.active_relations.empty());
        BOOST_REQUIRE_EQUAL(completed_second_scope.recent_events.size(), 1u);
        BOOST_TEST(completed_second_scope.recent_events.front().local_attempt_id == kSecondAttempt);
        BOOST_TEST(completed_second_scope.recent_events.front().binding_or_scope_token ==
                   second_scope_record.binding_or_scope_token);
        BOOST_CHECK(completed_second_scope.recent_events.front().phase == diag::RelationPhase::Released);
    });
}

BOOST_AUTO_TEST_CASE(query_caps_total_items) {
    const CaptureWindow cleanup;
    BOOST_REQUIRE(diag::Enable() == diag::SwitchStatus::Ok);
    const auto previous_drops = diag::Status().dropped_total;
    RunInManagedCoroutine([previous_drops] {
        const auto ctx = MakeCtx("bounded-query");
        for (int i = 0; i < 120; ++i) {
            fw::RequestScope scope(ctx);
        }
        fw::RequestScope active(ctx);
        diag::QueryOptions opts;
        opts.max_items = 500;
        opts.timeout = 100ms;
        const auto snapshot = diag::QueryRelations(opts);
        BOOST_CHECK(snapshot.status == diag::SwitchStatus::Ok);
        BOOST_REQUIRE(!snapshot.timed_out);
        BOOST_TEST(snapshot.generation != 0u);
        BOOST_TEST(snapshot.dropped_total == previous_drops);
        BOOST_TEST(snapshot.partial);
        BOOST_TEST(snapshot.active_relations.size() == 1u);
        BOOST_TEST(snapshot.active_relations.size() + snapshot.recent_events.size() +
                       snapshot.mailbox_hotspots.size() ==
                   100u);
    });
}

#endif
