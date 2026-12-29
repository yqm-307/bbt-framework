/**
 * @file Test_framework_diag_correlator.cc
 * @brief 验证跨层诊断的值快照关联、编译缺口和实时查询。
 */

#define BOOST_TEST_MODULE framework.diag_correlator
#include <boost/test/included/unit_test.hpp>

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <optional>

#include <bbt/framework/ext/DiagnosticCorrelator.hpp>

#if defined(BBT_FRAMEWORK_ENABLE_DIAGNOSTICS) && \
    (!defined(BBT_COROUTINE_ENABLE_DIAGNOSTICS) || !defined(BBT_INFRA_ENABLE_DIAGNOSTICS))
#include <chrono>
#include <future>
#include <memory>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/framework/internal/RequestScope.hpp>
#endif

namespace {

namespace corr = bbt::framework::ext::diagnostics;
namespace co_diag = bbt::co::diagnostics;
namespace infra_diag = bbt::infra::diagnostics;
namespace fw_diag = bbt::framework::diagnostics;

void CheckLayer(const corr::CorrelatedReport& report, corr::Layer layer, bool compiled, bool enabled,
                std::optional<corr::LayerGapReason> gap = {}) {
    const auto info = std::find_if(report.layers.begin(), report.layers.end(),
                                   [layer](const auto& item) { return item.layer == layer; });
    BOOST_REQUIRE(info != report.layers.end());
    BOOST_TEST(info->compiled == compiled);
    BOOST_TEST(info->enabled == enabled);
    BOOST_CHECK(info->gap_reason == gap);
    BOOST_TEST(std::count(report.missing_layers.begin(), report.missing_layers.end(), layer) == (gap ? 1 : 0));
}

corr::LayerSnapshots Snapshots() {
    corr::LayerSnapshots snapshots;
    const auto ready = [](auto& control) {
        control.compiled = true;
        control.enabled = true;
        control.generation = 1;
    };
    ready(snapshots.coroutine_status);
    ready(snapshots.infra_status);
    ready(snapshots.framework_status);
    snapshots.coroutine_waits.status = co_diag::SwitchStatus::Ok;
    snapshots.coroutine_waits.generation = 1;
    snapshots.coroutine_waits.snapshot_ns = 90;
    snapshots.coroutine_analysis.status = co_diag::SwitchStatus::Ok;
    snapshots.coroutine_analysis.generation = 1;
    snapshots.infra_relations.status = infra_diag::SwitchStatus::Ok;
    snapshots.infra_relations.generation = 1;
    snapshots.infra_relations.snapshot_ns = 90;
    snapshots.framework_relations.status = fw_diag::SwitchStatus::Ok;
    snapshots.framework_relations.generation = 1;
    snapshots.framework_relations.snapshot_ns = 90;
    return snapshots;
}

fw_diag::RelationRecord Scope(std::uint64_t attempt, std::uint64_t coroutine, const char* service) {
    fw_diag::RelationRecord record;
    record.kind = fw_diag::RelationKind::RequestScopeBinding;
    record.generation = 1;
    record.entity_generation = 2;
    record.record_gen = attempt;
    record.local_attempt_id = attempt;
    record.exec_coroutine_id = coroutine;
    record.binding_or_scope_token = attempt + 100;
    record.start_ns = 20;
    record.updated_ns = 40;
    std::strcpy(record.entity_id, service);
    std::strcpy(record.request_id, "same-wire-id");
    return record;
}

co_diag::ActiveWaitRecord Wait(std::uint64_t coroutine, std::uint64_t start_ns) {
    co_diag::ActiveWaitRecord record;
    record.generation = 1;
    record.wait_gen = coroutine;
    record.coroutine_id = coroutine;
    record.resource_kind = co_diag::WaitResourceKind::CoMutex;
    record.resource_id = 81;
    record.resource_gen = 1;
    record.start_ns = start_ns;
    return record;
}

infra_diag::RelationRecord Borrow(std::uint64_t coroutine, infra_diag::RelationPhase phase, std::uint64_t record_gen) {
    infra_diag::RelationRecord record;
    record.generation = 1;
    record.record_gen = record_gen;
    record.kind = infra_diag::RelationKind::HttpPoolBorrow;
    record.resource_id = 91;
    record.resource_gen = 3;
    record.coroutine_id = coroutine;
    record.phase = phase;
    record.shared_resource = true;
    record.start_ns = 30;
    record.updated_ns = 35;
    return record;
}

#ifdef BBT_COROUTINE_ENABLE_DIAGNOSTICS
constexpr bool kCoroutineCompiled = true;
#else
constexpr bool kCoroutineCompiled = false;
#endif
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
constexpr bool kInfraCompiled = true;
#else
constexpr bool kInfraCompiled = false;
#endif
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
constexpr bool kFrameworkCompiled = true;
#else
constexpr bool kFrameworkCompiled = false;
#endif

}

BOOST_AUTO_TEST_CASE(query_reports_exact_compile_time_gaps) {
    const auto report = corr::QueryCorrelated();
    const auto check = [&](corr::Layer layer, bool compiled) {
        CheckLayer(report, layer, compiled, false,
                   compiled ? corr::LayerGapReason::Disabled : corr::LayerGapReason::NotCompiled);
    };
    BOOST_REQUIRE_EQUAL(report.layers.size(), 3u);
    check(corr::Layer::Coroutine, kCoroutineCompiled);
    check(corr::Layer::Infra, kInfraCompiled);
    check(corr::Layer::Framework, kFrameworkCompiled);
    BOOST_TEST(report.missing_layers.size() == 3u);
    BOOST_TEST(report.partial);
    BOOST_TEST(report.attempts.empty());
}

#if defined(BBT_FRAMEWORK_ENABLE_DIAGNOSTICS) && \
    (!defined(BBT_COROUTINE_ENABLE_DIAGNOSTICS) || !defined(BBT_INFRA_ENABLE_DIAGNOSTICS))

BOOST_AUTO_TEST_CASE(query_preserves_live_framework_evidence_with_uncompiled_layers) {
    using namespace std::chrono_literals;
    struct Window {
        ~Window() {
            fw_diag::Disable();
            infra_diag::Disable();
            co_diag::Disable();
        }
    };
    const Window window;
    if (!g_scheduler->IsInitialized()) {
        g_bbt_coroutine_config->m_cfg_static_thread_num = 2;
        g_bbt_coroutine_config->m_cfg_stack_size = 256 * 1024;
        g_scheduler->Start();
    }
    BOOST_REQUIRE(fw_diag::Enable() == fw_diag::SwitchStatus::Ok);
    if (kCoroutineCompiled)
        BOOST_REQUIRE(co_diag::Enable() == co_diag::SwitchStatus::Ok);
    if (kInfraCompiled)
        BOOST_REQUIRE(infra_diag::Enable() == infra_diag::SwitchStatus::Ok);
    auto result = std::make_shared<std::promise<corr::CorrelatedReport>>();
    auto completed = result->get_future();
    bool submitted = false;
    g_scheduler->RegistCoroutineTask([result] {
        auto ctx = std::make_shared<bbt::framework::RequestContext>();
        ctx->request_id = "mixed-wire-id";
        const bbt::framework::RequestScope scope(ctx, {"mixed-service", 7, 41});
        corr::CorrelateQuery query;
        query.local_attempt_id = 41;
        result->set_value(corr::QueryCorrelated(query));
    },
                                     submitted);
    BOOST_REQUIRE(submitted);
    BOOST_REQUIRE(completed.wait_for(5s) == std::future_status::ready);
    const auto report = completed.get();
    CheckLayer(report, corr::Layer::Framework, true, true);
    const auto check = [&](corr::Layer layer, bool compiled) {
        if (compiled)
            CheckLayer(report, layer, true, true);
        else
            CheckLayer(report, layer, false, false, corr::LayerGapReason::NotCompiled);
    };
    check(corr::Layer::Coroutine, kCoroutineCompiled);
    check(corr::Layer::Infra, kInfraCompiled);
    BOOST_TEST(report.partial);
    BOOST_REQUIRE_EQUAL(report.attempts.size(), 1u);
    const auto& attempt = report.attempts.front();
    BOOST_REQUIRE(attempt.scope_binding.has_value());
    BOOST_TEST(attempt.local_attempt_id == 41u);
    BOOST_TEST(attempt.scope_token != 0u);
    BOOST_TEST(attempt.handler_coroutine_id != 0u);
    BOOST_TEST(attempt.service_name == "mixed-service");
    BOOST_TEST(attempt.service_generation == 7u);
    BOOST_TEST(attempt.request_id == "mixed-wire-id");
    BOOST_TEST(!attempt.business_scope_exited);
}

#endif

BOOST_AUTO_TEST_CASE(offline_late_reply_does_not_inherit_a_later_wait_on_reused_coroutine) {
    auto snapshots = Snapshots();
    auto scope = Scope(41, 51, "finished-service");
    scope.phase = fw_diag::RelationPhase::Released;
    snapshots.framework_relations.recent_events.push_back(scope);
    auto& reply = snapshots.infra_relations.active_relations.emplace_back();
    reply.generation = 1;
    reply.kind = infra_diag::RelationKind::RpcInboundAttempt;
    reply.phase = infra_diag::RelationPhase::Replying;
    reply.local_attempt_id = 41;
    reply.start_ns = 10;
    reply.updated_ns = 60;
    snapshots.coroutine_waits.active_waits.push_back(Wait(51, 50));

    const auto report = corr::CorrelateSnapshots(snapshots);
    BOOST_TEST(!report.partial);
    BOOST_REQUIRE_EQUAL(report.attempts.size(), 1u);
    const auto& attempt = report.attempts.front();
    BOOST_TEST(attempt.local_attempt_id == 41u);
    BOOST_REQUIRE(attempt.infra_attempt.has_value());
    BOOST_CHECK(attempt.infra_attempt->phase == infra_diag::RelationPhase::Replying);
    BOOST_REQUIRE(attempt.scope_binding.has_value());
    BOOST_TEST(attempt.business_scope_exited);
    BOOST_TEST(attempt.handler_coroutine_id == 51u);
    BOOST_TEST(attempt.active_waits.empty());
    BOOST_REQUIRE_EQUAL(report.reverse_attributions.size(), 1u);
    BOOST_TEST(!report.reverse_attributions.front().attributed);
}

BOOST_AUTO_TEST_CASE(offline_non_overlapping_attempt_id_does_not_join_stale_scope) {
    auto snapshots = Snapshots();
    auto scope = Scope(41, 51, "stale-service");
    scope.phase = fw_diag::RelationPhase::Released;
    scope.start_ns = 20;
    scope.updated_ns = 40;
    snapshots.framework_relations.recent_events.push_back(scope);
    auto& reply = snapshots.infra_relations.active_relations.emplace_back();
    reply.generation = 1;
    reply.kind = infra_diag::RelationKind::RpcInboundAttempt;
    reply.phase = infra_diag::RelationPhase::Replying;
    reply.local_attempt_id = 41;
    reply.start_ns = 60;
    reply.updated_ns = 90;

    const auto report = corr::CorrelateSnapshots(snapshots);
    BOOST_TEST(!report.partial);
    BOOST_REQUIRE_EQUAL(report.attempts.size(), 1u);
    const auto& attempt = report.attempts.front();
    BOOST_TEST(attempt.local_attempt_id == 41u);
    BOOST_REQUIRE(attempt.infra_attempt.has_value());
    BOOST_TEST(!attempt.scope_binding.has_value());
    BOOST_TEST(!attempt.dispatch.has_value());
    BOOST_TEST(attempt.handler_coroutine_id == 0u);
    BOOST_TEST(!attempt.business_scope_exited);
}

BOOST_AUTO_TEST_CASE(offline_child_wait_without_binding_is_unattributed) {
    auto snapshots = Snapshots();
    const auto parent = Scope(41, 51, "parent-service");
    snapshots.framework_relations.active_relations.push_back(parent);
    snapshots.coroutine_waits.active_waits = {Wait(51, 30), Wait(52, 35)};

    const auto report = corr::CorrelateSnapshots(snapshots);
    BOOST_TEST(!report.partial);
    BOOST_REQUIRE_EQUAL(report.attempts.size(), 1u);
    BOOST_REQUIRE_EQUAL(report.attempts.front().active_waits.size(), 1u);
    BOOST_TEST(report.attempts.front().active_waits.front().coroutine_id == 51u);
    BOOST_REQUIRE_EQUAL(report.reverse_attributions.size(), 2u);
    const auto parent_attr = std::find_if(report.reverse_attributions.begin(), report.reverse_attributions.end(),
                                          [](const auto& attr) { return attr.coroutine_id == 51; });
    BOOST_REQUIRE(parent_attr != report.reverse_attributions.end());
    BOOST_TEST(parent_attr->attributed);
    BOOST_TEST(parent_attr->scope_token == parent.binding_or_scope_token);
    const auto child = std::find_if(report.reverse_attributions.begin(), report.reverse_attributions.end(),
                                    [](const auto& attr) { return attr.coroutine_id == 52; });
    BOOST_REQUIRE(child != report.reverse_attributions.end());
    BOOST_TEST(!child->attributed);
    BOOST_TEST(child->local_attempt_id == 0u);
    BOOST_TEST(child->scope_token == 0u);
    BOOST_TEST(child->parent_scope_token == 0u);
    BOOST_REQUIRE_EQUAL(child->active_waits.size(), 1u);
    BOOST_TEST(child->active_waits.front().coroutine_id == 52u);
}

BOOST_AUTO_TEST_CASE(offline_layer_gaps_preserve_usable_correlations) {
    for (const auto gap : {corr::LayerGapReason::NotCompiled, corr::LayerGapReason::Disabled,
                           corr::LayerGapReason::Busy, corr::LayerGapReason::TimedOut}) {
        auto snapshots = Snapshots();
        const bool compiled = gap != corr::LayerGapReason::NotCompiled;
        const bool enabled = compiled && gap != corr::LayerGapReason::Disabled;
        snapshots.infra_status.compiled = compiled;
        snapshots.infra_status.enabled = enabled;
        if (!compiled)
            snapshots.infra_relations.status = infra_diag::SwitchStatus::NotCompiled;
        if (gap == corr::LayerGapReason::Busy)
            snapshots.infra_relations.status = infra_diag::SwitchStatus::Busy;
        snapshots.infra_relations.timed_out = gap == corr::LayerGapReason::TimedOut;
        snapshots.framework_relations.active_relations.push_back(Scope(41, 51, "available-service"));
        snapshots.coroutine_waits.active_waits.push_back(Wait(51, 30));

        BOOST_TEST_CONTEXT("gap=" << static_cast<int>(gap)) {
            const auto report = corr::CorrelateSnapshots(snapshots);
            BOOST_TEST(report.partial);
            BOOST_TEST(report.timed_out == (gap == corr::LayerGapReason::TimedOut));
            BOOST_REQUIRE_EQUAL(report.missing_layers.size(), 1u);
            CheckLayer(report, corr::Layer::Infra, compiled, enabled, gap);
            CheckLayer(report, corr::Layer::Coroutine, true, true);
            CheckLayer(report, corr::Layer::Framework, true, true);
            BOOST_REQUIRE_EQUAL(report.attempts.size(), 1u);
            const auto& attempt = report.attempts.front();
            BOOST_TEST(attempt.local_attempt_id == 41u);
            BOOST_TEST(attempt.service_name == "available-service");
            BOOST_REQUIRE_EQUAL(attempt.active_waits.size(), 1u);
            BOOST_TEST(attempt.active_waits.front().coroutine_id == 51u);
            BOOST_TEST(!attempt.infra_attempt.has_value());
        }
    }
}

BOOST_AUTO_TEST_CASE(offline_shared_pool_is_grouped_and_truncation_preserves_counts) {
    auto snapshots = Snapshots();
    snapshots.framework_relations.active_relations = {Scope(41, 51, "borrower"), Scope(42, 52, "waiter")};
    auto& relations = snapshots.infra_relations.active_relations;
    relations = {Borrow(51, infra_diag::RelationPhase::Active, 1), Borrow(52, infra_diag::RelationPhase::Queued, 2)};
    corr::CorrelateQuery query;
    query.shared_resource_id = 91;
    const auto report = corr::CorrelateSnapshots(snapshots, query);
    BOOST_TEST(!report.partial);
    BOOST_REQUIRE_EQUAL(report.shared_resources.size(), 1u);
    const auto& pool = report.shared_resources.front();
    BOOST_TEST(pool.resource_id == 91u);
    BOOST_TEST(pool.resource_gen == 3u);
    BOOST_TEST(pool.active_borrowers == 1u);
    BOOST_TEST(pool.queued_waiters == 1u);
    BOOST_REQUIRE_EQUAL(pool.users.size(), 2u);
    for (const auto& user : pool.users) {
        const bool borrower = user.infra_relation.phase == infra_diag::RelationPhase::Active;
        BOOST_CHECK(borrower || user.infra_relation.phase == infra_diag::RelationPhase::Queued);
        BOOST_TEST(user.attributed);
        BOOST_TEST(user.service_name == (borrower ? "borrower" : "waiter"));
        BOOST_TEST(user.local_attempt_id == (borrower ? 41u : 42u));
        BOOST_TEST(user.scope_token == (borrower ? 141u : 142u));
    }

    for (std::uint64_t i = 3; i <= 101; ++i)
        relations.push_back(Borrow(50 + i, infra_diag::RelationPhase::Queued, i));
    query.max_items = 500;
    const auto limited = corr::CorrelateSnapshots(snapshots, query);
    BOOST_TEST(limited.partial);
    BOOST_TEST(limited.missing_layers.empty());
    BOOST_REQUIRE_EQUAL(limited.shared_resources.size(), 1u);
    const auto& limited_pool = limited.shared_resources.front();
    BOOST_TEST(limited_pool.users.size() == 100u);
    BOOST_TEST(limited_pool.active_borrowers == 1u);
    BOOST_TEST(limited_pool.queued_waiters == 100u);
}

#if defined(BBT_COROUTINE_ENABLE_DIAGNOSTICS) && defined(BBT_INFRA_ENABLE_DIAGNOSTICS) && defined(BBT_FRAMEWORK_ENABLE_DIAGNOSTICS)

#include <atomic>
#include <chrono>
#include <exception>
#include <future>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>

#include <boost/scope/scope_exit.hpp>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/coroutine/sync/CoMutex.hpp>
#include <bbt/coroutine/sync/CoSignal.hpp>
#include <bbt/coroutine/sync/CoWaiter.hpp>
#include <bbt/framework/Framework.hpp>
#include <bbt/framework/internal/CoAppSeam.hpp>
#include <bbt/framework/internal/InfraHttpHost.hpp>
#include "TestEngineFixture.hpp"
#include <bbt/framework/internal/Registry.hpp>
#include <bbt/infra/http/Client.hpp>
#include <bbt/infra/http/Server.hpp>
#include <bbt/infra/net/Engine.hpp>
#include <bbt/infra/net/TcpClient.hpp>
#include <bbt/infra/net/TcpServer.hpp>

namespace {

namespace co = bbt::co;
namespace fw = bbt::framework;
namespace inf = bbt::infra;
namespace http = inf::http;
namespace net = inf::net;
using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
constexpr auto kLiveBudget = 2s;

struct LiveWindow {
    void Enable() {
        BOOST_REQUIRE(co_diag::Enable() == co_diag::SwitchStatus::Ok);
        BOOST_REQUIRE(infra_diag::Enable() == infra_diag::SwitchStatus::Ok);
        BOOST_REQUIRE(fw_diag::Enable() == fw_diag::SwitchStatus::Ok);
    }

    ~LiveWindow() {
        fw_diag::Disable();
        infra_diag::Disable();
        co_diag::Disable();
    }
};

void StartLiveScheduler() {
    if (!g_scheduler->IsInitialized()) {
        g_bbt_coroutine_config->m_cfg_static_thread_num = 8;
        g_bbt_coroutine_config->m_cfg_stack_size = 256 * 1024;
        g_scheduler->Start();
    }
}

template <class F>
auto SubmitLive(F fn) {
    auto task = std::make_shared<std::packaged_task<decltype(fn())()>>(std::move(fn));
    bool submitted = false;

    g_scheduler->RegistCoroutineTask(256 * 1024, [task] { (*task)(); }, submitted);
    BOOST_REQUIRE(submitted);
    return task->get_future();
}

/**
 * @brief 等待受管协程完成；超时后直接终止，避免释放协程仍在借用的夹具。
 */
template <class T>
T AwaitLive(std::future<T> future) {
    if (future.wait_for(2 * kLiveBudget) != std::future_status::ready)
        std::terminate();
    return future.get();
}

/**
 * @brief 业务门保持现场期间，宿主有界轮询直到可观察条件满足。
 */
template <class Predicate>
corr::CorrelatedReport ObserveLive(Predicate ready, const char* expected, corr::CorrelateQuery query = {}) {
    const auto deadline = Clock::now() + 600ms;
    do {
        auto report = corr::QueryCorrelated(query);
        if (!report.partial && !report.timed_out && report.missing_layers.empty() && ready(report))
            return report;
        std::this_thread::yield();
    } while (Clock::now() < deadline);
    BOOST_FAIL(expected);
    return {};
}

template <class Service>
Service& InstalledService(fw::CoApp& app) {
    const auto registry = fw::RegistryForTest(app);
    const std::lock_guard lock(registry->Mutex());
    const auto* entry = registry->FindByTypeNameLocked(fw::ObjectKind::Service, Service::kServiceName);
    BOOST_REQUIRE(entry != nullptr);
    return *static_cast<Service*>(entry->object.get());
}

struct LiveRpc {
    framework_test::TestEngineFixture server_engine;
    framework_test::TestEngineFixture client_engine;
    std::shared_ptr<fw::CoApp> app;
    std::shared_ptr<fw::InfraHttpHost> client;
    std::string target;

    template <class Install>
    void Start(Install install) {
        StartLiveScheduler();
        AwaitLive(SubmitLive([&] {
            const inf::NetworkLimits limits{16, 16, 16 * 1024, 64 * 1024, kLiveBudget};
            auto options = fw::AppOptions{}.Listen("127.0.0.1:0").SetLocalIdentity("diag-server")
                               .SetAppLimits({16, 16, 16}).SetNetworkLimits(limits)
                               .SetLifecycleBudget(kLiveBudget).SetShutdownBudget(kLiveBudget);
            app = fw::MakeCoAppWithHostGateForTest(std::move(options), "diag-live", server_engine.Gate());
            BOOST_REQUIRE(app);
            install(*app);
            BOOST_REQUIRE(bbt_co_await app->CoStart());
            const auto endpoint = app->BoundEndpoint();
            BOOST_REQUIRE(!endpoint.empty());
            target = "tcp://" + endpoint;

            client = client_engine.MakeHost(limits, inf::ListenAddress{"127.0.0.1", 0}, "diag-client");
            BOOST_REQUIRE(client->Create());
            BOOST_REQUIRE(bbt_co_await client->Start(Clock::now() + kLiveBudget));
            BOOST_REQUIRE(client->has_rpc_client());
        }));
    }

    template <class... Args>
    auto Call(std::string_view service, const char* wire_id, inf::rpc::TrafficClass traffic, Args&&... args) {
        const auto payload = fw::CoRpcReq::From(std::tuple{std::forward<Args>(args)...});
        BOOST_REQUIRE(payload);
        inf::rpc::Request request;
        request.SetService(std::string(service)).SetMethod("run").SetRequestId(wire_id).SetRequestSchema(std::string(fw::kCoRpcPositionalSchema)).SetResponseSchema(std::string(fw::kCoRpcPositionalSchema)).SetReply(inf::rpc::ReplyMode::Required).SetTraffic(traffic).SetPayload(payload.value().payload());
        return SubmitLive([client = client, target = target, request = std::move(request)] {
            return bbt_co_await client->RpcCall(target, request, {Clock::now() + kLiveBudget});
        });
    }

    ~LiveRpc() {
        if (!app)
            return;
        if (client)
            framework_test::CloseTestHost(*client);
        const auto stopped = AwaitLive(SubmitLive([&] {
            return app->State() != fw::AppState::Running || static_cast<bool>(bbt_co_await app->CoStop());
        }));
        BOOST_CHECK(stopped);
    }
};

class LockService final : public fw::CoService<> {
public:
    static constexpr std::string_view kServiceName = "LockSvc";
    explicit LockService(fw::detail::ConstructKey key) : fw::CoService<>(key) {}

    fw::CoRpcResp Run(fw::CoRpcReq request) {
        const auto parsed = request.Parse<int>();
        if (!parsed)
            return fw::CoRpcResp::Error(parsed.error());
        const auto action = parsed.value();
        if (action == 2) {
            if (repeat_release.Wait({Clock::now() + kLiveBudget}) != co::WaitStatus::Completed)
                return Timeout();
            return fw::CoRpcResp::From(std::tuple<>{});
        }

        const auto& held = action == 0 ? m1 : m2;
        const auto& needed = action == 0 ? m2 : m1;
        if (held->TryLock() != 0)
            return Timeout();
        const auto unlock = boost::scope::make_scope_exit([&] { held->UnLock(); });

        /* 两边先各自持锁；第一边登记等待后才允许第二边发通知，避免丢唤醒。 */
        const co::WaitOptions deadline{Clock::now() + kLiveBudget};
        if (action == 0) {
            if (barrier.WaitWithCallback(deadline, [&] { first_registered.Notify(); return true; }) != co::WaitStatus::Completed)
                return Timeout();
        } else {
            if (first_registered.Wait(deadline) != co::WaitStatus::Completed)
                return Timeout();
            barrier.Notify();
        }

        /* 由较短的真实锁超时打破环；仍由持锁的 handler 解锁。 */
        const int status = needed->TryLock(action == 0 ? 800 : 1500);
        if (status == 0)
            needed->UnLock();
        if (status != (action == 0 ? 1 : 0))
            return Timeout();
        return fw::CoRpcResp::From(std::tuple<>{});
    }

    static constexpr auto kRpcMethods = fw::RpcMethods(fw::Method<&LockService::Run>("run"));
    co::sync::CoSignal repeat_release;

protected:
    ~LockService() noexcept override = default;

private:
    static fw::CoRpcResp Timeout() {
        return fw::CoRpcResp::Error(fw::MakeError(fw::ErrorCode::TimedOut, "Unexpected lock or barrier outcome"));
    }

    co::sync::CoMutex::SPtr m1 = co::sync::CoMutex::Create();
    co::sync::CoMutex::SPtr m2 = co::sync::CoMutex::Create();
    co::sync::CoWaiter barrier;
    co::sync::CoSignal first_registered;
    friend class fw::detail::Registry;
};

struct GatedHttp {
    std::shared_ptr<net::Engine> engine = net::Engine::Create(std::shared_ptr<net::RawHandler>{});
    std::shared_ptr<http::Server> server;
    std::shared_ptr<http::Client> client;
    co::sync::CoSignal release;
    std::promise<void> first_get;
    std::atomic<unsigned> gets{0};
    std::thread runner;
    std::error_code run_error;

    void Start() {
        StartLiveScheduler();
        const auto acceptor = std::make_shared<net::TcpServer>(engine);
        BOOST_REQUIRE(!acceptor->EnableAcceptHandoff(8));
        net::EngineConfig config;
        config.runtime_progress = net::RuntimeProgress::Independent;
        config.options.num_event_loop = 1;
        std::error_code error;
        config.listen_addresses = {net::Address::Ip("127.0.0.1", 0, error)};
        BOOST_REQUIRE(!error);
        runner = std::thread([this, config] { run_error = engine->Run(config); });
        AwaitLive(SubmitLive([&] {
            auto made = http::Server::Create(acceptor, [this](auto context, auto request) {
                if (gets.fetch_add(1) == 0)
                    first_get.set_value();
                if (request.method != "GET" || release.Wait({context.deadline}) != co::WaitStatus::Completed)
                    return inf::result<http::Response>::err(
                        inf::MakeError(inf::ErrorCode::TimedOut, "HTTP gate not released"));
                http::Response response;
                response.status_code = 200;
                response.body = "ok";
                return inf::result<http::Response>::ok(std::move(response));
            });
            BOOST_REQUIRE(made);
            server = std::move(made).value();
            BOOST_REQUIRE(engine->CoWaitRunning({Clock::now() + kLiveBudget}));
            std::vector<net::Address> addresses;
            BOOST_REQUIRE(!engine->LocalAddresses(addresses));
            BOOST_REQUIRE_EQUAL(addresses.size(), 1u);
            BOOST_REQUIRE(server->Start());
            http::ClientOptions opts;
            opts.base_url = "http://127.0.0.1:" + std::to_string(addresses.front().Port());
            opts.limits.max_connections = 1;
            opts.limits.max_keepalive_connections = 1;
            opts.SetTimeout(kLiveBudget);
            auto pool = http::Client::Create(std::make_shared<net::TcpClient>(engine), opts);
            BOOST_REQUIRE(pool);
            client = std::move(pool).value();
        }));
    }

    ~GatedHttp() {
        release.Notify();
        if (server || client) {
            AwaitLive(SubmitLive([&] {
                if (client) {
                    BOOST_CHECK(client->Close());
                    client.reset();
                }
                if (server) {
                    BOOST_CHECK(server->Close());
                    BOOST_CHECK(server->Shutdown(Clock::now() + kLiveBudget));
                    server.reset();
                }
            }));
        }
        if (runner.joinable()) {
            (void)engine->Close();
            runner.join();
            BOOST_CHECK(!run_error);
            BOOST_CHECK(engine->Phase() == net::EnginePhase::Stopped);
        }
    }
};

template <bool Actor>
class PoolService final : public fw::CoService<> {
public:
    static constexpr std::string_view kServiceName = Actor ? "ActorWaiterSvc" : "PoolHolderSvc";
    explicit PoolService(fw::detail::ConstructKey key) : fw::CoService<>(key) {}

    fw::CoRpcResp Run(fw::CoRpcReq) {
        const auto response = bbt_co_await client->Get("/hold", {}, {Clock::now() + kLiveBudget});
        if (!response)
            return fw::CoRpcResp::Error(response.error());
        if (response.value().status_code != 200 || response.value().body != "ok")
            return fw::CoRpcResp::Error(fw::MakeError(fw::ErrorCode::RemoteError, "Unexpected HTTP reply"));
        return fw::CoRpcResp::From(std::tuple<>{});
    }

    static constexpr auto kRpcMethods = [] {
        if constexpr (Actor)
            return fw::RpcMethods(fw::ActorMethodAt<&PoolService::Run, std::string>("run"));
        else
            return fw::RpcMethods(fw::Method<&PoolService::Run>("run"));
    }();
    std::shared_ptr<http::Client> client;

protected:
    ~PoolService() noexcept override = default;

private:
    friend class fw::detail::Registry;
};

void CheckLiveAttempt(const corr::CorrelatedAttempt& attempt, std::string_view service) {
    BOOST_TEST(attempt.service_name == service);
    BOOST_TEST(attempt.local_attempt_id != 0u);
    BOOST_TEST(attempt.handler_coroutine_id != 0u);
    BOOST_TEST(attempt.scope_token != 0u);
    BOOST_REQUIRE(attempt.infra_attempt.has_value());
    BOOST_REQUIRE(attempt.dispatch.has_value());
    BOOST_REQUIRE(attempt.scope_binding.has_value());
    BOOST_TEST(attempt.infra_attempt->local_attempt_id == attempt.local_attempt_id);
    BOOST_TEST(attempt.dispatch->local_attempt_id == attempt.local_attempt_id);
    BOOST_TEST(attempt.scope_binding->local_attempt_id == attempt.local_attempt_id);
    BOOST_TEST(!attempt.business_scope_exited);
}

void CheckReverse(const corr::CorrelatedReport& report, const corr::CorrelatedAttempt& attempt) {
    const auto found = std::find_if(report.reverse_attributions.begin(), report.reverse_attributions.end(),
                                    [&](const auto& attr) { return attr.coroutine_id == attempt.handler_coroutine_id; });
    BOOST_REQUIRE(found != report.reverse_attributions.end());
    BOOST_TEST(found->attributed);
    BOOST_TEST(found->service_name == "LockSvc");
    BOOST_TEST(found->local_attempt_id == attempt.local_attempt_id);
    BOOST_TEST(found->scope_token == attempt.scope_token);
}

}

BOOST_AUTO_TEST_CASE(live_rpc_mutex_contention_cycle_and_cleanup) {
    LiveWindow window;
    LiveRpc rpc;
    rpc.Start([](fw::CoApp& app) {
        BOOST_REQUIRE(bbt_co_await app.CoInstallService<LockService>(fw::ServiceOptions{}
                          .SetExecution(fw::ExecutionPolicy::Concurrent).SetMaxInflight(4)));
    });
    window.Enable();
    auto& locks = InstalledService<LockService>(*rpc.app);
    const auto release = boost::scope::make_scope_exit([&] { locks.repeat_release.Notify(); });
    constexpr auto traffic = inf::rpc::TrafficClass::Service;
    auto first = rpc.Call("LockSvc", "lock-a", traffic, 0);
    auto second = rpc.Call("LockSvc", "lock-b", traffic, 1);

    const auto live = ObserveLive([](const auto& report) {
        return std::count_if(report.reverse_attributions.begin(), report.reverse_attributions.end(), [](const auto& attr) {
                   return std::any_of(attr.active_waits.begin(), attr.active_waits.end(), [](const auto& wait) {
                       return wait.resource_kind == co_diag::WaitResourceKind::CoMutex;
                   });
               }) == 2;
    },
                                  "Both RPC handlers did not reach their mutex waits");
    BOOST_TEST(live.missing_layers.empty());
    for (const auto layer : {corr::Layer::Coroutine, corr::Layer::Infra, corr::Layer::Framework})
        CheckLayer(live, layer, true, true);
    BOOST_REQUIRE_EQUAL(live.attempts.size(), 2u);
    BOOST_TEST(live.attempts[0].local_attempt_id != live.attempts[1].local_attempt_id);
    BOOST_TEST(live.attempts[0].handler_coroutine_id != live.attempts[1].handler_coroutine_id);
    for (std::size_t i = 0; i < live.attempts.size(); ++i) {
        const auto& attempt = live.attempts[i];
        const auto& other = live.attempts[1 - i];
        CheckLiveAttempt(attempt, "LockSvc");
        BOOST_TEST(attempt.scope_token != other.scope_token);
        const auto wait = std::find_if(attempt.active_waits.begin(), attempt.active_waits.end(), [](const auto& record) {
            return record.resource_kind == co_diag::WaitResourceKind::CoMutex;
        });
        BOOST_REQUIRE(wait != attempt.active_waits.end());
        BOOST_TEST(wait->coroutine_id == attempt.handler_coroutine_id);
        BOOST_TEST(wait->holder_coroutine_id == other.handler_coroutine_id);
        BOOST_TEST(wait->resource_id != 0u);
        BOOST_REQUIRE_EQUAL(attempt.suspected_cycles.size(), 1u);
        const auto& cycle = attempt.suspected_cycles.front();
        BOOST_REQUIRE_EQUAL(cycle.edges.size(), 2u);
        BOOST_TEST(cycle.any_has_timeout_or_cancel);
        BOOST_CHECK(std::any_of(cycle.edges.begin(), cycle.edges.end(), [&](const auto& edge) {
            return edge.resource_id == wait->resource_id && edge.waiter_coroutine_id == attempt.handler_coroutine_id &&
                   edge.holder_coroutine_id == other.handler_coroutine_id;
        }));

        corr::CorrelateQuery by_coroutine;
        by_coroutine.coroutine_id = attempt.handler_coroutine_id;
        const auto coroutine = ObserveLive([](const auto&) { return true; }, "Incomplete coroutine lookup", by_coroutine);
        BOOST_REQUIRE_EQUAL(coroutine.reverse_attributions.size(), 1u);
        CheckReverse(coroutine, attempt);
        corr::CorrelateQuery by_lock;
        by_lock.lock_resource_id = wait->resource_id;
        const auto lock = ObserveLive([](const auto&) { return true; }, "Incomplete lock lookup", by_lock);
        BOOST_REQUIRE_EQUAL(lock.reverse_attributions.size(), 2u);
        CheckReverse(lock, attempt);
        CheckReverse(lock, other);
    }

    BOOST_REQUIRE(AwaitLive(std::move(first)));
    BOOST_REQUIRE(AwaitLive(std::move(second)));
    const auto drained = ObserveLive([](const auto&) { return true; }, "Incomplete report after RPC replies");
    BOOST_TEST(drained.attempts.empty());
    const auto analysis = co_diag::AnalyzeWaitCyclesAndHotspots();
    BOOST_CHECK(analysis.status == co_diag::SwitchStatus::Ok);
    BOOST_TEST(!analysis.partial);
    BOOST_TEST(!analysis.timed_out);
    BOOST_TEST(analysis.suspected_cycles.empty());
    BOOST_TEST(!analysis.top_by_contended_count.empty());
    for (const auto& attempt : live.attempts) {
        BOOST_CHECK(std::none_of(analysis.active_waits.begin(), analysis.active_waits.end(), [&](const auto& wait) {
            return wait.coroutine_id == attempt.handler_coroutine_id;
        }));
    }

    auto repeat = rpc.Call("LockSvc", "lock-a", traffic, 2);
    const auto fresh = ObserveLive([](const auto& report) {
        return report.attempts.size() == 1 && report.attempts.front().scope_binding.has_value();
    },
                                   "Repeated wire ID did not reach the handler");
    const auto& attempt = fresh.attempts.front();
    CheckLiveAttempt(attempt, "LockSvc");
    BOOST_TEST(attempt.request_id == "lock-a");
    for (const auto& previous : live.attempts)
        BOOST_TEST(attempt.local_attempt_id != previous.local_attempt_id);
    locks.repeat_release.Notify();
    BOOST_REQUIRE(AwaitLive(std::move(repeat)));
}

BOOST_AUTO_TEST_CASE(live_shared_http_pool_and_actor_backlog_r9) {
    LiveWindow window;
    GatedHttp backend;
    backend.Start();
    LiveRpc rpc;
    const auto release = boost::scope::make_scope_exit([&] { backend.release.Notify(); });
    rpc.Start([&](fw::CoApp& app) {
        BOOST_REQUIRE(bbt_co_await app.CoInstallService<PoolService<false>>(fw::ServiceOptions{}
                          .SetExecution(fw::ExecutionPolicy::Concurrent).SetMaxInflight(4)));
        BOOST_REQUIRE(bbt_co_await app.CoInstallService<PoolService<true>>(fw::ServiceOptions{}
                          .SetExecution(fw::ExecutionPolicy::ActorSerial).SetMaxInflight(4)
                          .SetMaxSerialKeys(4).SetSerialQueueCapacity(4)));
        InstalledService<PoolService<false>>(app).client = backend.client;
        InstalledService<PoolService<true>>(app).client = backend.client;
    });
    window.Enable();
    auto entered = backend.first_get.get_future();
    auto holder = rpc.Call("PoolHolderSvc", "holder", inf::rpc::TrafficClass::Service);
    BOOST_REQUIRE(entered.wait_for(kLiveBudget) == std::future_status::ready);
    auto waiter = rpc.Call("ActorWaiterSvc", "waiter", inf::rpc::TrafficClass::Actor, std::string("actor"));
    ObserveLive([&](const auto&) { return backend.client->Stats().waiting == 1; }, "Actor did not queue for HTTP pool");

    auto backlog = rpc.Call("ActorWaiterSvc", "backlog", inf::rpc::TrafficClass::Actor, std::string("actor"));
    const auto live = ObserveLive([](const auto& report) {
        return std::any_of(report.attempts.begin(), report.attempts.end(), [](const auto& attempt) {
            return attempt.request_id == "backlog" && attempt.dispatch && attempt.dispatch->phase == fw_diag::RelationPhase::Queued;
        });
    },
                                  "Second actor RPC did not queue behind the HTTP pool waiter");
    BOOST_REQUIRE_EQUAL(live.attempts.size(), 3u);
    BOOST_TEST(backend.gets.load() == 1u);
    BOOST_REQUIRE_EQUAL(live.shared_resources.size(), 1u);
    const auto& pool = live.shared_resources.front();
    BOOST_CHECK(pool.kind == infra_diag::RelationKind::HttpPoolBorrow);
    BOOST_TEST(pool.resource_id != 0u);
    BOOST_TEST(pool.active_borrowers == 1u);
    BOOST_TEST(pool.queued_waiters == 1u);
    BOOST_REQUIRE_EQUAL(pool.users.size(), 2u);
    for (const auto& user : pool.users) {
        const bool active = user.infra_relation.phase == infra_diag::RelationPhase::Active;
        BOOST_CHECK(active || user.infra_relation.phase == infra_diag::RelationPhase::Queued);
        BOOST_TEST(user.attributed);
        BOOST_TEST(user.service_name == (active ? "PoolHolderSvc" : "ActorWaiterSvc"));
        const auto attempt = std::find_if(live.attempts.begin(), live.attempts.end(), [&](const auto& item) {
            return item.request_id == (active ? "holder" : "waiter");
        });
        BOOST_REQUIRE(attempt != live.attempts.end());
        CheckLiveAttempt(*attempt, user.service_name);
        BOOST_TEST(user.local_attempt_id == attempt->local_attempt_id);
        BOOST_TEST(user.scope_token == attempt->scope_token);
        BOOST_TEST(user.infra_relation.coroutine_id == attempt->handler_coroutine_id);
    }
    const auto hotspot = std::find_if(live.mailbox_hotspots.begin(), live.mailbox_hotspots.end(), [](const auto& item) {
        return item.service_name == "ActorWaiterSvc" && item.actor_key == "actor";
    });
    BOOST_REQUIRE(hotspot != live.mailbox_hotspots.end());
    BOOST_TEST(hotspot->current_queued >= 1u);
    BOOST_TEST(hotspot->peak_queued >= 1u);

    backend.release.Notify();
    BOOST_REQUIRE(AwaitLive(std::move(holder)));
    BOOST_REQUIRE(AwaitLive(std::move(waiter)));
    BOOST_REQUIRE(AwaitLive(std::move(backlog)));
    BOOST_TEST(backend.gets.load() == 3u);
    const auto drained = ObserveLive([](const auto&) { return true; }, "Incomplete report after HTTP/RPC replies");
    BOOST_TEST(drained.shared_resources.empty());
    BOOST_TEST(drained.attempts.empty());
}

#endif
