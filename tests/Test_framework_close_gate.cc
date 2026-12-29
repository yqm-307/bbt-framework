/**
 * 关闭门判别回归：StopAccepting 闭门的最小根因修复。
 *
 * 背景：旧实现只在 Close() 置关拒绝门（InfraHttpHost::HandlerState::
 * open）。关闭顺序是 StopAccepting → WaitHandlersDone → Close，故
 * [StopAccepting, Close) 窗口内 open 仍为 true：一个 infra 在 StopAccepting 之前
 * 已接纳、但协程尚未进入本类入站包装（_InvokeRpc/_InvokeHttp）的请求，若在
 * WaitHandlersDone 返回之后、Close 置关之前进入，会过门并触达业务。
 * 根因修：StopAccepting 内先于 infra StopAccepting，在同一 state mutex 下闭门。
 *
 * 本文件的判别性（V2 面）：
 * - T1 用真实 V2 会话：首个请求已过门并挂起；StopAccepting 之后在同一
 * 已建立会话上再发一个请求——该请求 infra 仍会接纳并交给框架同步派发门，
 * 修法后必被拒（Closed「host sealed」），不触达 handler。旧实现该迟到
 * 进入者会过门（calls 变 2、late 为 ok），故本用例对根因修复有真实
 * 判别力，而非恒真回归。
 * - 已过门者不被抢占，WaitHandlersDone 不漏记。
 *
 * 与旧版「infra 已接纳、协程尚未进入包装」的确定性构造的差别：旧版经
 * InfraHttpHost 的 internal 同步派发测试缝在受控时刻重放该进入；该缝随
 * V1 一起删除且没有 V2 等价物。本版改用公共 V2 面可证实的终态
 * （同一会话上的迟到 CALL 被同步派发门拒绝），不再声称命中了包装前的
 * 精确时刻——判别对象从「时刻」改为「StopAccepting 之后不得触达业务」。
 *
 * 第二组判别性（异常路径：handler 抛异常时框架在途计数不能漏减）：
 * - 事实：infra 侧 `_RunRpc` 有 try/catch 边界（异常转 InternalError、并
 * 无条件回收 infra 自己的记账），但框架 `_InvokeHttp`/`_RunRpc` 的在途
 * 记账是自己的（HandlerState::inflight）。旧实现把 `--inflight` 写在
 * `st->http(...)`/`st->rpc(...)` 之后：handler（或其间任何分配/业务）抛出即
 * 越过减一 → inflight 永久 +1 → WaitHandlersDone 耗尽预算后永久 TimedOut。
 * - 修后：减一由构造于 ++ 之后的 noexcept 作用域守卫承担，正常返回与异常栈展开
 * 都走同一条「锁内 --inflight + notify_all」。
 * - T4 走真实 V2 loopback：handler 抛 std::runtime_error，infra 边界按契约
 * 转 InternalError（客户端收到错误终态回复、进程不抛异常），WaitHandlersDone
 * 必须 ok（修前 TimedOut）。
 * - T5 走真实 infra loopback（HTTP）：同一契约的 HTTP 侧对照。
 *
 * 唯一公开 API 迁移：T9/T10 由直接驱动 fw::HostLifecycle 改为经唯一公开
 * 生命周期 CoStop 驱动同一排空/中断路径（HostLifecycle 已删除；排空被打断
 * 的可观察面是 AppState::StopIncomplete + LifecycleFailures + PendingCleanup）。
 *
 * 失败路径安全（本文件同时是关闭门回归的**安全**夹具）：
 * - 跨线程/跨帧共享的状态（计数、门、闩、结果槽）一律放 shared_ptr 自我持有，并按
 * 值捕获进 handler 闭包与协程闭包：测试帧提前退出（BOOST_REQUIRE 失败、超时）也
 * 不会给仍在途的 handler/协程留悬垂栈引用。
 * - 收尾放 RAII 夹具析构（先放行被测门 → 有界等待 → 幂等关闭）：失败路径同样执行，
 * 既不会析构 joinable 的 std::thread（否则 std::terminate），也不会无界等待掩盖错误。
 *
 * 与上游单测一致：Boost.Test 经 included/unit_test.hpp 静态内嵌。
 */
#define BOOST_TEST_MAIN
#include <boost/test/included/unit_test.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/coroutine/sync/CoWaiter.hpp>

#include <bbt/infra/http/Client.hpp>
#include <bbt/infra/http/Server.hpp>
#include <bbt/framework/internal/InfraHttpHost.hpp>
#include <bbt/coroutine/sync/CoWaiter.hpp>
#include "TestEngineFixture.hpp"
#include "TestNetworkHostStub.hpp"
#include <bbt/infra/common/NetworkTypes.hpp>
#include <bbt/infra/net/TcpClient.hpp>
#include <bbt/infra/rpc/Request.hpp>
#include <bbt/infra/rpc/Response.hpp>

#include <bbt/framework/CoApp.hpp>
#include <bbt/framework/Framework.hpp>
#include <bbt/framework/internal/CoAppSeam.hpp>
#include <bbt/framework/internal/RpcBridge.hpp>

namespace fw = bbt::framework;
namespace inf = bbt::infra;
namespace co = bbt::co;

namespace {

using Clock = std::chrono::steady_clock;
using namespace std::chrono_literals;

template <typename T, typename = void>
struct ExposesHttpClient : std::false_type {};

template <typename T>
struct ExposesHttpClient<T, std::void_t<decltype(std::declval<T&>().http_client())>> : std::true_type {};

static_assert(!ExposesHttpClient<fw::InfraHttpHost>::value);

template <typename T, typename = void>
struct ExposesRpcServer : std::false_type {};

template <typename T>
struct ExposesRpcServer<T, std::void_t<decltype(std::declval<T&>().rpc_server())>> : std::true_type {};

template <typename T, typename = void>
struct ExposesRpcClient : std::false_type {};

template <typename T>
struct ExposesRpcClient<T, std::void_t<decltype(std::declval<T&>().rpc_client())>> : std::true_type {};

static_assert(!ExposesRpcServer<fw::InfraHttpHost>::value);
static_assert(!ExposesRpcClient<fw::InfraHttpHost>::value);

/**
 * 一次性放行门（std cv 语义，非 sleep 凑时序）。
 */
struct Gate {
    std::mutex m;
    std::condition_variable cv;
    bool open = false;
    void Open() {
        std::lock_guard<std::mutex> lk(m);
        open = true;
        cv.notify_all();
    }
    void Wait() {
        std::unique_lock<std::mutex> lk(m);
        cv.wait(lk, [this] { return open; });
    }
};

/**
 * 协程侧一次性放行门：handler 在受管协程内挂起，不阻塞调度 worker。
 */
struct CoGate {
    void Open() {
        std::vector<co::sync::CoWaiter::SPtr> notify;
        {
            std::lock_guard<std::mutex> lk(m);
            open = true;
            notify.swap(waiters);
        }
        for (auto& w : notify)
            w->Notify();
    }
    co::WaitStatus Wait(co::Deadline deadline) {
        auto waiter = co::sync::CoWaiter::Create();
        co::WaitOptions wo;
        wo.deadline = deadline;
        const auto st = waiter->WaitWithCallback(wo, [&]() -> bool {
            std::lock_guard<std::mutex> lk(m);
            if (open)
                waiter->Notify();
            else
                waiters.push_back(waiter);
            return true;
        });
        {
            std::lock_guard<std::mutex> lk(m);
            waiters.erase(std::remove(waiters.begin(), waiters.end(), waiter),
                          waiters.end());
        }
        return st;
    }

private:
    std::mutex m;
    bool open = false;
    std::vector<co::sync::CoWaiter::SPtr> waiters;
};

/**
 * 倒计数闩（有界等待）。
 */
struct Latch {
    std::mutex m;
    std::condition_variable cv;
    int count;
    explicit Latch(int n) : count(n) {
    }
    void Down() {
        std::lock_guard<std::mutex> lk(m);
        if (--count == 0)
            cv.notify_all();
    }
    bool WaitFor(std::chrono::milliseconds ms) {
        std::unique_lock<std::mutex> lk(m);
        return cv.wait_for(lk, ms, [this] { return count == 0; });
    }
};

inf::NetworkLimits Limits() {
    return inf::NetworkLimits{/*max_connections*/ 64,
                              /*max_inflight   */ 64,
                              /*max_header_bytes*/ 64 * 1024,
                              /*max_body_bytes */ 1024 * 1024,
                              /*incoming_timeout*/ 30s};
}

struct HttpProbe {
    std::optional<fw::result<inf::http::Response>> out;
    Latch done{1};
};

std::shared_ptr<HttpProbe> StartHttpProbe(std::shared_ptr<inf::net::TcpClient> dialer, std::string endpoint) {
    auto probe = std::make_shared<HttpProbe>();
    bool submitted = false;
    g_scheduler->RegistCoroutineTask(
        [probe, dialer = std::move(dialer), endpoint = std::move(endpoint)] {
            {
                auto made = inf::http::Client::Create(dialer, {});
                if (!made) {
                    probe->out.emplace(fw::result<inf::http::Response>::err(std::move(made.error())));
                } else {
                    auto client = std::move(made).value();
                    inf::CallOptions opt;
                    opt.deadline = Clock::now() + 5s;
                    probe->out.emplace(bbt_co_await client->Get("http://" + endpoint + "/probe", {}, opt));
                    (void)client->Close();
                }
            }
            probe->done.Down();
        },
        submitted);
    BOOST_REQUIRE(submitted);
    return probe;
}

int Code(const fw::Error& e) {
    return static_cast<int>(e.code);
}

/**
 * 一条 V2 Call 请求：五关联字段 + Required/Service。
 */
inf::rpc::Request MakeRequest(std::string rid,
                              std::string service = "probe",
                              std::string method = "hold") {
    inf::rpc::Request request;
    request.SetService(std::move(service))
        .SetMethod(std::move(method))
        .SetRequestId(std::move(rid))
        .SetRequestSchema(std::string(fw::kCoRpcPositionalSchema))
        .SetResponseSchema(std::string(fw::kCoRpcPositionalSchema))
        .SetReply(inf::rpc::ReplyMode::Required)
        .SetTraffic(inf::rpc::TrafficClass::Service);
    return request;
}

/**
 * 测试侧第二个会话 owner（identity 与目标服务互异，避免 self-connection 被拒）。
 */
struct CallerRuntime {
    framework_test::TestEngineFixture engine;
    std::shared_ptr<fw::InfraHttpHost> rt;
    std::shared_ptr<fw::RpcEgress> egress;
    std::string endpoint;

    void Start(std::string identity) {
        rt = engine.MakeHost(
            Limits(), inf::ListenAddress{"127.0.0.1", 0}, std::move(identity));
        BOOST_REQUIRE(framework_test::StartTestHost(*rt));
        BOOST_REQUIRE(rt->has_rpc_client());
        egress = std::make_shared<fw::RpcEgress>(rt);
    }
    void Stop() {
        if (rt)
            framework_test::CloseTestHost(*std::exchange(rt, {}));
    }

    ~CallerRuntime() { Stop(); }
};

/**
 * 控制线程发起一次真实 V2 Call 并限时等待结果。
 */
fw::result<inf::rpc::Response> Call(const std::shared_ptr<fw::RpcEgress>& egress,
                                    const std::string& endpoint,
                                    const inf::rpc::Request& request,
                                    std::chrono::milliseconds budget = 5s) {
    struct State {
        std::optional<fw::result<inf::rpc::Response>> out;
        std::exception_ptr eptr;
        Latch done{1};
    };
    auto st = std::make_shared<State>();
    const std::string target = "tcp://" + endpoint;
    bool succ = false;
    g_scheduler->RegistCoroutineTask(
        [st, egress, target, request, budget] {
            try {
                inf::CallOptions options;
                options.deadline = Clock::now() + budget;
                st->out.emplace(bbt_co_await egress->Call(target, request, options));
            } catch (...) {
                st->eptr = std::current_exception();
            }
            st->done.Down();
        },
        succ);
    if (!succ || !st->done.WaitFor(budget + 5s))
        return fw::result<inf::rpc::Response>::err(fw::MakeError(
            fw::ErrorCode::InternalError, "Call did not complete"));
    if (st->eptr)
        std::rethrow_exception(st->eptr);
    return std::move(*st->out);
}

/**
 * T1 的跨线程状态：计数、门、闩、结果槽都由 shared_ptr 自我持有，测试线程与
 * handler 闭包均按值捕获——任一方先退出都不产生悬垂访问。
 */
struct T1State {
    std::atomic<int> calls{0};
    /**
     * handler 已进入包装
     */
    Latch arrived{1};
    /**
     * 首个（已过门）handler 挂此门
     */
    CoGate first_gate;
    /**
     * 调用线程已离开包装
     */
    Latch first_done{1};
    /**
     * 由调用线程写、测试线程在读前经 first_done（或 join）同步后读。
     */
    std::optional<fw::result<inf::rpc::Response>> entered;
};

/**
 * T3 的最小探针：只验证 handler 未被触达。
 */
struct CloseProbe {
    std::atomic<int> calls{0};
};

/**
 * Close 打断排空用的宿主桩：WaitHandlersDone 挂到宿主被 Close（首个
 * wait 或 drain 中中断）；fail_first_with_timeout 时首次等预算超时；
 * owner_closed 置位后 CloseReason 可观察。语义对齐 INetworkHost 契约：
 * WaitHandlersDone 在宿主已 Close 时立即返回原因，不无限等。
 */
struct InterruptStubHost final : framework_test::NetworkHostStub {
    std::atomic<int> wait_calls{0};
    std::atomic<int> close_calls{0};
    mutable std::atomic<int> close_reason_calls{0};
    std::atomic<bool> owner_closed{false};
    std::atomic<bool> fail_first_with_timeout{false};
    /**
     * WaitHandlersDone 已进入（wait_calls 递增后）一次性放行：外部 Close
     * 只能在排空开始之后发起，消除与 CloseReason 检查的时序竞争。
     */
    Latch wait_started{1};

    co::sync::CoWaiter closed;

    bbt_co_async fw::result<void> WaitHandlersDone(bbt::co::Deadline deadline) override {
        ++wait_calls;
        if (auto reason = CloseReason())
            return fw::result<void>::err(std::move(*reason));
        wait_started.Down();
        if (fail_first_with_timeout.load() && wait_calls.load() == 1)
            return fw::result<void>::err(
                fw::MakeError(fw::ErrorCode::TimedOut, "budget"));
        if (!NetworkHostStub::CloseReason())
            (void)bbt_co_await closed.WaitWithCallback({deadline}, [this] {
                if (NetworkHostStub::CloseReason())
                    closed.Notify();
                return true;
            });
        auto reason = NetworkHostStub::CloseReason();
        return fw::result<void>::err(reason.value_or(fw::MakeError(fw::ErrorCode::TimedOut, "budget")));
    }
    void Close(bbt::infra::Error r) noexcept override {
        ++close_calls;
        NetworkHostStub::Close(std::move(r));
        owner_closed.store(true);
        closed.Notify();
    }
    std::optional<bbt::infra::Error> CloseReason() const noexcept override {
        ++close_reason_calls;
        return NetworkHostStub::CloseReason();
    }
};

/**
 * 真实 loopback 暂停 handler 的共享状态：handler 进入即报闩，放行后报完成。
 */
struct PauseState {
    Latch entered{1};
    Latch done{1};
    CoGate gate;
    std::atomic<int> calls{0};
    std::atomic<bool> returned{false};
};

}

BOOST_AUTO_TEST_SUITE(framework_rpc_close_gate)

/**
 * T1（R1）：StopAccepting 在同一 state mutex 内先于 infra StopAccepting 闭门——
 * StopAccepting 之后在同一已建立会话上到达的迟到请求被拒、不触达业务；已过门者
 * 不抢占、WaitHandlersDone 不漏记；Close 幂等。
 */
BOOST_AUTO_TEST_CASE(stop_accepting_closes_gate_rejects_late_entrant) {
    g_bbt_coroutine_config->m_cfg_static_thread_num = 6;
    g_bbt_coroutine_config->m_cfg_stack_size = 64 * 1024;
    if (!g_scheduler->IsInitialized())
        g_scheduler->Start();
    BOOST_REQUIRE(g_scheduler->IsInitialized());

    auto st = std::make_shared<T1State>();
    framework_test::TestEngineFixture server;
    auto host = server.MakeHost(
        Limits(), inf::ListenAddress{"127.0.0.1", 0}, "close-gate-server");

    host->InstallRpcHandler(
        [st](const inf::rpc::Request& request, const std::function<void()>& dispatched)
            -> fw::result<inf::rpc::Response> {
            /**
             * 契约：所有可挂起动作之前释放同步派发门。
             */
            dispatched();
            const int n = st->calls.fetch_add(1);
            st->arrived.Down();
            if (n == 0) {
                /**
                 * 只有「已过门」的首个请求挂起；迟到进入者若过门则立即返回——
                 * 使负例（修法前）得到干净失败而非死等，判别力可观测。
                 */
                st->first_gate.Wait(Clock::now() + 30s);
            }
            return fw::result<inf::rpc::Response>::ok(
                inf::rpc::Response::FromRequest(request));
        });
    BOOST_REQUIRE(framework_test::StartTestHost(*host));
    const auto endpoint = host->bound_endpoint();
    BOOST_REQUIRE(!endpoint.empty());
    BOOST_REQUIRE(host->has_rpc_server());

    CallerRuntime caller;
    caller.Start("close-gate-caller");

    bool first_registered = false;
    g_scheduler->RegistCoroutineTask(
        [st, egress = caller.egress, endpoint] {
            inf::CallOptions options;
            options.deadline = Clock::now() + 30s;
            st->entered.emplace(
                bbt_co_await egress->Call("tcp://" + endpoint, MakeRequest("rid-1"), options));
            st->first_done.Down();
        },
        first_registered);
    BOOST_REQUIRE(first_registered);

    /**
     * 等首个进入包装并挂起（inflight==1）。失败早退由收尾段放行门兜底。
     */
    BOOST_REQUIRE_MESSAGE(st->arrived.WaitFor(5s),
                          "entered handler never reached wrapper");

    /**
     * StopAccepting：修复后必在此闭门（先于 infra StopAccepting）。
     */
    host->StopAccepting();

    /**
     * 迟到进入者：同一已建立会话上再发一条 CALL——infra 仍会接纳并交给框架
     * 同步派发门；修法后必被拒（host sealed），且不触达业务。
     */
    auto late = Call(caller.egress, endpoint, MakeRequest("rid-2"));
    BOOST_CHECK_MESSAGE(!late, "late entrant must be refused after StopAccepting");
    if (!late)
        BOOST_CHECK_EQUAL(Code(late.error()),
                          Code(fw::MakeError(fw::ErrorCode::Closed, "x")));
    /**
     * 拒绝发生在 handler 之前
     */
    BOOST_CHECK_EQUAL(st->calls.load(), 1);

    /**
     * WaitHandlersDone 不漏：已过门者仍在途 → 预算内不返回 ok。
     */
    auto r1 = framework_test::DrainTestHost(*host, Clock::now() + 150ms);
    BOOST_CHECK_MESSAGE(!r1, "drain must not report success with inflight>0");
    if (!r1)
        BOOST_CHECK(r1.error().code == fw::ErrorCode::TimedOut);

    /**
     * 放行已过门者：不被抢占（等到它自己完成）。
     */
    st->first_gate.Open();
    BOOST_REQUIRE(st->first_done.WaitFor(5s));
    BOOST_CHECK(st->entered.has_value());
    if (st->entered) {
        BOOST_CHECK(bool(*st->entered));
        if (*st->entered)
            BOOST_CHECK_EQUAL(st->entered->value().RequestId(), "rid-1");
    }
    BOOST_CHECK_EQUAL(st->calls.load(), 1);

    /**
     * 排空后 WaitHandlersDone 返回 ok。
     */
    BOOST_CHECK(framework_test::DrainTestHost(*host, Clock::now() + 2s));

    /**
     * Close 幂等：此处 StopAccepting 已闭门，故下面只证明「Close 之后仍拒绝」
     * 与幂等，不构成「不经 StopAccepting 的直接 Close」证据（由 T3 覆盖）。
     */
    host->Close(framework_test::TestCloseReason());
    framework_test::CloseTestHost(*host);
    auto late2 = Call(caller.egress, endpoint, MakeRequest("rid-3"));
    BOOST_CHECK_MESSAGE(!late2, "entrant after Close must be refused");
    BOOST_CHECK_EQUAL(st->calls.load(), 1);

    caller.Stop();
}

/**
 * T3：独立宿主的「直接 Close」终态——不经 StopAccepting/WaitHandlersDone，
 * Close 必须发布关闭原因、释放 server/client owner，且幂等。旧版用
 * internal 同步派发测试缝重放「Close 后进入者」；该缝随 V1 删除且无 V2 等价物，
 * 本版改为断言公共面可证实的终态：排空等待把同一原因交回（不是硬编码文案）。
 */
BOOST_AUTO_TEST_CASE(direct_close_publishes_terminal_state) {
    if (!g_scheduler->IsInitialized()) {
        g_bbt_coroutine_config->m_cfg_static_thread_num = 6;
        g_bbt_coroutine_config->m_cfg_stack_size = 64 * 1024;
        g_scheduler->Start();
    }
    auto probe = std::make_shared<CloseProbe>();
    fw::InfraHttpHost host(Limits(), inf::ListenAddress{"127.0.0.1", 0},
                           "close-gate-direct");
    host.InstallRpcHandler(
        [probe](const inf::rpc::Request& request,
                const std::function<void()>& dispatched)
            -> fw::result<inf::rpc::Response> {
            dispatched();
            probe->calls.fetch_add(1);
            return fw::result<inf::rpc::Response>::ok(
                inf::rpc::Response::FromRequest(request));
        });

    host.Close(bbt::infra::MakeError(fw::ErrorCode::Unavailable, "owner abort"));
    /**
     * 幂等
     */
    host.Close(framework_test::TestCloseReason());

    auto reason = host.CloseReason();
    BOOST_REQUIRE(reason.has_value());
    BOOST_CHECK(reason->code == fw::ErrorCode::Unavailable);
    BOOST_CHECK_EQUAL(reason->message, "owner abort");

    /**
     * 关闭后进入排空路径：立即把同一关闭原因交给等待者，不进入收口。
     */
    auto drained = framework_test::DrainTestHost(host, Clock::now() + 1s);
    BOOST_CHECK_MESSAGE(!drained, "closed host must not report a clean drain");
    if (!drained) {
        BOOST_CHECK(drained.error().code == fw::ErrorCode::Unavailable);
        BOOST_CHECK_EQUAL(drained.error().message, "owner abort");
    }
    BOOST_CHECK(!host.has_rpc_server());
    BOOST_CHECK(!host.has_rpc_client());
    /**
     * handler 从未被触达
     */
    BOOST_CHECK_EQUAL(probe->calls.load(), 0);
}

/**
 * T2（R2）：真实 infra loopback（HTTP）——已过门 handler 不被 StopAccepting 抢占，
 * 关闭序列等到它完成后 WaitHandlersDone 返回 ok，回复路径不被 StopAccepting 关断。
 */
BOOST_AUTO_TEST_CASE(entered_handler_not_preempted_and_drained) {
    if (!g_scheduler->IsInitialized()) {
        /**
         * Registered driver capacity: server 2 + host egress 1 + test client 1 + runnable worker 1.
         */
        g_bbt_coroutine_config->m_cfg_static_thread_num = 5;
        g_bbt_coroutine_config->m_cfg_stack_size = 64 * 1024;
        g_scheduler->Start();
    }

    auto st = std::make_shared<PauseState>();
    framework_test::TestEngineFixture server;
    auto host = server.MakeHost(Limits(), {"127.0.0.1", 0}, "close-gate-http");
    host->InstallHandler(
        [st](inf::IncomingCallContext, inf::http::IncomingRequest)
            -> fw::result<inf::http::Response> {
            st->calls.fetch_add(1);
            st->entered.Down();
            /**
             * 已过门：挂起，等测试放行
             */
            st->gate.Wait(Clock::now() + 30s);
            st->returned.store(true);
            return fw::result<inf::http::Response>::ok(
                inf::http::Response{200, {}, "ok"});
        });
    BOOST_REQUIRE(framework_test::StartTestHost(*host));
    const auto endpoint = host->bound_endpoint();
    BOOST_REQUIRE(!endpoint.empty());

    auto engine = host->SharedEngine();
    BOOST_REQUIRE(engine);
    auto http_state = StartHttpProbe(host->Dialer(), endpoint);

    BOOST_REQUIRE(st->entered.WaitFor(5s));
    BOOST_CHECK_EQUAL(st->calls.load(), 1);

    host->StopAccepting();
    BOOST_CHECK(!st->returned.load());
    auto r = framework_test::DrainTestHost(*host, Clock::now() + 150ms);
    BOOST_CHECK_MESSAGE(!r, "entered handler must keep drain pending");
    if (!r)
        BOOST_CHECK(r.error().code == fw::ErrorCode::TimedOut);
    BOOST_CHECK(!host->http_owner_released());
    BOOST_CHECK(engine->Phase() == inf::net::EnginePhase::Running);
    /**
     * StopAccepting 未取消在途 handler
     */
    BOOST_CHECK(!st->returned.load());

    st->gate.Open();
    BOOST_REQUIRE(http_state->done.WaitFor(5s));
    BOOST_REQUIRE(http_state->out.has_value());
    BOOST_CHECK_MESSAGE(bool(http_state->out.value()),
                        "reply path must stay open across StopAccepting");
    BOOST_CHECK(st->returned.load());
    BOOST_REQUIRE(framework_test::DrainTestHost(*host, Clock::now() + 2s));
    BOOST_CHECK(host->http_owner_released());
    BOOST_CHECK(engine->Phase() == inf::net::EnginePhase::Running);

    framework_test::CloseTestHost(*host);
    BOOST_REQUIRE(!server.Finish());
    BOOST_CHECK(engine->Phase() == inf::net::EnginePhase::Stopped);
}

/**
 * T4：handler 抛异常的框架侧判别（真实 V2 loopback）。infra 的 _RunRpc 边界
 * 把异常转 InternalError 回复；判别点是「异常栈展开也必须减在途计数」——
 * 修前 inflight 永久 +1，下面的排空断言会真实失败（TimedOut），而非恒真。
 */
BOOST_AUTO_TEST_CASE(rpc_handler_exception_releases_inflight) {
    g_bbt_coroutine_config->m_cfg_static_thread_num = 6;
    g_bbt_coroutine_config->m_cfg_stack_size = 64 * 1024;
    if (!g_scheduler->IsInitialized())
        g_scheduler->Start();
    BOOST_REQUIRE(g_scheduler->IsInitialized());

    auto probe = std::make_shared<CloseProbe>();
    framework_test::TestEngineFixture server;
    auto host = server.MakeHost(Limits(), {"127.0.0.1", 0}, "close-gate-exc");
    host->InstallRpcHandler(
        [probe](const inf::rpc::Request&, const std::function<void()>& dispatched)
            -> fw::result<inf::rpc::Response> {
            dispatched();
            probe->calls.fetch_add(1);
            throw std::runtime_error("rpc handler boom");
        });
    BOOST_REQUIRE(framework_test::StartTestHost(*host));
    const auto endpoint = host->bound_endpoint();
    BOOST_REQUIRE(!endpoint.empty());

    CallerRuntime caller;
    caller.Start("close-gate-exc-caller");

    auto r = Call(caller.egress, endpoint, MakeRequest("rid-exc"));
    BOOST_REQUIRE_MESSAGE(!r, "handler exception must surface as an error reply");
    BOOST_CHECK(r.error().code == fw::ErrorCode::InternalError);
    /**
     * 异常发生在 handler 内
     */
    BOOST_CHECK_EQUAL(probe->calls.load(), 1);

    /**
     * 记账未被破坏：换一个正常 handler 再进一次仍能记账（双重减一会把
     * size_t 减成极大值，后续排空断言随即失败）。
     */
    host->InstallRpcHandler(
        [](const inf::rpc::Request& request, const std::function<void()>& dispatched)
            -> fw::result<inf::rpc::Response> {
            dispatched();
            return fw::result<inf::rpc::Response>::ok(
                inf::rpc::Response::FromRequest(request));
        });
    auto ok_call = Call(caller.egress, endpoint, MakeRequest("rid-ok"));
    BOOST_REQUIRE(ok_call);
    BOOST_CHECK_EQUAL(ok_call.value().RequestId(), "rid-ok");

    /**
     * 判别点：异常栈展开已减一 → 排空成立。修前 inflight 停在 1 → TimedOut。
     */
    auto drained = framework_test::DrainTestHost(*host, Clock::now() + 2s);
    BOOST_CHECK_MESSAGE(
        drained,
        "in-flight count must be released when the handler unwinds by exception");
    if (!drained)
        BOOST_CHECK(drained.error().code == fw::ErrorCode::TimedOut);

    caller.Stop();
    framework_test::CloseTestHost(*host);
}

/**
 * T5：handler 抛异常的框架侧判别（真实 infra loopback，HTTP）。
 * infra 契约（`http/Server.hpp`：异常由边界捕获转 InternalError）把 handler
 * 异常在协程边界内吞掉 → 客户端收到 500 终态回复、进程不抛异常。但框架自己的
 * 在途记账仍必须归零——修前 inflight 永久 +1，下面的排空断言会真实失败（TimedOut）。
 */
BOOST_AUTO_TEST_CASE(loopback_http_handler_exception_drains_inflight) {
    if (!g_scheduler->IsInitialized()) {
        g_bbt_coroutine_config->m_cfg_static_thread_num = 5;
        g_bbt_coroutine_config->m_cfg_stack_size = 64 * 1024;
        g_scheduler->Start();
    }

    auto st = std::make_shared<PauseState>();
    framework_test::TestEngineFixture server;
    auto host = server.MakeHost(Limits(), {"127.0.0.1", 0}, "close-gate-http-exc");
    host->InstallHandler(
        [st](inf::IncomingCallContext, inf::http::IncomingRequest)
            -> fw::result<inf::http::Response> {
            st->calls.fetch_add(1);
            st->entered.Down();
            /**
             * 越过 _InvokeHttp 调用点
             */
            throw std::runtime_error("http handler boom");
        });
    BOOST_REQUIRE(framework_test::StartTestHost(*host));
    const auto endpoint = host->bound_endpoint();
    BOOST_REQUIRE(!endpoint.empty());

    auto http_state = StartHttpProbe(host->Dialer(), endpoint);

    /**
     * handler 已进入（抛异常前）
     */
    BOOST_REQUIRE(st->entered.WaitFor(5s));
    BOOST_CHECK_EQUAL(st->calls.load(), 1);
    /**
     * 客户端拿到终态回复：infra 边界把异常转 InternalError → 500。
     */
    BOOST_REQUIRE(http_state->done.WaitFor(5s));
    BOOST_REQUIRE(http_state->out.has_value());
    BOOST_REQUIRE_MESSAGE(
        bool(http_state->out.value()),
        "handler exception must yield a terminal reply, not an aborted connection");
    BOOST_CHECK_EQUAL(
        static_cast<int>(http_state->out.value().value().status_code), 500);

    /**
     * 判别点：异常栈展开已减一 → 排空成立。修前 inflight 停在 1 → TimedOut。
     */
    auto drained = framework_test::DrainTestHost(*host, Clock::now() + 2s);
    BOOST_CHECK_MESSAGE(
        drained,
        "framework in-flight count must be released on handler exception");
    BOOST_CHECK(host->http_owner_released());

    framework_test::CloseTestHost(*host);
}

/**
 * T6：真实 V2 loopback 的 handler 挂起时，WaitHandlersDone 超时且 RPC Server
 * 不得提前封口。放行后续等，RPC owner 封口 Server；Close 后等待 owner 释放。
 */
BOOST_AUTO_TEST_CASE(late_handler_waitstopped_failure_then_recover) {
    if (!g_scheduler->IsInitialized()) {
        g_bbt_coroutine_config->m_cfg_static_thread_num = 6;
        g_bbt_coroutine_config->m_cfg_stack_size = 64 * 1024;
        g_scheduler->Start();
    }
    BOOST_REQUIRE(g_scheduler->IsInitialized());

    struct Shared {
        std::atomic<int> calls{0};
        CoGate handler_gate;
        Latch entered{1};
        std::optional<fw::result<inf::rpc::Response>> out;
        Latch done{1};
    };
    auto st = std::make_shared<Shared>();

    framework_test::TestEngineFixture server;
    auto host = server.MakeHost(Limits(), {"127.0.0.1", 0}, "close-gate-late");
    host->InstallRpcHandler(
        [st](const inf::rpc::Request& request,
             const std::function<void()>& dispatched)
            -> fw::result<inf::rpc::Response> {
            dispatched();
            st->calls.fetch_add(1);
            st->entered.Down();
            st->handler_gate.Wait(Clock::now() + 30s);
            return fw::result<inf::rpc::Response>::ok(
                inf::rpc::Response::FromRequest(request));
        });
    BOOST_REQUIRE(framework_test::StartTestHost(*host));
    BOOST_REQUIRE(host->bound_address().has_value());
    BOOST_REQUIRE(host->has_rpc_server());

    CallerRuntime caller;
    caller.Start("close-gate-late-caller");
    const auto endpoint = host->bound_endpoint();

    bool succ = false;
    g_scheduler->RegistCoroutineTask(
        [st, egress = caller.egress, endpoint] {
            inf::CallOptions options;
            options.deadline = Clock::now() + 30s;
            st->out.emplace(
                bbt_co_await egress->Call("tcp://" + endpoint, MakeRequest("t6-1"), options));
            st->done.Down();
        },
        succ);
    BOOST_REQUIRE(succ);

    /**
     * handler 已过门并挂起（framework inflight==1 + infra inflight==1）。
     */
    BOOST_REQUIRE(st->entered.WaitFor(5s));
    BOOST_CHECK_EQUAL(st->calls.load(), 1);

    host->StopAccepting();

    /**
     * 有界期限：inflight>0 → TimedOut；此时 server 不得已被 Close/Stopped。
     */
    auto r1 = framework_test::DrainTestHost(*host, Clock::now() + 150ms);
    BOOST_CHECK_MESSAGE(!r1, "drain must fail while handler in-flight");
    if (!r1)
        BOOST_CHECK(r1.error().code == fw::ErrorCode::TimedOut);
    BOOST_REQUIRE(host->has_rpc_server());
    BOOST_CHECK(!host->rpc_server_closed());

    /**
     * 放行 → Deadline::max 续等：inflight 归零后由 RPC owner 封口 Server。
     */
    st->handler_gate.Open();
    BOOST_REQUIRE(st->done.WaitFor(5s));
    auto r2 = framework_test::DrainTestHost(*host, co::Deadline::max());
    BOOST_CHECK_MESSAGE(
        r2, "Deadline::max retry must complete full server drain+stop chain");

    BOOST_REQUIRE(host->has_rpc_server());
    BOOST_CHECK(host->rpc_server_closed());
    BOOST_CHECK(!host->rpc_owner_released());

    /**
     * Close 封口；随后等待 owner 释放。
     */
    framework_test::CloseTestHost(*host);
    BOOST_CHECK(host->rpc_owner_released());
    BOOST_CHECK(!host->has_rpc_server());
    BOOST_CHECK(!host->has_rpc_client());

    caller.Stop();
}

/**
 * T7：不经 StopAccepting/WaitHandlersDone，Close 后仍能等待 owner 释放。
 */
BOOST_AUTO_TEST_CASE(direct_close_on_started_host_releases_owners) {
    if (!g_scheduler->IsInitialized()) {
        g_bbt_coroutine_config->m_cfg_static_thread_num = 5;
        g_bbt_coroutine_config->m_cfg_stack_size = 64 * 1024;
        g_scheduler->Start();
    }
    BOOST_REQUIRE(g_scheduler->IsInitialized());

    auto probe = std::make_shared<CloseProbe>();
    framework_test::TestEngineFixture server;
    auto host = server.MakeHost(Limits(), {"127.0.0.1", 0}, "close-gate-direct-started");
    host->InstallRpcHandler(
        [probe](const inf::rpc::Request& request,
                const std::function<void()>& dispatched)
            -> fw::result<inf::rpc::Response> {
            dispatched();
            probe->calls.fetch_add(1);
            return fw::result<inf::rpc::Response>::ok(
                inf::rpc::Response::FromRequest(request));
        });
    BOOST_REQUIRE(framework_test::StartTestHost(*host));
    BOOST_REQUIRE(host->bound_address().has_value());

    framework_test::CloseTestHost(*host);
    BOOST_CHECK(host->rpc_owner_released());
    BOOST_CHECK(!host->has_rpc_server());
    BOOST_CHECK(!host->has_rpc_client());

    /**
     * 已释放的协议 owner 不会被再次打开。
     */
    framework_test::CloseTestHost(*host);
}

/**
 * T8：Close 立即返回（不等暂停的 handler），析构不因 joinable 线程 terminate；
 * 关闭原因经公共读口发布，handler 放行后安全返回（HandlerState 自持）。
 */
BOOST_AUTO_TEST_CASE(close_with_paused_handler_returns_without_waiting) {
    if (!g_scheduler->IsInitialized()) {
        g_bbt_coroutine_config->m_cfg_static_thread_num = 6;
        g_bbt_coroutine_config->m_cfg_stack_size = 64 * 1024;
        g_scheduler->Start();
    }
    BOOST_REQUIRE(g_scheduler->IsInitialized());

    auto st = std::make_shared<PauseState>();
    framework_test::TestEngineFixture server;
    auto host = server.MakeHost(Limits(), {"127.0.0.1", 0}, "close-gate-paused");
    host->InstallRpcHandler(
        [st](const inf::rpc::Request& request,
             const std::function<void()>& dispatched)
            -> fw::result<inf::rpc::Response> {
            dispatched();
            st->calls.fetch_add(1);
            st->entered.Down();
            st->gate.Wait(Clock::now() + 30s);
            st->returned.store(true);
            st->done.Down();
            return fw::result<inf::rpc::Response>::ok(
                inf::rpc::Response::FromRequest(request));
        });
    BOOST_REQUIRE(framework_test::StartTestHost(*host));
    BOOST_REQUIRE(host->bound_address().has_value());

    CallerRuntime caller;
    caller.Start("close-gate-paused-caller");
    const auto endpoint = host->bound_endpoint();

    bool registered = false;
    g_scheduler->RegistCoroutineTask(
        [egress = caller.egress, endpoint] {
            inf::CallOptions options;
            options.deadline = Clock::now() + 5s;
            auto ignored =
                bbt_co_await egress->Call("tcp://" + endpoint, MakeRequest("t8-1"), options);
            (void)ignored;
        },
        registered);
    BOOST_REQUIRE(registered);
    BOOST_REQUIRE(st->entered.WaitFor(5s));
    BOOST_CHECK_EQUAL(st->calls.load(), 1);

    const auto begin = Clock::now();
    host->Close(fw::MakeError(fw::ErrorCode::Unavailable, "owner abort"));
    const auto close_cost = Clock::now() - begin;
    /**
     * handler 仍暂停：Close 的返回不得依赖它完成。
     */
    BOOST_CHECK(!st->returned.load());
    BOOST_CHECK_MESSAGE(close_cost < 2s,
                        "Close must not wait for paused handler");
    auto reason = host->CloseReason();
    BOOST_REQUIRE(reason.has_value());
    BOOST_CHECK(reason->code == fw::ErrorCode::Unavailable);
    BOOST_CHECK_EQUAL(reason->message, "owner abort");

    /**
     * 迟到进入者路径已被 Close 封口：排空等待立即拿到同一原因（不是硬编码文案）。
     */
    auto late = framework_test::DrainTestHost(*host, Clock::now() + 1s);
    BOOST_CHECK(!late);
    if (!late) {
        BOOST_CHECK(late.error().code == fw::ErrorCode::Unavailable);
        BOOST_CHECK_EQUAL(late.error().message, "owner abort");
    }

    /* 业务未完成时释放宿主，析构不 join；handler 自持 HandlerState。 */
    const auto destroy_begin = Clock::now();
    host.reset();
    BOOST_CHECK(Clock::now() - destroy_begin < 2s);
    BOOST_CHECK(!st->returned.load());
    st->gate.Open();
    BOOST_CHECK(st->done.WaitFor(5s));
    BOOST_CHECK(st->returned.load());

    caller.Stop();
}

/**
 * 在受管协程内执行 fn（生命周期入口的强制上下文），宿主线程限时 CV 等待。
 */
template <class F>
bool RunInManagedCoroutine(F&& fn,
                           std::chrono::milliseconds budget = std::chrono::milliseconds{10000}) {
    if (bbt::co::IsInCoroutineContext()) {
        fn();
        return true;
    }
    if (!g_scheduler->IsInitialized()) {
        g_bbt_coroutine_config->m_cfg_static_thread_num = 5;
        g_scheduler->Start();
    }
    struct Slot {
        std::mutex mtx;
        std::condition_variable cv;
        bool done = false;
        std::exception_ptr error;
    };
    auto slot = std::make_shared<Slot>();
    auto f = std::forward<F>(fn);
    bool submitted = false;
    g_scheduler->RegistCoroutineTask(
        [slot, f = std::move(f)]() mutable {
            try {
                f();
            } catch (...) { slot->error = std::current_exception(); }
            std::lock_guard<std::mutex> lk(slot->mtx);
            slot->done = true;
            slot->cv.notify_all();
        },
        submitted);
    if (!submitted)
        throw std::runtime_error("test coroutine submission rejected");
    std::unique_lock<std::mutex> lk(slot->mtx);
    const bool done = slot->cv.wait_for(lk, budget, [&] { return slot->done; });
    if (!done)
        std::terminate();
    if (slot->error)
        std::rethrow_exception(slot->error);
    return done;
}

fw::AppOptions CloseGateAppOpts() {
    return fw::AppOptions{}
        .SetAppLimits({64, 64, 64})
        .SetShutdownBudget(std::chrono::milliseconds{2000})
        .SetLifecycleBudget(std::chrono::milliseconds{2000})
        .SetNetworkLimits(Limits())
        .SetLocalIdentity("close-gate-app");
}

/**
 * T9：排空被宿主 Close 打断——CoStop 经 CloseReason 识别中断、记失败、
 * 撤销接纳并置 StopIncomplete，不 park；再次推进收口至 Stopped。
 * 旧 HostLifecycle「跳过 on_handlers_drained、走 on_release」在新模型的
 * 对应物：排空未证实时宿主同步 Close + 对象收口由再次推进承担。
 */
BOOST_AUTO_TEST_CASE(lifecycle_close_interrupts_drain_without_parking) {
    RunInManagedCoroutine([] {
        auto host = std::make_shared<InterruptStubHost>();
        auto app = fw::MakeCoAppForTest(
            CloseGateAppOpts(), fw::CoAppSeam{host, {}});
        BOOST_REQUIRE(app);
        auto r = bbt_co_await app->CoStart();
        BOOST_REQUIRE(r);

        /**
         * 宿主在排空等待中被外部 Close 打断：WaitHandlersDone 立即返回
         * 已发布原因（排空未被证实）。closer 经 wait_started 等排空已
         * 真正开始（WaitHandlersDone 进入）后再 Close——不赌 CoStop 与
         * CloseReason 检查的相对时序；等不到（5s 有界）时本用例断言自然
         * 失败，不静默通过。
         */
        std::atomic<bool> closer_saw_drain{false};
        std::thread closer([&] {
            closer_saw_drain.store(host->wait_started.WaitFor(5s));
            host->Close(fw::MakeError(fw::ErrorCode::Unavailable, "owner abort"));
        });
        r = bbt_co_await app->CoStop();
        closer.join();
        BOOST_CHECK_MESSAGE(closer_saw_drain.load(),
                            "closer must fire after drain started");

        BOOST_REQUIRE(r);
        BOOST_CHECK(app->State() == fw::AppState::StopIncomplete);
        const auto failures = app->LifecycleFailures();
        BOOST_REQUIRE(!failures.empty());
        bool interrupted = false;
        for (const auto& f : failures)
            if (f.phase == "wait_handlers_done" &&
                f.message.find("owner abort") != std::string::npos)
                interrupted = true;
        BOOST_CHECK_MESSAGE(interrupted,
                            "failure list must record the close interrupt");
        const auto reason = host->CloseReason();
        BOOST_REQUIRE(reason);
        BOOST_CHECK(reason->code == fw::ErrorCode::Unavailable);
        BOOST_CHECK_EQUAL(reason->message, "owner abort");
        BOOST_CHECK(host->close_calls.load() >= 1);

        r = bbt_co_await app->CoStop();
        BOOST_REQUIRE(r);
        BOOST_CHECK(app->State() == fw::AppState::Stopped);
    });
}

/**
 * T10：第一次排空超时（宿主随收口被同步 Close）、再次推进不重排空——
 * 第二/后续 WaitHandlersDone 不再被调用（CloseReason 打断），收口至
 * Stopped；未完成项与失败清单在两次推进间可观察。
 */
BOOST_AUTO_TEST_CASE(lifecycle_close_during_retry_skips_redrain) {
    RunInManagedCoroutine([] {
        auto host = std::make_shared<InterruptStubHost>();
        host->fail_first_with_timeout.store(true);
        auto app = fw::MakeCoAppForTest(
            CloseGateAppOpts(), fw::CoAppSeam{host, {}});
        BOOST_REQUIRE(app);
        auto r = bbt_co_await app->CoStart();
        BOOST_REQUIRE(r);

        r = bbt_co_await app->CoStop();
        BOOST_REQUIRE(r);
        BOOST_CHECK(app->State() == fw::AppState::StopIncomplete);
        /**
         * 首次排空超时 → 宿主被同步 Close（owner_closed 可观察）。
         */
        BOOST_CHECK(host->owner_closed.load());
        BOOST_CHECK(host->close_calls.load() >= 1);
        BOOST_CHECK(host->wait_calls.load() == 1);
        const auto reason = host->CloseReason();
        BOOST_REQUIRE(reason);
        BOOST_CHECK(reason->code == fw::ErrorCode::TimedOut);
        BOOST_CHECK_EQUAL(reason->message, "budget");

        r = bbt_co_await app->CoStop();
        BOOST_REQUIRE(r);
        BOOST_CHECK(app->State() == fw::AppState::Stopped);
        /**
         * 不重排空：宿主已 Close，第二段不再调 WaitHandlersDone。
         */
        BOOST_CHECK(host->wait_calls.load() == 1);
        BOOST_CHECK(app->PendingCleanup().empty());
        const auto retained = host->CloseReason();
        BOOST_REQUIRE(retained);
        BOOST_CHECK(retained->code == fw::ErrorCode::TimedOut);
        BOOST_CHECK_EQUAL(retained->message, "budget");
    });
}

/**
 * T11：在途出站 RpcCall 挂起期间宿主 Close，后续出站调用被立即拒绝；
 * 仅当在途出站调用归还出站槽位后，RPC owner 才释放。
 */
BOOST_AUTO_TEST_CASE(close_seals_egress_and_drains_inflight_outbound_before_owner_release) {
    if (!g_scheduler->IsInitialized()) {
        g_bbt_coroutine_config->m_cfg_static_thread_num = 6;
        g_bbt_coroutine_config->m_cfg_stack_size = 64 * 1024;
        g_scheduler->Start();
    }
    BOOST_REQUIRE(g_scheduler->IsInitialized());

    auto st = std::make_shared<PauseState>();
    framework_test::TestEngineFixture server_engine;
    auto server_host = server_engine.MakeHost(
        Limits(), inf::ListenAddress{"127.0.0.1", 0}, "close-gate-outbound-server");
    server_host->InstallRpcHandler(
        [st](const inf::rpc::Request& request,
             const std::function<void()>& dispatched)
            -> fw::result<inf::rpc::Response> {
            dispatched();
            st->calls.fetch_add(1);
            st->entered.Down();
            st->gate.Wait(Clock::now() + 10s);
            st->returned.store(true);
            return fw::result<inf::rpc::Response>::ok(
                inf::rpc::Response::FromRequest(request));
        });
    BOOST_REQUIRE(framework_test::StartTestHost(*server_host));
    const auto endpoint = server_host->bound_endpoint();
    BOOST_REQUIRE(!endpoint.empty());

    framework_test::TestEngineFixture client_engine;
    auto client_host = client_engine.MakeHost(
        Limits(), inf::ListenAddress{"127.0.0.1", 0}, "close-gate-outbound-client");
    BOOST_REQUIRE(framework_test::StartTestHost(*client_host));
    BOOST_REQUIRE(client_host->has_rpc_client());

    auto inflight_done = std::make_shared<std::promise<fw::result<inf::rpc::Response>>>();
    auto inflight_future = inflight_done->get_future();
    auto outbound_returned_before_owner_release = std::make_shared<std::atomic<bool>>(false);
    auto outbound_settled = std::make_shared<std::atomic<bool>>(false);
    bool submitted = false;
    bbtco_noexcept(&submitted) [client_host, endpoint, inflight_done, outbound_returned_before_owner_release, outbound_settled]() {
        inf::rpc::Request req("svc", "Hold");
        req.SetRequestId("outbound-drain-1")
            .SetReply(inf::rpc::ReplyMode::Required)
            .SetTraffic(inf::rpc::TrafficClass::Service)
            .SetRequestSchema("req")
            .SetResponseSchema("resp");
        inf::CallOptions opts;
        opts.deadline = Clock::now() + 5s;
        auto res = bbt_co_await client_host->RpcCall("tcp://" + endpoint, req, opts);
        outbound_returned_before_owner_release->store(!client_host->rpc_owner_released(), std::memory_order_release);
        outbound_settled->store(true, std::memory_order_release);
        inflight_done->set_value(std::move(res));
    };
    BOOST_REQUIRE(submitted);
    BOOST_REQUIRE(st->entered.WaitFor(3s));
    BOOST_CHECK(!outbound_settled->load(std::memory_order_acquire));
    BOOST_CHECK(!client_host->rpc_owner_released());

    client_host->Close(framework_test::TestCloseReason());

    auto rejected_done = std::make_shared<std::promise<fw::result<inf::rpc::Response>>>();
    auto rejected_future = rejected_done->get_future();
    bool rejected_submitted = false;
    bbtco_noexcept(&rejected_submitted) [client_host, endpoint, rejected_done]() {
        inf::rpc::Request req("svc", "AfterClose");
        req.SetRequestId("outbound-drain-2")
            .SetReply(inf::rpc::ReplyMode::Required)
            .SetTraffic(inf::rpc::TrafficClass::Service)
            .SetRequestSchema("req")
            .SetResponseSchema("resp");
        inf::CallOptions opts;
        opts.deadline = Clock::now() + 2s;
        auto res = bbt_co_await client_host->RpcCall("tcp://" + endpoint, req, opts);
        rejected_done->set_value(std::move(res));
    };
    BOOST_REQUIRE(rejected_submitted);
    BOOST_REQUIRE(rejected_future.wait_for(2s) == std::future_status::ready);
    const auto rejected = rejected_future.get();
    BOOST_REQUIRE(!rejected);
    BOOST_CHECK(rejected.error().code == fw::ErrorCode::RuntimeUnavailable);

    BOOST_REQUIRE(framework_test::WaitTestOwners(*client_host, Clock::now() + 3s));
    BOOST_CHECK(client_host->rpc_owner_released());
    BOOST_CHECK(!client_host->has_rpc_client());
    BOOST_REQUIRE(inflight_future.wait_for(2s) == std::future_status::ready);
    const auto inflight_res = inflight_future.get();
    BOOST_CHECK(!inflight_res);
    BOOST_CHECK(outbound_settled->load(std::memory_order_acquire));
    BOOST_CHECK(outbound_returned_before_owner_release->load(std::memory_order_acquire));

    st->gate.Open();
    framework_test::CloseTestHost(*server_host);
    BOOST_CHECK(server_host->rpc_owner_released());
}

BOOST_AUTO_TEST_SUITE_END()
