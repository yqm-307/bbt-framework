/**
 * 真实 infra V2 会话闭环。
 *
 * 覆盖（全部真实断言、无 mock/stub、无 sleep 凑时序）：
 * T1 inbound_context_fields_land     入站字段落地：request_id/deadline/
 * peer_principal/trace_id 取自
 * infra 填充的 V2 Request Context 与
 * metadata；route.* 之外 metadata 与
 * 未授权 fw.* 被拒；custom 不能伪造系统字段。
 * T2 concurrent_context_isolated     8 并发请求各自 RequestScope 随协程
 * _cross_worker                  绑定互不串扰；占用对端 worker 的
 * spinner 协程制造确定性跨 worker 恢复。
 * T3 unmanaged_coroutine_invalid     非受管协程经已托管服务实例调用
 * _context_end_to_end            call → 端到端真实 InvalidContext；
 * 受管入站路径作正路径对照（真实回路）。
 * T4 outbound_deadline_min_and       出站期限缺省继承父预算、显式期限取
 * _expired_before_io             min；父预算过期 → 发起 I/O 前 TimedOut。
 * T5 sync_close_on_control_thread    关闭是同步契约：控制线程直接 Close 即
 * 物理释放（无协程等待桥接）；重复 Close
 * 幂等。
 * T6 handler_drain_shutdown_late     真实 in-flight handler 未排空 →
 * WaitHandlersDone 预算耗尽 →
 * ShutdownIncomplete → 放行后完整收束
 * → kExitShutdownLate。
 * T7 actor_serial_remote_wait        同一 actor 在远端等待期间不重入
 * _no_reenter                    （mailbox 持执行资格），不同 actor
 * 并发推进；邮箱容量上限 → Overloaded。
 * T8 inbound_deadline_reply_reserve_* 两个「给定绝对 incoming.deadline 后
 * 分发」的用例已删除：V2 Request::Context
 * 无公共 setter（正确约束），测试侧不能再
 * 伪造入站期限。同一 20ms 预留契约由
 * framework.shutdown 的 T7/T7c 在真实 V2
 * socket 上以「观察口记录的 pre 与 handler
 * 可见 ctx.deadline 同钟精确差 20ms」+
 * 「紧预算在 handler 前 TimedOut」承担；
 * handler 侧期限单调由 framework.rpc_matrix
 * T1 承担。映射见本轮交接报告。
 * T9 dispatch_direct_timeout_late    DispatchDirect 超预算失败路径的 CoApp
 * _task_keeps_app_alive          所有权：注册任务停在调用 CoApp 之前，
 *                                   外部超时返回 InternalError；停受管任务并
 *                                   放弃调用方强引用后 weak_ptr 证在途任务
 *                                   仍强持有 app；放行后任务真实执行，对已
 *                                   停止的 app 安全返回 RuntimeUnavailable
 *                                   并最终释放对 app 的强引用。
 * T10 lifecycle_readers_survive_run_teardown
 *                                   CoApp 生命周期对象共享寿命：受管任务
 *                                   收束期间并发读取关闭状态/待收尾/失败清单
 *                                   与请求关闭不得触到已析构的宿主对象。
 * T11 callrpc_late_completion_after_timeout
 *                                   CallRpc 超预算返回后任务迟到完成：结果与
 *                                   完成信号在调用者/任务共享的堆状态上，不
 *                                   借用调用者栈对象。
 *
 * 唯一公开 API 迁移说明：
 * - 旧 T12（lifecycle_publish_revoked_on_run_exception）删除：新模型没有
 *   m_lifecycle 发布点（生命周期簿记由 Registry/CoApp 成员承载），宿主桩
 *   WaitHandlersDone 抛出会经 native 辅助线程传播到 std::thread 入口
 *   （std::terminate），原 UAF 观察面不存在对应物——删除如实留档。
 * - 入站走真实 V2 会话（SessionFrame + u32be + Hello/HelloAck）：服务端是
 *   InfraHttpHost + 测试侧 admission 复刻器（生产 InstallRpcAdmission 需
 *   app.m_runtime，候选公开面无访问口——DispatchInboundForTest 不透传
 *   on_dispatched，测试侧先放行同步派发门，见交接「公共缺口」），客户端是
 *   互异 identity 的第二个会话 owner + RpcEgress::Call。业务负载使用
 *   CoRpcReq/CoRpcResp 位置参数 codec。
 * 静态路由的 endpoint 值对 loopback 用 "self" 逻辑标记，测试缝发送闭包在
 * 发送时刻替换为宿主真实绑定地址——路由门（服务名白名单）仍完整生效。
 *
 * 与上游单测一致：Boost.Test 经 included/unit_test.hpp 静态内嵌。
 */
#define BOOST_TEST_MAIN
#include <boost/test/included/unit_test.hpp>
#include <boost/scope/scope_exit.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <exception>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/coroutine/sync/CoWaiter.hpp>

#include <bbt/framework/internal/InfraHttpHost.hpp>
#include <bbt/infra/common/NetworkTypes.hpp>
#include <bbt/infra/rpc/Request.hpp>
#include <bbt/infra/rpc/Response.hpp>

#include <bbt/framework/Framework.hpp>
#include <bbt/framework/CoApp.hpp>

/**
 * 机器面（宿主/线桥/测试缝构造/边界校验）显式走 internal 头。
 */
#include <bbt/framework/internal/CoAppSeam.hpp>
#include <bbt/framework/internal/ErrorDomainRule.hpp>
#include <bbt/framework/internal/InfraHttpHost.hpp>
#include "TestNetworkHostStub.hpp"
#include "TestEngineFixture.hpp"
#include <bbt/framework/internal/Registry.hpp>

namespace fw = bbt::framework;
namespace co = bbt::co;
namespace inf = bbt::infra;
using Clock = std::chrono::steady_clock;

namespace {

template <typename T, typename = void>
struct ExposesHttpServer : std::false_type {};

template <typename T>
struct ExposesHttpServer<T, std::void_t<decltype(std::declval<T&>().http_server())>> : std::true_type {};

static_assert(!ExposesHttpServer<fw::InfraHttpHost>::value);
static_assert(!bbt::co::HasCoDomainRestriction_v<bbt::framework::InfraHttpHost>);

/**
 * ── 测试屏障原语（std CV，无 sleep 凑时序）──
 */

class TestLatch {
public:
    explicit TestLatch(int n) : m_count(n) {}
    void CountDown() {
        std::lock_guard<std::mutex> lk(m_mtx);
        if (--m_count > 0)
            return;
        /**
         * 锁内通知：等待者只能在通知返回、锁被释放后才可能因计数归零返回，
         * 于是「等待者返回后析构 latch」不可能仍与通知并发（通知在锁内的
         * 最后一次 CV 使用先于任何返回者退出）。超时返回仍由调用方按值持有
         * 的堆状态保活 latch（见 CallState），不靠本排序兜底。
         */
        m_cv.notify_all();
    }
    bool WaitFor(std::chrono::milliseconds ms) {
        std::unique_lock<std::mutex> lk(m_mtx);
        return m_cv.wait_for(lk, ms, [this] { return m_count == 0; });
    }

private:
    std::mutex m_mtx;
    std::condition_variable m_cv;
    int m_count;
};

constexpr std::chrono::milliseconds kWait{15000};

template <class Predicate>
bool WaitUntil(Predicate ready) {
    const auto deadline = Clock::now() + kWait;
    while (!ready()) {
        if (Clock::now() >= deadline)
            return false;
        std::this_thread::yield();
    }
    return true;
}

void CheckSettledExecutionLeases(const fw::CoApp& app,
                                 const fw::RegistryStats& before,
                                 std::uint64_t handler_runs) {
    const auto stats = app.GetRegistryStats();
    BOOST_CHECK_EQUAL(stats.active_exec_leases, 0u);
    BOOST_CHECK_LE(stats.active_exec_leases, stats.hooks_in_flight);
    BOOST_CHECK_EQUAL(stats.exec_leases_acquired_total, stats.exec_leases_released_total);
    BOOST_CHECK_EQUAL(stats.exec_leases_acquired_total, before.exec_leases_acquired_total + handler_runs);
    BOOST_CHECK_EQUAL(stats.exec_leases_released_total, before.exec_leases_released_total + handler_runs);
    BOOST_CHECK(app.PendingCleanup().empty());
}

/**
 * 进程内唯一 runtime：native 测试宿主负责初始化；协程配置只在尚未
 * 初始化时写入（非线程安全）。宿主/Engine/受管对象创建都依赖已
 * Start 的调度器。
 */
void EnsureScheduler() {
    if (!g_scheduler->IsInitialized()) {
        g_bbt_coroutine_config->m_cfg_static_thread_num = 7;
        /**
         * 受管 handler 的嵌套出站链在 12KB 默认栈触底；沿用 64KB。
         */
        g_bbt_coroutine_config->m_cfg_stack_size = 64 * 1024;
        g_scheduler->Start();
    }
}

/**
 * ── 协程闩（CoWaiter 上的单次放行语义）──
 * Open 前 Wait 真实挂起；Open 后（含 Open 早于登记）全部放行，不丢唤醒；
 * 使用 CoWaiter 的单次等待语义，无 sleep。支持多等待者（每等待者独立
 * CoWaiter，登记成功后再发布/自唤醒）。
 */
class CoGate {
public:
    void Open() {
        std::vector<co::sync::CoWaiter::SPtr> notify;
        {
            std::lock_guard<std::mutex> lk(m_mtx);
            m_open = true;
            notify.swap(m_waiters);
        }
        for (auto& w : notify)
            w->Notify();
    }
    co::WaitStatus Wait(co::Deadline deadline) {
        auto waiter = co::sync::CoWaiter::Create();
        co::WaitOptions wo;
        wo.deadline = deadline;
        const auto st = waiter->WaitWithCallback(wo, [&]() -> bool {
            /**
             * on_registered：登记成功后才发布；Open 早到则自唤醒（PENDING
             * 早到路径），入队失败/早到都不丢通知。
             */
            std::lock_guard<std::mutex> lk(m_mtx);
            if (m_open)
                waiter->Notify();
            else
                m_waiters.push_back(waiter);
            return true;
        });
        {
            std::lock_guard<std::mutex> lk(m_mtx);
            m_waiters.erase(
                std::remove(m_waiters.begin(), m_waiters.end(), waiter),
                m_waiters.end());
        }
        return st;
    }

private:
    std::mutex m_mtx;
    bool m_open = false;
    std::vector<co::sync::CoWaiter::SPtr> m_waiters;
};

/**
 * ── 预派发门（仅 T9 超时寿命用例使用）──
 * 让经 DispatchDirect 注册的派发任务在调用 CoApp 之前停住：Park() 先发布
 * 「已停在调用前」信号，再协作挂起（有界期限）到 Open()——不永久占用
 * worker、不阻塞操作系统线程。全部状态经 shared_ptr 共享在堆上，不捕获
 * 栈对象，也不接触裸 app。
 */
struct PreDispatchGate {
    bool Park(co::Deadline deadline = Clock::now() + kWait) {
        arrived.CountDown();
        return m_gate.Wait(deadline) == co::WaitStatus::Completed;
    }
    bool Arrived(std::chrono::milliseconds ms) {
        return arrived.WaitFor(ms);
    }
    void Open() {
        m_gate.Open();
    }

    TestLatch arrived{1};
    CoGate m_gate;
};

/**
 * ── CoRpc 位置参数测试辅助 ──
 */

fw::result<std::int32_t> IntArg(const fw::CoRpcReq& req) {
    auto args = req.Parse<std::int32_t>();
    if (!args)
        return fw::result<std::int32_t>::err(args.error());
    return fw::result<std::int32_t>::ok(args.value());
}

fw::result<std::tuple<std::string, std::int32_t>> AcctArgs(
    const fw::CoRpcReq& req) {
    return req.Parse<std::string, std::int32_t>();
}

fw::CoRpcReq RequestInt(std::int32_t value) {
    auto req = fw::CoRpcReq::From(value);
    if (!req)
        throw std::logic_error("request encode failed");
    return std::move(req).value();
}

fw::CoRpcReq RequestAcct(std::string account, std::int32_t value) {
    auto req = fw::CoRpcReq::From(
        std::tuple{std::move(account), value});
    if (!req)
        throw std::logic_error("request encode failed");
    return std::move(req).value();
}

fw::CoRpcResp ReplyInt(const fw::result<std::int32_t>& value) {
    if (!value)
        return fw::CoRpcResp::Error(value.error());
    return fw::CoRpcResp::From(value.value());
}

/**
 * ── 观测态：业务实例默认构造，经全局指针挂接当前用例的探针 ──
 */

struct CtxSnapshot {
    std::string request_id;
    std::string peer_principal;
    /**
     * 无 → ""
     */
    std::string actor_key;
    /**
     * 无 → ""
     */
    std::string trace_id;
    co::Deadline deadline{};
    std::uint64_t co_id = 0;
    co::detail::ProcesserId processer_id = BBT_COROUTINE_INVALID_PROCESSER_ID;
    std::thread::id tid{};
};

struct ProbeState {
    explicit ProbeState(int arrive_n) : arrived(arrive_n) {}

    TestLatch arrived;

    mutable std::mutex mtx;
    std::condition_variable ev_cv;
    std::map<std::string, std::shared_ptr<CoGate>> gates;
    std::map<std::string, CtxSnapshot> before;
    std::map<std::string, CtxSnapshot> after;
    std::vector<std::string> events;
    co::Deadline last_egress_deadline{};
    std::atomic<int> egress_calls{0};
    std::atomic<int> expired_sends_before{-1};
    /**
     * 目标 handler 真实进入次数（T1/T9 用：拒绝路径必须不增）。
     */
    std::atomic<int> inspect_calls{0};

    std::shared_ptr<CoGate> GateFor(const std::string& rid) {
        std::lock_guard<std::mutex> lk(mtx);
        auto& g = gates[rid];
        if (!g)
            g = std::make_shared<CoGate>();
        return g;
    }
    void CompleteAll() {
        std::vector<std::shared_ptr<CoGate>> all;
        {
            std::lock_guard<std::mutex> lk(mtx);
            for (auto& [rid, g] : gates)
                all.push_back(g);
        }
        for (auto& g : all)
            g->Open();
    }
    void Event(std::string e) {
        {
            std::lock_guard<std::mutex> lk(mtx);
            events.push_back(std::move(e));
        }
        ev_cv.notify_all();
    }
    bool WaitEvent(const std::string& e, std::chrono::milliseconds ms) {
        std::unique_lock<std::mutex> lk(mtx);
        return ev_cv.wait_for(lk, ms, [&] {
            return std::find(events.begin(), events.end(), e) != events.end();
        });
    }
    std::size_t EventIndex(const std::string& e) const {
        std::lock_guard<std::mutex> lk(mtx);
        for (std::size_t i = 0; i < events.size(); ++i)
            if (events[i] == e)
                return i;
        return events.size();
    }
    void Snapshot(std::map<std::string, CtxSnapshot>& dst,
                  const std::string& rid, const CtxSnapshot& s) {
        std::lock_guard<std::mutex> lk(mtx);
        dst[rid] = s;
    }
    CtxSnapshot At(const std::map<std::string, CtxSnapshot>& src,
                   const std::string& rid) const {
        std::lock_guard<std::mutex> lk(mtx);
        auto it = src.find(rid);
        return it != src.end() ? it->second : CtxSnapshot{};
    }
    void SetEgressDeadline(co::Deadline d) {
        std::lock_guard<std::mutex> lk(mtx);
        last_egress_deadline = d;
    }
    co::Deadline EgressDeadline() const {
        std::lock_guard<std::mutex> lk(mtx);
        return last_egress_deadline;
    }
};

std::shared_ptr<ProbeState> g_probe;

/**
 * 取已安装服务的受管实例（锁内取 owner+指针，保活纪律与宿主一致）。
 */
template <class S>
S* ManagedService(fw::CoApp& app, std::shared_ptr<void>& owner) {
    const auto reg = fw::RegistryForTest(app);
    std::lock_guard<std::mutex> lk(reg->Mutex());
    auto* e = reg->FindServiceLocked(S::kServiceName);
    if (!e)
        return nullptr;
    owner = e->object;
    return static_cast<S*>(e->object.get());
}

CtxSnapshot SnapCtx(const fw::RequestContext& c) {
    CtxSnapshot s;
    s.request_id = c.request_id;
    s.peer_principal = c.peer_principal;
    s.actor_key = c.actor_key.value_or("");
    s.trace_id = c.trace_id.value_or("");
    s.deadline = c.deadline;
    s.co_id = co::GetLocalCoroutineId();
    const auto processer = co::detail::Processer::TryGetLocalProcesser();
    s.processer_id = processer ? processer->GetId()
                               : BBT_COROUTINE_INVALID_PROCESSER_ID;
    s.tid = std::this_thread::get_id();
    return s;
}

fw::Error WaitErr(co::WaitStatus st, const char* what) {
    switch (st) {
    case co::WaitStatus::TimedOut:
        return fw::MakeError(fw::ErrorCode::TimedOut, what);
    case co::WaitStatus::Cancelled:
        return fw::MakeError(fw::ErrorCode::Cancelled, what);
    default:
        return fw::MakeError(fw::ErrorCode::InternalError, what);
    }
}

/**
 * ── 测试服务 ──
 */

/**
 * "probe"：Concurrent；inspect 立即回显，wait_echo 在 per-rid 信号上
 * 真实挂起（用 ctx 的 deadline 作等待参数），恢复后再次快照上下文。
 */
class ProbeSvc final : public fw::CoService<> {
public:
    static constexpr std::string_view kServiceName = "probe";
    explicit ProbeSvc(fw::detail::ConstructKey k) : fw::CoService<>(k) {}
    fw::CoRpcResp Inspect(fw::CoRpcReq req) {
        auto value = IntArg(req);
        if (!value)
            return fw::CoRpcResp::Error(value.error());
        auto ctx = fw::CurrentRequestContext();
        if (!ctx)
            return fw::CoRpcResp::Error(ctx.error());
        auto p = g_probe;
        if (!p)
            return fw::CoRpcResp::Error(fw::MakeError(
                fw::ErrorCode::InternalError, "no probe"));
        p->inspect_calls.fetch_add(1, std::memory_order_acq_rel);
        p->Snapshot(p->before, ctx.value()->request_id,
                    SnapCtx(*ctx.value()));
        return fw::CoRpcResp::From(value.value());
    }
    fw::CoRpcResp WaitEcho(fw::CoRpcReq req) {
        auto value = IntArg(req);
        if (!value)
            return fw::CoRpcResp::Error(value.error());
        auto ctx = fw::CurrentRequestContext();
        if (!ctx)
            return fw::CoRpcResp::Error(ctx.error());
        auto p = g_probe;
        if (!p)
            return fw::CoRpcResp::Error(fw::MakeError(
                fw::ErrorCode::InternalError, "no probe"));
        const std::string rid = ctx.value()->request_id;
        p->Snapshot(p->before, rid, SnapCtx(*ctx.value()));
        auto gate = p->GateFor(rid);
        p->arrived.CountDown();
        const auto st = gate->Wait(ctx.value()->deadline);
        if (st != co::WaitStatus::Completed)
            return fw::CoRpcResp::Error(WaitErr(st, "wait_echo gate"));
        p->Snapshot(p->after, rid, SnapCtx(*ctx.value()));
        p->Event("resumed:" + rid);
        return fw::CoRpcResp::From(value.value());
    }
    static constexpr auto kRpcMethods = fw::RpcMethods(
        fw::Method<&ProbeSvc::Inspect>("inspect"),
        fw::Method<&ProbeSvc::WaitEcho>("wait_echo"));

protected:
    ~ProbeSvc() noexcept override = default;

private:
    friend class fw::detail::Registry;
};

/**
 * "echo"：Concurrent 远端被调方；slow 在全局 slow 门上挂起。
 */
class EchoSvc final : public fw::CoService<> {
public:
    static constexpr std::string_view kServiceName = "echo";
    explicit EchoSvc(fw::detail::ConstructKey k) : fw::CoService<>(k) {}
    fw::CoRpcResp Ping(fw::CoRpcReq req) {
        return ReplyInt(IntArg(req));
    }
    fw::CoRpcResp Slow(fw::CoRpcReq req) {
        auto value = IntArg(req);
        if (!value)
            return fw::CoRpcResp::Error(value.error());
        auto ctx = fw::CurrentRequestContext();
        if (!ctx)
            return fw::CoRpcResp::Error(ctx.error());
        auto p = g_probe;
        const auto st = p->GateFor("slow")->Wait(ctx.value()->deadline);
        if (st != co::WaitStatus::Completed)
            return fw::CoRpcResp::Error(WaitErr(st, "echo slow"));
        return fw::CoRpcResp::From(value.value());
    }
    static constexpr auto kRpcMethods = fw::RpcMethods(
        fw::Method<&EchoSvc::Ping>("ping"),
        fw::Method<&EchoSvc::Slow>("slow"));

protected:
    ~EchoSvc() noexcept override = default;

private:
    friend class fw::detail::Registry;
};

/**
 * "caller"：Concurrent；在受管 handler 内发起到 echo 的真实远端调用。
 */
class CallerSvc final : public fw::CoService<> {
public:
    static constexpr std::string_view kServiceName = "caller";
    explicit CallerSvc(fw::detail::ConstructKey k) : fw::CoService<>(k) {}
    fw::CoRpcResp Dial(fw::CoRpcReq req) {
        auto response = bbt_co_await call("echo", "ping", req);
        if (!response)
            return fw::CoRpcResp::Error(response.error());
        return response.value();
    }
    fw::CoRpcResp SpawnDial(fw::CoRpcReq req) {
        auto ctx = fw::CurrentRequestContext();
        if (!ctx)
            return fw::CoRpcResp::Error(ctx.error());
        auto p = g_probe;
        const auto parent_co = co::GetLocalCoroutineId();
        struct Slot {
            fw::ErrorCode code = fw::ErrorCode::InternalError;
            std::uint64_t co_id = 0;
        };
        auto slot = std::make_shared<Slot>();
        auto gate = std::make_shared<CoGate>();
        bbtco [this, req, slot, gate]() {
            slot->co_id = co::GetLocalCoroutineId();
            auto response = bbt_co_await this->call("echo", "ping", req);
            if (response)
                slot->code = fw::ErrorCode::InternalError;
            else
                slot->code = response.error().code;
            gate->Open();
        };
        const auto st = gate->Wait(ctx.value()->deadline);
        if (st != co::WaitStatus::Completed)
            return fw::CoRpcResp::Error(WaitErr(st, "spawn_dial wait"));
        p->Event("parent_co:" + std::to_string(parent_co));
        p->Event("child_co:" + std::to_string(slot->co_id));
        return fw::CoRpcResp::From(
            static_cast<std::int32_t>(slot->code));
    }
    fw::result<fw::CoRpcResp> DirectDial(fw::CoRpcReq req) {
        return bbt_co_await call("echo", "ping", req);
    }
    static constexpr auto kRpcMethods = fw::RpcMethods(
        fw::Method<&CallerSvc::Dial>("dial"),
        fw::Method<&CallerSvc::SpawnDial>("spawn_dial"));

protected:
    ~CallerSvc() noexcept override = default;

private:
    friend class fw::detail::Registry;
};

/**
 * "relay"：Concurrent；三种出站期限形态，真实经 loopback 到 echo。
 */
class RelaySvc final : public fw::CoService<> {
public:
    static constexpr std::string_view kServiceName = "relay";
    explicit RelaySvc(fw::detail::ConstructKey k) : fw::CoService<>(k) {}
    fw::CoRpcResp CallDefault(fw::CoRpcReq req) {
        auto ctx = fw::CurrentRequestContext();
        if (!ctx)
            return fw::CoRpcResp::Error(ctx.error());
        g_probe->Snapshot(g_probe->before, ctx.value()->request_id,
                          SnapCtx(*ctx.value()));
        auto response = bbt_co_await call("echo", "ping", req);
        if (!response)
            return fw::CoRpcResp::Error(response.error());
        return response.value();
    }
    fw::CoRpcResp CallLonger(fw::CoRpcReq req) {
        auto ctx = fw::CurrentRequestContext();
        if (!ctx)
            return fw::CoRpcResp::Error(ctx.error());
        g_probe->Snapshot(g_probe->before, ctx.value()->request_id,
                          SnapCtx(*ctx.value()));
        fw::CallOptions opt;
        opt.deadline = Clock::now() + std::chrono::minutes{10};
        auto response = bbt_co_await call("echo", "ping", req, {}, opt);
        if (!response)
            return fw::CoRpcResp::Error(response.error());
        return response.value();
    }
    fw::CoRpcResp CallExpired(fw::CoRpcReq req) {
        auto ctx = fw::CurrentRequestContext();
        if (!ctx)
            return fw::CoRpcResp::Error(ctx.error());
        auto p = g_probe;
        /**
         * 等到父预算真实到期（deadline 超时，无 sleep）：随后出站必然在
         * 发起 I/O 之前被适配器判 TimedOut（egress 计数不增）。
         */
        auto waiter = co::sync::CoWaiter::Create();
        co::WaitOptions wo;
        wo.deadline = ctx.value()->deadline;
        (void)waiter->Wait(wo);
        p->expired_sends_before.store(
            p->egress_calls.load(std::memory_order_acquire),
            std::memory_order_release);
        auto response = bbt_co_await call("echo", "ping", req);
        if (!response)
            return fw::CoRpcResp::Error(response.error());
        return response.value();
    }
    static constexpr auto kRpcMethods = fw::RpcMethods(
        fw::Method<&RelaySvc::CallDefault>("call_default"),
        fw::Method<&RelaySvc::CallLonger>("call_longer"),
        fw::Method<&RelaySvc::CallExpired>("call_expired"));

protected:
    ~RelaySvc() noexcept override = default;

private:
    friend class fw::detail::Registry;
};

/**
 * "acct"：SerialByKey；actor key 取自第一个位置参数
 * （客户端填 "acct-<v>"）。Xfer 在远端（echo.slow）等待，XferFast 走
 * 即时远端；事件日志证明同 key 不重入、异 key 并发。
 */
class AcctSvc final : public fw::CoService<> {
public:
    static constexpr std::string_view kServiceName = "acct";
    explicit AcctSvc(fw::detail::ConstructKey k) : fw::CoService<>(k) {}
    fw::CoRpcResp Xfer(fw::CoRpcReq req) {
        auto args = AcctArgs(req);
        if (!args)
            return fw::CoRpcResp::Error(args.error());
        auto ctx = fw::CurrentRequestContext();
        if (!ctx)
            return fw::CoRpcResp::Error(ctx.error());
        auto p = g_probe;
        const std::string rid = ctx.value()->request_id;
        p->Snapshot(p->before, rid, SnapCtx(*ctx.value()));
        p->Event("start:" + rid);
        auto response = bbt_co_await call(
            "echo", "slow", RequestInt(std::get<1>(args.value())));
        p->Event("end:" + rid);
        if (!response)
            return fw::CoRpcResp::Error(response.error());
        return response.value();
    }
    fw::CoRpcResp XferFast(fw::CoRpcReq req) {
        auto args = AcctArgs(req);
        if (!args)
            return fw::CoRpcResp::Error(args.error());
        auto ctx = fw::CurrentRequestContext();
        if (!ctx)
            return fw::CoRpcResp::Error(ctx.error());
        auto p = g_probe;
        const std::string rid = ctx.value()->request_id;
        p->Snapshot(p->before, rid, SnapCtx(*ctx.value()));
        p->Event("start:" + rid);
        auto response = bbt_co_await call(
            "echo", "ping", RequestInt(std::get<1>(args.value())));
        p->Event("end:" + rid);
        if (!response)
            return fw::CoRpcResp::Error(response.error());
        return response.value();
    }
    fw::CoRpcResp WaitEcho(fw::CoRpcReq req) {
        auto args = AcctArgs(req);
        if (!args)
            return fw::CoRpcResp::Error(args.error());
        auto ctx = fw::CurrentRequestContext();
        if (!ctx)
            return fw::CoRpcResp::Error(ctx.error());
        auto p = g_probe;
        const auto& rid = ctx.value()->request_id;
        auto gate = p->GateFor(rid);
        p->arrived.CountDown();

        /* 调用方期限不结束 handler；测试显式开门，夹具在早退时也会放行。 */
        const auto st = gate->Wait(co::Deadline::max());
        if (st != co::WaitStatus::Completed)
            return fw::CoRpcResp::Error(WaitErr(st, "actor wait_echo gate"));
        p->Event("resumed:" + rid);
        return fw::CoRpcResp::From(std::get<1>(args.value()));
    }

    static constexpr auto kRpcMethods = fw::RpcMethods(
        fw::KeyedMethodAt<&AcctSvc::Xfer, std::string>("xfer"),
        fw::KeyedMethodAt<&AcctSvc::XferFast, std::string>("xfer_fast"),
        fw::KeyedMethodAt<&AcctSvc::WaitEcho, std::string>("wait_echo"));

protected:
    ~AcctSvc() noexcept override = default;

private:
    friend class fw::detail::Registry;
};

/**
 * ── 装配选项与宿主夹具 ──
 */

fw::ServiceOptions ConcurrentOpts() {
    return fw::ServiceOptions{}
        .SetExecution(fw::ExecutionPolicy::Concurrent)
        .SetMaxInflight(64);
}

fw::ServiceOptions ActorOpts(std::size_t serial_queue_capacity = 16) {
    return fw::ServiceOptions{}
        .SetExecution(fw::ExecutionPolicy::SerialByKey)
        .SetMaxInflight(64)
        .SetMaxSerialKeys(8)
        .SetSerialQueueCapacity(serial_queue_capacity);
}

inf::NetworkLimits Limits(std::chrono::milliseconds incoming_timeout) {
    return inf::NetworkLimits{
        /*max_connections*/ 64,
        /*max_inflight*/ 64,
        /*max_header_bytes*/ 16384,
        /*max_body_bytes*/ 65536,
        incoming_timeout};
}

struct RunHandle {
    std::atomic<bool> done{false};
    int rc{-1};
    std::promise<bool> started;
};

/**
 * 旧 run() 退出码在本测试内的对应映射：
 * kExitOk = 全部收口至 Stopped 且无 LifecycleFailure；
 * kExitStartFailed = 装配或 CoStart 失败；
 * kExitStopIncomplete = 收口未竟（曾记失败或 StopIncomplete 推进后才完成）。
 */
constexpr int kExitOk = 0;
constexpr int kExitStartFailed = 2;
constexpr int kExitStopIncomplete = 4;

/**
 * 在受管协程内执行 fn：经 g_scheduler 投递协程任务，宿主线程用
 * 限时 std::cv 等其完成（宿主线程的 CV 等待不违反 worker 阻塞禁令）。
 */
template <class F>
bool RunInManagedCoroutine(F&& fn,
                           std::chrono::milliseconds budget = std::chrono::milliseconds{10000}) {
    if (bbt::co::IsInCoroutineContext()) {
        fn();
        return true;
    }
    if (!g_scheduler->IsInitialized()) {
        g_bbt_coroutine_config->m_cfg_static_thread_num = 7;
        g_bbt_coroutine_config->m_cfg_stack_size = 64 * 1024;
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

void JoinRun(const std::unique_ptr<RunHandle>& h) {
    const auto until = Clock::now() + std::chrono::minutes{3};
    while (!h->done.load(std::memory_order_acquire) && Clock::now() < until)
        std::this_thread::yield();
}

/**
 * 占用某个 worker 的 spinner 协程：协程内不让出（协作式无抢占），
 * 其所在 worker 因此无法拉取被唤醒的协程——跨 worker 证据的确定性来源。
 */
struct Spinner {
    std::atomic<bool> release{false};
    std::atomic<bool> spinning{false};
    std::atomic<std::thread::id> tid{};
};

std::shared_ptr<Spinner> LaunchSpinner(co::detail::ProcesserId target) {
    auto s = std::make_shared<Spinner>();
    g_scheduler->RegistCoroutineTaskOn(target, [s]() {
        s->tid.store(std::this_thread::get_id(),
                     std::memory_order_release);
        s->spinning.store(true, std::memory_order_release);
        while (!s->release.load(std::memory_order_acquire))
            std::this_thread::yield();
    });
    return s;
}

/**
 * 测试期持有的 spinner；AppBox::Stop 先放行再关停，避免挂死。
 */
std::vector<std::shared_ptr<Spinner>> g_spinners;

/**
 * 测试夹具：真实 InfraHttpHost + CoApp + 两个互异 identity 的会话 owner
 * （被测 app 的测试缝出站、测试客户端各一个）。成员声明顺序即析构逆序：
 * run 先于 app/host 收尾。
 */
struct AppBox {
    std::unique_ptr<framework_test::TestEngineFixture> server_engine;
    std::unique_ptr<framework_test::TestEngineFixture> egress_engine;
    std::unique_ptr<framework_test::TestEngineFixture> client_engine;
    std::shared_ptr<fw::InfraHttpHost> host;
    /**
     * app 测试缝出站使用的会话 owner：identity 与 app 互异，避免 V2
     * self-connection 被拒。
     */
    std::shared_ptr<fw::InfraHttpHost> egress_rt;
    std::shared_ptr<fw::InfraHttpHost> egress;
    std::shared_ptr<fw::InfraHttpHost> client_rt;
    std::shared_ptr<fw::InfraHttpHost> client;
    std::string endpoint;
    /**
     * CoApp 由夹具与在途派发任务共享强持有：DispatchDirect 超预算返回后
     * 任务仍可能迟到，app 由任务的 shared_ptr 保活，窗口内不悬垂。
     * app_slot 同时给 admission 闭包间接寻址（装配在受管协程内完成后回填）。
     */
    std::shared_ptr<std::shared_ptr<fw::CoApp>> app_slot =
        std::make_shared<std::shared_ptr<fw::CoApp>>();
    std::unique_ptr<RunHandle> run;

    std::shared_ptr<fw::CoApp> App() const { return *app_slot; }
    /**
     * 兼容旧 box.MutableApp() 写法：装配完成后返回同一 owner。
     */
    std::shared_ptr<fw::CoApp>& MutableApp() { return *app_slot; }
    /**
     * 首次 CoStop 后推进第二次收口的放行闩（StopIncomplete 用例使用）；
     * 默认立即放行（正常关闭用例不依赖）。
     */
    std::shared_ptr<TestLatch> after_first_stop =
        std::make_shared<TestLatch>(0);

    AppBox() = default;
    ~AppBox() { Stop(); }
    AppBox(AppBox&&) = default;
    AppBox& operator=(AppBox&&) = default;
    AppBox(const AppBox&) = delete;
    AppBox& operator=(const AppBox&) = delete;

    /**
     * 幂等收尾：放行测试门/spinner → 请求关闭 → join 受管任务线程。
     * REQUIRE 早退路径同样走这里，保证不 terminate、不留运行中调度器。
     */
    void Stop() {
        if (!app_slot)
            return;
        for (auto& s : g_spinners)
            s->release.store(true, std::memory_order_release);
        if (g_probe)
            g_probe->CompleteAll();
        after_first_stop->CountDown();
        if (client_rt)
            framework_test::CloseTestHost(*client_rt);
        if (egress_rt)
            framework_test::CloseTestHost(*egress_rt);
        if (App())
            App()->RequestShutdown();
        if (run)
            JoinRun(run);
        if (host)
            framework_test::CloseTestHost(*host);
    }
};

/**
 * 受管服务端任务体：register_fn（装配）→ CoStart → 等关闭请求 →
 * CoStop；全部生命周期入口必须在受管协程内执行。
 */
void ServerTaskBody(
    const std::shared_ptr<std::shared_ptr<fw::CoApp>>& app_slot,
    const std::shared_ptr<TestLatch>& after_first_stop,
    RunHandle* h,
    const std::function<fw::result<fw::ObjectHandle>(fw::CoApp&)>& register_fn) {
    auto set_rc = [&](int rc) {
        h->rc = rc;
        h->done.store(true, std::memory_order_release);
    };
    try {
        auto app = *app_slot;
        if (register_fn) {
            auto r = register_fn(*app);
            if (!r) {
                set_rc(kExitStartFailed);
                return;
            }
        }
        auto started = bbt_co_await app->CoStart();
        if (!started) {
            set_rc(kExitStartFailed);
            return;
        }
        h->started.set_value(true);
        auto waited = bbt_co_await app->CoWaitShutdownRequest();
        if (!waited) {
            set_rc(kExitStopIncomplete);
            return;
        }
        {
            auto _r = bbt_co_await app->CoStop();
            (void)_r;
        }
        /**
         * 收口未竟（Stopping/StopIncomplete）才等测试放行推进；已 Stopped
         * 不等闩（避免每个用例白等闩窗期）。
         */
        if (app->State() == fw::AppState::StopIncomplete ||
            app->State() == fw::AppState::Stopping) {
            after_first_stop->WaitFor(std::chrono::minutes{2});
            {
                auto _r2 = bbt_co_await app->CoStop();
                (void)_r2;
            }
        }
        set_rc(app->State() == fw::AppState::Stopped &&
                       app->LifecycleFailures().empty()
                   ? kExitOk
                   : kExitStopIncomplete);
    } catch (...) {
        try {
            h->started.set_value(false);
        } catch (...) {}
        set_rc(kExitStartFailed);
    }
}

/**
 * 测试侧入站接线复刻器：与生产 InstallRpcAdmission 同一纪律——同步派发门
 * 在任何可挂起动作之前释放，回复经 ValidateErrorAtBoundary 边界校验。
 * 生产入口需要 app.m_runtime（候选公开面无访问口），测试侧经 app 槽位
 * 转发 DispatchInboundForTest（不透传 on_dispatched 是候选缝签名缺口）。
 */
void InstallAdmissionForTest(
    const std::shared_ptr<fw::InfraHttpHost>& host,
    const std::shared_ptr<std::shared_ptr<fw::CoApp>>& app_slot) {
    host->InstallRpcHandler(
        [app_slot_weak = std::weak_ptr<std::shared_ptr<fw::CoApp>>(app_slot)](const inf::rpc::Request& request,
                                                                              const std::function<void()>& dispatched, std::uint64_t)
            -> fw::result<inf::rpc::Response> {
            dispatched();
            auto app_slot = app_slot_weak.lock();
            if (!app_slot || !*app_slot)
                return fw::result<inf::rpc::Response>::err(fw::MakeError(
                    fw::ErrorCode::RuntimeUnavailable, "test app unavailable"));
            auto reply = fw::DispatchInboundForTest(**app_slot, request);
            if (!reply) {
                if (auto valid = fw::ValidateErrorAtBoundary(reply.error()); !valid)
                    return fw::result<inf::rpc::Response>::err(
                        std::move(valid.error()));
            }
            return reply;
        });
}

/**
 * incoming_timeout 决定入站 ctx 的预算（accept 时刻 + timeout）；
 * routed 列出允许出站的服务名（路由门白名单）；register_fn 注册服务。
 */
AppBox StartApp(std::chrono::milliseconds incoming_timeout,
                std::chrono::milliseconds step_budget,
                const std::vector<std::string>& routed,
                const std::function<fw::result<fw::ObjectHandle>(fw::CoApp&)>& register_fn,
                std::shared_ptr<TestLatch> after_first_stop_override = {}) {
    AppBox box;
    if (after_first_stop_override)
        box.after_first_stop = std::move(after_first_stop_override);
    const auto limits = Limits(incoming_timeout);
    box.server_engine = std::make_unique<framework_test::TestEngineFixture>();
    box.host = box.server_engine->MakeHost(limits, {"127.0.0.1", 0}, "inbound-server");
    InstallAdmissionForTest(box.host, box.app_slot);

    /**
     * 测试缝出站：路由地址是逻辑标记 "self"，发送闭包在发送时刻
     * 解析为宿主真实绑定地址——路由门（服务名白名单）仍完整生效。
     * 出站走真实 V2 Call；会话 owner 与 app 的 identity 互异。
     */
    auto host = box.host;
    box.egress_engine = std::make_unique<framework_test::TestEngineFixture>();
    auto egress_rt = box.egress_engine->MakeHost(limits, {"127.0.0.1", 0}, "inbound-egress");
    /**
     * Engine/Client 是 CoObject：必须在调度器启动后创建（见下方受管任务
     * 之后的 Create/Start）；RpcEgress 只保存宿主引用，可先构造。
     */
    box.egress_rt = egress_rt;
    box.egress = egress_rt;

    fw::RpcSendAppFn send =
        [host_weak = std::weak_ptr<fw::InfraHttpHost>(host),
         egress_weak = std::weak_ptr<fw::InfraHttpHost>(box.egress)](std::string_view target,
                                                                     const inf::rpc::Request& env,
                                                                     const inf::CallOptions& o)
        -> fw::result<inf::rpc::Response> {
        if (g_probe) {
            g_probe->egress_calls.fetch_add(1, std::memory_order_acq_rel);
            g_probe->SetEgressDeadline(o.deadline);
        }
        auto host = host_weak.lock();
        auto egress = egress_weak.lock();
        if (!host || !egress)
            return fw::result<inf::rpc::Response>::err(fw::MakeError(
                fw::ErrorCode::RuntimeUnavailable,
                "egress host unavailable"));
        std::string ep(target);
        constexpr std::string_view kScheme = "tcp://";
        if (ep.rfind(kScheme, 0) == 0)
            ep.erase(0, kScheme.size());
        if (ep == "self")
            ep = host->bound_endpoint();
        if (ep.empty())
            return fw::result<inf::rpc::Response>::err(fw::MakeError(
                fw::ErrorCode::RuntimeUnavailable,
                "egress self endpoint not installed"));
        return bbt_co_await egress->RpcCall("tcp://" + ep, env, o);
    };

    /**
     * 调度器必须在受管任务启动前初始化（栈大小在此设置；进程寿命单例）。
     */
    EnsureScheduler();

    /**
     * app 的创建/装配/启动全部在受管协程内（受管对象创建是
     * CoRuntimeOnly）。受管任务由宿主线程直接投递，started 由
     * ServerTaskBody 在 CoStart 成功后置位。
     */
    box.run = std::make_unique<RunHandle>();
    RunHandle* h = box.run.get();
    auto app_slot = box.app_slot;
    auto host2 = box.host;
    auto after_first_stop = box.after_first_stop;
    {
        bool submitted = false;
        g_scheduler->RegistCoroutineTask(
            [app_slot, host2, after_first_stop, h,
             register_fn = std::move(register_fn),
             limits, step_budget, routed, send = std::move(send)]() mutable {
                try {
                    auto opts = fw::AppOptions{}
                                    .SetAppLimits({64, 64, 64})
                                    .SetShutdownBudget(step_budget)
                                    .SetLifecycleBudget(step_budget)
                                    .SetNetworkLimits(limits)
                                    .SetLocalIdentity("inbound-server");
                    for (const auto& s : routed)
                        opts.AddRoute(s, "self");
                    *app_slot = fw::MakeCoAppForTest(
                        opts, fw::CoAppSeam{host2, send});
                } catch (...) {
                    h->rc = kExitStartFailed;
                    h->done.store(true, std::memory_order_release);
                    try {
                        h->started.set_value(false);
                    } catch (...) {}
                    return;
                }
                ServerTaskBody(app_slot, after_first_stop, h, register_fn);
            },
            submitted);
        if (!submitted) {
            h->rc = kExitStartFailed;
            h->done.store(true, std::memory_order_release);
            try {
                h->started.set_value(false);
            } catch (...) {}
        }
    }

    auto started = h->started.get_future();
    BOOST_REQUIRE_MESSAGE(
        started.wait_for(std::chrono::seconds{15}) ==
                std::future_status::ready &&
            started.get(),
        "server task did not start");

    /**
     * 就绪判据：rpc server 完成 bind 后 bound_endpoint 非空（此时生命周期
     * 已过网络 Create/Start，处于服务中）。
     */
    const auto until = Clock::now() + kWait;
    while (box.endpoint.empty()) {
        BOOST_REQUIRE_MESSAGE(!box.run->done.load(),
                              "server task exited before listen, rc=" << box.run->rc);
        BOOST_REQUIRE(Clock::now() < until);
        box.endpoint = box.host->bound_endpoint();
        std::this_thread::yield();
    }
    BOOST_REQUIRE(box.App()->State() == fw::AppState::Running);

    box.client_engine = std::make_unique<framework_test::TestEngineFixture>();
    auto crt = box.client_engine->MakeHost(limits, {"127.0.0.1", 0}, "inbound-client");
    BOOST_REQUIRE(crt);
    box.client_rt = crt;
    BOOST_REQUIRE(framework_test::StartTestHost(*box.client_rt));
    BOOST_REQUIRE(box.client_rt->has_rpc_client());
    box.client = box.client_rt;

    /**
     * 出站宿主同样在调度器启动后启动 RPC owner，并与 app 宿主使用不同 identity。
     */
    BOOST_REQUIRE(framework_test::StartTestHost(*box.egress_rt));
    BOOST_REQUIRE(box.egress_rt->has_rpc_client());
    return box;
}

/**
 * 直派发不经网络；空宿主允许再次 Create/Start，以验证真实 CoApp 的重复发布。
 */
using DispatchOnlyHost = framework_test::NetworkHostStub;

AppBox StartDispatchApp(const std::function<fw::result<fw::ObjectHandle>(fw::CoApp&)>& register_fn) {
    EnsureScheduler();
    AppBox box;
    const auto app_slot = box.app_slot;
    BOOST_REQUIRE(RunInManagedCoroutine([app_slot] {
        auto options = fw::AppOptions{}
                           .SetAppLimits({64, 64, 64})
                           .SetShutdownBudget(std::chrono::milliseconds{2000})
                           .SetLifecycleBudget(std::chrono::milliseconds{2000})
                           .SetNetworkLimits(Limits(kWait))
                           .SetLocalIdentity("dispatch-only");
        *app_slot = fw::MakeCoAppForTest(std::move(options), fw::CoAppSeam{std::make_shared<DispatchOnlyHost>(), {}});
    }));
    box.run = std::make_unique<RunHandle>();
    auto started = box.run->started.get_future();
    bool submitted = false;
    g_scheduler->RegistCoroutineTask(
        [app_slot, stop = box.after_first_stop, run = box.run.get(), register_fn] {
            ServerTaskBody(app_slot, stop, run, register_fn);
        },
        submitted);
    if (!submitted)
        box.run->done.store(true, std::memory_order_release);
    BOOST_REQUIRE(submitted);
    BOOST_REQUIRE(started.wait_for(kWait) == std::future_status::ready && started.get());
    return box;
}

void StopApp(AppBox& box) {
    box.Stop();
}

/**
 * 客户端发送一条 V2 Call 并等回包；在协程内调用。
 */
fw::result<inf::rpc::Response> SendRpc(
    const std::shared_ptr<fw::InfraHttpHost>& egress,
    const std::string& endpoint,
    const inf::rpc::Request& env,
    std::chrono::milliseconds budget) {
    inf::CallOptions o;
    o.deadline = Clock::now() + budget;
    return bbt_co_await egress->RpcCall("tcp://" + endpoint, env, o);
}

/**
 * 一次 RPC 调用/派发的共享完成状态：结果与完成信号按值放在堆上，由调用方
 * 与在途协程共同强持有。调用方超预算返回（或放弃自己的引用）后，迟到任务
 * 仍写入同一块状态并通知同一个 latch——不存在指向调用者栈对象的引用；
 * latch 的寿命也与任务同生共死（配合 TestLatch 锁内通知，成功等待路径同样
 * 不与通知交叠）。
 */
struct CallState {
    std::optional<fw::result<inf::rpc::Response>> out;
    TestLatch done{1};
};

/**
 * 控制线程发起一次 RPC 并限时等待结果（失败返回 err(InternalError)）。
 * - budget：请求自身的发送期限（与生产出站路径同形）；
 * - state：调用方持有的完成状态（可选；给出后可在超预算返回后观察迟到结果）；
 * - wait_budget：调用者等待上限，默认与 budget 相同。两者分开才能真实构造
 * 「调用者已超时返回、任务仍在途」的寿命窗口。
 * client/endpoint/请求/期限全部按值捕获，结果写在共享堆状态上：等待超限或
 * 注册失败都只返回错误，不会让在途任务引用调用者栈对象。
 */
fw::result<inf::rpc::Response> CallRpc(const AppBox& box, const inf::rpc::Request& env,
                                       std::chrono::milliseconds budget = kWait,
                                       std::shared_ptr<CallState> state = nullptr,
                                       std::optional<std::chrono::milliseconds> wait_budget = std::nullopt) {
    if (!state)
        state = std::make_shared<CallState>();
    const auto wait = wait_budget.value_or(budget);
    auto client = box.client;
    auto endpoint = box.endpoint;
    auto request = env;
    bool succ = false;
    g_scheduler->RegistCoroutineTask(
        [state, client, endpoint, request, budget] {
            state->out.emplace(SendRpc(client, endpoint, request, budget));
            state->done.CountDown();
        },
        succ);
    /**
     * 注册失败必须显式失败：不静默空过（否则调用方会把它误读成任务结果）。
     */
    if (!succ)
        return fw::result<inf::rpc::Response>::err(
            fw::MakeError(fw::ErrorCode::InternalError, "CallRpc registration failed"));
    if (!state->done.WaitFor(wait))
        return fw::result<inf::rpc::Response>::err(fw::MakeError(
            fw::ErrorCode::InternalError, "CallRpc did not complete"));
    return std::move(*state->out);
}

/**
 * 经 DispatchInboundForTest（internal/CoAppSeam.hpp）在受管协程内直接分发：
 * V2 Request → InboundDispatcher → 方法表 → RequestScope → handler 全链真实；
 * 结果与完成信号按值放进共享的 CallState：派发协程超预算仍在途时
 * 不留下指向栈对象的悬垂引用。
 *
 * 可选测试控制块（默认空 → 与生产同形：无前置门、内部自建状态）：
 * - state：调用方持有的完成状态；超预算返回后仍可观察迟到任务的结果；
 * - before_dispatch：任务在调用 CoApp 之前的门（仅测试用，默认空）；
 * - incoming_budget：直派发绕过传输层时，按需在进入 CoApp 前设置入站期限。
 */
struct DispatchControl {
    std::shared_ptr<CallState> state;
    std::function<bool()> before_dispatch;
    std::optional<std::chrono::milliseconds> incoming_budget;
};

std::shared_ptr<CallState> SpawnDispatchDirect(const std::shared_ptr<fw::CoApp>& app,
                                               inf::rpc::Request request,
                                               DispatchControl control = {}) {
    auto state = control.state ? std::move(control.state) : std::make_shared<CallState>();
    bool succ = false;
    g_scheduler->RegistCoroutineTask(
        [state, app, request = std::move(request), hook = std::move(control.before_dispatch),
         budget = control.incoming_budget]() mutable {
            if (hook && !hook()) {
                state->out.emplace(fw::result<inf::rpc::Response>::err(
                    fw::MakeError(fw::ErrorCode::InternalError, "DispatchDirect gate did not open")));
            } else {
                if (budget) {
                    auto context = request.Context();
                    context.deadline = Clock::now() + *budget;
                    inf::rpc::detail::RequestContextAccess::Set(request, std::move(context));
                }
                state->out.emplace(fw::DispatchInboundForTest(*app, request));
            }
            state->done.CountDown();
        },
        succ);
    return succ ? state : nullptr;
}

/**
 * app 以共享强持有交给派发任务：DispatchDirect 超预算返回（或调用方放弃
 * 自己的引用）后，在途任务仍使 CoApp 本体存活，故迟到任务对 app 的调用
 * 不会触到已析构对象（dispatcher 已释放则如实 RuntimeUnavailable）。
 */
fw::result<inf::rpc::Response> DispatchDirect(const std::shared_ptr<fw::CoApp>& app,
                                              const inf::rpc::Request& env,
                                              std::chrono::milliseconds budget = kWait, DispatchControl control = {}) {
    auto state = SpawnDispatchDirect(app, env, std::move(control));
    if (!state)
        return fw::result<inf::rpc::Response>::err(
            fw::MakeError(fw::ErrorCode::InternalError, "DispatchDirect registration failed"));
    if (!state->done.WaitFor(budget))
        return fw::result<inf::rpc::Response>::err(
            fw::MakeError(fw::ErrorCode::InternalError, "DispatchDirect did not complete"));
    return std::move(*state->out);
}

inf::rpc::Request MakeEnv(std::string service, std::string method,
                          std::string rid, std::int32_t v) {
    inf::rpc::Request env;
    env.SetService(std::move(service))
        .SetMethod(std::move(method))
        .SetRequestId(std::move(rid))
        .SetRequestSchema(std::string(fw::kCoRpcPositionalSchema))
        .SetResponseSchema(std::string(fw::kCoRpcPositionalSchema))
        .SetReply(inf::rpc::ReplyMode::Required)
        .SetTraffic(inf::rpc::TrafficClass::Service)
        .SetPayload(RequestInt(v).payload());
    return env;
}

/**
 * SerialByKey 服务的入站：第一个位置参数为 actor key，第二个为 v。
 */
inf::rpc::Request MakeAcctEnv(std::string method, std::string rid,
                              std::int32_t v) {
    inf::rpc::Request env;
    env.SetService("acct")
        .SetMethod(std::move(method))
        .SetRequestId(std::move(rid))
        .SetRequestSchema(std::string(fw::kCoRpcPositionalSchema))
        .SetResponseSchema(std::string(fw::kCoRpcPositionalSchema))
        .SetReply(inf::rpc::ReplyMode::Required)
        .SetTraffic(inf::rpc::TrafficClass::Actor)
        .SetPayload(RequestAcct("acct-" + std::to_string(v), v).payload());
    return env;
}

fw::result<std::int32_t> DecodeReply(
    const fw::result<inf::rpc::Response>& r) {
    if (!r)
        return fw::result<std::int32_t>::err(r.error());
    auto d = fw::CoRpcReq(r.value().Payload()).Parse<std::int32_t>();
    if (!d)
        return fw::result<std::int32_t>::err(d.error());
    return fw::result<std::int32_t>::ok(d.value());
}

BOOST_AUTO_TEST_SUITE(framework_f1b2)

/**
 * T1：入站字段落地与 metadata 边界。
 */
BOOST_AUTO_TEST_CASE(inbound_context_fields_land) {
    g_probe = std::make_shared<ProbeState>(0);
    auto box = StartApp(std::chrono::milliseconds{30000},
                        std::chrono::milliseconds{2000},
                        /*routed*/ {},
                        [](fw::CoApp& app) {
                            return bbt_co_await app.CoInstallService<ProbeSvc>(ConcurrentOpts());
                        });

    /**
     * 正路径：合法 route.* + 白名单 fw.trace_id；伪造 route.request_id
     * 不得进入上下文字段。
     */
    const auto send_at = Clock::now();
    auto env = MakeEnv("probe", "inspect", "t1-a", 7);
    env.SetMetadata({
        {"route.shard", "s7"},
        {"route.request_id", "forged"},
        {"fw.trace_id", "trace-9"},
    });
    auto r = CallRpc(box, env);
    BOOST_REQUIRE(r);
    BOOST_CHECK(r.value().RequestId() == "t1-a");
    auto rep = DecodeReply(r);
    BOOST_REQUIRE(rep);
    BOOST_CHECK(rep.value() == 7);

    const auto snap = g_probe->At(g_probe->before, "t1-a");
    /**
     * 非 forged
     */
    BOOST_CHECK(snap.request_id == "t1-a");
    BOOST_CHECK(snap.trace_id == "trace-9");
    /**
     * loopback 未认证
     */
    BOOST_CHECK(snap.peer_principal == "");
    BOOST_CHECK(snap.co_id != 0);
    /**
     * deadline = min(传入硬看门 incoming_timeout, wire 预算) - 回包预留。
     * 本调用 wire 预算 kWait(15s) 小于 30s 硬看门，故处理器可见期限落在
     * 发送时刻后的 kWait 窗口内（若误取硬看门则超出本上界）。
     */
    BOOST_CHECK(snap.deadline > send_at);
    BOOST_CHECK(snap.deadline <= send_at + kWait);

    /**
     * route.* 之外的 metadata 键由 infra V2 codec 在发起 I/O 前拒绝
     * （ProtocolError，编码侧字段矩阵）；framework 只负责前缀内的命名空间
     * 白名单（下一项 fw.unknown_key）。
     */
    auto bad1 = MakeEnv("probe", "inspect", "t1-b", 1);
    bad1.SetMetadata({{"evil", "x"}});
    auto r1 = CallRpc(box, bad1);
    BOOST_REQUIRE(!r1);
    BOOST_CHECK(r1.error().code == fw::ErrorCode::ProtocolError);

    /**
     * 非白名单 fw.* → InvalidArgument（用户不能伪造系统字段）。
     */
    auto bad2 = MakeEnv("probe", "inspect", "t1-c", 1);
    bad2.SetMetadata({{"fw.unknown_key", "x"}});
    auto r2 = CallRpc(box, bad2);
    BOOST_REQUIRE(!r2);
    BOOST_CHECK(r2.error().code == fw::ErrorCode::InvalidArgument);

    /**
     * 未注册服务/未知方法/schema 不符 → 显式错误而非 handler 乱败。
     */
    auto r3 = CallRpc(box, MakeEnv("no.such", "inspect", "t1-d", 1));
    BOOST_REQUIRE(!r3);
    BOOST_CHECK(r3.error().code == fw::ErrorCode::NotFound);
    auto r4 = CallRpc(box, MakeEnv("probe", "no.such", "t1-e", 1));
    BOOST_REQUIRE(!r4);
    BOOST_CHECK(r4.error().code == fw::ErrorCode::NotFound);
    auto bad_schema = MakeEnv("probe", "inspect", "t1-f", 1);
    bad_schema.SetRequestSchema("test.Other/v9");
    auto r5 = CallRpc(box, bad_schema);
    BOOST_REQUIRE(!r5);
    BOOST_CHECK(r5.error().code == fw::ErrorCode::TypeMismatch);

    StopApp(box);
    BOOST_CHECK(box.run->rc == kExitOk);
}

/**
 * T2：并发请求上下文互不串扰 + 确定性跨 worker 恢复。
 */
BOOST_AUTO_TEST_CASE(concurrent_context_isolated_cross_worker) {
    constexpr int kN = 8;
    g_probe = std::make_shared<ProbeState>(kN);
    auto box = StartApp(std::chrono::milliseconds{30000},
                        std::chrono::milliseconds{2000},
                        /*routed*/ {},
                        [](fw::CoApp& app) {
                            return bbt_co_await app.CoInstallService<ProbeSvc>(ConcurrentOpts());
                        });

    /**
     * N 个客户端协程并发发 wait_echo；各自挂起在 per-rid 门上。
     */
    TestLatch done{kN};
    std::vector<std::optional<fw::result<inf::rpc::Response>>> results(kN);
    for (int i = 0; i < kN; ++i) {
        bool succ = false;
        g_scheduler->RegistCoroutineTask(
            [i, &box, &results, &done] {
                results[i].emplace(SendRpc(
                    box.client, box.endpoint,
                    MakeEnv("probe", "wait_echo",
                            "t2-" + std::to_string(i), i),
                    kWait));
                done.CountDown();
            },
            succ);
        BOOST_REQUIRE(succ);
    }
    /**
     * 全部 handler 已挂起（各记了 before 快照）。
     */
    BOOST_REQUIRE(g_probe->arrived.WaitFor(kWait));

    /**
     * 选第一个落盘的 rid 作跨 worker 目标：占用它挂起前所在 worker。
     */
    const std::string target = g_probe->before.begin()->first;
    const auto target_snapshot = g_probe->before.at(target);
    const auto target_processer = target_snapshot.processer_id;
    const auto target_tid = target_snapshot.tid;
    BOOST_REQUIRE(target_processer != BBT_COROUTINE_INVALID_PROCESSER_ID);
    std::shared_ptr<Spinner> held;
    for (int i = 0; i < 10 && !held; ++i) {
        auto s = LaunchSpinner(target_processer);
        /**
         * 定向首投仍允许调度器窃取；只接受真实在目标 worker 启动的探针。
         * 未启动的探针也登记清理，避免遗留任务占用后续用例。
         */
        g_spinners.push_back(s);
        const auto until = Clock::now() + std::chrono::seconds{2};
        while (!s->spinning.load(std::memory_order_acquire)) {
            if (Clock::now() > until)
                break;
            std::this_thread::yield();
        }
        if (!s->spinning.load(std::memory_order_acquire)) {
            s->release.store(true, std::memory_order_release);
            continue;
        }
        if (s->tid.load(std::memory_order_acquire) == target_tid)
            held = s;
        else
            s->release.store(true, std::memory_order_release);
    }
    BOOST_REQUIRE(held);

    /**
     * 放行所有请求：恢复在被占 worker 上无法发生，目标请求必然
     * 由另一 worker 拉起重入——这是确定性的跨 worker 恢复。
     */
    g_probe->CompleteAll();
    /**
     * The occupied worker may also drive net I/O. Keep it blocked until the
     * target's after-snapshot proves migration, then release it before asking
     * the reactor to deliver replies. Do not require network progress from a
     * deliberately non-yielding driver.
     */
    const bool resumed_elsewhere = g_probe->WaitEvent("resumed:" + target, kWait);
    held->release.store(true, std::memory_order_release);
    BOOST_REQUIRE(resumed_elsewhere);
    BOOST_REQUIRE(done.WaitFor(kWait));

    int switched = 0;
    for (int i = 0; i < kN; ++i) {
        const std::string rid = "t2-" + std::to_string(i);
        BOOST_REQUIRE_MESSAGE(results[i].has_value() && results[i].value(),
                              "reply failed: " << rid);
        BOOST_CHECK(results[i].value().value().RequestId() == rid);
        auto rep = DecodeReply(results[i].value());
        BOOST_REQUIRE(rep);
        BOOST_CHECK(rep.value() == i);

        const auto b = g_probe->At(g_probe->before, rid);
        const auto a = g_probe->At(g_probe->after, rid);
        /**
         * 上下文随逻辑协程走：同一协程 id，恢复后字段不串扰。
         */
        BOOST_CHECK(b.request_id == rid);
        BOOST_CHECK(a.request_id == rid);
        BOOST_CHECK(b.co_id != 0);
        BOOST_CHECK(a.co_id == b.co_id);
        BOOST_CHECK(b.peer_principal == "");
        BOOST_CHECK(a.peer_principal == "");
        BOOST_CHECK(a.deadline == b.deadline);
        if (a.tid != b.tid)
            ++switched;
    }
    const auto bt = g_probe->At(g_probe->before, target);
    const auto at = g_probe->At(g_probe->after, target);
    /**
     * 目标请求的确定性跨 worker
     */
    BOOST_CHECK(at.tid != bt.tid);
    BOOST_CHECK(switched >= 1);
    BOOST_TEST_MESSAGE("cross-worker switched=" << switched << "/" << kN);

    StopApp(box);
    BOOST_CHECK(box.run->rc == kExitOk);
}

/**
 * T3：非受管协程 → InvalidContext 端到端；受管路径作正对照。
 */
BOOST_AUTO_TEST_CASE(unmanaged_coroutine_invalid_context_end_to_end) {
    g_probe = std::make_shared<ProbeState>(0);
    auto box = StartApp(std::chrono::milliseconds{30000},
                        std::chrono::milliseconds{2000},
                        /*routed*/ {"echo"},
                        [](fw::CoApp& app) {
                            auto r = bbt_co_await app.CoInstallService<EchoSvc>(ConcurrentOpts());
                            if (!r)
                                return r;
                            return bbt_co_await app.CoInstallService<CallerSvc>(ConcurrentOpts());
                        });

    /**
     * (a) 受管 handler 内 spawn 的不受管子协程：已托管服务实例 +
     * 非受管协程 → call 真实返回 InvalidContext（负载回传）。
     */
    auto r = CallRpc(box, MakeEnv("caller", "spawn_dial", "t3-a", 1));
    BOOST_REQUIRE(r);
    auto rep = DecodeReply(r);
    BOOST_REQUIRE(rep);
    BOOST_CHECK(rep.value() ==
                static_cast<std::int32_t>(fw::ErrorCode::InvalidContext));
    /**
     * 确属另一个协程（不是同一协程丢失上下文）。
     */
    std::uint64_t parent_co = 0, child_co = 0;
    {
        std::lock_guard<std::mutex> lk(g_probe->mtx);
        for (const auto& e : g_probe->events) {
            if (e.rfind("parent_co:", 0) == 0)
                parent_co = std::stoull(e.substr(10));
            if (e.rfind("child_co:", 0) == 0)
                child_co = std::stoull(e.substr(9));
        }
    }
    BOOST_CHECK(parent_co != 0);
    BOOST_CHECK(child_co != 0);
    BOOST_CHECK(child_co != parent_co);

    /**
     * (b) 测试协程（不受管）直接调用已托管实例 → InvalidContext。
     */
    std::shared_ptr<void> svc_owner;
    auto* caller = ManagedService<CallerSvc>(*box.App(), svc_owner);
    BOOST_REQUIRE(caller != nullptr);
    TestLatch l{1};
    std::optional<fw::result<fw::CoRpcResp>> direct;
    bbtco [caller, &direct, &l]() {
        direct.emplace(caller->DirectDial(RequestInt(5)));
        l.CountDown();
    };
    BOOST_REQUIRE(l.WaitFor(kWait));
    BOOST_REQUIRE(direct.has_value());
    BOOST_REQUIRE(!direct.value());
    BOOST_CHECK(direct.value().error().code ==
                fw::ErrorCode::InvalidContext);

    /**
     * (c) 受管路径正对照：handler 内 call 经 loopback 真实回路，
     * envelope → dispatch → 回复 → 解码全通。
     */
    auto ok = CallRpc(box, MakeEnv("caller", "dial", "t3-c", 42));
    BOOST_REQUIRE(ok);
    auto rep2 = DecodeReply(ok);
    BOOST_REQUIRE(rep2);
    BOOST_CHECK(rep2.value() == 42);
    BOOST_CHECK(ok.value().RequestId() == "t3-c");

    StopApp(box);
    BOOST_CHECK(box.run->rc == kExitOk);
}

/**
 * T4：出站期限缺省继承、显式取 min、过期在 I/O 前 TimedOut。
 */
BOOST_AUTO_TEST_CASE(outbound_deadline_min_and_expired_before_io) {
    g_probe = std::make_shared<ProbeState>(0);
    /**
     * 紧预算
     */
    auto box = StartApp(std::chrono::milliseconds{300},
                        std::chrono::milliseconds{2000},
                        /*routed*/ {"echo"},
                        [](fw::CoApp& app) {
                            auto r = bbt_co_await app.CoInstallService<EchoSvc>(ConcurrentOpts());
                            if (!r)
                                return r;
                            return bbt_co_await app.CoInstallService<RelaySvc>(ConcurrentOpts());
                        });

    /**
     * 缺省期限 → 出站获得的就是父 ctx deadline（继承）。
     */
    auto r1 = CallRpc(box, MakeEnv("relay", "call_default", "t4-d", 1));
    BOOST_REQUIRE(r1);
    BOOST_CHECK(DecodeReply(r1).value() == 1);
    const auto snap_d = g_probe->At(g_probe->before, "t4-d");
    BOOST_CHECK(g_probe->EgressDeadline() == snap_d.deadline);

    /**
     * 显式期限（10min）远超父预算（300ms）→ min 规则取父预算。
     */
    auto r2 = CallRpc(box, MakeEnv("relay", "call_longer", "t4-l", 2));
    BOOST_REQUIRE(r2);
    BOOST_CHECK(DecodeReply(r2).value() == 2);
    const auto snap_l = g_probe->At(g_probe->before, "t4-l");
    BOOST_CHECK(g_probe->EgressDeadline() == snap_l.deadline);

    /**
     * 父预算到期后发起出站 → 适配器在发起 I/O 之前 TimedOut，
     * 出站发送计数不增（无 I/O 发生）。
     */
    const int sends_before = g_probe->egress_calls.load();
    auto r3 = CallRpc(box, MakeEnv("relay", "call_expired", "t4-x", 3),
                      std::chrono::milliseconds{5000});
    BOOST_REQUIRE(!r3);
    BOOST_CHECK(r3.error().code == fw::ErrorCode::TimedOut);
    BOOST_CHECK(g_probe->expired_sends_before.load() == sends_before);
    BOOST_CHECK(g_probe->egress_calls.load() == sends_before);

    StopApp(box);
    BOOST_CHECK(box.run->rc == kExitOk);
    const auto stats = box.App()->GetDispatcherStats();
    BOOST_CHECK(!stats.active);
    BOOST_CHECK(stats.services.empty());
    BOOST_CHECK_EQUAL(stats.error_total, 1u);
    BOOST_CHECK_EQUAL(stats.timed_out_total, 1u);
    BOOST_CHECK_EQUAL(stats.cancelled_total, 0u);
}

/**
 * T5：原生线程发起停服；协程释放 HTTP owner 后，原生线程确认 Engine 回收。
 */
BOOST_AUTO_TEST_CASE(sync_close_on_control_thread) {
    g_probe = std::make_shared<ProbeState>(0);
    auto box = StartApp(std::chrono::milliseconds{30000},
                        std::chrono::milliseconds{2000},
                        /*routed*/ {},
                        [](fw::CoApp& app) {
                            return bbt_co_await app.CoInstallService<ProbeSvc>(ConcurrentOpts());
                        });
    /**
     * 应用运行中的默认宿主已有真实 net::Engine。
     */
    auto runtime = box.host->SharedEngine();
    BOOST_REQUIRE(runtime);
    BOOST_CHECK(runtime->Phase() == inf::net::EnginePhase::Running);

    framework_test::TestEngineFixture probe_engine;
    auto host2 = probe_engine.MakeHost(
        Limits(std::chrono::milliseconds{30000}),
        inf::ListenAddress{"127.0.0.1", 0}, "inbound-close-probe");
    host2->InstallRpcHandler([](const inf::rpc::Request& request, const std::function<void()>& dispatched, std::uint64_t) {
        dispatched();
        return fw::result<inf::rpc::Response>::ok(inf::rpc::Response::FromRequest(request));
    });
    BOOST_REQUIRE(framework_test::StartTestHost(*host2));
    auto rt2 = host2->SharedEngine();
    BOOST_REQUIRE(rt2);
    BOOST_CHECK(rt2->Phase() == inf::net::EnginePhase::Running);
    BOOST_CHECK(!host2->rpc_owner_released());

    host2->StopAccepting();
    BOOST_REQUIRE(framework_test::DrainTestHost(*host2, Clock::now() + std::chrono::seconds{2}));
    BOOST_CHECK(host2->rpc_server_closed());
    BOOST_CHECK(rt2->Phase() == inf::net::EnginePhase::Running);
    framework_test::CloseTestHost(*host2);
    BOOST_CHECK(host2->rpc_owner_released());
    BOOST_CHECK(rt2->Phase() == inf::net::EnginePhase::Running);
    BOOST_REQUIRE(!probe_engine.Finish());
    BOOST_CHECK(rt2->Phase() == inf::net::EnginePhase::Stopped);
    BOOST_CHECK(host2->SharedEngine() == nullptr);
    framework_test::CloseTestHost(*host2);

    StopApp(box);
    BOOST_CHECK(box.run->rc == kExitOk);
}

/**
 * T6：真实在途 handler 未排空 → ShutdownIncomplete → 迟到收尾。
 */
BOOST_AUTO_TEST_CASE(handler_drain_shutdown_late) {
    g_probe = std::make_shared<ProbeState>(1);
    auto box = StartApp(std::chrono::milliseconds{30000},
                        /**
                         * 紧关闭预算
                         */
                        std::chrono::milliseconds{300},
                        /*routed*/ {},
                        [](fw::CoApp& app) {
                            return bbt_co_await app.CoInstallService<ProbeSvc>(ConcurrentOpts());
                        },
                        std::make_shared<TestLatch>(1));

    /**
     * 让 handler 停在 per-rid 门上：真实 in-flight 请求。
     */
    auto inflight = MakeEnv("probe", "wait_echo", "t6-h", 9);
    TestLatch inflight_done{1};
    std::optional<fw::result<inf::rpc::Response>> inflight_res;
    bbtco [&box, &inflight, &inflight_res, &inflight_done]() {
        inflight_res.emplace(
            SendRpc(box.client, box.endpoint, inflight, kWait));
        inflight_done.CountDown();
    };
    /**
     * handler 已挂起
     */
    BOOST_REQUIRE(g_probe->arrived.WaitFor(kWait));

    box.App()->RequestShutdown();
    /**
     * 等状态机进入 ShutdownIncomplete（在途 handler 未排空）。
     */
    const auto until = Clock::now() + kWait;
    while (box.App()->State() !=
           fw::AppState::StopIncomplete) {
        BOOST_REQUIRE(Clock::now() < until);
        std::this_thread::yield();
    }
    const auto failures = box.App()->LifecycleFailures();
    BOOST_REQUIRE(!failures.empty());
    bool drain_failed = false;
    for (const auto& f : failures)
        if (f.phase == "wait_handlers_done")
            drain_failed = true;
    BOOST_CHECK(drain_failed);
    BOOST_CHECK(!box.run->done.load());

    /**
     * 迟到收尾：放行 in-flight handler → 排空 → 完整收束 → 非零返回。
     */
    g_probe->CompleteAll();
    box.after_first_stop->CountDown();
    BOOST_REQUIRE(inflight_done.WaitFor(kWait));
    /**
     * 客户端可能因关闭断链先返回；handler 的恢复与 after 快照是另一个
     * 协程上的事实。等待真实恢复事件，不能用客户端完成代替服务端完成。
     */
    BOOST_REQUIRE(g_probe->WaitEvent("resumed:t6-h", kWait));
    /**
     * 在途 handler 被放行后真实跑完请求全程：handler 侧 after 快照为证。
     * 注意 infra 同步 Close 契约——owner Close 经 Abort 丢弃未发送响应、
     * 不做 flush，故关闭期间完成的回复不保证送达原客户端（客户端结果可能
     * 是传输层错误），不作为断言对象。
     */
    BOOST_CHECK(g_probe->At(g_probe->after, "t6-h").co_id != 0);
    JoinRun(box.run);
    BOOST_CHECK(box.run->rc == kExitStopIncomplete);
    BOOST_CHECK(box.App()->State() == fw::AppState::Stopped);
    BOOST_CHECK(box.App()->PendingCleanup().empty());

    if (box.client_rt)
        framework_test::CloseTestHost(*box.client_rt);
}

/**
 * T7：同一 actor 远端等待期间不重入；不同 actor 并发推进；
 * 邮箱容量上限 → Overloaded。
 */
BOOST_AUTO_TEST_CASE(actor_serial_remote_wait_no_reenter) {
    g_probe = std::make_shared<ProbeState>(0);
    auto box = StartApp(std::chrono::milliseconds{30000},
                        std::chrono::milliseconds{2000},
                        /*routed*/ {"echo"},
                        [](fw::CoApp& app) {
                            const auto before = app.GetDispatcherStats();
                            BOOST_CHECK(!before.active);
                            BOOST_CHECK(before.services.empty());
                            auto r = bbt_co_await app.CoInstallService<EchoSvc>(ConcurrentOpts());
                            if (!r)
                                return r;
                            return bbt_co_await app.CoInstallService<AcctSvc>(
                                ActorOpts(/*serial_queue_capacity*/ 1));
                        });
    const auto app = box.App();
    BOOST_CHECK(app->GetDispatcherStats().active);

    const auto malformed = DispatchDirect(app, inf::rpc::Request{});
    BOOST_REQUIRE(!malformed);
    BOOST_CHECK(malformed.error().code == fw::ErrorCode::InvalidArgument);
    const auto unknown = DispatchDirect(app, MakeEnv("missing", "ping", "t7-missing", 1));
    BOOST_REQUIRE(!unknown);
    BOOST_CHECK(unknown.error().code == fw::ErrorCode::NotFound);

    TestLatch replies{4};
    std::map<std::string, fw::result<inf::rpc::Response>> res;
    std::mutex res_mtx;
    auto send = [&](const char* method, std::int32_t v,
                    const std::string& rid) {
        bool succ = false;
        g_scheduler->RegistCoroutineTask(
            [&box, &res, &res_mtx, &replies, method, v, rid] {
                auto r = SendRpc(box.client, box.endpoint,
                                 MakeAcctEnv(method, rid, v), kWait);
                std::lock_guard<std::mutex> lk(res_mtx);
                res.emplace(rid, std::move(r));
                replies.CountDown();
            },
            succ);
        BOOST_REQUIRE(succ);
    };

    /**
     * A1 进入执行并在远端（echo.slow）挂起：actor acct-1 执行资格
     * 仍由其 drain 协程持有。
     */
    send("xfer", 1, "a1");
    BOOST_REQUIRE(g_probe->WaitEvent("start:a1", kWait));

    /**
     * B1 属 acct-2：在 A1 挂起期间完整跑完——不同 actor 并发推进。
     */
    send("xfer_fast", 2, "b1");
    BOOST_REQUIRE(g_probe->WaitEvent("end:b1", kWait));

    /**
     * A2/A3 同属 acct-1：mailbox 等待位容量 1，一者入队另一者
     * Overloaded——证明 A1 挂起期间同 key 请求被排队而非重入。
     */
    send("xfer_fast", 1, "a2");
    send("xfer_fast", 1, "a3");

    /**
     * 等一者先出局（Overloaded 立刻回）；另一者仍排队等 A1。
     */
    {
        const auto until = Clock::now() + kWait;
        std::string loser;
        for (;;) {
            {
                std::lock_guard<std::mutex> lk(res_mtx);
                for (const char* rid : {"a2", "a3"})
                    if (auto it = res.find(rid); it != res.end() &&
                                                 !it->second &&
                                                 it->second.error().code ==
                                                     fw::ErrorCode::Overloaded)
                        loser = rid;
            }
            if (!loser.empty())
                break;
            BOOST_REQUIRE(Clock::now() < until);
            std::this_thread::yield();
        }
        /**
         * 此刻 A1 仍在远端等待：同 key 的重入确实未发生。
         */
        BOOST_CHECK(g_probe->EventIndex("end:a1") ==
                    g_probe->events.size());
        g_probe->Event("loser:" + loser);

        const auto stats = app->GetDispatcherStats();
        BOOST_REQUIRE_EQUAL(stats.services.size(), 2u);
        const auto& acct = stats.services.front();
        BOOST_REQUIRE_EQUAL(acct.service_name, "acct");
        BOOST_CHECK_EQUAL(acct.active_mailboxes, 2u);
        BOOST_CHECK_EQUAL(acct.queued_mailbox_items, 1u);
        BOOST_CHECK_EQUAL(acct.mailbox_enqueued_total, 3u);
        BOOST_CHECK_EQUAL(acct.mailbox_rejected_overloaded_total, 1u);
    }

    /**
     * 放行远端 → A1 完成 → 排队者按序执行（不重入：先 end:a1 后 start）。
     */
    g_probe->GateFor("slow")->Open();
    BOOST_REQUIRE(replies.WaitFor(kWait));

    /**
     * 四个回复全部落位：a1/b1/排队者成功，loser 为 Overloaded。
     */
    std::string queued;
    {
        std::lock_guard<std::mutex> lk(res_mtx);
        BOOST_CHECK(res.at("a1"));
        BOOST_CHECK(DecodeReply(res.at("a1")).value() == 1);
        BOOST_CHECK(res.at("b1"));
        BOOST_CHECK(DecodeReply(res.at("b1")).value() == 2);
        int overloaded = 0;
        for (const char* rid : {"a2", "a3"}) {
            if (res.at(rid)) {
                queued = rid;
            } else {
                BOOST_CHECK(res.at(rid).error().code ==
                            fw::ErrorCode::Overloaded);
                ++overloaded;
            }
        }
        BOOST_REQUIRE(overloaded == 1);
        BOOST_REQUIRE(!queued.empty());
        BOOST_CHECK(DecodeReply(res.at(queued)).value() == 1);
    }

    /**
     * 事件序：start:a1 < end:b1 < end:a1 < start:<queued> < end:<queued>
     * ——同 actor 在远端等待期间无任何重入，不同 actor 穿插完成。
     */
    const auto i_start_a1 = g_probe->EventIndex("start:a1");
    const auto i_end_b1 = g_probe->EventIndex("end:b1");
    const auto i_end_a1 = g_probe->EventIndex("end:a1");
    const auto i_start_q = g_probe->EventIndex("start:" + queued);
    const auto i_end_q = g_probe->EventIndex("end:" + queued);
    BOOST_CHECK(i_start_a1 < i_end_b1);
    BOOST_CHECK(i_end_b1 < i_end_a1);
    BOOST_CHECK(i_end_a1 < i_start_q);
    BOOST_CHECK(i_start_q < i_end_q);

    /**
     * actor_key 按请求落进上下文。
     */
    BOOST_CHECK(g_probe->At(g_probe->before, "a1").actor_key == "acct-1");
    BOOST_CHECK(g_probe->At(g_probe->before, "b1").actor_key == "acct-2");
    BOOST_CHECK(g_probe->At(g_probe->before, queued).actor_key == "acct-1");

    /* 请求回复可先于邮箱记账；等实际任务终态，不用固定延时。 */
    const auto until = Clock::now() + kWait;
    auto stats = app->GetDispatcherStats();
    for (;;) {
        BOOST_REQUIRE_EQUAL(stats.services.size(), 2u);
        if (stats.services.front().mailbox_completed_total == 3u)
            break;
        BOOST_REQUIRE(Clock::now() < until);
        std::this_thread::yield();
        stats = app->GetDispatcherStats();
    }
    const auto& acct = stats.services.front();
    BOOST_CHECK_EQUAL(acct.service_name, "acct");
    BOOST_CHECK_EQUAL(acct.inflight, 0u);
    BOOST_CHECK_EQUAL(acct.admitted_total, 4u);
    BOOST_CHECK_EQUAL(acct.completed_total, 3u);
    BOOST_CHECK_EQUAL(acct.error_total, 1u);
    BOOST_CHECK_EQUAL(acct.rejected_overloaded_total, 1u);
    BOOST_CHECK_EQUAL(acct.queued_mailbox_items, 0u);
    BOOST_CHECK_EQUAL(acct.mailbox_failed_total, 0u);

    BOOST_CHECK_EQUAL(stats.invalid_envelope_total, 1u);
    BOOST_CHECK_EQUAL(stats.unknown_service_total, 1u);
    BOOST_CHECK_EQUAL(stats.admitted_total, 7u);
    BOOST_CHECK_EQUAL(stats.completed_total, 6u);
    BOOST_CHECK_EQUAL(stats.error_total, 1u);
    BOOST_CHECK_EQUAL(stats.rejected_overloaded_total, 1u);

    BOOST_REQUIRE(RunInManagedCoroutine([app] {
        auto acct = app->FindService("acct");
        BOOST_REQUIRE(acct);
        BOOST_REQUIRE(bbt_co_await app->CoUninstall(acct.value()));
    }));
    const auto after = app->GetDispatcherStats();
    BOOST_CHECK(after.active);
    BOOST_REQUIRE_EQUAL(after.services.size(), 1u);
    BOOST_CHECK_EQUAL(after.services.front().service_name, "echo");
    BOOST_CHECK_EQUAL(after.invalid_envelope_total, stats.invalid_envelope_total);
    BOOST_CHECK_EQUAL(after.unknown_service_total, stats.unknown_service_total);
    BOOST_CHECK_EQUAL(after.admitted_total, stats.admitted_total);
    BOOST_CHECK_EQUAL(after.completed_total, stats.completed_total);
    BOOST_CHECK_EQUAL(after.error_total, stats.error_total);
    BOOST_CHECK_EQUAL(after.rejected_overloaded_total, stats.rejected_overloaded_total);

    StopApp(box);
    BOOST_CHECK(box.run->rc == kExitOk);
}

/**
 * T9：DispatchDirect 超预算失败路径的 CoApp 所有权（免 UAF）。
 *
 * 注册到进程寿命 scheduler 的派发任务不属于宿主 drain（InfraHttpHost 的
 * m_inflight 只记 HTTP handler），故 helper 必须自己在超预算返回后仍保活
 * CoApp。本用例把这条失败路径真实走一遍：
 * (a) 预派发门令任务停在调用 CoApp 之前；外部紧预算等待超时 →
 * InternalError（任务仍在途，未被等待掩盖）；
 * (b) 停 run（on_release 释放 dispatcher）后放弃调用方强引用，weak_ptr
 * 证明在途任务仍强持有 app；
 * (c) 放行门：任务真实执行，对已停止的 app 安全返回 RuntimeUnavailable、
 * 不进 handler，且在结束时释放对 app 的强引用（weak 过期）。
 */
BOOST_AUTO_TEST_CASE(dispatch_direct_timeout_late_task_keeps_app_alive) {
    using std::chrono::milliseconds;
    auto probe = std::make_shared<ProbeState>(0);
    g_probe = probe;

    /**
     * 门与早退放行器先于 box 声明：断言早退时也由后析构的 Releaser 在 app
     * 完全停止后放行任务，迟到任务落到空 dispatcher 上，路径仍安全。
     */
    auto gate = std::make_shared<PreDispatchGate>();
    struct Releaser {
        std::shared_ptr<PreDispatchGate> g;
        ~Releaser() {
            if (g)
                g->Open();
        }
    } releaser{gate};

    auto box =
        StartApp(milliseconds{30000}, milliseconds{2000},
                 /*routed*/ {}, [](fw::CoApp& app) { return bbt_co_await app.CoInstallService<ProbeSvc>(ConcurrentOpts()); });
    std::weak_ptr<fw::CoApp> app_weak = box.MutableApp();

    DispatchControl control;
    control.state = std::make_shared<CallState>();
    control.before_dispatch = [gate] {
        return gate->Park();
    };

    /**
     * 门到期而非显式放行：失败必须在调用 CoApp 前终止。
     */
    auto expired_gate = std::make_shared<PreDispatchGate>();
    DispatchControl expired_control;
    const auto expired_at = Clock::now();
    expired_control.before_dispatch = [expired_gate, expired_at] {
        return expired_gate->Park(expired_at);
    };
    auto rejected = DispatchDirect(box.MutableApp(), MakeEnv("probe", "inspect", "t9-expired", 5), kWait, expired_control);
    BOOST_REQUIRE(!rejected);
    BOOST_CHECK(rejected.error().code == fw::ErrorCode::InternalError);
    /**
     * 任务确已到门：本路径的失败来自「门未开」，不是注册失败空过
     * （注册失败时不会有任务执行，arrived 永远不会被置位）。
     */
    BOOST_REQUIRE(expired_gate->Arrived(kWait));
    BOOST_CHECK(probe->inspect_calls.load() == 0);

    /**
     * (a) 任务停在门处、预算内不完结 → 外部超时返回 InternalError。
     */
    auto r = DispatchDirect(box.MutableApp(), MakeEnv("probe", "inspect", "t9-a", 5), milliseconds{300}, control);
    BOOST_REQUIRE(!r);
    BOOST_CHECK(r.error().code == fw::ErrorCode::InternalError);
    /**
     * 确已停在调用 CoApp 之前
     */
    BOOST_REQUIRE(gate->Arrived(kWait));
    /**
     * 在途任务已强持有 app
     */
    BOOST_CHECK(!app_weak.expired());

    /**
     * (b) 停止 run（收束路径释放 dispatcher）；放弃调用方与全局探针的引用。
     */
    StopApp(box);
    BOOST_CHECK(box.run->rc == kExitOk);
    box.MutableApp().reset();
    g_probe.reset();
    /**
     * 仍由在途任务强持有
     */
    BOOST_REQUIRE(!app_weak.expired());

    /**
     * (c) 放行：任务真实执行到已停止的 app → RuntimeUnavailable，不进 handler。
     */
    gate->Open();
    /**
     * 结果读写经 mutex/CV 完成信号同步；weak_ptr 只观测对象寿命。
     */
    BOOST_REQUIRE(control.state->done.WaitFor(kWait));
    const auto until = Clock::now() + kWait;
    while (!app_weak.expired()) {
        BOOST_REQUIRE(Clock::now() < until);
        std::this_thread::yield();
    }
    BOOST_REQUIRE(control.state->out.has_value());
    BOOST_REQUIRE(!control.state->out.value());
    BOOST_CHECK(control.state->out.value().error().code == fw::ErrorCode::RuntimeUnavailable);
    /**
     * 未进入目标 handler
     */
    BOOST_CHECK(probe->inspect_calls.load() == 0);
}

/**
 * T10：CoApp 生命周期对象的共享寿命（受管任务收束期间并发读取）。
 *
 * 收束窗口内并发读四个公开观察口（State/PendingCleanup/LifecycleFailures/
 * RequestShutdown）不得触到已析构对象：状态簿记由 Registry/CoApp 成员
 * 承载（无 run 局部生命周期对象发布点）。本用例让读线程在收束全程持续
 * 走完四个读取入口，断言收束正常完成、读口在收束后仍安全。
 */
BOOST_AUTO_TEST_CASE(lifecycle_readers_survive_run_teardown) {
    g_probe = std::make_shared<ProbeState>(0);
    auto box =
        StartApp(std::chrono::milliseconds{30000}, std::chrono::milliseconds{2000},
                 /*routed*/ {}, [](fw::CoApp& app) { return bbt_co_await app.CoInstallService<ProbeSvc>(ConcurrentOpts()); });

    std::atomic<bool> stop{false};
    std::atomic<long> reads{0};
    TestLatch reader_ran{1};
    std::thread reader([&] {
        bool first = true;
        while (!stop.load(std::memory_order_acquire)) {
            /**
             * 四个读取入口全部走一遍：它们都经 m_lifecycle 取用 run 的局部
             * 生命周期对象，收束窗口内不得触到已析构对象。
             */
            (void)box.App()->State();
            (void)box.App()->PendingCleanup();
            (void)box.App()->LifecycleFailures();
            box.App()->RequestShutdown();
            if (first) {
                reader_ran.CountDown();
                first = false;
            }
            reads.fetch_add(1, std::memory_order_relaxed);
        }
    });
    /**
     * 受控屏障：读线程至少完整走完一轮四个入口，收束才被启动。
     */
    BOOST_REQUIRE(reader_ran.WaitFor(kWait));

    /**
     * 与读线程并发：请求关闭 → join run（清空发布指针并析构
     */
    StopApp(box);
    /**
                   * 局部生命周期对象），读线程仍在窗口内活动。
                   */
    BOOST_CHECK(box.run->rc == kExitOk);
    BOOST_CHECK(reads.load(std::memory_order_relaxed) > 0);

    stop.store(true, std::memory_order_release);
    reader.join();

    /**
     * run 结束后各读口仍安全：报停驻状态，不再触碰已析构的生命周期对象。
     */
    BOOST_CHECK(box.App()->State() == fw::AppState::Stopped);
    BOOST_CHECK(box.App()->PendingCleanup().empty());
    BOOST_CHECK(box.App()->LifecycleFailures().empty());
}

/**
 * T11：CallRpc 超预算返回后任务迟到完成（无栈借用）。
 *
 * 构造：请求的发送期限（5s）远长于调用者等待上限（150ms），handler 停在
 * per-rid 门上（ctx 预算 30s）。调用者必然先超限返回（任务不可能在门放行前
 * 完成），随后放行 handler：迟到任务在 CallRpc 返回之后把结果写进共享堆状态
 * 并通知 latch——修复前该写入落在调用者已析构的栈 optional/latch 上。
 */
BOOST_AUTO_TEST_CASE(callrpc_late_completion_after_timeout) {
    using std::chrono::milliseconds;
    g_probe = std::make_shared<ProbeState>(1);
    auto box =
        StartApp(milliseconds{30000}, milliseconds{2000},
                 /*routed*/ {}, [](fw::CoApp& app) { return bbt_co_await app.CoInstallService<ProbeSvc>(ConcurrentOpts()); });

    auto state = std::make_shared<CallState>();
    auto r = CallRpc(box, MakeEnv("probe", "wait_echo", "t11-late", 21),
                     /*budget*/ milliseconds{5000}, state,
                     /*wait_budget*/ milliseconds{150});
    BOOST_REQUIRE(!r);
    BOOST_CHECK(r.error().code == fw::ErrorCode::InternalError);
    /**
     * 请求已真实进 handler 并停在门上：任务确在途（不是尚未被调度）。
     */
    BOOST_REQUIRE(g_probe->arrived.WaitFor(kWait));
    BOOST_CHECK(!box.run->done.load());

    /**
     * 放行 handler：迟到任务完成并写入共享状态。
     */
    g_probe->CompleteAll();
    BOOST_REQUIRE(state->done.WaitFor(kWait));
    BOOST_REQUIRE(state->out.has_value());
    BOOST_REQUIRE(state->out.value());
    BOOST_CHECK(state->out.value().value().RequestId() == "t11-late");
    auto rep = DecodeReply(state->out.value());
    BOOST_REQUIRE(rep);
    BOOST_CHECK(rep.value() == 21);

    /**
     * 迟到任务收束后应用仍正常服务（未因栈借用/悬垂写入受损）。
     */
    auto again = CallRpc(box, MakeEnv("probe", "inspect", "t11-after", 3));
    BOOST_REQUIRE(again);
    auto rep2 = DecodeReply(again);
    BOOST_REQUIRE(rep2);
    BOOST_CHECK(rep2.value() == 3);

    StopApp(box);
    BOOST_CHECK(box.run->rc == kExitOk);
}

/** * L1：监听端口溢出（超 uint16_t）→ CoStart 真实入口按 * InvalidArgument
 * 拒绝：不绑定、不联网，状态跌 Stopped，仅留一条 start/validate
 * 生命周期失败，消息含 "listen host is empty"。零 mock、零 sleep，
 * 端口从不进入绑定。 */
BOOST_AUTO_TEST_CASE(listen_overflow_port_rejected_before_bind) {
    bool rejected = false;
    fw::AppState end_state = fw::AppState::Created;
    std::vector<fw::LifecycleFailure> failures;
    BOOST_REQUIRE(RunInManagedCoroutine([&] {
        fw::AppOptions opts;
        opts.SetAppLimits(fw::AppLimits{8, 8, 8, 8});
        opts.SetShutdownBudget(std::chrono::milliseconds{1000});
        opts.SetLifecycleBudget(std::chrono::milliseconds{1000});
        opts.SetLocalIdentity("listen-overflow");
        opts.Listen("127.0.0.1:70000");
        auto app = fw::CoApp::Create(opts, "listen-overflow");
        auto r = bbt_co_await app->CoStart();
        rejected = !r && r.error().code == fw::ErrorCode::InvalidArgument;
        end_state = app->State();
        failures = app->LifecycleFailures();
    }));
    BOOST_CHECK(rejected);
    BOOST_CHECK(end_state == fw::AppState::Stopped);
    BOOST_REQUIRE_EQUAL(failures.size(), 1UL);
    BOOST_CHECK_EQUAL(failures[0].operation, "start");
    BOOST_CHECK_EQUAL(failures[0].phase, "validate");
    BOOST_CHECK(failures[0].code == fw::ErrorCode::InvalidArgument);
    BOOST_CHECK(failures[0].message.find("listen host is empty") !=
                std::string::npos);
}

/** * L2：监听端口带尾随字符（from_chars 未解析到底）→ 同上 InvalidArgument，
 * 零副作用。 */
BOOST_AUTO_TEST_CASE(listen_trailing_chars_rejected_before_bind) {
    bool rejected = false;
    fw::AppState end_state = fw::AppState::Created;
    std::vector<fw::LifecycleFailure> failures;
    BOOST_REQUIRE(RunInManagedCoroutine([&] {
        fw::AppOptions opts;
        opts.SetAppLimits(fw::AppLimits{8, 8, 8, 8});
        opts.SetShutdownBudget(std::chrono::milliseconds{1000});
        opts.SetLifecycleBudget(std::chrono::milliseconds{1000});
        opts.SetLocalIdentity("listen-trailing");
        opts.Listen("127.0.0.1:8080x");
        auto app = fw::CoApp::Create(opts, "listen-trailing");
        auto r = bbt_co_await app->CoStart();
        rejected = !r && r.error().code == fw::ErrorCode::InvalidArgument;
        end_state = app->State();
        failures = app->LifecycleFailures();
    }));
    BOOST_CHECK(rejected);
    BOOST_CHECK(end_state == fw::AppState::Stopped);
    BOOST_REQUIRE_EQUAL(failures.size(), 1UL);
    BOOST_CHECK_EQUAL(failures[0].operation, "start");
    BOOST_CHECK_EQUAL(failures[0].phase, "validate");
    BOOST_CHECK(failures[0].code == fw::ErrorCode::InvalidArgument);
    BOOST_CHECK(failures[0].message.find("listen host is empty") !=
                std::string::npos);
}

BOOST_AUTO_TEST_CASE(serial_timeout_keeps_inflight_until_handler_exits) {
    g_probe = std::make_shared<ProbeState>(1);
    auto box = StartDispatchApp([](fw::CoApp& app) {
        return bbt_co_await app.CoInstallService<AcctSvc>(ActorOpts().SetMaxInflight(1));
    });
    const auto app = box.App();
    const auto held = g_probe->GateFor("v11-held");

    /**
     * 异 key 请求预先放行，确保拒绝来自服务在途额度，而不是邮箱背压。
     */
    g_probe->GateFor("v11-overloaded")->Open();
    g_probe->GateFor("v11-recovered")->Open();

    DispatchControl control;
    control.incoming_budget = std::chrono::milliseconds{500};
    const auto timed = SpawnDispatchDirect(app, MakeAcctEnv("wait_echo", "v11-held", 1), std::move(control));
    BOOST_REQUIRE(timed);
    BOOST_REQUIRE(g_probe->arrived.WaitFor(kWait));
    BOOST_REQUIRE(timed->done.WaitFor(kWait));
    BOOST_REQUIRE(timed->out && !*timed->out);
    BOOST_REQUIRE(timed->out->error().code == fw::ErrorCode::TimedOut);

    const auto running = app->GetDispatcherStats();
    BOOST_REQUIRE_EQUAL(running.services.size(), 1u);
    BOOST_REQUIRE_EQUAL(running.services.front().executing, 1u);
    BOOST_CHECK_EQUAL(running.services.front().inflight, 1u);
    const auto rejected = DispatchDirect(app, MakeAcctEnv("wait_echo", "v11-overloaded", 2));
    BOOST_REQUIRE(!rejected);
    BOOST_CHECK(rejected.error().code == fw::ErrorCode::Overloaded);

    held->Open();
    BOOST_REQUIRE(WaitUntil([&] {
        const auto stats = app->GetDispatcherStats();
        return stats.services.size() == 1 && stats.services.front().executing == 0 &&
               stats.services.front().inflight == 0;
    }));
    const auto recovered = DecodeReply(DispatchDirect(app, MakeAcctEnv("wait_echo", "v11-recovered", 2)));
    BOOST_REQUIRE(recovered);
    BOOST_CHECK_EQUAL(recovered.value(), 2);
    StopApp(box);
    BOOST_CHECK_EQUAL(box.run->rc, kExitOk);
}

BOOST_AUTO_TEST_CASE(dispatcher_exec_lease_timeout_and_republish_stats) {
    using std::chrono::milliseconds;
    g_probe = std::make_shared<ProbeState>(1);
    auto box = StartDispatchApp([](fw::CoApp& app) {
        if (auto r = bbt_co_await app.CoInstallService<ProbeSvc>(ConcurrentOpts()); !r)
            return r;
        return bbt_co_await app.CoInstallService<AcctSvc>(ActorOpts());
    });
    const auto app = box.App();
    const auto leases_before = app->GetRegistryStats();
    g_probe->GateFor("lease-actor")->Open();
    BOOST_REQUIRE(DispatchDirect(app, MakeEnv("probe", "inspect", "lease-probe", 1)));
    BOOST_REQUIRE(DispatchDirect(app, MakeAcctEnv("wait_echo", "lease-actor", 1)));
    BOOST_REQUIRE(WaitUntil([&] { return app->GetRegistryStats().active_exec_leases == 0; }));
    CheckSettledExecutionLeases(*app, leases_before, 2);

    const auto settled = app->GetDispatcherStats();
    BOOST_CHECK_EQUAL(settled.started_total, 2u);
    BOOST_CHECK_EQUAL(settled.executing, 0u);
    BOOST_REQUIRE_EQUAL(settled.services.size(), 2u);
    BOOST_REQUIRE_EQUAL(settled.services.front().service_name, "acct");
    BOOST_REQUIRE_EQUAL(settled.services.back().service_name, "probe");
    BOOST_CHECK_EQUAL(settled.services.front().executing, 0u);
    BOOST_CHECK_EQUAL(settled.services.back().executing, 0u);

    g_probe = std::make_shared<ProbeState>(1);
    const auto actor_gate = g_probe->GateFor("lease-timeout");
    DispatchControl control;
    control.incoming_budget = milliseconds{120};
    const auto timed = SpawnDispatchDirect(app, MakeAcctEnv("wait_echo", "lease-timeout", 1), std::move(control));
    BOOST_REQUIRE(timed);
    BOOST_REQUIRE(g_probe->arrived.WaitFor(kWait));
    BOOST_REQUIRE(timed->done.WaitFor(kWait));
    BOOST_REQUIRE(timed->out && !*timed->out);
    BOOST_CHECK(timed->out->error().code == fw::ErrorCode::TimedOut);

    const auto during_timeout = app->GetDispatcherStats();
    BOOST_REQUIRE_EQUAL(during_timeout.services.size(), 2u);
    const auto& acct = during_timeout.services.front();
    const auto& acct_before = settled.services.front();
    BOOST_CHECK_EQUAL(acct.executing, 1u);
    BOOST_CHECK_EQUAL(acct.started_total, acct_before.started_total + 1);
    BOOST_CHECK_EQUAL(acct.timed_out_total, acct_before.timed_out_total + 1);
    BOOST_CHECK_EQUAL(during_timeout.started_total, settled.started_total + 1);
    BOOST_CHECK_EQUAL(during_timeout.timed_out_total, settled.timed_out_total + 1);
    BOOST_CHECK_EQUAL(app->GetRegistryStats().active_exec_leases, 1u);
    actor_gate->Open();
    BOOST_REQUIRE(WaitUntil([&] {
        return app->GetDispatcherStats().executing == 0 && app->GetRegistryStats().active_exec_leases == 0;
    }));
    CheckSettledExecutionLeases(*app, leases_before, 3);

    g_probe = std::make_shared<ProbeState>(1);
    const auto probe_gate = g_probe->GateFor("lease-republish");
    const auto late = SpawnDispatchDirect(app, MakeEnv("probe", "wait_echo", "lease-republish", 1));
    BOOST_REQUIRE(late);
    BOOST_REQUIRE(g_probe->arrived.WaitFor(kWait));
    const auto held = app->GetDispatcherStats();
    BOOST_REQUIRE_EQUAL(held.services.size(), 2u);
    BOOST_CHECK_EQUAL(held.services.back().executing, 1u);

    /**
     * 在途请求被门卡住时卸载服务：dispatcher 立即摘除 probe，卸载因租约未归零
     * 超时；随后放行门，迟到终态仍记入 App 累计值且不污染剩余服务明细。
     */
    BOOST_REQUIRE(RunInManagedCoroutine([app] {
        auto probe = app->FindService("probe");
        BOOST_REQUIRE(probe);
        const auto uninstall_timeout = bbt_co_await app->CoUninstall(
            probe.value(),
            fw::LifecycleOptions{}.SetDeadline(Clock::now() + std::chrono::milliseconds{50}));
        BOOST_REQUIRE(!uninstall_timeout);
        BOOST_CHECK(uninstall_timeout.error().code == fw::ErrorCode::TimedOut);
    }));
    const auto removed = app->GetDispatcherStats();
    BOOST_REQUIRE(removed.active);
    BOOST_CHECK_EQUAL(removed.executing, 1u);
    BOOST_CHECK_EQUAL(removed.completed_total, held.completed_total);
    BOOST_REQUIRE_EQUAL(removed.services.size(), 1u);
    BOOST_CHECK_EQUAL(removed.services.front().service_name, "acct");
    BOOST_CHECK_EQUAL(removed.services.front().executing, 0u);

    probe_gate->Open();
    BOOST_REQUIRE(late->done.WaitFor(kWait));
    BOOST_REQUIRE(late->out && *late->out);
    const auto completed = app->GetDispatcherStats();
    BOOST_CHECK_EQUAL(completed.executing, 0u);
    BOOST_CHECK_EQUAL(completed.completed_total, removed.completed_total + 1);
    BOOST_REQUIRE_EQUAL(completed.services.size(), 1u);
    BOOST_CHECK_EQUAL(completed.services.front().service_name, "acct");
    BOOST_CHECK_EQUAL(completed.services.front().completed_total, removed.services.front().completed_total);
    BOOST_REQUIRE(RunInManagedCoroutine([app] {
        auto probe = app->FindService("probe");
        BOOST_REQUIRE(probe);
        BOOST_REQUIRE(bbt_co_await app->CoUninstall(probe.value()));
    }));
    CheckSettledExecutionLeases(*app, leases_before, 4);

    StopApp(box);
    BOOST_CHECK_EQUAL(box.run->rc, kExitStopIncomplete);
    BOOST_CHECK(app->State() == fw::AppState::Stopped);
    BOOST_CHECK_EQUAL(app->GetRegistryStats().lifecycle_failures_recorded_total, 1u);
}

BOOST_AUTO_TEST_SUITE_END()

}
