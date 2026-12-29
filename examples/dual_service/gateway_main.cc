/**
 * examples/dual_service/gateway_main.cc — svc_b：网关服务进程。
 *
 * 业务形态：单进程托管一个 Concurrent 服务 "gateway"，handler 内经
 * CoServiceBase::call 真实跨进程调用 storage（static_routes 显式白名单，
 * 目标 endpoint 由命令行传入）。演示：
 * fetch(key)          → storage.get 透传（含 miss → NotFound 透传）
 * store(key, value)   → storage.put 透传
 * explode()           → 业务错误（InternalError）不经网络直达客户端
 * slowcall(ms)        → storage.sleep_ms；显式子预算到期，服务端继承后 TimedOut
 * missing()           → 调用未路由服务名 → find_route NotFound 失败路径
 *
 * RPC 的 CallOptions.deadline 同时是客户端等待上限与 wire
 * remaining_budget_ms 的来源，出站子预算/父预算才能真正到达对端服务端
 * （见 SlowCall 注释）。
 *
 * 优雅关闭同 svc_a：SIGINT/SIGTERM → watcher 协程 RequestShutdown → 主协程
 * CoWaitShutdownRequest 返回后亲自 CoStop 收口；退出码 0 = 按期收束，
 * 2 = 安装/启动失败，4 = 收口未竟，64 = 用法错误。
 */

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <string>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/coroutine/syntax/Async.hpp>

#include <bbt/framework/Framework.hpp>
#include <bbt/framework/CoApp.hpp>
#include <bbt/framework/HostRuntime.hpp>

#include "SignalShutdown.hpp"

namespace fw = bbt::framework;

namespace {

/*
 * slowcall 对 storage 的显式子预算：经 RPC Call 的 remaining_budget_ms
 * 传到对端，storage handler 可见前收敛为 min(传输硬看门, now+budget) 并据此
 * 中断 sleep_ms。driver 用远大于它的客户端预算，故收到的 TimedOut 只能由
 * 服务端自产——这是「服务端继承预算」而非「仅客户端超时」的可判定证据。
 */
constexpr std::int64_t kSlowCallSubBudgetMs = 600;

class GatewaySvc final : public fw::CoService<> {
public:
    static constexpr std::string_view kServiceName = "gateway";

    explicit GatewaySvc(fw::detail::ConstructKey key)
        : fw::CoService<>(key) {}

    fw::CoRpcResp Fetch(fw::CoRpcReq req) {
        /**
         * 跨进程调用：static_routes["storage"] → <svc_a host:port>。
         * 远端业务错误（NotFound）原样透传给本进程调用方。
         */
        auto resp = bbt_co_await call("storage", "get", req);
        if (!resp)
            return fw::CoRpcResp::Error(resp.error());
        return resp.value();
    }

    fw::CoRpcResp Store(fw::CoRpcReq req) {
        auto resp = bbt_co_await call("storage", "put", req);
        if (!resp)
            return fw::CoRpcResp::Error(resp.error());
        return resp.value();
    }

    fw::CoRpcResp Del(fw::CoRpcReq req) {
        /**
         * 清理本轮 key 用：透传 storage.del（Redis DEL + Mongo DeleteOne）。
         */
        auto resp = bbt_co_await call("storage", "del", req);
        if (!resp)
            return fw::CoRpcResp::Error(resp.error());
        return resp.value();
    }

    fw::CoRpcResp Explode(fw::CoRpcReq req) {
        (void)req;
        return fw::CoRpcResp::Error(fw::MakeError(
            fw::ErrorCode::InternalError,
            "gateway.explode: deliberate business failure"));
    }

    /**
     * 显式给 storage 一个 600ms 子预算，随 RPC Call 的 remaining_budget_ms 到达
     * storage；服务端继承后在其 deadline 到期时自行 TimedOut，本进程透传给 driver。
     */
    fw::CoRpcResp SlowCall(fw::CoRpcReq req) {
        fw::CallOptions o;
        o.deadline = std::chrono::steady_clock::now() +
                     std::chrono::milliseconds{kSlowCallSubBudgetMs};
        auto resp = bbt_co_await call("storage", "sleep_ms", req, {}, o);
        if (!resp)
            return fw::CoRpcResp::Error(resp.error());
        return resp.value();
    }

    fw::CoRpcResp Missing(fw::CoRpcReq req) {
        /**
         * 失败路径：static_routes 未配置 "no.such.service" →
         * find_route NotFound，不发起任何网络 I/O。
         */
        auto resp = bbt_co_await call("no.such.service", "ping", req);
        if (!resp)
            return fw::CoRpcResp::Error(resp.error());
        return resp.value();
    }

    static constexpr auto kRpcMethods = fw::RpcMethods(
        fw::Method<&GatewaySvc::Fetch>("fetch"),
        fw::Method<&GatewaySvc::Store>("store"),
        fw::Method<&GatewaySvc::Del>("del"),
        fw::Method<&GatewaySvc::Explode>("explode"),
        fw::Method<&GatewaySvc::SlowCall>("slowcall"),
        fw::Method<&GatewaySvc::Missing>("missing"));

protected:
    ~GatewaySvc() noexcept override = default;

private:
    friend class bbt::framework::detail::Registry;
};

/**
 * 十进制端口解析（同 svc_a）：非法值给诊断后正常退出，不走 std::stoi 抛异常。
 */
bool ParsePort(const char* text, std::uint16_t* out) {
    if (text == nullptr || *text == '\0')
        return false;
    unsigned long value = 0;
    for (const char* p = text; *p != '\0'; ++p) {
        if (*p < '0' || *p > '9')
            return false;
        value = value * 10 + static_cast<unsigned long>(*p - '0');
        if (value > 65535)
            return false;
    }
    if (value == 0)
        return false;
    *out = static_cast<std::uint16_t>(value);
    return true;
}

}

void setup_runtime() {
    g_bbt_coroutine_config->m_cfg_static_thread_num = 4;
    g_bbt_coroutine_config->m_cfg_stack_size = 64 * 1024;
}

int bbtco_main(int argc, char* argv[]) {
    if (argc != 3) {
        std::fprintf(stderr,
                     "usage: svc_b <listen_port> <storage_endpoint host:port>\n");
        return 64;
    }
    std::uint16_t port = 0;
    if (!ParsePort(argv[1], &port)) {
        std::fprintf(stderr,
                     "[svc_b] FATAL: 非法 listen_port \"%s\"（需要 1..65535 的十进制端口）\n",
                     argv[1]);
        return 64;
    }
    const std::string storage_ep = argv[2];

    dual_service::InstallSignals();

    fw::AppLimits limits;
    limits.max_objects = 128;
    limits.max_bindings = 128;
    limits.max_observers = 64;
    auto options = fw::AppOptions{}
                       .SetAppLimits(limits)
                       .SetNetworkLimits(bbt::infra::NetworkLimits{
                           /*max_connections*/ 128,
                           /*max_inflight*/ 64,
                           /*max_header_bytes*/ 16384,
                           /*max_body_bytes*/ 65536,
                           /*incoming_timeout*/ std::chrono::milliseconds{30000}})
                       .Listen("127.0.0.1:" + std::to_string(port))
                       .SetLocalIdentity("dual-gateway")
                       .AddRoute("storage", storage_ep)
                       .SetShutdownBudget(std::chrono::milliseconds{2000})
                       .SetLifecycleBudget(std::chrono::milliseconds{30000});

    auto app = fw::CoApp::Create(std::move(options), "dual-gateway");
    if (!app) {
        std::fprintf(stderr, "[svc_b] CoApp::Create failed\n");
        return 4;
    }

    const int rc = [&]() bbt_co_async {
        auto installed = bbt_co_await app->CoInstallService<GatewaySvc>(
            fw::ServiceOptions{}.SetExecution(fw::ExecutionPolicy::Concurrent).SetMaxInflight(64));
        if (!installed) {
            std::fprintf(stderr, "[svc_b] CoInstallService failed: %s\n", installed.error().message.c_str());
            return 2;
        }
        auto started = bbt_co_await app->CoStart();
        if (!started) {
            std::fprintf(stderr, "[svc_b] CoStart failed: %s\n", started.error().message.c_str());
            return 2;
        }
        std::printf("[svc_b] gateway service up endpoint=%s (storage -> %s)\n",
                    app->BoundEndpoint().c_str(), storage_ep.c_str());
        std::fflush(stdout);
        return bbt_co_await dual_service::CoWaitForSignalShutdown(app) ? 0 : 4;
    }();
    const auto stopped = bbt_co_await app->CoStop(fw::LifecycleOptions{}.SetDeadline(
        std::chrono::steady_clock::now() + std::chrono::seconds{5}));
    for (const auto& f : app->LifecycleFailures())
        std::fprintf(stderr, "[svc_b] lifecycle_failure: %s\n", f.message.c_str());
    const int exit_code = rc != 0 || (stopped && app->State() == fw::AppState::Stopped) ? rc : 4;
    std::printf("[svc_b] exit rc=%d\n", exit_code);
    std::fflush(stdout);
    return exit_code;
}

BBT_FRAMEWORK_MAIN_WITH_SETUP_AND_ARGS()
