/**
 * examples/dual_service/driver_main.cc — driver：演示客户端进程。
 *
 * 原生主线程的 host hook 运行 client-only Engine，主协程拥有 infra 的
 * CoRpcClient 并向 gateway 发真实 RPC；位置参数使用框架的公开 codec。
 *
 * RPC 的预算语义：CallOptions.deadline 同时是客户端等待上限与 wire
 * remaining_budget_ms 的来源，服务端据此把入站预算收敛为
 * min(传输硬看门, now+budget) 并在 handler 可见前扣掉回包预留。见场景 5。
 *
 * 场景（按序执行，各自打印 PASS/FAIL + 实际结果）：
 * 1. store+fetch 正常回路（经 gateway → storage 真实跨进程）
 * 2. fetch 未写入的 key     → 业务错误 NotFound 透传
 * 3. explode                → 业务错误 InternalError（gateway 本地）
 * 4. missing                → 未路由服务名 → NotFound（无 I/O）
 * 5. slowcall               → gateway 给 storage 的子预算到期，**服务端**如实
 * TimedOut（客户端预算远大于子预算，故不是客户端超时）
 * 6. del 本轮 key + 复核 fetch → NotFound（只清本轮命名空间，证明两端已无残留）
 * 7. storage 未启动/端口不可达时 fetch → 传输层错误（连接失败）
 * （run_demo.sh 起 storage 时本场景自动跳过并说明）
 *
 * key 命名空间：所有写入键带 BBT_DEMO_KEY_PREFIX 前缀（每轮唯一），只碰本轮
 * 自己的键，不覆盖共享后端的固定键。未设前缀时退化为 "color"/"absent"
 * （仅手工调试，run_demo.sh 总是显式给前缀）。
 *
 * 用法: driver <gateway_endpoint host:port> [--expect-storage-down]
 * BBT_DEMO_KEY_PREFIX  本轮 key 前缀（可选）
 */

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <system_error>
#include <tuple>
#include <utility>
#include <vector>

#include <bbt/coroutine/coroutine.hpp>

#include <bbt/infra/net/Engine.hpp>
#include <bbt/infra/net/TcpClient.hpp>
#include <bbt/infra/rpc/Client.hpp>
#include <bbt/infra/rpc/Options.hpp>
#include <bbt/infra/rpc/Request.hpp>
#include <bbt/infra/rpc/Response.hpp>

/**
 * CoRpcReq/位置参数 codec（公开面）
 */
#include <bbt/framework/Framework.hpp>

namespace fw = bbt::framework;
namespace co = bbt::co;
namespace inf = bbt::infra;
namespace net = bbt::infra::net;
namespace rpc = bbt::infra::rpc;
using Clock = std::chrono::steady_clock;

namespace {

/**
 * 本轮 key 命名空间（见 main）
 */
std::string g_key_prefix;

std::string Key(std::string_view bare) {
    return g_key_prefix + std::string(bare);
}

struct Reply {
    bool ok = false;
    fw::Error error{};
    std::vector<std::uint8_t> payload;
    std::chrono::milliseconds elapsed{0};
};

const char* CodeName(fw::ErrorCode c) {
    switch (c) {
    case fw::ErrorCode::InvalidArgument:
        return "InvalidArgument";
    case fw::ErrorCode::InvalidContext:
        return "InvalidContext";
    case fw::ErrorCode::RuntimeUnavailable:
        return "RuntimeUnavailable";
    case fw::ErrorCode::Closed:
        return "Closed";
    case fw::ErrorCode::Cancelled:
        return "Cancelled";
    case fw::ErrorCode::TimedOut:
        return "TimedOut";
    case fw::ErrorCode::Overloaded:
        return "Overloaded";
    case fw::ErrorCode::Unavailable:
        return "Unavailable";
    case fw::ErrorCode::TransportError:
        return "TransportError";
    case fw::ErrorCode::ProtocolError:
        return "ProtocolError";
    case fw::ErrorCode::NotFound:
        return "NotFound";
    case fw::ErrorCode::TypeMismatch:
        return "TypeMismatch";
    case fw::ErrorCode::UnsupportedRoute:
        return "UnsupportedRoute";
    case fw::ErrorCode::OutcomeUnknown:
        return "OutcomeUnknown";
    case fw::ErrorCode::RemoteError:
        return "RemoteError";
    case fw::ErrorCode::InternalError:
        return "InternalError";
    }
    return "?";
}

/**
 * 只交接 Engine 和配置；协议客户端从创建到销毁都留在主协程。
 */
struct DriverHost {
    std::mutex mutex;
    std::condition_variable changed;
    std::shared_ptr<net::Engine> engine;
    net::EngineConfig config;
    bool main_done{false};
    std::atomic_bool running_observed{false};
};
DriverHost g_host;
std::uint32_t g_seq = 0;

bbt_co_async Reply Send(const rpc::RpcInvoker& invoker, const std::string& endpoint,
                        const std::string& service, const std::string& method,
                        const fw::CoRpcReq& req, std::chrono::milliseconds budget) {
    Reply out;
    const auto t0 = Clock::now();

    /*
     * RPC 请求：五关联字段 + Required/Service；预算只经 CallOptions.deadline
     * 承载（同时是客户端等待上限与 wire remaining_budget_ms 来源）。
     */
    rpc::Request request;
    request.SetService(service)
        .SetMethod(method)
        .SetRequestId("drv-" + std::to_string(++g_seq))
        .SetRequestSchema(std::string(fw::kCoRpcPositionalSchema))
        .SetResponseSchema(std::string(fw::kCoRpcPositionalSchema))
        .SetReply(rpc::ReplyMode::Required)
        .SetTraffic(rpc::TrafficClass::Service)
        .SetPayload(req.payload());
    const std::string want_request_id = request.RequestId();

    inf::CallOptions options;
    options.deadline = t0 + budget;
    auto response = bbt_co_await invoker.Call(endpoint, std::move(request), options);
    if (!response) {
        out.error = std::move(response.error());
    } else if (response.value().RequestId() != want_request_id) {
        out.error = fw::MakeError(fw::ErrorCode::ProtocolError, "rpc reply: request_id mismatch");
    } else {
        out.ok = true;
        out.payload = response.value().Payload();
    }
    out.elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        Clock::now() - t0);
    return out;
}

template <class T>
std::optional<T> Decode(const Reply& r) {
    if (!r.ok)
        return std::nullopt;
    auto v = fw::CoRpcReq(std::vector<std::uint8_t>(r.payload)).Parse<T>();
    if (!v)
        return std::nullopt;
    return v.value();
}

int g_pass = 0, g_fail = 0;

void Check(bool cond, const std::string& name, const std::string& detail) {
    if (cond) {
        ++g_pass;
        std::printf("  PASS %-34s %s\n", name.c_str(), detail.c_str());
    } else {
        ++g_fail;
        std::printf("  FAIL %-34s %s\n", name.c_str(), detail.c_str());
    }
}

std::string ErrDetail(const Reply& r) {
    return "err=" + std::string(CodeName(r.error.code)) + " \"" +
           r.error.message + "\" elapsed=" + std::to_string(r.elapsed.count()) +
           "ms";
}

}

void setup_runtime() {
    g_bbt_coroutine_config->m_cfg_static_thread_num = 3;
    g_bbt_coroutine_config->m_cfg_stack_size = 64 * 1024;
}

bbt_co_native_only int bbtco_main_host_hook(co::HostHookContext& ctx) {
    ctx.OnMainTaskDone([]() noexcept {
        std::shared_ptr<net::Engine> engine;
        {
            std::lock_guard<std::mutex> lock(g_host.mutex);
            g_host.main_done = true;
            engine = g_host.engine;
        }
        if (engine)
            (void)engine->Close();
        g_host.changed.notify_one();
    });

    std::shared_ptr<net::Engine> engine;
    net::EngineConfig config;
    {
        std::unique_lock<std::mutex> lock(g_host.mutex);
        if (!g_host.changed.wait_for(lock, std::chrono::seconds{10}, [] {
                return g_host.engine || g_host.main_done;
            })) {
            std::fputs("[driver] timed out waiting for Engine publication\n", stderr);
            return 70;
        }
        if (!g_host.engine)
            return 0;
        engine = g_host.engine;
        config = std::move(g_host.config);
    }

    std::error_code run_error;
    try {
        run_error = engine->Run(config);
    } catch (...) {
        run_error = std::make_error_code(std::errc::io_error);
        (void)engine->Close();
    }
    {
        std::lock_guard<std::mutex> lock(g_host.mutex);
        if (!run_error && !g_host.main_done)
            run_error = std::make_error_code(std::errc::io_error);
    }
    const auto finalize_error = engine->FinalizeNative();
    if (run_error)
        std::fprintf(stderr, "[driver] engine Run failed: %s\n", run_error.message().c_str());
    if (finalize_error)
        std::fprintf(stderr, "[driver] engine FinalizeNative failed: %s\n", finalize_error.message().c_str());
    const bool stopped = engine->Phase() == net::EnginePhase::Stopped && engine->CountConnections() == 0;
    if (!stopped)
        std::fputs("[driver] engine did not reach clean Stopped phase\n", stderr);
    else {
        std::lock_guard<std::mutex> lock(g_host.mutex);
        g_host.engine.reset();
    }
    if (run_error || finalize_error || !stopped)
        return g_host.running_observed.load() ? 1 : 70;
    return 0;
}

int bbtco_main(int argc, char* argv[]) {
    if (argc < 2 || argc > 3) {
        std::fprintf(stderr,
                     "usage: driver <gateway_endpoint host:port> "
                     "[--expect-storage-down]\n");
        return 64;
    }
    const std::string endpoint = "tcp://" + std::string(argv[1]);
    const bool storage_down =
        (argc == 3 && std::strcmp(argv[2], "--expect-storage-down") == 0);
    if (const char* p = std::getenv("BBT_DEMO_KEY_PREFIX"))
        g_key_prefix = p;

    const auto engine = net::Engine::Create(std::shared_ptr<net::RawHandler>{});
    if (!engine)
        return 70;
    net::EngineConfig config;
    config.runtime_progress = net::RuntimeProgress::Independent;
    config.options.num_event_loop = 1;
    {
        std::lock_guard<std::mutex> lock(g_host.mutex);
        g_host.config = std::move(config);
        g_host.engine = engine;
    }
    g_host.changed.notify_one();
    auto running = bbt_co_await engine->CoWaitRunning({Clock::now() + std::chrono::seconds{5}});
    if (!running) {
        std::fprintf(stderr, "[driver] engine startup failed: %s\n", running.error().message.c_str());
        return 70;
    }
    g_host.running_observed.store(true);
    rpc::ClientOptions options;
    options.SetLocalIdentity("dual-service-driver").SetTrustedNetworkPlaintext(true).SetMaxSessions(8).SetMaxFrameBytes(65536);
    auto created = rpc::CoRpcClient::Create(std::make_shared<net::TcpClient>(engine), std::move(options));
    if (!created) {
        std::fprintf(stderr, "[driver] rpc client create failed: %s\n", created.error().message.c_str());
        return 70;
    }
    auto client = std::move(created).value();
    const auto invoker = client->Invoker();

    std::printf("[driver] gateway=%s key_prefix=\"%s\"\n\n",
                argv[1], g_key_prefix.c_str());

    if (!storage_down) {
        /**
         * ── 1. 正常回路：store 经 gateway 转发 storage.put；fetch → get ──
         */
        {
            auto req = fw::CoRpcReq::From(std::tuple{
                Key("color"), std::string("blue")});
            auto r = bbt_co_await Send(invoker, endpoint, "gateway", "store", req.value(),
                                       std::chrono::milliseconds{8000});
            auto v = Decode<std::string>(r);
            Check(r.ok && v && *v == "blue",
                  "store color=blue -> ok", r.ok ? "reply ok" : ErrDetail(r));
        }
        {
            auto req = fw::CoRpcReq::From(Key("color"));
            auto r = bbt_co_await Send(invoker, endpoint, "gateway", "fetch", req.value(),
                                       std::chrono::milliseconds{8000});
            auto v = Decode<std::string>(r);
            Check(r.ok && v && *v == "blue",
                  "fetch color -> \"blue\" (storage.get via gateway)",
                  r.ok ? (v ? "value=" + *v : "decode failed") : ErrDetail(r));
        }

        /**
         * ── 2. 业务错误透传：未写入的 key → NotFound ──
         */
        {
            auto req = fw::CoRpcReq::From(Key("absent"));
            auto r = bbt_co_await Send(invoker, endpoint, "gateway", "fetch", req.value(),
                                       std::chrono::milliseconds{8000});
            Check(!r.ok && r.error.code == fw::ErrorCode::NotFound,
                  "fetch absent -> NotFound", ErrDetail(r));
        }

        /**
         * ── 3. gateway 本地业务错误 ──
         */
        {
            auto req = fw::CoRpcReq::From(std::string("x"));
            auto r = bbt_co_await Send(invoker, endpoint, "gateway", "explode", req.value(),
                                       std::chrono::milliseconds{8000});
            Check(!r.ok && r.error.code == fw::ErrorCode::InternalError,
                  "explode -> InternalError", ErrDetail(r));
        }

        /**
         * ── 4. 未路由服务名 → find_route NotFound，无 I/O ──
         */
        {
            auto req = fw::CoRpcReq::From(std::string("x"));
            auto r = bbt_co_await Send(invoker, endpoint, "gateway", "missing", req.value(),
                                       std::chrono::milliseconds{8000});
            Check(!r.ok && r.error.code == fw::ErrorCode::NotFound,
                  "missing -> NotFound (unrouted service)", ErrDetail(r));
        }

        /**
         * ── 5. 服务端预算继承：gateway 给 storage 的子预算到期，服务端 TimedOut ──
         * 客户端预算 8000ms 远大于 gateway 子预算（见 gateway_main.cc
         * kSlowCallSubBudgetMs=600ms）。若预算只在客户端生效，本调用要么跑满
         * storage 的传输 incoming_timeout（30s，被客户端 8s 先掐断），要么在
         * 8s 处由客户端超时——两种都不该出现「服务端自产 TimedOut」。这里断言：
         * - 错误码 TimedOut；
         * - 错误文本来自 storage handler（含 "sleep_ms"）→ 服务端确实收到并
         * 继承子预算后自行中止，不是客户端掐断；
         * - 耗时 ≈ 子预算（< 3s）→ 既不是 storage 睡满 5000ms，也不是客户端 8s。
         */
        {
            auto req = fw::CoRpcReq::From(std::int32_t{5000});
            auto r = bbt_co_await Send(invoker, endpoint, "gateway", "slowcall", req.value(),
                                       std::chrono::milliseconds{8000});
            const bool server_origin =
                r.error.message.find("sleep_ms") != std::string::npos;
            Check(!r.ok && r.error.code == fw::ErrorCode::TimedOut &&
                      server_origin &&
                      r.elapsed < std::chrono::milliseconds{3000},
                  "slowcall 子预算 600ms -> 服务端 TimedOut", ErrDetail(r));
        }

        /**
         * ── 6. 本轮 key 清理：只删自己写入的键，并复核已从两端删除 ──
         * del 走真实 storage（Redis DEL + Mongo DeleteOne）；随后 fetch 必须
         * NotFound，证明两端都无残留。清理失败在此暴露为 FAIL → 进程非零退出，
         * run_demo.sh 据此不得宣称完成。
         */
        {
            auto dreq = fw::CoRpcReq::From(Key("color"));
            auto dr = bbt_co_await Send(invoker, endpoint, "gateway", "del", dreq.value(),
                                        std::chrono::milliseconds{8000});
            auto dv = Decode<std::int32_t>(dr);
            auto freq = fw::CoRpcReq::From(Key("color"));
            auto fr = bbt_co_await Send(invoker, endpoint, "gateway", "fetch", freq.value(),
                                        std::chrono::milliseconds{8000});
            Check(dr.ok && dv && *dv == 1 && !fr.ok &&
                      fr.error.code == fw::ErrorCode::NotFound,
                  "cleanup: del 本轮 key -> 复核 NotFound",
                  "del=" + (dr.ok ? std::to_string(dv ? *dv : -1) : ErrDetail(dr)) +
                      " fetch=" + ErrDetail(fr));
        }
    } else {
        /**
         * ── 7. 失败路径：storage 不可达 → fetch 传输层/可用性错误 ──
         * 严格断言实际契约取值：gateway 调 storage 建连失败，如实返回
         * TransportError/Unavailable/OutcomeUnknown 之一，不得是 NotFound
         * 这类业务语义，也不得被 InternalError 兜底吞掉（过弱断言曾把
         * 任何非 NotFound 都算通过）。
         */
        {
            auto req = fw::CoRpcReq::From(Key("color"));
            auto r = bbt_co_await Send(invoker, endpoint, "gateway", "fetch", req.value(),
                                       std::chrono::milliseconds{8000});
            const bool transport_like =
                r.error.code == fw::ErrorCode::TransportError ||
                r.error.code == fw::ErrorCode::Unavailable ||
                r.error.code == fw::ErrorCode::OutcomeUnknown;
            Check(!r.ok && transport_like,
                  "storage down -> Transport/Unavailable/OutcomeUnknown",
                  ErrDetail(r));
        }
    }

    std::printf("\n[driver] %d passed, %d failed\n", g_pass, g_fail);
    std::fflush(stdout);

    const auto closed = bbt_co_await client->Shutdown(Clock::now() + std::chrono::seconds{5});
    if (!closed)
        std::fprintf(stderr, "[driver] rpc client shutdown failed: %s\n", closed.error().message.c_str());
    return g_fail == 0 && closed ? 0 : 1;
}

BBTCO_MAIN_WITH_SETUP_ARGS_AND_HOST_HOOK()
