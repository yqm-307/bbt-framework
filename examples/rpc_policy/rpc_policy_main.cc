/**
 * bbt-framework 公开出站策略 fixture。
 *
 * V2 会话拒绝 self-connection，框架又约束进程内同一时刻至多一个活跃 CoApp，
 * 因此本 fixture 由 caller 进程派生一个互异 identity 的 callee 进程：
 *
 * caller 进程（local_identity=rpc-policy-caller）
 * 受管 CoApp 宿主 PolicyCallerService；其 handler 内经受保护的
 * `call<Req,Resp>` 出站，出站目标解析成功后、真实 socket 发送之前
 * 调用公开策略 `AppOptions::SetRpcPolicy`
 * callee 进程（local_identity=rpc-policy-callee）
 * 受管 CoApp 宿主 PolicyCalleeService；入站经真实 V2 会话分发
 *
 * 生命周期口径与 getvalue 样板一致：框架宿主入口在原生 main 运行 Engine，
 * 主协程执行 CoApp::Create → CoInstall* → CoStart，等 stdin EOF 后执行 CoStop。
 * **不** include internal/、**不**用 CoAppSeam/MakeCoAppForTest/
 * DispatchInboundForTest/INetworkHost 桩/发送注入——编译期即证明「不依赖
 * internal 测试缝」。
 *
 * callee 在自己的 handler 内读公开 `RequestContext::deadline` 并 journal 可见
 * 剩余预算，作为「期限只缩不放」的真实 oracle（不依赖 reply envelope 预算，
 * 后者只反映 caller 自己的入站预算）。
 *
 * argv: rpc_policy <mode> <port_file> <meta_file> <journal_file>
 * mode ∈ allow | reject | tighten | widen | expired | decorator
 * - allow     ：策略允许（只计数）
 * - reject    ：策略拒绝（Cancelled）：出站在 Send 之前返回错误
 * - tighten   ：策略收紧出站期限到 now+300ms（应传播到 callee 可见预算）
 * - widen     ：策略返回「放大」期限 now+3600s（框架必须忽略）
 * - expired   ：策略收紧到 now-1ms（框架须在 I/O 前 TimedOut）
 * - decorator ：外层策略包内层策略，两个虚 Preflight 各调一次、顺序固定
 * 内部模式 `--callee <port_file> <meta_file> <journal_file>` 由 caller 派生，
 * 不对外使用。
 *
 * journal 事件：preflight name=<n> seq=<k> / callee_handler_entered
 * deadline_ms=<n> / resource_close / shutdown rc=.. state=.. owner_closed=.. /
 * listener_probe phase=after_stop_before_exit port=<n>
 * result=refused|connected|error errno=<n> / callee_shutdown rc=..
 *
 * 关闭后验收（B1）：CoStop 已返回，进程与 `CoApp` 对象均仍
 * 存活时，由本进程对自己的 bound 端口做一次**有界** nonblocking connect 并入
 * journal。只有 ECONNREFUSED 记 result=refused（唯一判绿值）；超时或其它 errno
 * 记 result=error（不算绿）。该探针只证明「存活期 listener 已关」——它不证明
 * 关闭期零额外 I/O，也不替代在途 I/O 排空的判定。
 */

#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <fstream>
#include <memory>
#include <mutex>
#include <optional>
#include <string>

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <poll.h>
#include <signal.h>
#include <sys/prctl.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/coroutine/syntax/Async.hpp>
#include <bbt/coroutine/detail/GlobalConfig.hpp>

#include <bbt/framework/CoApp.hpp>
#include <bbt/framework/CoRpc.hpp>
#include <bbt/framework/CoService.hpp>
#include <bbt/framework/Component.hpp>
#include <bbt/framework/HostRuntime.hpp>
#include <bbt/framework/RequestContext.hpp>
#include <bbt/framework/Result.hpp>
#include <bbt/framework/RpcMethods.hpp>
#include <bbt/framework/RpcPolicy.hpp>

#include "../FixtureStdin.hpp"

/**
 * ProtoCodec<GetValueRequest/Response>（公开面）
 */
#include "getvalue_service.hpp"

namespace fw = bbt::framework;
namespace inf = bbt::infra;

namespace {

constexpr const char* kAuthState = "unauthenticated_loopback";
constexpr const char* kCallerIdentity = "rpc-policy-caller";
constexpr const char* kCalleeIdentity = "rpc-policy-callee";

std::mutex g_journal_mtx;
std::ofstream g_journal;

void Journal(const std::string& line) {
    std::lock_guard<std::mutex> lk(g_journal_mtx);
    /**
     * 单次 write（含换行）+ O_APPEND：两个进程的整行不会互相穿插/覆盖。
     */
    const std::string buf = line + '\n';
    g_journal.write(buf.data(), static_cast<std::streamsize>(buf.size()));
    g_journal.flush();
}

/**
 * —— 业务（公开面）：caller 出站 + callee 观测 ——
 *
 * callee：journal handler 进入与**公开可见**的 handler 期限剩余（RequestContext
 * ::deadline - now），作为「期限只缩不放」的真实 oracle。
 */
class PolicyCalleeService final : public fw::CoService<> {
public:
    static constexpr std::string_view kServiceName = "bbt.example.v1.PolicyCallee";

    explicit PolicyCalleeService(fw::detail::ConstructKey key)
        : fw::CoService<>(key) {}

protected:
    ~PolicyCalleeService() noexcept override = default;

private:
    friend class bbt::framework::detail::Registry;

public:
    fw::CoRpcResp GetValue(fw::CoRpcReq req) {
        long long remaining_ms = -1;
        std::string request_id;
        if (auto ctx = fw::CurrentRequestContext()) {
            request_id = ctx.value()->request_id;
            remaining_ms = std::chrono::duration_cast<std::chrono::milliseconds>(ctx.value()->deadline - std::chrono::steady_clock::now())
                               .count();
        }
        Journal("event=callee_handler_entered req=" + request_id + " deadline_ms=" + std::to_string(remaining_ms) + " auth_state=" + kAuthState);

        auto parsed = req.ParseProto<bbt::example::v1::GetValueRequest>();
        if (!parsed)
            return fw::CoRpcResp::Error(parsed.error());
        bbt::example::v1::GetValueResponse out;
        out.set_found(true);
        out.set_value(parsed.value().key());
        return fw::CoRpcResp::FromProto(out);
    }

    static constexpr auto kRpcMethods =
        fw::RpcMethods(fw::ProtoMethod<&PolicyCalleeService::GetValue, bbt::example::v1::GetValueRequest,
                                       bbt::example::v1::GetValueResponse>("GetValue"));
};

/**
 * caller：经公开 typed 出站 `call<Req,Resp>` 转发到 callee（静态路由）或
 * 未配置路由目标（路由门拒绝，策略不被询问）。
 */
class PolicyCallerService final : public fw::CoService<> {
public:
    static constexpr std::string_view kServiceName = "bbt.example.v1.PolicyCaller";
    static constexpr std::string_view kCalleeService = "bbt.example.v1.PolicyCallee";
    static constexpr std::string_view kNoRouteService = "bbt.example.v1.PolicyUnrouted";

    explicit PolicyCallerService(fw::detail::ConstructKey key)
        : fw::CoService<>(key) {}

protected:
    ~PolicyCallerService() noexcept override = default;

private:
    friend class bbt::framework::detail::Registry;

public:
    fw::CoRpcResp Forward(fw::CoRpcReq req) {
        return bbt_co_await _Forward(std::move(req), kCalleeService);
    }

    fw::CoRpcResp ForwardNoRoute(fw::CoRpcReq req) {
        return bbt_co_await _Forward(std::move(req), kNoRouteService);
    }

    static constexpr auto kRpcMethods =
        fw::RpcMethods(fw::ProtoMethod<&PolicyCallerService::Forward, bbt::example::v1::GetValueRequest,
                                       bbt::example::v1::GetValueResponse>("Forward"),
                       fw::ProtoMethod<&PolicyCallerService::ForwardNoRoute, bbt::example::v1::GetValueRequest,
                                       bbt::example::v1::GetValueResponse>("ForwardNoRoute"));

private:
    bbt_co_async fw::CoRpcResp _Forward(fw::CoRpcReq req, std::string_view target) {
        auto parsed = req.ParseProto<bbt::example::v1::GetValueRequest>();
        if (!parsed)
            return fw::CoRpcResp::Error(parsed.error());
        auto reply = bbt_co_await call<bbt::example::v1::GetValueRequest, bbt::example::v1::GetValueResponse>(
            target, "GetValue", parsed.value(), {}, fw::CallOptions{});
        if (!reply)
            return fw::CoRpcResp::Error(reply.error());
        return fw::CoRpcResp::FromProto(reply.value());
    }
};

/**
 * —— B1 关闭后存活期 listener 探针（本段与负例替身共用同一份源码文本；
 * scratch 负例按 BEGIN/END 标记抽取） BEGIN ——
 */
enum class ListenerProbeResult {
    kRefused,
    kConnected,
    kError
};

/**
 * 有界 nonblocking connect：只有 ECONNREFUSED 判「listener 已关」；connect
 * 超时（poll 超时）或任何其它 errno 一律 kError，绝不判绿。
 */
bbt_co_async ListenerProbeResult ProbeListenerBoundPort(std::uint16_t port, int* out_errno) {
    *out_errno = 0;
    const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
        *out_errno = errno;
        return ListenerProbeResult::kError;
    }
    const int flags = ::fcntl(fd, F_GETFL, 0);
    if (flags < 0 || ::fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0) {
        *out_errno = errno;
        ::close(fd);
        return ListenerProbeResult::kError;
    }
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = htons(port);

    ListenerProbeResult result = ListenerProbeResult::kError;
    const int rc = ::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr));
    if (rc == 0) {
        /**
         * 仍在接受连接
         */
        result = ListenerProbeResult::kConnected;
    } else if (errno == EINPROGRESS || errno == EALREADY) {
        pollfd pfd{};
        pfd.fd = fd;
        pfd.events = POLLOUT;
        /**
         * 有界：最多 2s
         */
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds{2};
        int n;
        while ((n = ::poll(&pfd, 1, 0)) == 0 && std::chrono::steady_clock::now() < deadline)
            bbt_co_await bbtco_sleep(10);
        if (n == 1) {
            int soerr = 0;
            socklen_t slen = sizeof(soerr);
            if (::getsockopt(fd, SOL_SOCKET, SO_ERROR, &soerr, &slen) != 0) {
                *out_errno = errno;
            } else if (soerr == 0) {
                result = ListenerProbeResult::kConnected;
            } else {
                *out_errno = soerr;
                if (soerr == ECONNREFUSED)
                    result = ListenerProbeResult::kRefused;
            }
        } else if (n < 0) {
            *out_errno = errno;
            /**
         * n == 0：超时 → kError
         */
        }
    } else if (errno == ECONNREFUSED) {
        *out_errno = errno;
        result = ListenerProbeResult::kRefused;
    } else {
        *out_errno = errno;
    }
    ::close(fd);
    return result;
}

const char* ProbeResultName(ListenerProbeResult r) {
    switch (r) {
    case ListenerProbeResult::kRefused:
        return "refused";
    case ListenerProbeResult::kConnected:
        return "connected";
    case ListenerProbeResult::kError:
        return "error";
    }
    return "error";
}
/**
 * —— B1 关闭后存活期 listener 探针 END ——
 */

fw::ServiceOptions ConcurrentOpts() {
    return fw::ServiceOptions{}
        .SetExecution(fw::ExecutionPolicy::Concurrent)
        .SetMaxInflight(64);
}

/**
 * —— 公开策略实现（继承 RpcPolicy）；组合包装见 DecoratorPolicy ——
 */
class CountingAllowPolicy final : public fw::RpcPolicy {
public:
    CountingAllowPolicy(std::string name, std::optional<std::chrono::milliseconds> tighten)
        : m_name(std::move(name)), m_tighten(tighten) {
    }

    fw::result<fw::RpcPolicyDecision> Preflight(const fw::RpcCallView&) override {
        const unsigned seq = ++m_calls;
        Journal("event=preflight name=" + m_name + " seq=" + std::to_string(seq) + " auth_state=" + kAuthState);
        fw::RpcPolicyDecision d;
        if (m_tighten.has_value())
            d.tightened_deadline = std::chrono::steady_clock::now() + *m_tighten;
        return fw::result<fw::RpcPolicyDecision>::ok(std::move(d));
    }

private:
    std::string m_name;
    std::optional<std::chrono::milliseconds> m_tighten;
    std::atomic<unsigned> m_calls{0};
};

class RejectPolicy final : public fw::RpcPolicy {
public:
    fw::result<fw::RpcPolicyDecision> Preflight(const fw::RpcCallView&) override {
        const unsigned seq = ++m_calls;
        Journal("event=preflight name=reject seq=" + std::to_string(seq) + " auth_state=" + kAuthState);
        fw::RpcPolicyDecision d;
        d.kind = fw::RpcPolicyDecision::Kind::Reject;
        d.reject_error = fw::MakeError(fw::ErrorCode::Cancelled, "rpc policy rejected call (fixture)");
        return fw::result<fw::RpcPolicyDecision>::ok(std::move(d));
    }

private:
    std::atomic<unsigned> m_calls{0};
};

/**
 * 装饰器策略（包装）：外层记录后委托内层，验证两个虚 Preflight 各调一次、
 * 顺序固定（外层先、内层后）。
 */
class DecoratorPolicy final : public fw::RpcPolicy {
public:
    DecoratorPolicy(std::shared_ptr<fw::RpcPolicy> inner, std::string name)
        : m_inner(std::move(inner)), m_name(std::move(name)) {
    }

    fw::result<fw::RpcPolicyDecision> Preflight(const fw::RpcCallView& call) override {
        const unsigned seq = ++m_calls;
        Journal("event=preflight name=" + m_name + " seq=" + std::to_string(seq) + " auth_state=" + kAuthState);
        return m_inner->Preflight(call);
    }

private:
    std::shared_ptr<fw::RpcPolicy> m_inner;
    std::string m_name;
    std::atomic<unsigned> m_calls{0};
};

std::shared_ptr<fw::RpcPolicy> MakePolicy(const std::string& mode) {
    using ms = std::chrono::milliseconds;
    if (mode == "allow")
        return std::make_shared<CountingAllowPolicy>("allow", std::nullopt);
    if (mode == "reject")
        return std::make_shared<RejectPolicy>();
    /**
     * 收紧到 now+300ms
     */
    if (mode == "tighten")
        return std::make_shared<CountingAllowPolicy>("tighten", ms{300});
    /**
     * 放大到 now+3600s（框架必须忽略）
     */
    if (mode == "widen")
        return std::make_shared<CountingAllowPolicy>("widen", std::chrono::duration_cast<ms>(std::chrono::hours{1}));
    /**
     * 收紧到 now-1ms（I/O 前 TimedOut）
     */
    if (mode == "expired")
        return std::make_shared<CountingAllowPolicy>("expired", ms{-1});
    if (mode == "decorator")
        return std::make_shared<DecoratorPolicy>(std::make_shared<CountingAllowPolicy>("inner", std::nullopt), "outer");
    return nullptr;
}

const char* AppStateName(fw::AppState state) {
    switch (state) {
    case fw::AppState::Created:
        return "Created";
    case fw::AppState::Starting:
        return "Starting";
    case fw::AppState::Running:
        return "Running";
    case fw::AppState::Paused:
        return "Paused";
    case fw::AppState::Stopping:
        return "Stopping";
    case fw::AppState::StopIncomplete:
        return "StopIncomplete";
    case fw::AppState::Stopped:
        return "Stopped";
    }
    return "Unknown";
}

void WriteTextFile(const std::string& path, const std::string& text,
                   const char* what) {
    std::ofstream f(path, std::ios::out | std::ios::trunc);
    f << text;
    if (!f)
        std::fprintf(stderr, "rpc_policy: cannot write %s file %s\n", what,
                     path.c_str());
}

std::uint16_t PortOf(const std::string& endpoint) {
    const auto colon = endpoint.rfind(':');
    if (colon == std::string::npos)
        return 0;
    return static_cast<std::uint16_t>(std::stoi(endpoint.substr(colon + 1)));
}

int BindFailure(const char* what) {
    std::fprintf(stderr, "rpc_policy: %s did not become ready\n", what);
    return 5;
}

/**
 * 装配两进程共用的网络/预算/身份基座（路由与策略由调用方追加）。
 */
fw::AppOptions BaseOptions(const char* identity) {
    fw::AppLimits limits;
    limits.max_objects = 64;
    limits.max_bindings = 64;
    limits.max_observers = 64;
    limits.observer_queue_capacity = 64;
    return fw::AppOptions{}
        .SetAppLimits(limits)
        .SetNetworkLimits(inf::NetworkLimits{/*max_connections*/ 64, /*max_inflight*/ 64,
                                             /*max_header_bytes*/ 16 * 1024, /*max_body_bytes*/ 64 * 1024,
                                             /*incoming_timeout*/ std::chrono::milliseconds{30000}})
        .Listen("127.0.0.1:0")
        .SetShutdownBudget(std::chrono::milliseconds{3000})
        .SetLifecycleBudget(std::chrono::milliseconds{3000})
        .SetLocalIdentity(identity);
}

/**
 * —— callee 进程：由 caller 派生，独立受管 CoApp（互异 identity） ——
 */
bbt_co_async int RunCallee(const std::string& port_file, const std::string& meta_file) {
    auto app = fw::CoApp::Create(BaseOptions(kCalleeIdentity), kCalleeIdentity);
    if (!app) {
        std::fprintf(stderr, "callee: CoApp::Create failed\n");
        return BindFailure("callee");
    }
    auto install = bbt_co_await app->CoInstallService<PolicyCalleeService>(ConcurrentOpts());
    if (!install) {
        std::fprintf(stderr, "callee: CoInstallService failed: %s\n", install.error().message.c_str());
        return BindFailure("callee");
    }
    auto started = bbt_co_await app->CoStart(fw::LifecycleOptions{}.SetDeadline(
        std::chrono::steady_clock::now() + std::chrono::seconds{5}));
    if (!started) {
        std::fprintf(stderr, "callee: CoStart failed: %s\n", started.error().message.c_str());
        return BindFailure("callee");
    }

    const std::string endpoint = app->BoundEndpoint();
    const std::uint16_t port = PortOf(endpoint);
    WriteTextFile(port_file, std::to_string(port), "callee port");
    WriteTextFile(meta_file,
                  "process=callee\ncallee_service=" +
                      std::string(PolicyCallerService::kCalleeService) +
                      "\nlocal_identity=" + kCalleeIdentity +
                      "\nauth_state=" + kAuthState + "\n",
                  "callee meta");
    std::fprintf(stderr, "rpc_policy callee up endpoint=%s\n", endpoint.c_str());

    (void)bbt_co_await framework_example::CoWaitForFixtureEof();
    const auto stopped = bbt_co_await app->CoStop(fw::LifecycleOptions{}.SetDeadline(
        std::chrono::steady_clock::now() + std::chrono::seconds{3}));
    if (!stopped)
        std::fprintf(stderr, "callee: CoStop failed: %s\n", stopped.error().message.c_str());
    const int rc = stopped && app->State() == fw::AppState::Stopped ? 0 : 4;
    Journal(std::string("event=callee_shutdown rc=") + std::to_string(rc) +
            " auth_state=" + kAuthState);
    return rc;
}

struct CalleeProcess {
    pid_t pid{-1};
    int stdin_fd{-1};
    std::string port_file;
    std::string meta_file;
};

bool SpawnCallee(const std::string& dir, const std::string& journal_path,
                 CalleeProcess& out) {
    out.port_file = dir + "/callee.port";
    out.meta_file = dir + "/callee.meta";
    const char* port_arg = out.port_file.c_str();
    const char* meta_arg = out.meta_file.c_str();
    const char* journal_arg = journal_path.c_str();
    int in_pipe[2] = {-1, -1};
    if (::pipe2(in_pipe, O_CLOEXEC) != 0)
        return false;
    const pid_t parent = ::getpid();
    const pid_t pid = ::fork();
    if (pid < 0) {
        ::close(in_pipe[0]);
        ::close(in_pipe[1]);
        return false;
    }

    /**
     * Runtime 已多线程化；子进程 exec 前不做内存分配或运行时操作。
     */
    if (pid == 0) {
        ::close(in_pipe[1]);
        if (::prctl(PR_SET_PDEATHSIG, SIGTERM) != 0 || ::getppid() != parent)
            ::_exit(127);
        if (in_pipe[0] != STDIN_FILENO) {
            if (::dup2(in_pipe[0], STDIN_FILENO) < 0)
                ::_exit(127);
            ::close(in_pipe[0]);
        } else if (::fcntl(STDIN_FILENO, F_SETFD, 0) < 0) {
            ::_exit(127);
        }
        ::execl("/proc/self/exe", "/proc/self/exe", "--callee", port_arg, meta_arg, journal_arg,
                static_cast<char*>(nullptr));
        ::_exit(127);
    }
    ::close(in_pipe[0]);
    out.pid = pid;
    out.stdin_fd = in_pipe[1];
    return true;
}

bool CalleeExited(CalleeProcess& callee) {
    if (callee.pid < 0)
        return true;
    const auto done = ::waitpid(callee.pid, nullptr, WNOHANG);
    if (done == callee.pid || (done < 0 && errno == ECHILD)) {
        callee.pid = -1;
        return true;
    }
    return false;
}

/**
 * 有界等待 callee 就绪；子进程提前退出即失败。
 */
bbt_co_async bool WaitCalleePort(CalleeProcess& callee, std::uint16_t& port, int timeout_ms) {
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds{timeout_ms};
    while (std::chrono::steady_clock::now() < deadline) {
        if (CalleeExited(callee))
            return false;
        std::ifstream f(callee.port_file);
        int value = 0;
        if (f >> value && value > 0) {
            port = static_cast<std::uint16_t>(value);
            return true;
        }
        bbt_co_await bbtco_sleep(25);
    }
    return false;
}

/**
 * 关 stdin 触发 callee 优雅关闭；有界等待后强杀（异常路径也要回收）。
 */
bbt_co_async void ReapCallee(CalleeProcess& callee) {
    if (callee.stdin_fd >= 0) {
        ::close(callee.stdin_fd);
        callee.stdin_fd = -1;
    }
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds{15};
    while (!CalleeExited(callee) && std::chrono::steady_clock::now() < deadline)
        bbt_co_await bbtco_sleep(20);
    if (callee.pid >= 0) {
        ::kill(callee.pid, SIGKILL);
        while (!CalleeExited(callee))
            bbt_co_await bbtco_sleep(20);
    }
}

/*
 * 资源记账组件：CoStop 收口相位 OnStop 恰一次 → journal resource_close；
 * owner_closed 计数同源，供主协程在 CoStop 后读取。
 */
std::atomic<unsigned> g_resource_close_count{0};

class CloseJournalComponent final : public fw::CoComponent {
public:
    struct Options {};

    explicit CloseJournalComponent(fw::detail::ConstructKey key, Options)
        : fw::CoComponent(key) {}

protected:
    ~CloseJournalComponent() noexcept override = default;

private:
    friend class bbt::framework::detail::Registry;

protected:
    fw::result<void> OnStop(bbt::co::Deadline) override {
        g_resource_close_count.fetch_add(1);
        Journal(std::string("event=resource_close auth_state=") + kAuthState);
        return fw::result<void>::ok();
    }
};

std::atomic<std::uint16_t> g_caller_bound_port{0};

bbt_co_async int RunCaller(const std::string& mode, const std::string& port_file,
                           const std::string& meta_file, const std::string& journal_path) {
    const auto slash = port_file.rfind('/');
    const std::string dir = slash == std::string::npos ? "." : port_file.substr(0, slash);

    CalleeProcess callee;
    if (!SpawnCallee(dir, journal_path, callee)) {
        std::fprintf(stderr, "fixture: cannot spawn callee process\n");
        return 6;
    }
    std::uint16_t callee_port = 0;
    if (!WaitCalleePort(callee, callee_port, 10000)) {
        std::fprintf(stderr, "fixture: callee did not become ready\n");
        ReapCallee(callee);
        return 6;
    }
    const std::string callee_endpoint = "127.0.0.1:" + std::to_string(callee_port);

    fw::AppOptions options = BaseOptions(kCallerIdentity);
    options.AddRoute(std::string(PolicyCallerService::kCalleeService),
                     callee_endpoint);
    /**
     * 唯一组装点——构造期选择公开策略。
     */
    options.SetRpcPolicy(MakePolicy(mode));

    auto app = fw::CoApp::Create(std::move(options), kCallerIdentity);
    if (!app) {
        std::fprintf(stderr, "fixture: CoApp::Create failed\n");
        ReapCallee(callee);
        return 4;
    }
    auto resource = bbt_co_await app->CoInstallComponent<CloseJournalComponent>(
        "close-journal", CloseJournalComponent::Options{});
    if (!resource) {
        std::fprintf(stderr, "fixture: CoInstallComponent failed: %s\n",
                     resource.error().message.c_str());
        ReapCallee(callee);
        return BindFailure("fixture");
    }
    auto install = bbt_co_await app->CoInstallService<PolicyCallerService>(ConcurrentOpts());
    if (!install) {
        std::fprintf(stderr, "fixture: CoInstallService failed: %s\n",
                     install.error().message.c_str());
        ReapCallee(callee);
        return BindFailure("fixture");
    }
    auto started = bbt_co_await app->CoStart(
        fw::LifecycleOptions{}.SetDeadline(
            std::chrono::steady_clock::now() + std::chrono::seconds{5}));
    if (!started) {
        std::fprintf(stderr, "fixture: CoStart failed: %s\n",
                     started.error().message.c_str());
        ReapCallee(callee);
        return BindFailure("fixture");
    }
    const std::string endpoint = app->BoundEndpoint();
    if (endpoint.empty()) {
        ReapCallee(callee);
        return BindFailure("fixture");
    }
    const std::uint16_t port = PortOf(endpoint);
    g_caller_bound_port.store(port);

    WriteTextFile(port_file, std::to_string(port), "port");
    WriteTextFile(meta_file,
                  "process=caller\nmode=" + mode +
                      "\ncaller_service=" + std::string(PolicyCallerService::kServiceName) +
                      "\ncallee_service=" + std::string(PolicyCallerService::kCalleeService) +
                      "\nstatic_route=" + std::string(PolicyCallerService::kCalleeService) +
                      "->" + callee_endpoint +
                      "\nlocal_identity=" + kCallerIdentity +
                      "\nauth_state=" + kAuthState + "\n",
                  "meta");
    std::fprintf(stderr, "rpc_policy fixture up mode=%s endpoint=%s callee=%s\n",
                 mode.c_str(), endpoint.c_str(), callee_endpoint.c_str());

    (void)bbt_co_await framework_example::CoWaitForFixtureEof();
    auto stopped = bbt_co_await app->CoStop(
        fw::LifecycleOptions{}.SetDeadline(
            std::chrono::steady_clock::now() + std::chrono::seconds{3}));
    if (!stopped)
        std::fprintf(stderr, "fixture: CoStop failed: %s\n",
                     stopped.error().message.c_str());
    const int rc = stopped && app->State() == fw::AppState::Stopped ? 0 : 4;
    Journal(std::string("event=shutdown mode=") + mode + " rc=" +
            std::to_string(rc) + " state=" + AppStateName(app->State()) +
            " owner_closed=" +
            std::to_string(g_resource_close_count.load()) +
            " auth_state=" + kAuthState);

    /**
     * caller 已收束后再关 callee；异常路径也被有界回收。
     */
    ReapCallee(callee);
    return rc;
}

} // namespace

/**
 * Protobuf 编解码与框架分发需要比默认更大的栈。
 */
void setup_runtime() {
    g_bbt_coroutine_config->m_cfg_static_thread_num = 4;
    g_bbt_coroutine_config->m_cfg_stack_size = 512 * 1024;
}

int bbtco_main(int argc, char* argv[]) {
    if (argc < 5)
        /**
         * EX_USAGE
         */
        return 90;

    /**
     * 内部 callee 模式：与 caller 共用 journal，只 append，不截断。
     */
    if (std::strcmp(argv[1], "--callee") == 0) {
        const std::string port_file = argv[2];
        const std::string meta_file = argv[3];
        const std::string journal_path = argv[4];
        g_journal.open(journal_path, std::ios::out | std::ios::app);
        if (!g_journal) {
            std::fprintf(stderr, "callee: cannot open journal %s\n", journal_path.c_str());
            return 6;
        }
        return bbt_co_await RunCallee(port_file, meta_file);
    }

    const std::string mode = argv[1];
    const std::string port_file = argv[2];
    const std::string meta_file = argv[3];
    const std::string journal_path = argv[4];
    if (!MakePolicy(mode)) {
        std::fprintf(stderr, "fixture: unknown mode %s\n", mode.c_str());
        return 90;
    }

    g_journal.open(journal_path, std::ios::out | std::ios::app);
    if (!g_journal) {
        std::fprintf(stderr, "fixture: cannot open journal %s\n", journal_path.c_str());
        return 6;
    }

    return bbt_co_await RunCaller(mode, port_file, meta_file, journal_path);
}

int main(int argc, char** argv) {
    const int rc = bbt::co::RuntimeMain::RunWithSetupArgsAndHostHook(
                       argc, argv,
                       +[] {
                           setup_runtime();
                           bbt::framework::PrepareHostRuntime();
                       },
                       &bbtco_main, &bbt::framework::HostHook)
                       .exit_code;

    /*
     * B1：CoStop 与 HostHook 已确认物理收口（Engine 到达 Stopped），此时进程仍存活；
     * 探针结果 refused/ECONNREFUSED 证明框架与宿主已关闭监听，而非依赖进程退出由内核回收。
     */
    const std::uint16_t port = g_caller_bound_port.load();
    if (port != 0) {
        int probe_errno = 0;
        const ListenerProbeResult probe = ProbeListenerBoundPort(port, &probe_errno);
        Journal(std::string("event=listener_probe phase=after_stop_before_exit port=") +
                std::to_string(port) + " result=" + ProbeResultName(probe) +
                " errno=" + std::to_string(probe_errno) + " auth_state=" + kAuthState);
        std::fprintf(stderr,
                     "rpc_policy fixture rc=%d listener_probe=%s errno=%d\n",
                     rc, ProbeResultName(probe), probe_errno);
    }
    return rc;
}
