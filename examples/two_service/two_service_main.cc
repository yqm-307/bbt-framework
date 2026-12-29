/**
 * bbt-framework Service→Service fixture（两个互异 identity 的真实 CoApp 进程）。
 *
 * V2 会话拒绝 self-connection：同一 identity 的出站不得拨回自身；单个 CoApp 只持
 * 一个 local_identity。因此本 fixture 由驱动器启动两个进程：
 *
 * caller 进程（local_identity=two-service-caller）
 *   CoApp 宿主 getvalue::GetValueCallerService；其 handler 经受保护的
 *   CoServiceBase::call<Req,Resp> 按显式静态路由向 callee 进程发起真实 V2 Call。
 * callee 进程（local_identity=two-service-callee）
 *   CoApp 宿主 getvalue::GetValueService；入站经同一 V2 会话分发。
 *
 * 两个进程身份互异且都与驱动器客户端互异，不存在自环；调用只走「静态路由
 * 门 + 真实 TCP 会话」这一条公开路径。
 *
 * 业务 schema/服务实现/typed codec 全部复用 getvalue 切片
 * （getvalue_service.hpp / getvalue_caller.hpp + getvalue.proto），不另造
 * schema、协议、错误信封或第二套 codec。
 *
 * 装配口径与 getvalue 两进程一致：框架宿主入口在原生 main 运行 Engine，
 * 主协程执行 Create → CoInstall* → CoStart → BoundEndpoint，等 stdin EOF 后
 * 执行 CoStop；不使用 internal/、测试桩或发送注入。
 *
 * argv:
 *   two_service callee <port_file> <meta_file> <journal_file>
 *   two_service caller <port_file> <callee_ep> <meta_file> <journal_file>
 * 就绪：CoStart 后经 BoundEndpoint 回读动态 loopback 端口写 port_file 与 meta_file；
 * 关闭：stdin EOF → CoStop 收口后写 shutdown 记录并退出。
 *
 * 两个进程共同 append 同一 journal（O_APPEND 整行写入），驱动器据此核对
 * handler 计数与「handler 排空后组件 OnStop 同步收口」的真实先后。
 *
 * 所有结构化结果标注 auth_state=unauthenticated_loopback。
 */

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <fstream>
#include <mutex>
#include <string>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/coroutine/detail/GlobalConfig.hpp>

#include <bbt/framework/CoApp.hpp>
#include <bbt/framework/Component.hpp>
#include <bbt/framework/HostRuntime.hpp>

#include "../FixtureStdin.hpp"

/**
 * caller 服务（公开面）
 */
#include "getvalue_caller.hpp"
/**
 * callee 服务 + ProtoCodec<GetValueRequest/Response>
 */
#include "getvalue_service.hpp"

namespace fw = bbt::framework;
namespace inf = bbt::infra;

namespace {

constexpr const char* kAuthState = "unauthenticated_loopback";
constexpr const char* kCalleeIdentity = "two-service-callee";
constexpr const char* kCallerIdentity = "two-service-caller";

std::mutex g_journal_mtx;
std::ofstream g_journal;

/**
 * 整行一次写入 + flush：两个进程都以 O_APPEND 打开同一文件，行不会互相穿插，
 * 驱动器读到的顺序即真实发生顺序。
 */
void Journal(const std::string& line) {
    std::lock_guard<std::mutex> lk(g_journal_mtx);
    const std::string buf = line + '\n';
    g_journal.write(buf.data(), static_cast<std::streamsize>(buf.size()));
    g_journal.flush();
}

/**
 * callee handler 被真正调用时回调（公开观测钩子）。request_id 是**出站**调用
 * 生成的 id（框架不把上游 request_id 透传给下游），故它只用于计数与交叉对照，
 * 不能与驱动器 request_id 直接比对。
 */
void AppendCalleeHandlerEntered(const std::string& request_id,
                                const std::string& peer_principal) {
    Journal(std::string("event=callee_handler_entered req=") + request_id +
            " peer_principal=" + peer_principal +
            " auth_state=" + kAuthState);
}

/**
 * 生命周期观测组件（公开 `CoInstallComponent` 面）：旧 `add_resource<ICoCloseable>`
 * 的对应物——OnStop 在 _StopImpl 中被调用，其时网络宿主已 StopAccepting 且入站
 * handler 已排空，故可用于断言「关闭序列在 handler 排空后**同步**收口一次」。
 * 不伪造任何后端。
 */
class CloseJournal final : public fw::CoComponent {
public:
    struct Options {};

    explicit CloseJournal(fw::detail::ConstructKey key, Options)
        : fw::CoComponent(key) {}

    /* OnStop 完成计数：主协程在 CoStop 后读它写 owner_closed。 */
    inline static std::atomic<int> s_stop_calls{0};

protected:
    ~CloseJournal() noexcept override = default;

private:
    friend class bbt::framework::detail::Registry;

protected:
    fw::result<void> OnStop(bbt::co::Deadline) override {
        const int n = s_stop_calls.fetch_add(1) + 1;
        if (n == 1)
            Journal(std::string("event=resource_close auth_state=") + kAuthState);
        return fw::result<void>::ok();
    }
};

const char* AppStateName(fw::AppState s) {
    switch (s) {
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

fw::ServiceOptions ServiceOpts() {
    return fw::ServiceOptions{}
        .SetExecution(fw::ExecutionPolicy::Concurrent)
        .SetMaxInflight(64);
}

fw::AppOptions BaseOptions(std::string identity) {
    fw::AppLimits limits;
    limits.max_objects = 64;
    limits.max_bindings = 64;
    limits.max_observers = 64;
    limits.observer_queue_capacity = 64;
    return fw::AppOptions{}
        .SetAppLimits(limits)
        .SetNetworkLimits(inf::NetworkLimits{
            /*max_connections*/ 64, /*max_inflight*/ 64,
            /*max_header_bytes*/ 16 * 1024, /*max_body_bytes*/ 64 * 1024,
            /*incoming_timeout*/ std::chrono::milliseconds{30000}})
        /**
         * 内核分配动态 loopback 端口；就绪后由 BoundEndpoint 回读。
         */
        .Listen("127.0.0.1:0")
        .SetShutdownBudget(std::chrono::milliseconds{3000})
        .SetLifecycleBudget(std::chrono::milliseconds{3000})
        /**
         * V2 会话身份必填；caller/callee/驱动器三方互异。
         */
        .SetLocalIdentity(std::move(identity));
}

fw::LifecycleOptions DeadlineSec(int sec) {
    return fw::LifecycleOptions{}.SetDeadline(
        std::chrono::steady_clock::now() + std::chrono::seconds{sec});
}

void WriteTextFile(const std::string& path, const std::string& text,
                   const char* what) {
    std::ofstream f(path, std::ios::out | std::ios::trunc);
    f << text;
    if (!f)
        std::fprintf(stderr, "two_service: cannot write %s file %s\n", what,
                     path.c_str());
}

std::uint16_t PortOf(const std::string& endpoint) {
    const auto colon = endpoint.rfind(':');
    if (colon == std::string::npos)
        return 0;
    return static_cast<std::uint16_t>(std::stoi(endpoint.substr(colon + 1)));
}

std::string SchemaMeta(const std::string& local_identity) {
    return "method=GetValue\nrequest_schema=" +
           bbt::example::v1::GetValueRequest::descriptor()->full_name() +
           "\nresponse_schema=" +
           bbt::example::v1::GetValueResponse::descriptor()->full_name() +
           "\nlocal_identity=" + local_identity +
           "\nauth_state=" + kAuthState + "\n";
}

int BindFailure(const char* who) {
    std::fprintf(stderr, "two_service %s did not bind\n", who);
    return 5;
}

void PublishReady(const std::string& endpoint, const std::string& port_file,
                  const std::string& meta_file, const std::string& meta_text, const char* who) {
    WriteTextFile(port_file, std::to_string(PortOf(endpoint)), "port");
    WriteTextFile(meta_file, meta_text, "meta");
    std::fprintf(stderr, "two_service %s up endpoint=%s\n", who,
                 endpoint.c_str());
}

bbt_co_async int RunCallee(const std::string& port_file, const std::string& meta_file) {
    getvalue::SetServedHook(&AppendCalleeHandlerEntered);
    auto app = fw::CoApp::Create(BaseOptions(kCalleeIdentity), "two-service-callee");
    if (!app) {
        std::fprintf(stderr, "callee: CoApp::Create failed\n");
        return BindFailure("callee");
    }
    auto install = bbt_co_await app->CoInstallService<getvalue::GetValueService>(ServiceOpts());
    if (!install) {
        std::fprintf(stderr, "callee: CoInstallService failed: %s\n", install.error().message.c_str());
        return BindFailure("callee");
    }
    auto started = bbt_co_await app->CoStart(DeadlineSec(5));
    if (!started) {
        std::fprintf(stderr, "callee: CoStart failed: %s\n", started.error().message.c_str());
        return BindFailure("callee");
    }

    const std::string meta_text =
        "process=callee\ncaller_service=" +
        std::string(getvalue::GetValueCallerService::kServiceName) +
        "\ncallee_service=" +
        std::string(getvalue::GetValueCallerService::kCalleeService) + "\n" +
        SchemaMeta(kCalleeIdentity);
    PublishReady(app->BoundEndpoint(), port_file, meta_file, meta_text, "callee");

    (void)bbt_co_await framework_example::CoWaitForFixtureEof();
    const auto stopped = bbt_co_await app->CoStop(DeadlineSec(3));
    const int rc = stopped && app->State() == fw::AppState::Stopped ? 0 : 4;
    Journal(std::string("event=callee_shutdown rc=") + std::to_string(rc) +
            " auth_state=" + kAuthState);
    return rc;
}

bbt_co_async int RunCaller(const std::string& port_file, const std::string& callee_ep,
                           const std::string& meta_file) {
    fw::AppOptions options = BaseOptions(kCallerIdentity);
    /**
     * 唯一静态路由：callee 服务名 → callee 进程的显式 endpoint。未配置的目标
     * 一律 NotFound，不存在自动发现或进程内直连捷径。
     */
    options.AddRoute(
        std::string(getvalue::GetValueCallerService::kCalleeService),
        callee_ep);

    auto app = fw::CoApp::Create(std::move(options), "two-service-caller");
    if (!app) {
        std::fprintf(stderr, "caller: CoApp::Create failed\n");
        return BindFailure("caller");
    }
    auto install = bbt_co_await app->CoInstallService<getvalue::GetValueCallerService>(ServiceOpts());
    if (!install) {
        std::fprintf(stderr, "caller: CoInstallService failed: %s\n", install.error().message.c_str());
        return BindFailure("caller");
    }
    auto comp = bbt_co_await app->CoInstallComponent<CloseJournal>("close-journal", CloseJournal::Options{});
    if (!comp) {
        std::fprintf(stderr, "caller: CoInstallComponent failed: %s\n", comp.error().message.c_str());
        return BindFailure("caller");
    }
    auto started = bbt_co_await app->CoStart(DeadlineSec(5));
    if (!started) {
        std::fprintf(stderr, "caller: CoStart failed: %s\n", started.error().message.c_str());
        return BindFailure("caller");
    }

    const std::string meta_text =
        "process=caller\ncaller_service=" +
        std::string(getvalue::GetValueCallerService::kServiceName) +
        "\ncallee_service=" +
        std::string(getvalue::GetValueCallerService::kCalleeService) +
        "\nstatic_route=" +
        std::string(getvalue::GetValueCallerService::kCalleeService) + "->" +
        callee_ep + "\n" + SchemaMeta(kCallerIdentity);
    PublishReady(app->BoundEndpoint(), port_file, meta_file, meta_text, "caller");

    (void)bbt_co_await framework_example::CoWaitForFixtureEof();
    const auto stopped = bbt_co_await app->CoStop(DeadlineSec(3));
    const auto app_state = app->State();
    const int rc = stopped && app_state == fw::AppState::Stopped ? 0 : 4;
    const char* state = AppStateName(app_state);
    const int owner_closed = CloseJournal::s_stop_calls.load() > 0 ? 1 : 0;
    Journal(std::string("event=shutdown rc=") + std::to_string(rc) +
            " state=" + state + " owner_closed=" +
            std::to_string(owner_closed) + " auth_state=" + kAuthState);
    std::fprintf(stderr, "two_service caller rc=%d state=%s owner_closed=%d\n",
                 rc, state, owner_closed);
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
    const std::string mode = argv[1];
    const std::string port_file = argv[2];
    const std::string journal_path = argv[argc - 1];

    g_journal.open(journal_path, std::ios::out | std::ios::app);
    if (!g_journal) {
        std::fprintf(stderr, "two_service: cannot open journal %s\n",
                     journal_path.c_str());
        return 6;
    }

    if (mode == "callee")
        return bbt_co_await RunCallee(port_file, argv[3]);

    if (mode == "caller" && argc >= 6) {
        const std::string callee_ep = argv[3];
        const std::string meta_file = argv[4];
        return bbt_co_await RunCaller(port_file, callee_ep, meta_file);
    }

    return 90;
}

BBT_FRAMEWORK_MAIN_WITH_SETUP_AND_ARGS()
