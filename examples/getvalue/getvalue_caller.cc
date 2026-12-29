/**
 * bbt-framework Service→Service 正式出站 caller 进程。
 *
 * 与 getvalue_server 同装配口径：框架宿主入口与公开 CoApp::Create（local_identity
 * 显式、V2 入站经 InstallRpcAdmission）+ 公开 CoService，不使用测试缝。宿主
 * GetValueCallerService；其 handler 内经 CoServiceBase::call<Req,Resp> 向另一个
 * framework CoApp（callee 进程）发起真实 V2 Call 出站。监听 loopback 动态端口，
 * 写端口/元数据文件，阻塞等待 stdin EOF 后按序优雅关闭。
 *
 * argv:
 * getvalue_caller caller <port_file> <callee_ep> <blackhole_ep> <meta_file>
 * callee_ep / blackhole_ep 形如 127.0.0.1:<port>（静态路由 endpoint 形态）。
 * getvalue_caller badroute <kind> <result_file>
 * 以公开入口验证三类非法静态路由在启动任何组件前被拒绝（CoStart 校验拒，
 * 对应旧 run() kExitRejected 语义）。
 * kind ∈ {empty-service, empty-endpoint, duplicate}；
 * 写出机器可读观测（rc/lifecycle_failures/bound_endpoint/组件启动计数）。
 */

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include <unistd.h>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/coroutine/detail/GlobalConfig.hpp>

#include <bbt/example/v1/get_value.pb.h>

#include <bbt/framework/CoApp.hpp>
#include <bbt/framework/HostRuntime.hpp>
#include "../FixtureStdin.hpp"
#include <bbt/framework/Component.hpp>

#include "getvalue_caller.hpp"

namespace {

/**
 * 「启动任何组件前拒绝」的公开面额外证据：本组件的 OnStart 只在 CoStart
 * 通过启动前校验、进入组件启动相位时被调用。被拒绝的配置下计数必须保持
 * 0——证明拒绝发生在组件/网络/服务启动之前（对应旧 run() 的延迟资源工厂
 * 在 on_scheduler_started 相位被调用一次的观测口径）。
 */
std::atomic<int> g_probe_component_starts{0};

class ProbeComponent final : public bbt::framework::CoComponent {
public:
    struct Options {};

    explicit ProbeComponent(bbt::framework::detail::ConstructKey key, Options)
        : bbt::framework::CoComponent(key) {}

protected:
    ~ProbeComponent() noexcept override = default;

private:
    friend class bbt::framework::detail::Registry;

protected:
    bbt::framework::result<void> OnStart() override {
        g_probe_component_starts.fetch_add(1);
        return bbt::framework::result<void>::ok();
    }
};

/**
 * caller 与 badroute 共用的基础装配（除静态路由外完全一致）。
 */
bbt::framework::AppOptions BaseOptions() {
    bbt::framework::AppLimits limits;
    limits.max_objects = 64;
    limits.max_bindings = 64;
    limits.max_observers = 64;
    limits.observer_queue_capacity = 64;
    return bbt::framework::AppOptions{}
        .SetAppLimits(limits)
        .SetNetworkLimits(bbt::infra::NetworkLimits{
            64, 64, 16 * 1024, 64 * 1024, std::chrono::milliseconds{30000}})
        .Listen("127.0.0.1:0")
        .SetShutdownBudget(std::chrono::milliseconds{3000})
        .SetLifecycleBudget(std::chrono::milliseconds{3000})
        /**
         * V2 会话身份必填；caller 与 callee/badroute 进程使用互异身份。
         */
        .SetLocalIdentity("getvalue-caller");
}

bool IsKnownBadRouteKind(const std::string& kind) {
    return kind == "empty-service" || kind == "empty-endpoint" ||
           kind == "duplicate";
}

/**
 * 三类非法静态路由（其余字段保持与正常 caller 相同的合法口径），供公开
 * CoApp 装配后在 CoStart 的启动前校验被拒：
 * empty-service  空 service_name
 * empty-endpoint 空 endpoint（只校验 endpoint 非空，地址语法归 infra）
 * duplicate      两条相同 service_name
 */
void AddBadRoutes(bbt::framework::AppOptions* options,
                  const std::string& kind) {
    if (kind == "empty-service") {
        options->AddRoute("", "127.0.0.1:1");
    } else if (kind == "empty-endpoint") {
        options->AddRoute("svc.route", "");
    } else if (kind == "duplicate") {
        options->AddRoute("svc.route", "127.0.0.1:1");
        options->AddRoute("svc.route", "127.0.0.1:2");
    }
}

std::string JsonEscape(const std::string& s) {
    std::string out;
    out.reserve(s.size());
    for (const char c : s) {
        switch (c) {
        case '"':
            out += "\\\"";
            break;
        case '\\':
            out += "\\\\";
            break;
        case '\n':
            out += "\\n";
            break;
        case '\r':
            out += "\\r";
            break;
        case '\t':
            out += "\\t";
            break;
        default:
            out += c;
            break;
        }
    }
    return out;
}

bbt::framework::ServiceOptions CallerServiceOptions() {
    return bbt::framework::ServiceOptions{}
        .SetExecution(bbt::framework::ExecutionPolicy::Concurrent)
        .SetMaxInflight(64);
}

/**
 * 公开入口：装配非法静态路由 → Create → CoInstall* → CoStart（启动前校验）。
 * 断言依据是 CoStart 的返回与公开观测口（LifecycleFailures/BoundEndpoint/
 * 组件启动计数），本进程只如实写观测，不打印硬编码期望值。
 */
bbt_co_async int RunBadRoute(const std::string& kind, const std::string& result_file) {
    bbt::framework::AppOptions options = BaseOptions();
    AddBadRoutes(&options, kind);

    auto app = bbt::framework::CoApp::Create(std::move(options), "getvalue-caller");
    if (!app)
        return 4;
    auto comp = bbt_co_await app->CoInstallComponent<ProbeComponent>("probe", ProbeComponent::Options{});
    if (!comp) {
        std::fprintf(stderr, "badroute install component failed: %s\n", comp.error().message.c_str());
        return 4;
    }
    auto svc = bbt_co_await app->CoInstallService<getvalue::GetValueCallerService>(CallerServiceOptions());
    if (!svc) {
        std::fprintf(stderr, "badroute install service failed: %s\n", svc.error().message.c_str());
        return 4;
    }
    auto started = bbt_co_await app->CoStart(bbt::framework::LifecycleOptions{}.SetDeadline(
        std::chrono::steady_clock::now() + std::chrono::seconds{5}));
    const auto failures = app->LifecycleFailures();
    const auto endpoint = app->BoundEndpoint();
    const int rc = started ? 0 : 1;
    if (started)
        (void)bbt_co_await app->CoStop();

    std::ofstream f(result_file, std::ios::trunc);
    f << "{\n"
      << "  \"mode\": \"badroute\",\n"
      << "  \"kind\": \"" << JsonEscape(kind) << "\",\n"
      << "  \"rc\": " << rc << ",\n"
      << "  \"bound_endpoint\": \"" << JsonEscape(endpoint) << "\",\n"
      << "  \"resource_factory_calls\": "
      << g_probe_component_starts.load() << ",\n"
      << "  \"lifecycle_failures\": [";
    for (std::size_t i = 0; i < failures.size(); ++i) {
        if (i != 0)
            f << ", ";
        f << "\"" << JsonEscape(failures[i].message) << "\"";
    }
    f << "],\n"
      << "  \"auth_state\": \"unauthenticated_loopback\"\n"
      << "}\n";
    if (!f) {
        std::fprintf(stderr, "badroute result write failed: %s\n",
                     result_file.c_str());
        return 4;
    }
    std::fprintf(stderr,
                 "badroute kind=%s rc=%d failures=%zu endpoint='%s' probe=%d\n",
                 kind.c_str(), rc, failures.size(), endpoint.c_str(),
                 g_probe_component_starts.load());
    return rc;
}

} // namespace

/**
 * Protobuf 编解码与框架分发需要比默认更大的协程栈。
 */
void setup_runtime() {
    g_bbt_coroutine_config->m_cfg_static_thread_num = 4;
    g_bbt_coroutine_config->m_cfg_stack_size = 512 * 1024;
}

int bbtco_main(int argc, char* argv[]) {
    if (argc < 2)
        return 90;
    const std::string mode = argv[1];

    /**
     * 非法静态路由的公开入口验收模式。
     */
    if (mode == "badroute") {
        if (argc < 4 || !IsKnownBadRouteKind(argv[2]))
            return 90;
        return bbt_co_await RunBadRoute(argv[2], argv[3]);
    }

    if (mode != "caller" || argc < 6)
        return 90;
    const std::string port_file = argv[2];
    const std::string callee_ep = argv[3];
    const std::string black_ep = argv[4];
    const std::string meta_file = argv[5];

    bbt::framework::AppOptions options = BaseOptions();
    options.AddRoute(std::string(getvalue::GetValueCallerService::kCalleeService),
                     callee_ep);
    options.AddRoute(
        std::string(getvalue::GetValueCallerService::kBlackholeService),
        black_ep);

    auto app = bbt::framework::CoApp::Create(std::move(options), "getvalue-caller");
    if (!app)
        return 4;
    auto install = bbt_co_await app->CoInstallService<getvalue::GetValueCallerService>(CallerServiceOptions());
    if (!install) {
        std::fprintf(stderr, "caller: CoInstallService failed: %s\n", install.error().message.c_str());
        return 2;
    }
    auto started = bbt_co_await app->CoStart(bbt::framework::LifecycleOptions{}.SetDeadline(
        std::chrono::steady_clock::now() + std::chrono::seconds{5}));
    if (!started) {
        std::fprintf(stderr, "caller: CoStart failed: %s\n", started.error().message.c_str());
        return 2;
    }
    const std::string endpoint = app->BoundEndpoint();
    const auto colon = endpoint.rfind(':');
    {
        std::ofstream f(port_file, std::ios::trunc);
        f << endpoint.substr(colon + 1);
    }
    {
        /**
         * schema 从生成物 descriptor 推导：.proto 是唯一真源，此处不手写 schema。
         */
        std::ofstream f(meta_file, std::ios::trunc);
        f << "service=" << getvalue::GetValueCallerService::kServiceName << "\n";
        f << "callee_service="
          << getvalue::GetValueCallerService::kCalleeService << "\n";
        f << "request_schema="
          << bbt::example::v1::GetValueRequest::descriptor()->full_name() << "\n";
        f << "response_schema="
          << bbt::example::v1::GetValueResponse::descriptor()->full_name() << "\n";
        f << "local_identity=getvalue-caller\n";
        f << "auth_state=unauthenticated_loopback\n";
    }
    std::fprintf(stderr, "getvalue caller up endpoint=%s callee=%s blackhole=%s\n",
                 endpoint.c_str(), callee_ep.c_str(), black_ep.c_str());

    const bool eof = bbt_co_await framework_example::CoWaitForFixtureEof();
    const auto stopped = bbt_co_await app->CoStop(bbt::framework::LifecycleOptions{}.SetDeadline(
        std::chrono::steady_clock::now() + std::chrono::seconds{3}));
    const int rc = eof && stopped && app->State() == bbt::framework::AppState::Stopped ? 0 : 4;
    std::fprintf(stderr, "getvalue caller rc=%d\n", rc);
    return rc;
}

BBT_FRAMEWORK_MAIN_WITH_SETUP_AND_ARGS()
