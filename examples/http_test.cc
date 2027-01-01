/**
 * 最简原生 HTTP/1.1 服务端示例：返回写死在代码中的 hello world 页面。
 *
 * 三层职责（App -> Service -> Component）：
 * - CoApp：进程级底座，统一拥有单个网络 Engine、入站分发、路由与优雅停机；
 *   通过 AppOptions::ListenHttp("127.0.0.1:<port>") 开启 HTTP-only 入站（免身份）。
 * - CoService：业务服务单元，在 OnConfigureHttp(Router&) 中声明冻结路由并挂载到
 *   App；服务间 Share-Nothing 隔离，如需私有状态/连接池则经 ServiceSpec 装入本服务。
 * - CoComponent：严格隶属单个 Service 的私有组件，不能直接安装到 CoApp 上。
 *
 * 关于 CoStart() 与主协程挂起：
 * - CoStart() 并不是一个阻塞循环；它按顺序启动服务与其私有组件、发布 HTTP 路由快照，
 *   并在宿主 Engine 上注册监听与接纳协程后立即返回。
 * - 真正让进程保持存活并处理并发请求的是下面这一句 CoWaitShutdownRequest()：
 *   当前主协程在此挂起（让出 worker 线程，不占 CPU），网络事件循环与请求 handler
 *   在各自受管协程中运行；收到 SIGINT/SIGTERM 触发 RequestShutdown() 后主协程唤醒，
 *   再由 CoStop() 按有限期限排空在途请求并收口关闭。
 */

#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <string>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/coroutine/detail/GlobalConfig.hpp>
#include <bbt/infra/http/Router.hpp>

#include <bbt/framework/Framework.hpp>
#include <bbt/framework/HostRuntime.hpp>

namespace fw = bbt::framework;
namespace http = bbt::infra::http;

namespace {

constexpr const char* kIndexHtml =
    "<!DOCTYPE html>\n"
    "<html lang=\"en\">\n"
    "<head><meta charset=\"utf-8\"><title>bbt-framework</title></head>\n"
    "<body><h1>hello world</h1></body>\n"
    "</html>\n";

std::weak_ptr<fw::CoApp> g_app;

void HandleSignal(int) noexcept {
    if (auto app = g_app.lock())
        app->RequestShutdown();
}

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
    *out = static_cast<std::uint16_t>(value);
    return true;
}

/**
 * 极简 HTTP 服务：使用默认空前缀挂载到根路径，响应 GET / 与 GET /index.html。
 */
class HelloHttpService final : public fw::CoService<> {
public:
    static constexpr std::string_view kServiceName = "hello_http";

    explicit HelloHttpService(fw::detail::ConstructKey key)
        : fw::CoService<>(key) {}

protected:
    ~HelloHttpService() noexcept override = default;

    void OnConfigureHttp(http::Router& router) override {
        const auto serve_index = [](http::Request&) -> http::Reply {
            http::Response resp;
            resp.status_code = 200;
            resp.headers.emplace_back("Content-Type", "text/html; charset=utf-8");
            resp.body = kIndexHtml;
            return http::Reply::ok(std::move(resp));
        };
        router.Get("/").Handle(serve_index);
        router.Get("/index.html").Handle(serve_index);
    }

    friend class fw::detail::Registry;
};

}

/**
 * 在调度器启动前配置协程栈与线程数。
 */
void setup_runtime() {
    g_bbt_coroutine_config->m_cfg_static_thread_num = 2;
    g_bbt_coroutine_config->m_cfg_stack_size = 256 * 1024;
}

int bbtco_main(int argc, char* argv[]) {
    std::uint16_t port = 8080;
    if (argc >= 2 && !ParsePort(argv[1], &port)) {
        std::fprintf(stderr, "usage: %s [port]\n", argv[0]);
        return 64;
    }

    auto opts = fw::AppOptions{}
                    .ListenHttp("127.0.0.1:" + std::to_string(port))
                    .SetNetworkLimits(bbt::infra::NetworkLimits{
                        64, 64,
                        16 * 1024, 64 * 1024,
                        std::chrono::milliseconds{30000}})
                    .SetLifecycleBudget(std::chrono::milliseconds{3000})
                    .SetShutdownBudget(std::chrono::milliseconds{3000});

    auto app = fw::CoApp::Create(std::move(opts), "http-test");
    g_app = app;
    std::signal(SIGINT, HandleSignal);
    std::signal(SIGTERM, HandleSignal);

    auto installed = bbt_co_await app->CoInstallService<HelloHttpService>();
    if (!installed) {
        std::fprintf(stderr, "http_test: install failed: %s\n", installed.error().message.c_str());
        return 2;
    }

    /*
     * CoStart 只完成启动与入站注册，随后立即返回；不会在此处进入事件循环。
     */
    auto started = bbt_co_await app->CoStart();
    if (!started) {
        std::fprintf(stderr, "http_test: start failed: %s\n", started.error().message.c_str());
        return 2;
    }

    std::printf("READY http://%s/\n", app->BoundEndpoint().c_str());
    std::fflush(stdout);

    /**
     * 主协程在此挂起，等待 SIGINT/SIGTERM 触发 RequestShutdown()。
     */
    (void)bbt_co_await app->CoWaitShutdownRequest();

    const auto stopped = bbt_co_await app->CoStop();
    if (!stopped || app->State() != fw::AppState::Stopped) {
        std::fprintf(stderr, "http_test: stop incomplete\n");
        return 4;
    }
    return 0;
}

BBT_FRAMEWORK_MAIN_WITH_SETUP_AND_ARGS()
