/**
 * 最简原生 HTTP/1.1 服务端示例：返回写死在代码中的 hello world 页面。
 *
 * 三层职责与极简协议扩展边界（方向 B）：
 * - CoApp：仅驱动生命周期与共享 Engine 传输排空，不感知具体协议或服务路由。
 * - CoService：在 OnStart() 中主动向 HttpIngress 发布冻结路由，在 OnStop() 中摘除。
 * - CoComponent：严格隶属单个 Service 的私有组件，不能直接安装到 CoApp 上。
 *
 * CoStart() 启动服务与网络接纳后立即返回；主协程在 CoWaitShutdownRequest() 挂起，
 * 收到 SIGINT/SIGTERM 触发 RequestShutdown() 后唤醒并执行 CoStop() 优雅收口。
 */

#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <string>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/coroutine/detail/GlobalConfig.hpp>
#include <bbt/infra/http/Router.hpp>

#include <bbt/framework/Framework.hpp>
#include <bbt/framework/HostRuntime.hpp>
#include <bbt/framework/ext/HttpIngress.hpp>

namespace fw = bbt::framework;
namespace fw_http = bbt::framework::ext::http;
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
 * 极简 HTTP 服务：在 OnStart() 主动向 HttpIngress 发布根路径路由。
 */
class HelloHttpService final : public fw::CoService<> {
public:
    static constexpr std::string_view kServiceName = "hello_http";

    struct Options {
        std::shared_ptr<fw_http::HttpIngress> http;
    };

    HelloHttpService(fw::detail::ConstructKey key, Options options)
        : fw::CoService<>(key), m_http(std::move(options.http)) {}

protected:
    ~HelloHttpService() noexcept override = default;

    bbt_co_async fw::result<void> OnStart() override {
        http::Router router;
        const auto serve_index = [](http::Request&) -> http::Reply {
            http::Response resp;
            resp.status_code = 200;
            resp.headers.emplace_back("Content-Type", "text/html; charset=utf-8");
            resp.body = kIndexHtml;
            return http::Reply::ok(std::move(resp));
        };
        router.Get("/").Handle(serve_index);
        router.Get("/index.html").Handle(serve_index);
        return m_http->Publish(Handle(), "", std::move(router));
    }

    bbt_co_async fw::result<void> OnStop(bbt::co::Deadline) override {
        return m_http->Unpublish(Handle());
    }

private:
    std::shared_ptr<fw_http::HttpIngress> m_http;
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

    auto http_ingress = fw_http::HttpIngress::Create(
        fw_http::IngressOptions{}.Listen("127.0.0.1:" + std::to_string(port)));
    auto opts = fw::AppOptions{}
                    .AddIngress(http_ingress)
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

    auto installed = bbt_co_await app->CoInstallService<HelloHttpService>(
        fw::ServiceOptions{}.SetConfig(HelloHttpService::Options{http_ingress}));
    if (!installed) {
        std::fprintf(stderr, "http_test: install failed: %s\n", installed.error().message.c_str());
        return 2;
    }

    auto started = bbt_co_await app->CoStart();
    if (!started) {
        std::fprintf(stderr, "http_test: start failed: %s\n", started.error().message.c_str());
        return 2;
    }

    std::printf("READY http://%s/\n", app->BoundEndpoint().c_str());
    std::fflush(stdout);

    (void)bbt_co_await app->CoWaitShutdownRequest();

    const auto stopped = bbt_co_await app->CoStop();
    if (!stopped || app->State() != fw::AppState::Stopped) {
        std::fprintf(stderr, "http_test: stop incomplete\n");
        return 4;
    }
    return 0;
}

BBT_FRAMEWORK_MAIN_WITH_SETUP_AND_ARGS()
