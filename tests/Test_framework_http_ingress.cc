/**
 * 单 Engine 原生 HTTP/1.1 入站与出站源借用验收：
 * - AC2-1: HTTP-only 免身份启动、默认空前缀根挂载、GET/404/405、handler 内无锁 GetComponent。
 * - AC2-2: 非法前缀预校验零 hook、多服务前缀隔离、跨服务路由冲突拒启、
 *          未注册 HttpIngress 时拒绝 IHttpEndpoint 与未认领 EndpointOptions、
 *          同一 HttpIngress 禁跨 CoApp 复用、非 IHttpEndpoint 拒设 EndpointOptions、
 *          SerialByKey 与 HTTP 互斥、每服务 MaxInflight 返回 429。
 * - AC2-3: HTTP Gateway 单 Engine 入站 HTTP + 出站 RPC（真实独立后端进程），
 *          验证正常调用及 Gateway CoStop 期间在途 HTTP handler 的出站 RPC 仍可完成。
 * - AC2-4: 单服务热停（CoStopObject）与整 App 停止（CoStop）语义分离，
 *          验证 OnConfigureHttp 仅调用一次、兄弟服务不受影响及超时保留 StopIncomplete。
 * - AC2-5: 旧 HTTP ServerHandler 快照跨卸载同名重装后被代次租约拒绝返回 503。
 * - AC2-6: 双监听（Listen + HttpIngress）在启动宿主前返回 InvalidArgument。
 * - AC3-1: CoApp::BorrowNetworkSource() 完整状态矩阵。
 */

#define BOOST_TEST_MODULE framework.http_ingress
#define BOOST_TEST_NO_MAIN
#include <boost/test/included/unit_test.hpp>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <spawn.h>
#include <string>
#include <string_view>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
#include <utility>
#include <vector>

#include <boost/scope/scope_exit.hpp>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/coroutine/detail/GlobalConfig.hpp>
#include <bbt/coroutine/sync/CoWaiter.hpp>
#include <bbt/infra/http/Client.hpp>
#include <bbt/infra/http/Router.hpp>
#include <bbt/infra/net/Error.hpp>
#include <bbt/infra/net/interface/IAcceptor.hpp>

#include <bbt/framework/Framework.hpp>
#include <bbt/framework/HostRuntime.hpp>
#include <bbt/framework/ext/HttpIngress.hpp>
#include <bbt/framework/internal/CoAppSeam.hpp>
#include <bbt/framework/internal/InfraHttpHost.hpp>

#include "TestEngineFixture.hpp"

extern char** environ;

namespace fw = bbt::framework;
namespace fw_http = bbt::framework::ext::http;
namespace http = bbt::infra::http;
namespace net = bbt::infra::net;
using fw::ErrorCode;
using fw::result;
using Clock = std::chrono::steady_clock;
using namespace std::chrono_literals;

namespace {

std::shared_ptr<fw_http::HttpIngress> MakeHttpIngress(std::string uri = "127.0.0.1:0") {
    return fw_http::HttpIngress::Create(fw_http::IngressOptions{}.Listen(std::move(uri)));
}

bbt::infra::NetworkLimits DefaultLimits() {
    return bbt::infra::NetworkLimits{64, 64, 8192, 65536, std::chrono::milliseconds{5000}};
}

fw::AppOptions BaseOptions() {
    return fw::AppOptions{}
        .SetAppLimits({64, 64, 64})
        .SetLifecycleBudget(3000ms)
        .SetShutdownBudget(3000ms)
        .SetNetworkLimits(DefaultLimits());
}

template <class T>
T ExpectOk(result<T> outcome, const char* what) {
    if (!outcome)
        BOOST_FAIL(std::string(what) + ": " + outcome.error().message);
    if constexpr (!std::is_void_v<T>)
        return std::move(outcome).value();
}

void ExpectOkVoid(result<void> outcome, const char* what) {
    if (!outcome)
        BOOST_FAIL(std::string(what) + ": " + outcome.error().message);
}

/**
 * 保证 CoApp（CoRuntimeOnly）的最后一个强引用无论正常结束还是断言失败都在受管协程域释放。
 */
class CoAppHolder {
public:
    CoAppHolder() = default;
    CoAppHolder(const CoAppHolder&) = delete;
    CoAppHolder& operator=(const CoAppHolder&) = delete;
    ~CoAppHolder() {
        if (m_app) {
            framework_test::RunNetworkCo([this] {
                if (m_app->State() == fw::AppState::Running)
                    (void)bbt_co_await m_app->CoStop();
                m_app.reset();
            });
        }
    }

    std::shared_ptr<fw::CoApp>& Ref() noexcept { return m_app; }
    fw::CoApp* operator->() const noexcept { return m_app.get(); }
    fw::CoApp& operator*() const noexcept { return *m_app; }
    explicit operator bool() const noexcept { return static_cast<bool>(m_app); }

private:
    std::shared_ptr<fw::CoApp> m_app;
};

/**
 * 独立 HTTP 客户端宿主：与被测服务端使用各自 HostGate，避免关闭状态耦合。
 */
struct HttpClientBox {
    framework_test::TestEngineFixture fixture;
    CoAppHolder app;
    std::shared_ptr<net::ISource> source;

    HttpClientBox() {
        auto opts = BaseOptions().SetLocalIdentity("http-test-client");
        framework_test::RunNetworkCo([&] {
            app.Ref() = fw::MakeCoAppWithHostGateForTest(opts, "http_client", fixture.Gate());
            ExpectOkVoid(bbt_co_await app->CoStart(), "client CoStart");
            source = ExpectOk(bbt_co_await app->BorrowNetworkSource(), "client BorrowNetworkSource");
        });
    }

    ~HttpClientBox() {
        fw::result<void> stop_r = fw::result<void>::ok();
        if (app) {
            framework_test::RunNetworkCo([&] {
                stop_r = bbt_co_await app->CoStop();
                app.Ref().reset();
            });
        }
        BOOST_CHECK_MESSAGE(static_cast<bool>(stop_r),
                            "client CoStop error: " << (stop_r ? std::string{} : stop_r.error().message));
        source.reset();
        const auto err = fixture.Finish();
        BOOST_CHECK_MESSAGE(!err, "client engine finish error: " << err.message());
    }

    http::Response Request(std::string_view endpoint,
                           std::string_view method,
                           std::string_view path,
                           std::chrono::milliseconds timeout = 3000ms) const {
        http::Response out;
        framework_test::RunNetworkCo([&] {
            http::ClientOptions opts;
            opts.base_url = "http://" + std::string(endpoint);
            opts.SetTimeout(timeout);
            auto cli = ExpectOk(http::Client::Create(source, std::move(opts)), "Client::Create");
            auto resp = ExpectOk(
                bbt_co_await cli->Request(method, path, http::RequestOptions{}, {Clock::now() + timeout}),
                "Client::Request");
            out = std::move(resp);
            (void)cli->Close();
        });
        return out;
    }

    result<http::Response> TryRequest(std::string_view endpoint,
                                      std::string_view method,
                                      std::string_view path,
                                      std::chrono::milliseconds timeout = 2000ms) const {
        result<http::Response> out = result<http::Response>::err(
            fw::MakeError(ErrorCode::InternalError, "uninitialized"));
        framework_test::RunNetworkCo([&] {
            http::ClientOptions opts;
            opts.base_url = "http://" + std::string(endpoint);
            opts.SetTimeout(timeout);
            auto cli = http::Client::Create(source, std::move(opts));
            if (!cli) {
                out = result<http::Response>::err(cli.error());
                return;
            }
            out = bbt_co_await cli.value()->Request(
                method, path, http::RequestOptions{}, {Clock::now() + timeout});
            (void)cli.value()->Close();
        });
        return out;
    }
};

struct CoGate {
    bbt::co::sync::CoWaiter::SPtr waiter = bbt::co::sync::CoWaiter::Create();
    std::atomic<bool> open{false};

    void Open() noexcept {
        open.store(true, std::memory_order_release);
        waiter->Notify();
    }

    bool Wait(std::chrono::milliseconds timeout = 5000ms) const {
        if (open.load(std::memory_order_acquire))
            return true;
        bbt::co::WaitOptions opts;
        opts.deadline = Clock::now() + timeout;
        const auto st = waiter->WaitWithCallback(opts, [this] {
            if (open.load(std::memory_order_acquire))
                waiter->Notify();
            return true;
        });
        return st == bbt::co::WaitStatus::Completed && open.load(std::memory_order_acquire);
    }
};

class GreetingComponent final : public fw::CoComponent {
public:
    struct Options {
        std::string text;
    };
    explicit GreetingComponent(fw::detail::ConstructKey k, Options o)
        : fw::CoComponent(k), m_text(std::move(o.text)) {}
    const std::string& Text() const noexcept { return m_text; }

protected:
    ~GreetingComponent() noexcept override = default;

private:
    std::string m_text;
    friend class fw::detail::Registry;
};

class HelloHttpService final : public fw::CoService<GreetingComponent> {
public:
    static constexpr std::string_view kServiceName = "hello_http";
    inline static std::atomic<int> s_install_calls{0};
    inline static std::atomic<int> s_configure_calls{0};

    struct Options {
        std::shared_ptr<fw_http::HttpIngress> http;
        std::string prefix;
    };

    HelloHttpService(fw::detail::ConstructKey k, Options o)
        : fw::CoService<GreetingComponent>(k), m_opts(std::move(o)) {}

protected:
    ~HelloHttpService() noexcept override = default;

    result<void> OnInstall() override {
        s_install_calls.fetch_add(1, std::memory_order_acq_rel);
        return result<void>::ok();
    }

    bbt_co_async result<void> OnStart() override {
        s_configure_calls.fetch_add(1, std::memory_order_acq_rel);
        http::Router router;
        auto serve = [this](http::Request&) -> http::Reply {
            auto comp = GetComponent<GreetingComponent>("greeting");
            if (!comp)
                return http::Text(500, "missing greeting component");
            http::Response resp;
            resp.status_code = 200;
            resp.headers.emplace_back("Content-Type", "text/html; charset=utf-8");
            resp.body = "<html><body><h1>" + comp.value()->Text() + "</h1></body></html>";
            return http::Reply::ok(std::move(resp));
        };
        router.Get("/").Handle(serve);
        router.Get("/index.html").Handle(serve);
        return m_opts.http->Publish(Handle(), m_opts.prefix, std::move(router));
    }

    bbt_co_async result<void> OnStop(bbt::co::Deadline) override {
        return m_opts.http ? m_opts.http->Unpublish(Handle()) : result<void>::ok();
    }

private:
    Options m_opts;
    friend class fw::detail::Registry;
};

class CountedStartComponent final : public fw::CoComponent {
public:
    struct Options {
        std::shared_ptr<std::atomic<int>> start_calls;
        std::shared_ptr<std::atomic<int>> stop_calls{};
    };
    explicit CountedStartComponent(fw::detail::ConstructKey k, Options o)
        : fw::CoComponent(k), m_opts(std::move(o)) {}

protected:
    ~CountedStartComponent() noexcept override = default;
    bbt_co_async result<void> OnStart() override {
        if (m_opts.start_calls)
            m_opts.start_calls->fetch_add(1, std::memory_order_acq_rel);
        return result<void>::ok();
    }
    bbt_co_async result<void> OnStop(bbt::co::Deadline) override {
        if (m_opts.stop_calls)
            m_opts.stop_calls->fetch_add(1, std::memory_order_acq_rel);
        return result<void>::ok();
    }

private:
    Options m_opts;
    friend class fw::detail::Registry;
};

class CountedHttpService final : public fw::CoService<CountedStartComponent> {
public:
    static constexpr std::string_view kServiceName = "counted_http";
    struct Options {
        std::shared_ptr<fw_http::HttpIngress> http;
        std::string prefix;
        std::string body;
        std::shared_ptr<std::atomic<int>> start_calls;
    };
    explicit CountedHttpService(fw::detail::ConstructKey k, Options o)
        : fw::CoService<CountedStartComponent>(k), m_opts(std::move(o)) {}

protected:
    ~CountedHttpService() noexcept override = default;
    bbt_co_async result<void> OnStart() override {
        if (m_opts.start_calls)
            m_opts.start_calls->fetch_add(1, std::memory_order_acq_rel);
        http::Router router;
        router.Get("/ping").Handle([this](http::Request&) -> http::Reply {
            return http::Text(200, m_opts.body);
        });
        return m_opts.http->Publish(Handle(), m_opts.prefix, std::move(router));
    }
    bbt_co_async result<void> OnStop(bbt::co::Deadline) override {
        return m_opts.http ? m_opts.http->Unpublish(Handle()) : result<void>::ok();
    }

private:
    Options m_opts;
    friend class fw::detail::Registry;
};

class CountedStartStopComponent final : public fw::CoComponent {
public:
    struct Options {
        std::shared_ptr<std::atomic<int>> start_calls;
        std::shared_ptr<std::atomic<int>> stop_calls;
    };
    explicit CountedStartStopComponent(fw::detail::ConstructKey k, Options o)
        : fw::CoComponent(k), m_opts(std::move(o)) {}

protected:
    ~CountedStartStopComponent() noexcept override = default;
    bbt_co_async result<void> OnStart() override {
        if (m_opts.start_calls)
            m_opts.start_calls->fetch_add(1, std::memory_order_acq_rel);
        return result<void>::ok();
    }
    bbt_co_async result<void> OnStop(bbt::co::Deadline) override {
        if (m_opts.stop_calls)
            m_opts.stop_calls->fetch_add(1, std::memory_order_acq_rel);
        return result<void>::ok();
    }

private:
    Options m_opts;
    friend class fw::detail::Registry;
};

struct ReentrantThrowProbe {
    std::weak_ptr<fw::CoApp> app;
    std::shared_ptr<std::atomic<bool>> throw_on_copy;
    std::shared_ptr<std::atomic<bool>> reentrant_find_ok;

    ReentrantThrowProbe(std::weak_ptr<fw::CoApp> a,
                        std::shared_ptr<std::atomic<bool>> toc,
                        std::shared_ptr<std::atomic<bool>> rfo)
        : app(std::move(a)), throw_on_copy(std::move(toc)), reentrant_find_ok(std::move(rfo)) {}

    ReentrantThrowProbe(const ReentrantThrowProbe& other)
        : app(other.app), throw_on_copy(other.throw_on_copy), reentrant_find_ok(other.reentrant_find_ok) {
        if (auto locked = app.lock()) {
            if (locked->FindService("throw_copy_svc"))
                reentrant_find_ok->store(true, std::memory_order_release);
        }
        if (throw_on_copy && throw_on_copy->load(std::memory_order_acquire))
            throw std::runtime_error("simulated router copy throw");
    }

    ReentrantThrowProbe(ReentrantThrowProbe&&) noexcept = default;
};

class ThrowingCopyHttpService final : public fw::CoService<CountedStartStopComponent> {
public:
    static constexpr std::string_view kServiceName = "throw_copy_svc";
    struct Options {
        std::shared_ptr<fw_http::HttpIngress> http;
        std::string prefix;
        std::weak_ptr<fw::CoApp> app;
        std::shared_ptr<std::atomic<bool>> arm_throw_in_onstart;
        std::shared_ptr<std::atomic<bool>> throw_on_copy;
        std::shared_ptr<std::atomic<bool>> reentrant_find_ok;
        std::shared_ptr<std::atomic<int>> start_calls;
        std::shared_ptr<std::atomic<int>> stop_calls;
    };
    explicit ThrowingCopyHttpService(fw::detail::ConstructKey k, Options o)
        : fw::CoService<CountedStartStopComponent>(k), m_opts(std::move(o)) {}

protected:
    ~ThrowingCopyHttpService() noexcept override = default;
    bbt_co_async result<void> OnStart() override {
        if (m_opts.start_calls)
            m_opts.start_calls->fetch_add(1, std::memory_order_acq_rel);
        if (m_opts.arm_throw_in_onstart && m_opts.arm_throw_in_onstart->load(std::memory_order_acquire))
            m_opts.throw_on_copy->store(true, std::memory_order_release);
        http::Router router;
        ReentrantThrowProbe probe(m_opts.app, m_opts.throw_on_copy, m_opts.reentrant_find_ok);
        router.Get("/ping").Handle([probe](http::Request&) -> http::Reply {
            (void)probe;
            return http::Text(200, "recovered");
        });
        return m_opts.http->Publish(Handle(), m_opts.prefix, std::move(router));
    }
    bbt_co_async result<void> OnStop(bbt::co::Deadline) override {
        if (m_opts.stop_calls)
            m_opts.stop_calls->fetch_add(1, std::memory_order_acq_rel);
        return m_opts.http ? m_opts.http->Unpublish(Handle()) : result<void>::ok();
    }

private:
    Options m_opts;
    friend class fw::detail::Registry;
};

class TaggedHttpService final : public fw::CoService<> {
public:
    static constexpr std::string_view kServiceName = "tagged_http";
    struct Options {
        std::shared_ptr<fw_http::HttpIngress> http;
        std::string prefix;
        std::string body;
        std::shared_ptr<std::atomic<int>> configure_calls;
        std::shared_ptr<std::atomic<bool>> entered;
        std::shared_ptr<CoGate> gate;
        std::size_t max_inflight{0};
        bool unpublish_on_stop{true};
    };
    explicit TaggedHttpService(fw::detail::ConstructKey k, Options o)
        : fw::CoService<>(k), m_opts(std::move(o)) {}

protected:
    ~TaggedHttpService() noexcept override = default;

    bbt_co_async result<void> OnStart() override {
        if (m_opts.configure_calls)
            m_opts.configure_calls->fetch_add(1, std::memory_order_acq_rel);
        http::Router router;
        router.Get("/ping").Handle([this](http::Request&) -> http::Reply {
            if (m_opts.entered)
                m_opts.entered->store(true, std::memory_order_release);
            if (m_opts.gate)
                (void)m_opts.gate->Wait(5000ms);
            return http::Text(200, m_opts.body);
        });
        return m_opts.http->Publish(Handle(), m_opts.prefix, std::move(router), m_opts.max_inflight);
    }

    bbt_co_async result<void> OnStop(bbt::co::Deadline) override {
        if (!m_opts.unpublish_on_stop || !m_opts.http)
            return result<void>::ok();
        return m_opts.http->Unpublish(Handle());
    }

private:
    Options m_opts;
    friend class fw::detail::Registry;
};

class BackendEchoService final : public fw::CoService<> {
public:
    static constexpr std::string_view kServiceName = "backend.echo";
    explicit BackendEchoService(fw::detail::ConstructKey k) : fw::CoService<>(k) {}

    bbt_co_async fw::CoRpcResp Echo(const fw::CoRpcReq& req) {
        const auto text = req.Parse<std::string>();
        if (!text)
            return fw::CoRpcResp::Error(fw::MakeError(ErrorCode::InvalidArgument, "expected string"));
        if (text.value() == "slow")
            bbtco_sleep(180);
        return fw::CoRpcResp::From("rpc:" + text.value());
    }

    static constexpr auto kRpcMethods = fw::RpcMethods(
        fw::Method<&BackendEchoService::Echo>("echo"));

protected:
    ~BackendEchoService() noexcept override = default;
    friend class fw::detail::Registry;
};

class GatewayHttpService final : public fw::CoService<> {
public:
    static constexpr std::string_view kServiceName = "gateway_http";
    struct Options {
        std::shared_ptr<fw_http::HttpIngress> http;
        std::shared_ptr<std::atomic<bool>> entered;
        std::shared_ptr<CoGate> gate;
    };
    explicit GatewayHttpService(fw::detail::ConstructKey k, Options o)
        : fw::CoService<>(k), m_opts(std::move(o)) {}

protected:
    ~GatewayHttpService() noexcept override = default;

    bbt_co_async result<void> OnStart() override {
        http::Router router;
        router.Get("/echo").Handle([this](http::Request&) -> http::Reply {
            auto req = fw::CoRpcReq::From(std::string("hi"));
            if (!req)
                return http::Text(500, req.error().message);
            auto r = bbt_co_await call("backend.echo", "echo", req.value());
            if (!r)
                return http::Text(502, r.error().message);
            auto text = fw::CoRpcReq(r.value().payload()).Parse<std::string>();
            if (!text)
                return http::Text(502, text.error().message);
            return http::Text(200, text.value());
        });
        router.Get("/slow").Handle([this](http::Request&) -> http::Reply {
            if (m_opts.entered)
                m_opts.entered->store(true, std::memory_order_release);
            if (m_opts.gate)
                (void)m_opts.gate->Wait(5000ms);
            auto req = fw::CoRpcReq::From(std::string("slow"));
            if (!req)
                return http::Text(500, req.error().message);
            auto r = bbt_co_await call("backend.echo", "echo", req.value());
            if (!r)
                return http::Text(502, r.error().message);
            auto text = fw::CoRpcReq(r.value().payload()).Parse<std::string>();
            if (!text)
                return http::Text(502, text.error().message);
            return http::Text(200, text.value());
        });
        return m_opts.http->Publish(Handle(), "", std::move(router));
    }

    bbt_co_async result<void> OnStop(bbt::co::Deadline) override {
        return m_opts.http ? m_opts.http->Unpublish(Handle()) : result<void>::ok();
    }

private:
    Options m_opts;
    friend class fw::detail::Registry;
};

/**
 * 独立后端 RPC 进程（由本测试二进制以 --backend 启动）。
 */
struct BackendChild {
    pid_t pid{-1};
    int stdin_fd{-1};
    std::string endpoint;

    explicit BackendChild(const char* self_path) {
        int in_pipe[2]{-1, -1};
        int out_pipe[2]{-1, -1};
        if (::pipe(in_pipe) != 0 || ::pipe(out_pipe) != 0)
            BOOST_FAIL("pipe failed");

        posix_spawn_file_actions_t actions;
        posix_spawn_file_actions_init(&actions);
        posix_spawn_file_actions_adddup2(&actions, in_pipe[0], STDIN_FILENO);
        posix_spawn_file_actions_adddup2(&actions, out_pipe[1], STDOUT_FILENO);
        posix_spawn_file_actions_addclose(&actions, in_pipe[0]);
        posix_spawn_file_actions_addclose(&actions, in_pipe[1]);
        posix_spawn_file_actions_addclose(&actions, out_pipe[0]);
        posix_spawn_file_actions_addclose(&actions, out_pipe[1]);

        char arg0[] = "Test_framework_http_ingress";
        char arg1[] = "--backend";
        char* argv[] = {arg0, arg1, nullptr};
        const int rc = ::posix_spawn(&pid, self_path, &actions, nullptr, argv, environ);
        posix_spawn_file_actions_destroy(&actions);
        ::close(in_pipe[0]);
        ::close(out_pipe[1]);
        if (rc != 0) {
            ::close(in_pipe[1]);
            ::close(out_pipe[0]);
            BOOST_FAIL("posix_spawn failed: " + std::string(std::strerror(rc)));
        }
        stdin_fd = in_pipe[1];

        std::string buf;
        char ch = 0;
        while (::read(out_pipe[0], &ch, 1) == 1) {
            if (ch == '\n')
                break;
            buf.push_back(ch);
        }
        ::close(out_pipe[0]);
        constexpr std::string_view kPrefix = "READY ";
        if (buf.rfind(kPrefix, 0) != 0 || buf.size() <= kPrefix.size())
            BOOST_FAIL("backend did not report READY endpoint, got: " + buf);
        endpoint = buf.substr(kPrefix.size());
    }

    ~BackendChild() {
        if (stdin_fd >= 0) {
            ::close(stdin_fd);
            stdin_fd = -1;
        }
        if (pid > 0) {
            int status = 0;
            ::waitpid(pid, &status, 0);
            pid = -1;
        }
    }
};

std::string g_self_path;

int RunBackendMode() {
    return bbt::co::RuntimeMain::RunWithSetupAndHostHook(
               +[] {
                   g_bbt_coroutine_config->m_cfg_stack_size = 256 * 1024;
                   fw::PrepareHostRuntime();
               },
               []() -> int {
                   auto opts = BaseOptions()
                                   .SetLocalIdentity("backend-rpc")
                                   .Listen("127.0.0.1:0");
                   auto app = fw::CoApp::Create(opts, "backend");
                   auto svc = bbt_co_await app->CoInstallService<BackendEchoService>(
                       fw::ServiceOptions{}.SetMaxInflight(8));
                   if (!svc)
                       return 2;
                   if (!bbt_co_await app->CoStart())
                       return 3;
                   std::printf("READY %s\n", app->BoundEndpoint().c_str());
                   std::fflush(stdout);
                   char ch = 0;
                   while (true) {
                       bbtco_wait_for(STDIN_FILENO, bbtco_emev_readable, 200);
                       const ssize_t n = ::read(STDIN_FILENO, &ch, 1);
                       if (n == 0)
                           break;
                       if (n < 0 && errno != EAGAIN && errno != EWOULDBLOCK)
                           break;
                   }
                   (void)bbt_co_await app->CoStop();
                   return app->State() == fw::AppState::Stopped ? 0 : 4;
               },
               &fw::HostHook)
        .exit_code;
}

}

class PlainNoHttpService final : public fw::CoService<> {
public:
    static constexpr std::string_view kServiceName = "plain_no_http";
    explicit PlainNoHttpService(fw::detail::ConstructKey k) : fw::CoService<>(k) {}

protected:
    ~PlainNoHttpService() noexcept override = default;
    friend class fw::detail::Registry;
};

BOOST_AUTO_TEST_SUITE(framework_http_ingress)

BOOST_AUTO_TEST_CASE(ac2_1_http_only_root_and_component_access) {
    framework_test::TestEngineFixture server_fix;
    HttpClientBox client;
    CoAppHolder app;
    std::string endpoint;
    HelloHttpService::s_install_calls.store(0, std::memory_order_release);
    HelloHttpService::s_configure_calls.store(0, std::memory_order_release);

    framework_test::RunNetworkCo([&] {
        auto http_ingress = MakeHttpIngress();
        auto opts = BaseOptions().AddIngress(http_ingress);
        app.Ref() = fw::MakeCoAppWithHostGateForTest(opts, "http_only", server_fix.Gate());
        fw::ServiceSpec<HelloHttpService> spec("hello_http");
        spec.SetOptions(fw::ServiceOptions{}.SetConfig(HelloHttpService::Options{http_ingress, ""}))
            .AddComponent<GreetingComponent>("greeting", GreetingComponent::Options{"hello world"});
        ExpectOk(bbt_co_await app->CoInstallService(std::move(spec)), "install hello");
        ExpectOkVoid(bbt_co_await app->CoStart(), "start hello");
        endpoint = app->BoundEndpoint();
    });
    BOOST_REQUIRE(!endpoint.empty());
    BOOST_CHECK_EQUAL(HelloHttpService::s_install_calls.load(), 1);
    BOOST_CHECK_EQUAL(HelloHttpService::s_configure_calls.load(), 1);

    const auto r_root = client.Request(endpoint, "GET", "/");
    BOOST_CHECK_EQUAL(r_root.status_code, 200);
    BOOST_CHECK(r_root.body.find("hello world") != std::string::npos);
    bool has_html_ct = false;
    for (const auto& [k, v] : r_root.headers) {
        if (k == "Content-Type" && v == "text/html; charset=utf-8")
            has_html_ct = true;
    }
    BOOST_CHECK(has_html_ct);

    const auto r_idx = client.Request(endpoint, "GET", "/index.html");
    BOOST_CHECK_EQUAL(r_idx.status_code, 200);
    BOOST_CHECK(r_idx.body.find("hello world") != std::string::npos);

    const auto r_miss = client.Request(endpoint, "GET", "/missing");
    BOOST_CHECK_EQUAL(r_miss.status_code, 404);

    const auto r_post = client.Request(endpoint, "POST", "/index.html");
    BOOST_CHECK_EQUAL(r_post.status_code, 405);

    framework_test::RunNetworkCo([&] {
        ExpectOkVoid(bbt_co_await app->CoStop(), "stop hello");
        BOOST_CHECK(app->State() == fw::AppState::Stopped);
        app.Ref().reset();
    });
}

/**
 * 未挂载 HttpIngress 调 Publish 被拒；同一 HttpIngress 禁跨 CoApp 复用；
 * 非法前缀拒绝；多服务隔离与冲突拒启；停服未 Unpublish 走租约 503 且不阻新服务；MaxInflight 返回 429。
 */
BOOST_AUTO_TEST_CASE(ac2_2_prefix_validation_isolation_conflict_and_rate_limit) {
    {
        framework_test::TestEngineFixture fix;
        framework_test::RunNetworkCo([&] {
            auto unattached = MakeHttpIngress();
            auto app = fw::MakeCoAppWithHostGateForTest(BaseOptions(), "no_http", fix.Gate());
            ExpectOkVoid(bbt_co_await app->CoStart(), "start no_http");
            fw::ServiceSpec<HelloHttpService> spec("hello_no_attach");
            spec.SetOptions(fw::ServiceOptions{}.SetConfig(HelloHttpService::Options{unattached, ""}))
                .AddComponent<GreetingComponent>("greeting", GreetingComponent::Options{"x"});
            auto h = ExpectOk(bbt_co_await app->CoInstallService(std::move(spec)), "install hello_no_attach");
            auto st = bbt_co_await app->CoStartObject(h);
            BOOST_CHECK(!st && st.error().code == ErrorCode::InvalidArgument);
            ExpectOkVoid(bbt_co_await app->CoStop(), "stop no_http");
        });
    }

    {
        framework_test::TestEngineFixture fix1;
        framework_test::TestEngineFixture fix2;
        framework_test::RunNetworkCo([&] {
            auto shared = MakeHttpIngress();
            auto app1 = fw::MakeCoAppWithHostGateForTest(BaseOptions().AddIngress(shared), "reuse_1", fix1.Gate());
            auto app2 = fw::MakeCoAppWithHostGateForTest(BaseOptions().AddIngress(shared), "reuse_2", fix2.Gate());
            auto st2 = bbt_co_await app2->CoStart();
            BOOST_CHECK(!st2 && st2.error().code == ErrorCode::InvalidArgument);
            ExpectOkVoid(bbt_co_await app1->CoStop(), "stop reuse_1");
            ExpectOkVoid(bbt_co_await app2->CoStop(), "stop reuse_2");
        });
    }

    framework_test::TestEngineFixture server_fix;
    HttpClientBox client;
    CoAppHolder app;
    std::string endpoint;
    auto http_ingress = MakeHttpIngress();
    auto gate_a = std::make_shared<CoGate>();
    auto entered_a = std::make_shared<std::atomic<bool>>(false);
    auto release_guard = boost::scope::make_scope_exit([gate_a]() noexcept { gate_a->Open(); });

    framework_test::RunNetworkCo([&] {
        app.Ref() = fw::MakeCoAppWithHostGateForTest(
            BaseOptions().AddIngress(http_ingress), "multi_http", server_fix.Gate());
        ExpectOkVoid(bbt_co_await app->CoStart(), "start multi_http");
        endpoint = app->BoundEndpoint();

        for (const char* bad_prefix : {"/", "a", "/a/", "/a/../b"}) {
            fw::ServiceSpec<HelloHttpService> bad(std::string("bad_") + bad_prefix);
            bad.SetOptions(fw::ServiceOptions{}.SetConfig(HelloHttpService::Options{http_ingress, bad_prefix}))
                .AddComponent<GreetingComponent>("greeting", GreetingComponent::Options{"x"});
            auto bh = ExpectOk(bbt_co_await app->CoInstallService(std::move(bad)), "install bad prefix");
            auto r = bbt_co_await app->CoStartObject(bh);
            BOOST_CHECK_MESSAGE(!r && r.error().code == ErrorCode::InvalidArgument, bad_prefix);
            ExpectOkVoid(bbt_co_await app->CoUninstall(bh), "uninstall bad prefix");
        }

        fw::ServiceSpec<TaggedHttpService> svc_a("svc_a");
        svc_a.SetOptions(fw::ServiceOptions{}.SetConfig(
            TaggedHttpService::Options{http_ingress, "/a", "from-a", nullptr, entered_a, gate_a, 1}));
        auto a_h = ExpectOk(bbt_co_await app->CoInstallService(std::move(svc_a)), "install /a");
        ExpectOkVoid(bbt_co_await app->CoStartObject(a_h), "start /a");

        fw::ServiceSpec<TaggedHttpService> svc_b("svc_b");
        svc_b.SetOptions(fw::ServiceOptions{}.SetConfig(
            TaggedHttpService::Options{http_ingress, "/b", "from-b", nullptr, nullptr, nullptr}));
        auto b_h = ExpectOk(bbt_co_await app->CoInstallService(std::move(svc_b)), "install /b");
        ExpectOkVoid(bbt_co_await app->CoStartObject(b_h), "start /b");
    });

    gate_a->Open();
    BOOST_CHECK_EQUAL(client.Request(endpoint, "GET", "/a/ping").body, "from-a");
    BOOST_CHECK_EQUAL(client.Request(endpoint, "GET", "/b/ping").body, "from-b");

    fw::ObjectHandle conflict_h;
    framework_test::RunNetworkCo([&] {
        fw::ServiceSpec<TaggedHttpService> conflict("svc_conflict");
        conflict.SetOptions(fw::ServiceOptions{}.SetConfig(
            TaggedHttpService::Options{http_ingress, "/b", "dup", nullptr, nullptr, nullptr}));
        conflict_h = ExpectOk(bbt_co_await app->CoInstallService(std::move(conflict)), "install conflict");
        auto st = bbt_co_await app->CoStartObject(conflict_h);
        BOOST_CHECK(!st && st.error().code == ErrorCode::InvalidArgument);
    });
    BOOST_CHECK_EQUAL(client.Request(endpoint, "GET", "/b/ping").body, "from-b");

    /**
     * 忘记 Unpublish 的停服服务立即经租约返回 503，且不阻断新服务复用同一前缀。
     */
    framework_test::RunNetworkCo([&] {
        fw::ServiceSpec<TaggedHttpService> lazy("svc_lazy");
        lazy.SetOptions(fw::ServiceOptions{}.SetConfig(
            TaggedHttpService::Options{http_ingress, "/lazy", "old", nullptr, nullptr, nullptr, 0, false}));
        auto lh = ExpectOk(bbt_co_await app->CoInstallService(std::move(lazy)), "install lazy");
        ExpectOkVoid(bbt_co_await app->CoStartObject(lh), "start lazy");
        ExpectOkVoid(bbt_co_await app->CoStopObject(lh), "stop lazy without unpublish");
    });
    BOOST_CHECK_EQUAL(client.Request(endpoint, "GET", "/lazy/ping").status_code, 503);
    framework_test::RunNetworkCo([&] {
        fw::ServiceSpec<TaggedHttpService> replacement("svc_lazy_new");
        replacement.SetOptions(fw::ServiceOptions{}.SetConfig(
            TaggedHttpService::Options{http_ingress, "/lazy", "new", nullptr, nullptr, nullptr}));
        auto rh = ExpectOk(bbt_co_await app->CoInstallService(std::move(replacement)), "install lazy_new");
        ExpectOkVoid(bbt_co_await app->CoStartObject(rh), "start lazy_new");
    });
    BOOST_CHECK_EQUAL(client.Request(endpoint, "GET", "/lazy/ping").body, "new");

    framework_test::RunNetworkCo([&] {
        auto b_h = ExpectOk(app->FindService("svc_b"), "find svc_b");
        ExpectOkVoid(bbt_co_await app->CoStopObject(b_h), "stop svc_b");
        ExpectOkVoid(bbt_co_await app->CoUninstall(conflict_h), "uninstall conflict");
    });

    auto gate_c = std::make_shared<CoGate>();
    auto entered_c = std::make_shared<std::atomic<bool>>(false);
    auto release_c = boost::scope::make_scope_exit([gate_c]() noexcept { gate_c->Open(); });
    framework_test::RunNetworkCo([&] {
        fw::ServiceSpec<TaggedHttpService> svc_c("svc_c");
        svc_c.SetOptions(fw::ServiceOptions{}.SetConfig(
            TaggedHttpService::Options{http_ingress, "/c", "from-c", nullptr, entered_c, gate_c, 1}));
        auto c_h = ExpectOk(bbt_co_await app->CoInstallService(std::move(svc_c)), "install svc_c");
        ExpectOkVoid(bbt_co_await app->CoStartObject(c_h), "start svc_c");
    });

    auto first_fut = std::async(std::launch::async, [&] {
        return client.Request(endpoint, "GET", "/c/ping", 3000ms);
    });
    const auto wait_end = Clock::now() + 2000ms;
    while (!entered_c->load(std::memory_order_acquire) && Clock::now() < wait_end)
        std::this_thread::sleep_for(5ms);
    BOOST_REQUIRE(entered_c->load(std::memory_order_acquire));

    const auto second = client.Request(endpoint, "GET", "/c/ping", 2000ms);
    BOOST_CHECK_EQUAL(second.status_code, 429);

    gate_c->Open();
    const auto first = first_fut.get();
    BOOST_CHECK_EQUAL(first.status_code, 200);
    BOOST_CHECK_EQUAL(first.body, "from-c");

    framework_test::RunNetworkCo([&] {
        ExpectOkVoid(bbt_co_await app->CoStop(), "stop multi_http");
        app.Ref().reset();
    });
}

BOOST_AUTO_TEST_CASE(ac2_3_http_gateway_calls_backend_rpc_and_drains_on_stop) {
    BackendChild backend(g_self_path.c_str());
    framework_test::TestEngineFixture gw_fix;
    HttpClientBox client;
    CoAppHolder app;
    std::string endpoint;
    auto entered = std::make_shared<std::atomic<bool>>(false);
    auto gate = std::make_shared<CoGate>();
    auto release_guard = boost::scope::make_scope_exit([gate]() noexcept { gate->Open(); });

    framework_test::RunNetworkCo([&] {
        auto http_ingress = MakeHttpIngress();
        auto opts = BaseOptions()
                        .AddIngress(http_ingress)
                        .SetLocalIdentity("gw")
                        .AddRoute("backend.echo", backend.endpoint);
        app.Ref() = fw::MakeCoAppWithHostGateForTest(opts, "gateway", gw_fix.Gate());
        fw::ServiceSpec<GatewayHttpService> spec("gateway_http");
        spec.SetOptions(fw::ServiceOptions{}
                            .SetConfig(GatewayHttpService::Options{http_ingress, entered, gate}));
        ExpectOk(bbt_co_await app->CoInstallService(std::move(spec)), "install gateway");
        ExpectOkVoid(bbt_co_await app->CoStart(), "start gateway");
        endpoint = app->BoundEndpoint();
    });

    const auto normal = client.Request(endpoint, "GET", "/echo");
    BOOST_CHECK_EQUAL(normal.status_code, 200);
    BOOST_CHECK_EQUAL(normal.body, "rpc:hi");

    /**
     * 在途 HTTP 请求阻塞后发起 Gateway CoStop；放行后该请求仍能借存活 RPC 出站完成调用。
     */
    auto slow_fut = std::async(std::launch::async, [&] {
        return client.Request(endpoint, "GET", "/slow", 5000ms);
    });
    const auto wait_end = Clock::now() + 2000ms;
    while (!entered->load(std::memory_order_acquire) && Clock::now() < wait_end)
        std::this_thread::sleep_for(5ms);
    BOOST_REQUIRE(entered->load(std::memory_order_acquire));

    auto stop_fut = std::async(std::launch::async, [&] {
        framework_test::RunNetworkCo([&] {
            ExpectOkVoid(bbt_co_await app->CoStop(
                             fw::LifecycleOptions{}.SetDeadline(Clock::now() + 5000ms)),
                         "stop gateway");
        });
    });
    std::this_thread::sleep_for(40ms);
    gate->Open();
    const auto slow = slow_fut.get();
    stop_fut.get();
    BOOST_CHECK_EQUAL(slow.status_code, 200);
    BOOST_CHECK_EQUAL(slow.body, "rpc:slow");
    framework_test::RunNetworkCo([&] {
        BOOST_CHECK(app->State() == fw::AppState::Stopped);
        app.Ref().reset();
    });
}

BOOST_AUTO_TEST_CASE(ac2_4_hot_stop_service_vs_app_stop_incomplete) {
    framework_test::TestEngineFixture fix;
    HttpClientBox client;
    CoAppHolder app;
    std::string endpoint;
    auto cfg_a = std::make_shared<std::atomic<int>>(0);
    auto entered_a = std::make_shared<std::atomic<bool>>(false);
    auto gate_a = std::make_shared<CoGate>();
    auto entered_b = std::make_shared<std::atomic<bool>>(false);
    auto gate_b = std::make_shared<CoGate>();
    auto release_all = boost::scope::make_scope_exit([gate_a, gate_b]() noexcept {
        gate_a->Open();
        gate_b->Open();
    });

    auto http_ingress = MakeHttpIngress();
    framework_test::RunNetworkCo([&] {
        app.Ref() = fw::MakeCoAppWithHostGateForTest(
            BaseOptions().AddIngress(http_ingress), "hot_stop", fix.Gate());
        fw::ServiceSpec<TaggedHttpService> a("svc_a");
        a.SetOptions(fw::ServiceOptions{}.SetConfig(
            TaggedHttpService::Options{http_ingress, "/a", "a", cfg_a, entered_a, gate_a}));
        fw::ServiceSpec<TaggedHttpService> b("svc_b");
        b.SetOptions(fw::ServiceOptions{}.SetConfig(
            TaggedHttpService::Options{http_ingress, "/b", "b", nullptr, entered_b, gate_b}));
        ExpectOk(bbt_co_await app->CoInstallService(std::move(a)), "install a");
        ExpectOk(bbt_co_await app->CoInstallService(std::move(b)), "install b");
        ExpectOkVoid(bbt_co_await app->CoStart(), "start hot_stop");
        endpoint = app->BoundEndpoint();
    });
    BOOST_CHECK_EQUAL(cfg_a->load(), 1);

    /**
     * (a) 热停 svc_a：在途请求完成，期间新请求返回 404/503，svc_b 与 App 保持 Running。
     */
    auto in_a = std::async(std::launch::async, [&] {
        return client.Request(endpoint, "GET", "/a/ping", 3000ms);
    });
    const auto wait_a = Clock::now() + 2000ms;
    while (!entered_a->load(std::memory_order_acquire) && Clock::now() < wait_a)
        std::this_thread::sleep_for(5ms);
    BOOST_REQUIRE(entered_a->load(std::memory_order_acquire));

    auto stop_a = std::async(std::launch::async, [&] {
        framework_test::RunNetworkCo([&] {
            auto h = ExpectOk(app->FindService("svc_a"), "find svc_a");
            ExpectOkVoid(bbt_co_await app->CoStopObject(h), "stop svc_a");
        });
    });
    std::this_thread::sleep_for(40ms);
    const auto during_a = client.Request(endpoint, "GET", "/a/ping", 2000ms);
    BOOST_CHECK(during_a.status_code == 404 || during_a.status_code == 503);
    gate_b->Open();
    BOOST_CHECK_EQUAL(client.Request(endpoint, "GET", "/b/ping").body, "b");
    BOOST_CHECK(app->State() == fw::AppState::Running);

    gate_a->Open();
    BOOST_CHECK_EQUAL(in_a.get().status_code, 200);
    stop_a.get();
    BOOST_CHECK_EQUAL(cfg_a->load(), 1);

    /* (b) 整 App 短 deadline CoStop() 在 svc_b 挂起时返回 StopIncomplete，放行后重试达 Stopped。 */
    auto gate_b2 = std::make_shared<CoGate>();
    auto entered_b2 = std::make_shared<std::atomic<bool>>(false);
    auto release_b2 = boost::scope::make_scope_exit([gate_b2]() noexcept { gate_b2->Open(); });
    framework_test::RunNetworkCo([&] {
        fw::ServiceSpec<TaggedHttpService> c("svc_c");
        c.SetOptions(fw::ServiceOptions{}.SetConfig(
            TaggedHttpService::Options{http_ingress, "/c", "c", nullptr, entered_b2, gate_b2}));
        auto ch = ExpectOk(bbt_co_await app->CoInstallService(std::move(c)), "install c");
        ExpectOkVoid(bbt_co_await app->CoStartObject(ch), "start c");
    });

    auto in_c = std::async(std::launch::async, [&] {
        return client.TryRequest(endpoint, "GET", "/c/ping", 4000ms);
    });
    const auto wait_c = Clock::now() + 2000ms;
    while (!entered_b2->load(std::memory_order_acquire) && Clock::now() < wait_c)
        std::this_thread::sleep_for(5ms);
    BOOST_REQUIRE(entered_b2->load(std::memory_order_acquire));

    framework_test::RunNetworkCo([&] {
        ExpectOkVoid(bbt_co_await app->CoStop(
                         fw::LifecycleOptions{}.SetDeadline(Clock::now() + 80ms)),
                     "short CoStop");
    });
    BOOST_CHECK(app->State() == fw::AppState::StopIncomplete);

    gate_b2->Open();
    (void)in_c.get();
    framework_test::RunNetworkCo([&] {
        ExpectOkVoid(bbt_co_await app->CoStop(
                         fw::LifecycleOptions{}.SetDeadline(Clock::now() + 5000ms)),
                     "retry CoStop");
        BOOST_CHECK(app->State() == fw::AppState::Stopped);
        app.Ref().reset();
    });
}

BOOST_AUTO_TEST_CASE(ac2_4_restart_http_conflict_rolls_back_components) {
    framework_test::TestEngineFixture fix;
    HttpClientBox client;
    CoAppHolder app;
    std::string endpoint;
    auto http_ingress = MakeHttpIngress();
    auto comp_starts = std::make_shared<std::atomic<int>>(0);
    auto comp_stops = std::make_shared<std::atomic<int>>(0);
    auto svc_starts = std::make_shared<std::atomic<int>>(0);
    fw::ObjectHandle h_a;

    framework_test::RunNetworkCo([&] {
        app.Ref() = fw::MakeCoAppWithHostGateForTest(
            BaseOptions().AddIngress(http_ingress), "restart_conflict", fix.Gate());
        fw::ServiceSpec<CountedHttpService> a("svc_a");
        a.SetOptions(fw::ServiceOptions{}.SetConfig(
                         CountedHttpService::Options{http_ingress, "/same", "a", svc_starts}))
            .AddComponent<CountedStartComponent>(
                "c", CountedStartComponent::Options{comp_starts, comp_stops});
        h_a = ExpectOk(bbt_co_await app->CoInstallService(std::move(a)), "install a");
        ExpectOkVoid(bbt_co_await app->CoStart(), "start a");
        endpoint = app->BoundEndpoint();
    });

    BOOST_CHECK_EQUAL(comp_starts->load(), 1);
    BOOST_CHECK_EQUAL(svc_starts->load(), 1);
    BOOST_CHECK_EQUAL(client.Request(endpoint, "GET", "/same/ping").body, "a");

    framework_test::RunNetworkCo([&] {
        ExpectOkVoid(bbt_co_await app->CoStopObject(h_a), "hot stop a");
        BOOST_CHECK_EQUAL(comp_stops->load(), 1);
        fw::ServiceSpec<TaggedHttpService> b("svc_b");
        b.SetOptions(fw::ServiceOptions{}.SetConfig(
            TaggedHttpService::Options{http_ingress, "/same", "b", nullptr, nullptr, nullptr}));
        auto h_b = ExpectOk(bbt_co_await app->CoInstallService(std::move(b)), "install b");
        ExpectOkVoid(bbt_co_await app->CoStartObject(h_b), "start b");
    });
    BOOST_CHECK_EQUAL(client.Request(endpoint, "GET", "/same/ping").body, "b");

    framework_test::RunNetworkCo([&] {
        auto restart_r = bbt_co_await app->CoStartObject(h_a);
        BOOST_CHECK(!restart_r && restart_r.error().code == ErrorCode::InvalidArgument);
    });
    BOOST_CHECK_EQUAL(comp_starts->load(), 2);
    BOOST_CHECK_EQUAL(comp_stops->load(), 2);
    BOOST_CHECK_EQUAL(svc_starts->load(), 2);
    BOOST_CHECK_EQUAL(client.Request(endpoint, "GET", "/same/ping").body, "b");

    framework_test::RunNetworkCo([&] {
        ExpectOkVoid(bbt_co_await app->CoStop(), "stop restart_conflict");
        app.Ref().reset();
    });
}

BOOST_AUTO_TEST_CASE(ac2_5_concurrent_uninstall_vs_hot_start_preserves_live_route) {
    framework_test::TestEngineFixture fix;
    HttpClientBox client;
    CoAppHolder app;
    std::string endpoint;
    fw::ObjectHandle h_a;
    fw::ObjectHandle h_b;
    auto armed = std::make_shared<std::atomic<bool>>(true);
    auto uninstall_paused = std::make_shared<CoGate>();
    auto release_uninstall = std::make_shared<CoGate>();
    auto wait_ok = std::make_shared<std::atomic<bool>>(false);
    auto guard = boost::scope::make_scope_exit([release_uninstall]() noexcept {
        release_uninstall->Open();
    });

    auto http_ingress = MakeHttpIngress();
    framework_test::RunNetworkCo([&] {
        app.Ref() = fw::MakeCoAppWithHostGateForTest(
            BaseOptions().AddIngress(http_ingress), "concurrent_publish", fix.Gate());
        fw::ServiceSpec<TaggedHttpService> a("svc_a");
        a.SetOptions(fw::ServiceOptions{}.SetConfig(
            TaggedHttpService::Options{http_ingress, "/a", "a", nullptr, nullptr, nullptr}));
        fw::ServiceSpec<TaggedHttpService> b("svc_b");
        b.SetOptions(fw::ServiceOptions{}.SetConfig(
            TaggedHttpService::Options{http_ingress, "/b", "b", nullptr, nullptr, nullptr}));
        h_a = ExpectOk(bbt_co_await app->CoInstallService(std::move(a)), "install a");
        ExpectOkVoid(bbt_co_await app->CoStart(), "start a");
        h_b = ExpectOk(bbt_co_await app->CoInstallService(std::move(b)), "install b");
        endpoint = app->BoundEndpoint();

        fw_http::detail::HttpIngressTestAccess::SetPublishBuildHook(
            *http_ingress, [armed, uninstall_paused, release_uninstall, wait_ok] {
                if (armed->exchange(false, std::memory_order_acq_rel)) {
                    uninstall_paused->Open();
                    wait_ok->store(release_uninstall->Wait(5000ms), std::memory_order_release);
                }
            });
    });

    auto uninstall_fut = std::async(std::launch::async, [&] {
        framework_test::RunNetworkCo([&] {
            ExpectOkVoid(bbt_co_await app->CoUninstall(h_a), "uninstall a");
        });
    });

    framework_test::RunNetworkCo([&] {
        BOOST_REQUIRE(uninstall_paused->Wait(3000ms));
        ExpectOkVoid(bbt_co_await app->CoStartObject(h_b), "hot start b while uninstall a paused");
    });

    BOOST_CHECK_EQUAL(client.Request(endpoint, "GET", "/b/ping").status_code, 200);
    BOOST_CHECK_EQUAL(client.Request(endpoint, "GET", "/b/ping").body, "b");

    release_uninstall->Open();
    uninstall_fut.get();
    BOOST_CHECK(wait_ok->load(std::memory_order_acquire));

    const auto after_b = client.Request(endpoint, "GET", "/b/ping");
    BOOST_CHECK_EQUAL(after_b.status_code, 200);
    BOOST_CHECK_EQUAL(after_b.body, "b");
    const auto after_a = client.Request(endpoint, "GET", "/a/ping");
    BOOST_CHECK_EQUAL(after_a.status_code, 404);

    framework_test::RunNetworkCo([&] {
        fw_http::detail::HttpIngressTestAccess::SetPublishBuildHook(*http_ingress, {});
        ExpectOkVoid(bbt_co_await app->CoStop(), "stop concurrent_publish");
        app.Ref().reset();
    });
}

BOOST_AUTO_TEST_CASE(ac2_5_stale_http_snapshot_rejected_across_reinstall) {
    framework_test::TestEngineFixture fix;
    framework_test::RunNetworkCo([&] {
        auto http_ingress = MakeHttpIngress();
        auto app = fw::MakeCoAppWithHostGateForTest(
            BaseOptions().AddIngress(http_ingress), "stale_snap", fix.Gate());
        fw::ServiceSpec<TaggedHttpService> v1("same_name");
        v1.SetOptions(fw::ServiceOptions{}.SetConfig(
            TaggedHttpService::Options{http_ingress, "/svc", "v1", nullptr, nullptr, nullptr}));
        auto h1 = ExpectOk(bbt_co_await app->CoInstallService(std::move(v1)), "install v1");
        ExpectOkVoid(bbt_co_await app->CoStart(), "start v1");
        auto stale_handler = fw_http::detail::HttpIngressTestAccess::CurrentHandler(*http_ingress);
        BOOST_REQUIRE(stale_handler && *stale_handler);

        ExpectOkVoid(bbt_co_await app->CoStopObject(h1), "stop v1");
        ExpectOkVoid(bbt_co_await app->CoUninstall(h1), "uninstall v1");

        fw::ServiceSpec<TaggedHttpService> v2("same_name");
        v2.SetOptions(fw::ServiceOptions{}.SetConfig(
            TaggedHttpService::Options{http_ingress, "/svc", "v2", nullptr, nullptr, nullptr}));
        auto h2 = ExpectOk(bbt_co_await app->CoInstallService(std::move(v2)), "install v2");
        ExpectOkVoid(bbt_co_await app->CoStartObject(h2), "start v2");

        bbt::infra::IncomingCallContext ctx{Clock::now() + 2000ms, {}};
        http::IncomingRequest req{"GET", "/svc/ping", {}, {}};
        auto stale_resp = ExpectOk((*stale_handler)(ctx, req), "invoke stale handler");
        BOOST_CHECK_EQUAL(stale_resp.status_code, 503);

        auto fresh_handler = fw_http::detail::HttpIngressTestAccess::CurrentHandler(*http_ingress);
        BOOST_REQUIRE(fresh_handler && *fresh_handler);
        auto fresh_resp = ExpectOk((*fresh_handler)(ctx, req), "invoke fresh handler");
        BOOST_CHECK_EQUAL(fresh_resp.status_code, 200);
        BOOST_CHECK_EQUAL(fresh_resp.body, "v2");

        ExpectOkVoid(bbt_co_await app->CoStop(), "stop stale_snap");
    });
}

BOOST_AUTO_TEST_CASE(ac2_4_redundant_start_with_inflight_request_keeps_running) {
    framework_test::TestEngineFixture fix;
    HttpClientBox client;
    CoAppHolder app;
    std::string endpoint;
    fw::ObjectHandle svc_h;
    auto entered = std::make_shared<std::atomic<bool>>(false);
    auto gate = std::make_shared<CoGate>();
    auto guard = boost::scope::make_scope_exit([gate]() noexcept { gate->Open(); });

    auto http_ingress = MakeHttpIngress();
    framework_test::RunNetworkCo([&] {
        app.Ref() = fw::MakeCoAppWithHostGateForTest(
            BaseOptions().AddIngress(http_ingress), "redundant_start_inflight", fix.Gate());
        fw::ServiceSpec<TaggedHttpService> svc("live_svc");
        svc.SetOptions(fw::ServiceOptions{}.SetConfig(
            TaggedHttpService::Options{http_ingress, "/live", "ok", nullptr, entered, gate}));
        svc_h = ExpectOk(bbt_co_await app->CoInstallService(std::move(svc)), "install live_svc");
        ExpectOkVoid(bbt_co_await app->CoStart(), "start app");
        endpoint = app->BoundEndpoint();
    });

    auto req_fut = std::async(std::launch::async, [&] {
        return client.Request(endpoint, "GET", "/live/ping", 5000ms);
    });
    const auto wait_end = Clock::now() + 2000ms;
    while (!entered->load(std::memory_order_acquire) && Clock::now() < wait_end)
        std::this_thread::sleep_for(5ms);
    BOOST_REQUIRE(entered->load(std::memory_order_acquire));

    framework_test::RunNetworkCo([&] {
        auto r = bbt_co_await app->CoStartObject(svc_h);
        BOOST_CHECK(!r && r.error().code == ErrorCode::Closed);
        BOOST_CHECK(ExpectOk(svc_h.Info(), "svc info").state == fw::ObjectState::Running);
    });

    gate->Open();
    BOOST_CHECK_EQUAL(req_fut.get().status_code, 200);
    BOOST_CHECK_EQUAL(client.Request(endpoint, "GET", "/live/ping").status_code, 200);

    framework_test::RunNetworkCo([&] {
        ExpectOkVoid(bbt_co_await app->CoStop(), "stop redundant_start_inflight");
        app.Ref().reset();
    });
}

BOOST_AUTO_TEST_CASE(ac2_4_router_copy_reentrancy_and_exception_compensation) {
    framework_test::TestEngineFixture fix;
    HttpClientBox client;
    CoAppHolder app;
    std::string endpoint;
    fw::ObjectHandle svc_h;
    auto arm_throw_in_onstart = std::make_shared<std::atomic<bool>>(true);
    auto throw_on_copy = std::make_shared<std::atomic<bool>>(false);
    auto reentrant_find_ok = std::make_shared<std::atomic<bool>>(false);
    auto comp_starts = std::make_shared<std::atomic<int>>(0);
    auto comp_stops = std::make_shared<std::atomic<int>>(0);
    auto svc_starts = std::make_shared<std::atomic<int>>(0);
    auto svc_stops = std::make_shared<std::atomic<int>>(0);

    auto http_ingress = MakeHttpIngress();
    framework_test::RunNetworkCo([&] {
        app.Ref() = fw::MakeCoAppWithHostGateForTest(
            BaseOptions().AddIngress(http_ingress), "router_copy_exc", fix.Gate());
        ExpectOkVoid(bbt_co_await app->CoStart(), "start app");
        endpoint = app->BoundEndpoint();

        fw::ServiceSpec<ThrowingCopyHttpService> spec("throw_copy_svc");
        spec.SetOptions(fw::ServiceOptions{}.SetConfig(ThrowingCopyHttpService::Options{
                            http_ingress, "/throw", app.Ref(), arm_throw_in_onstart, throw_on_copy,
                            reentrant_find_ok, svc_starts, svc_stops}))
            .AddComponent<CountedStartStopComponent>(
                "c", CountedStartStopComponent::Options{comp_starts, comp_stops});
        svc_h = ExpectOk(bbt_co_await app->CoInstallService(std::move(spec)), "install throw_copy_svc");

        auto first = bbt_co_await app->CoStartObject(svc_h);
        BOOST_CHECK(!first && first.error().code == ErrorCode::InternalError);
        BOOST_CHECK(reentrant_find_ok->load(std::memory_order_acquire));
        BOOST_CHECK_EQUAL(comp_starts->load(), 1);
        BOOST_CHECK_EQUAL(svc_starts->load(), 1);
        BOOST_CHECK_EQUAL(svc_stops->load(), 0);
        BOOST_CHECK_EQUAL(comp_stops->load(), 1);

        arm_throw_in_onstart->store(false, std::memory_order_release);
        throw_on_copy->store(false, std::memory_order_release);
        ExpectOkVoid(bbt_co_await app->CoStartObject(svc_h), "retry throw_copy_svc");
        BOOST_CHECK_EQUAL(comp_starts->load(), 2);
        BOOST_CHECK_EQUAL(svc_starts->load(), 2);
    });

    const auto resp = client.Request(endpoint, "GET", "/throw/ping");
    BOOST_CHECK_EQUAL(resp.status_code, 200);
    BOOST_CHECK_EQUAL(resp.body, "recovered");

    framework_test::RunNetworkCo([&] {
        ExpectOkVoid(bbt_co_await app->CoStop(), "stop router_copy_exc");
        app.Ref().reset();
    });
}

BOOST_AUTO_TEST_CASE(ac2_3_gateway_single_owner_fault_wakes_sibling_and_stops) {
    for (const bool fault_http : {true, false}) {
        framework_test::TestEngineFixture fix;
        const std::string msg = fault_http ? "http-owner-fault" : "rpc-owner-fault";

        framework_test::RunNetworkCo([&] {
            auto http_ingress = MakeHttpIngress();
            auto opts = BaseOptions()
                            .AddIngress(http_ingress)
                            .SetLocalIdentity("gw-fault");
            auto host = std::make_shared<fw::InfraHttpHost>(
                opts.NetworkLimits(),
                bbt::infra::ListenAddress{},
                opts.LocalIdentity(),
                fw::detail::HostGate::OnRunFailure{},
                nullptr,
                fix.Gate(),
                opts.Ingresses(),
                true);
            auto app = fw::MakeCoAppForTest(opts, fw::CoAppSeam{host, {}, {}});
            ExpectOkVoid(bbt_co_await app->CoStart(), "start gateway host");
            BOOST_REQUIRE(fw_http::detail::HttpIngressTestAccess::HasServer(*http_ingress) && host->has_rpc_client());
            BOOST_CHECK(!fw_http::detail::HttpIngressTestAccess::OwnerReleased(*http_ingress) && !host->rpc_owner_released());

            auto err = fw::MakeError(ErrorCode::RuntimeUnavailable, msg);
            if (fault_http)
                fw_http::detail::HttpIngressTestAccess::InjectOwnerFault(*http_ingress, std::move(err));
            else
                host->InjectRpcOwnerFaultForTest(std::move(err));

            const auto wait_end = Clock::now() + 2000ms;
            while ((!fw_http::detail::HttpIngressTestAccess::OwnerReleased(*http_ingress) ||
                    !host->rpc_owner_released()) &&
                   Clock::now() < wait_end)
                bbtco_sleep(5);
            BOOST_CHECK(fw_http::detail::HttpIngressTestAccess::OwnerReleased(*http_ingress));
            BOOST_CHECK(host->rpc_owner_released());
            const auto close_reason = host->CloseReason();
            BOOST_REQUIRE(close_reason.has_value());
            BOOST_CHECK_EQUAL(close_reason->message, msg);

            ExpectOkVoid(bbt_co_await app->CoStop(), "stop gateway after single-owner fault");
            BOOST_CHECK(app->State() == fw::AppState::Stopped);
            const auto retained = host->CloseReason();
            BOOST_REQUIRE(retained.has_value());
            BOOST_CHECK_EQUAL(retained->message, msg);
        });
    }
}

BOOST_AUTO_TEST_CASE(ac2_6_dual_listen_rejected_before_host_start) {
    framework_test::TestEngineFixture fix;
    framework_test::RunNetworkCo([&] {
        auto opts = BaseOptions()
                        .SetLocalIdentity("dual")
                        .Listen("127.0.0.1:0")
                        .AddIngress(MakeHttpIngress());
        auto app = fw::MakeCoAppWithHostGateForTest(opts, "dual_listen", fix.Gate());
        auto started = bbt_co_await app->CoStart();
        BOOST_CHECK(!started && started.error().code == ErrorCode::InvalidArgument);
        BOOST_CHECK(app->BoundEndpoint().empty());
        ExpectOkVoid(bbt_co_await app->CoStop(), "stop dual_listen");
    });
}

/**
 * 无网络 Running / Created / Stopped / 非协程状态矩阵。
 */
BOOST_AUTO_TEST_CASE(ac3_1_borrow_network_source_state_matrix) {
    {
        framework_test::TestEngineFixture fix;
        CoAppHolder app;
        framework_test::RunNetworkCo([&] {
            app.Ref() = fw::MakeCoAppWithHostGateForTest(BaseOptions(), "no_net_src", fix.Gate());
            auto created = bbt_co_await app->BorrowNetworkSource();
            BOOST_CHECK(!created && created.error().code == ErrorCode::RuntimeUnavailable);
        });

        /* 非协程调用返回 InvalidContext。 */
        auto off_co = app->BorrowNetworkSource();
        BOOST_CHECK(!off_co && off_co.error().code == ErrorCode::InvalidContext);

        framework_test::RunNetworkCo([&] {
            ExpectOkVoid(bbt_co_await app->CoStart(), "start no_net_src");
            auto running = bbt_co_await app->BorrowNetworkSource();
            BOOST_CHECK(!running && running.error().code == ErrorCode::RuntimeUnavailable);
            ExpectOkVoid(bbt_co_await app->CoStop(), "stop no_net_src");
            auto stopped = bbt_co_await app->BorrowNetworkSource();
            BOOST_CHECK(!stopped && stopped.error().code == ErrorCode::Closed);
            app.Ref().reset();
        });
    }

    /**
     * HTTP-only Running 时可用，CoStop 关闭后 Borrow 返回 Closed 且旧 ISource 拒拨。
     */
    {
        framework_test::TestEngineFixture fix;
        std::shared_ptr<net::ISource> borrowed;
        framework_test::RunNetworkCo([&] {
            auto app = fw::MakeCoAppWithHostGateForTest(
                BaseOptions().AddIngress(MakeHttpIngress()), "http_src", fix.Gate());
            auto before = bbt_co_await app->BorrowNetworkSource();
            BOOST_CHECK(!before && before.error().code == ErrorCode::RuntimeUnavailable);

            ExpectOkVoid(bbt_co_await app->CoStart(), "start http_src");
            borrowed = ExpectOk(bbt_co_await app->BorrowNetworkSource(), "borrow in http_only");
            BOOST_CHECK(borrowed->IsRunning());

            ExpectOkVoid(bbt_co_await app->CoStop(), "stop http_src");
            auto after = bbt_co_await app->BorrowNetworkSource();
            BOOST_CHECK(!after && after.error().code == ErrorCode::Closed);

            std::error_code ec;
            auto addr = net::Address::Ip("127.0.0.1", 1, ec);
            BOOST_REQUIRE(!ec);
            auto conn = borrowed->Connect(addr, {Clock::now() + 500ms});
            BOOST_CHECK(std::get<0>(conn) == net::make_error_code(net::NetErrc::Closed));
        });
    }

    /**
     * Stopping 排空窗口内（host->Close 尚未执行）旧借用源立即封口拒拨，新借用返回 Closed。
     */
    {
        framework_test::TestEngineFixture fix;
        HttpClientBox client;
        CoAppHolder app;
        std::string endpoint;
        std::shared_ptr<net::ISource> borrowed;
        auto entered = std::make_shared<std::atomic<bool>>(false);
        auto gate = std::make_shared<CoGate>();
        auto release_guard = boost::scope::make_scope_exit([gate]() noexcept { gate->Open(); });

        auto http_ingress = MakeHttpIngress();
        framework_test::RunNetworkCo([&] {
            app.Ref() = fw::MakeCoAppWithHostGateForTest(
                BaseOptions().AddIngress(http_ingress), "http_stopping_seal", fix.Gate());
            fw::ServiceSpec<TaggedHttpService> hold("svc_hold");
            hold.SetOptions(fw::ServiceOptions{}.SetConfig(
                TaggedHttpService::Options{http_ingress, "/hold", "held", nullptr, entered, gate}));
            ExpectOk(bbt_co_await app->CoInstallService(std::move(hold)), "install hold");
            ExpectOkVoid(bbt_co_await app->CoStart(), "start http_stopping_seal");
            endpoint = app->BoundEndpoint();
            borrowed = ExpectOk(bbt_co_await app->BorrowNetworkSource(), "borrow running source");
            BOOST_CHECK(borrowed->IsRunning());
        });

        auto req_fut = std::async(std::launch::async, [&] {
            return client.Request(endpoint, "GET", "/hold/ping", 5000ms);
        });
        const auto wait_in = Clock::now() + 2000ms;
        while (!entered->load(std::memory_order_acquire) && Clock::now() < wait_in)
            std::this_thread::sleep_for(5ms);
        BOOST_REQUIRE(entered->load(std::memory_order_acquire));

        auto stop_fut = std::async(std::launch::async, [&] {
            framework_test::RunNetworkCo([&] {
                ExpectOkVoid(bbt_co_await app->CoStop(
                                 fw::LifecycleOptions{}.SetDeadline(Clock::now() + 5000ms)),
                             "stop during hold");
            });
        });

        const auto wait_seal = Clock::now() + 2000ms;
        while ((app->State() != fw::AppState::Stopping || borrowed->IsRunning()) && Clock::now() < wait_seal)
            std::this_thread::sleep_for(5ms);
        BOOST_REQUIRE(app->State() == fw::AppState::Stopping);
        BOOST_CHECK(borrowed->IsStopped());

        framework_test::RunNetworkCo([&] {
            auto during_stop = bbt_co_await app->BorrowNetworkSource();
            BOOST_CHECK(!during_stop && during_stop.error().code == ErrorCode::Closed);
            std::error_code ec;
            auto addr = net::Address::Ip("127.0.0.1", 1, ec);
            BOOST_REQUIRE(!ec);
            auto conn = borrowed->Connect(addr, {Clock::now() + 500ms});
            BOOST_CHECK(std::get<0>(conn) == net::make_error_code(net::NetErrc::Closed));
        });

        gate->Open();
        BOOST_CHECK_EQUAL(req_fut.get().status_code, 200);
        stop_fut.get();
        framework_test::RunNetworkCo([&] {
            BOOST_CHECK(app->State() == fw::AppState::Stopped);
            app.Ref().reset();
        });
    }
}

namespace {

class StubAcceptor final : public net::IAcceptor {
public:
    net::ConnectionResult Accept(const bbt::co::WaitOptions& = {}) override {
        return {net::make_error_code(net::NetErrc::Closed), nullptr};
    }

    void Close() noexcept override {}

    std::error_code LocalAddresses(std::vector<net::Address>&) const override {
        return {};
    }

    net::RoleDomain GetDomain() const noexcept override {
        return net::RoleDomain{};
    }
};

}

/**
 * 跨 App 复用同一 HttpIngress 失败时不影响原 App，同 App 重复挂载同一实例也被拒绝。
 */
BOOST_AUTO_TEST_CASE(ac2_6_cross_app_attach_and_duplicate_ingress_isolation) {
    framework_test::TestEngineFixture fix;
    HttpClientBox client;
    CoAppHolder app1;
    std::string endpoint;
    auto shared = MakeHttpIngress();

    framework_test::RunNetworkCo([&] {
        app1.Ref() = fw::MakeCoAppWithHostGateForTest(
            BaseOptions().AddIngress(shared), "cross_app_owner", fix.Gate());
        fw::ServiceSpec<TaggedHttpService> svc("owner_svc");
        svc.SetOptions(fw::ServiceOptions{}.SetConfig(
            TaggedHttpService::Options{shared, "/shared", "alive", nullptr, nullptr, nullptr}));
        ExpectOk(bbt_co_await app1->CoInstallService(std::move(svc)), "install owner_svc");
        ExpectOkVoid(bbt_co_await app1->CoStart(), "start app1");
        endpoint = app1->BoundEndpoint();
    });

    const auto before = client.Request(endpoint, "GET", "/shared/ping");
    BOOST_CHECK_EQUAL(before.status_code, 200);
    BOOST_CHECK_EQUAL(before.body, "alive");

    framework_test::RunNetworkCo([&] {
        auto app2 = fw::MakeCoAppWithHostGateForTest(
            BaseOptions().AddIngress(shared), "cross_app_intruder", fix.Gate());
        auto started = bbt_co_await app2->CoStart();
        BOOST_CHECK(!started && started.error().code == ErrorCode::InvalidArgument);
        ExpectOkVoid(bbt_co_await app2->CoStop(), "stop app2");

        auto seam_opts = BaseOptions().AddIngress(shared);
        auto seam_host = std::make_shared<fw::InfraHttpHost>(
            seam_opts.NetworkLimits(),
            bbt::infra::ListenAddress{},
            seam_opts.LocalIdentity(),
            fw::detail::HostGate::OnRunFailure{},
            nullptr,
            fix.Gate(),
            seam_opts.Ingresses(),
            false);
        auto app2_seam = fw::MakeCoAppForTest(seam_opts, fw::CoAppSeam{seam_host, {}, {}});
        auto seam_started = bbt_co_await app2_seam->CoStart();
        BOOST_CHECK(!seam_started && seam_started.error().code == ErrorCode::InvalidArgument);
        ExpectOkVoid(bbt_co_await app2_seam->CoStop(), "stop app2_seam");
    });

    const auto after = client.Request(endpoint, "GET", "/shared/ping");
    BOOST_CHECK_EQUAL(after.status_code, 200);
    BOOST_CHECK_EQUAL(after.body, "alive");

    framework_test::RunNetworkCo([&] {
        ExpectOkVoid(bbt_co_await app1->CoStop(), "stop app1");
        BOOST_CHECK(app1->State() == fw::AppState::Stopped);
        app1.Ref().reset();

        auto dup = MakeHttpIngress();
        auto app_dup = fw::MakeCoAppWithHostGateForTest(
            BaseOptions().AddIngress(dup).AddIngress(dup), "same_app_dup_ingress", fix.Gate());
        auto dup_started = bbt_co_await app_dup->CoStart();
        BOOST_CHECK(!dup_started && dup_started.error().code == ErrorCode::InvalidArgument);
        ExpectOkVoid(bbt_co_await app_dup->CoStop(), "stop app_dup");
    });
}

/**
 * 旧代次服务句柄调用 Unpublish 不会误删同名重装后的新代次路由。
 */
BOOST_AUTO_TEST_CASE(ac2_5_stale_handle_unpublish_preserves_new_generation) {
    framework_test::TestEngineFixture fix;
    HttpClientBox client;
    CoAppHolder app;
    std::string endpoint;
    auto http_ingress = MakeHttpIngress();

    framework_test::RunNetworkCo([&] {
        app.Ref() = fw::MakeCoAppWithHostGateForTest(
            BaseOptions().AddIngress(http_ingress), "stale_unpublish", fix.Gate());
        fw::ServiceSpec<TaggedHttpService> v1("same_name");
        v1.SetOptions(fw::ServiceOptions{}.SetConfig(
            TaggedHttpService::Options{http_ingress, "/svc", "v1", nullptr, nullptr, nullptr}));
        auto h1 = ExpectOk(bbt_co_await app->CoInstallService(std::move(v1)), "install v1");
        ExpectOkVoid(bbt_co_await app->CoStart(), "start app");
        endpoint = app->BoundEndpoint();

        ExpectOkVoid(bbt_co_await app->CoStopObject(h1), "stop v1");
        ExpectOkVoid(bbt_co_await app->CoUninstall(h1), "uninstall v1");

        fw::ServiceSpec<TaggedHttpService> v2("same_name");
        v2.SetOptions(fw::ServiceOptions{}.SetConfig(
            TaggedHttpService::Options{http_ingress, "/svc", "v2", nullptr, nullptr, nullptr}));
        auto h2 = ExpectOk(bbt_co_await app->CoInstallService(std::move(v2)), "install v2");
        ExpectOkVoid(bbt_co_await app->CoStartObject(h2), "start v2");

        ExpectOkVoid(http_ingress->Unpublish(h1), "stale unpublish");
    });

    const auto resp = client.Request(endpoint, "GET", "/svc/ping");
    BOOST_CHECK_EQUAL(resp.status_code, 200);
    BOOST_CHECK_EQUAL(resp.body, "v2");

    framework_test::RunNetworkCo([&] {
        ExpectOkVoid(bbt_co_await app->CoStop(), "stop stale_unpublish");
        app.Ref().reset();
    });
}

/**
 * Close/Release 封口 Publish 与 Start，且已启动的 HttpIngress 拒绝重复 Start。
 */
BOOST_AUTO_TEST_CASE(ac2_6_close_and_release_seal_publish_and_start) {
    framework_test::TestEngineFixture fix;
    auto http_ingress = MakeHttpIngress();
    auto acceptor = std::make_shared<StubAcceptor>();

    framework_test::RunNetworkCo([&] {
        auto app = fw::MakeCoAppWithHostGateForTest(
            BaseOptions().AddIngress(http_ingress), "close_seal", fix.Gate());
        fw::ServiceSpec<TaggedHttpService> svc("seal_svc");
        svc.SetOptions(fw::ServiceOptions{}.SetConfig(
            TaggedHttpService::Options{http_ingress, "/seal", "ok", nullptr, nullptr, nullptr}));
        auto svc_h = ExpectOk(bbt_co_await app->CoInstallService(std::move(svc)), "install seal_svc");
        ExpectOkVoid(bbt_co_await app->CoStart(), "start close_seal");

        fw::IngressTransport transport{acceptor, BaseOptions().NetworkLimits(), "127.0.0.1:1", {}};
        auto dup_start = bbt_co_await http_ingress->Start(transport, Clock::now() + 1000ms);
        BOOST_CHECK(!dup_start && dup_start.error().code == ErrorCode::RuntimeUnavailable);

        auto before_close = http_ingress->Publish(svc_h, "/ok2", http::Router{});
        ExpectOkVoid(std::move(before_close), "publish before close");

        http_ingress->Close(fw::MakeError(ErrorCode::Closed, "manual close"));
        auto after_close = http_ingress->Publish(svc_h, "/after", http::Router{});
        BOOST_CHECK(!after_close && after_close.error().code == ErrorCode::Closed);

        ExpectOkVoid(bbt_co_await app->CoStop(), "stop close_seal");
        auto after_stop = http_ingress->Publish(svc_h, "/after_stop", http::Router{});
        BOOST_CHECK(!after_stop && after_stop.error().code == ErrorCode::Closed);

        auto fresh_released = MakeHttpIngress();
        fresh_released->Release();
        auto start_released = bbt_co_await fresh_released->Start(transport, Clock::now() + 1000ms);
        BOOST_CHECK(!start_released && start_released.error().code == ErrorCode::Closed);
    });
}

BOOST_AUTO_TEST_SUITE_END()

int main(int argc, char** argv) {
    g_self_path = argv[0];
    g_bbt_coroutine_config->m_cfg_stack_size = 256 * 1024;
    if (argc >= 2 && std::string_view(argv[1]) == "--backend")
        return RunBackendMode();
    g_bbt_coroutine_config->m_cfg_static_thread_num = 4;
    g_scheduler->Start();
    return boost::unit_test::unit_test_main(&init_unit_test_suite, argc, argv);
}
