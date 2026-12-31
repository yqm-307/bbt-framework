/**
 * bbt-framework 容量 / 并发上下文 / 关闭生命周期验收 fixture。
 *
 * 形态：**一个自有进程**（真实公开 bbt::framework 唯一 API：CoApp::Create +
 * 真实 loopback 会话宿主 + BBT_FRAMEWORK_MAIN_WITH_SETUP_AND_ARGS()）注册一个公开
 * CoService<>（lifecycle::LifecycleGateService，复用 getvalue 切片 schema/codec）
 * 与一个公开 CoComponent（CloseJournal，关闭序列观测）。外部 Python 驱动器复用
 * 唯一 codec 走真实 SessionFrame 会话发起 Call。
 *
 * 覆盖（真实公开入口；不使用 internal/、Binder、CoAppSeam、MakeCoAppForTest、
 * DispatchInboundForTest、INetworkHost 桩或任何发送注入；不额外创建 io_thread）：
 * R3 并发挂起 / 上下文跨 worker 不串 / 迟到完成不悬空；
 * R4 服务容量（max_inflight）耗尽 → Overloaded（不无界排队）/ 字节上限；
 * R5 拒新 → 排空 → 组件 OnStop 同步收口一次；StopIncomplete 保留强持有、
 * 迟到完成不悬空；外部 supervisor 硬杀只留「未完成」证据、不称优雅。
 *
 * 验收控制面（**仅验收用**，不是生产注入）：stdin 逐行命令
 * `shutdown` → RequestShutdown()；`open` → 放行验收闩；`quit`/EOF → 收尾。
 * 断言全部基于 journal 事件与进程退出码，不用固定 sleep 猜时序。
 *
 * 退出码：0=按期优雅收口（State()==Stopped 且无 pending）；2=安装/启动失败；
 * 3=StopIncomplete 后在途 handler 迟到完成且逐对象收口完成；4=收口未竟；
 * 5=绑定不符/绑定超时；6=journal 打开失败；90=用法错误。
 *
 * argv: fixture <port_file> <meta_file> <journal_file> <max_inflight> <step_budget_ms>
 * 全部结构化结果标注 auth_state=unauthenticated_loopback。
 */

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <memory>
#include <mutex>
#include <string>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/coroutine/detail/GlobalConfig.hpp>
#include <bbt/coroutine/sync/CoWaiter.hpp>

#include <bbt/framework/CoApp.hpp>
#include <bbt/framework/HostRuntime.hpp>

#include "../FixtureStdin.hpp"
/**
 * 验收服务 + 验收闩（复用 getvalue 切片 codec）
 */
#include "lifecycle_service.hpp"

namespace fw = bbt::framework;
namespace inf = bbt::infra;

namespace {

using lifecycle::kAuthState;

std::mutex g_journal_mtx;
std::ofstream g_journal;

void Journal(const std::string& line) {
    std::lock_guard<std::mutex> lk(g_journal_mtx);
    g_journal << line << '\n';
    g_journal.flush();
}

/**
 * 关闭序列观测组件（公开 CoInstallComponent 面；examples/two_service 的
 * CloseJournal 同款）：OnStop 在 CoStop 收口相位执行，此时网络宿主已
 * StopAccepting 且入站 handler 已排空——journal `event=resource_close` 因此
 * 可断言「handler 排空后同步收口一次」。StopIncomplete 路径下该组件不被
 * CoStop 触达（owner 保留），迟到完成后的逐对象收口才会执行 OnStop。
 * 不伪造任何后端。
 */
class CloseJournal final : public fw::CoComponent {
public:
    struct Options {};

    explicit CloseJournal(fw::detail::ConstructKey key, Options)
        : fw::CoComponent(key) {}

    inline static std::atomic<int> s_stop_calls{0};

protected:
    ~CloseJournal() noexcept override = default;

private:
    friend class bbt::framework::detail::Registry;

protected:
    bbt_co_async fw::result<void> OnStop(bbt::co::Deadline) override {
        const int n = s_stop_calls.fetch_add(1) + 1;
        if (n == 1)
            Journal(std::string("event=resource_close auth_state=") +
                    kAuthState);
        return fw::result<void>::ok();
    }
};

/**
 * 动态 loopback 端口：内核分配后立即释放，供 listen 使用。就绪后严格核对
 * bound_endpoint 端口等于所选端口，不符即失败（竞态落败报错，不假通过）。
 */
std::uint16_t PickLoopbackPort() {
    const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0)
        return 0;
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = 0;
    if (::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
        ::close(fd);
        return 0;
    }
    socklen_t len = sizeof(addr);
    if (::getsockname(fd, reinterpret_cast<sockaddr*>(&addr), &len) != 0) {
        ::close(fd);
        return 0;
    }
    const std::uint16_t port = ntohs(addr.sin_port);
    ::close(fd);
    return port;
}

std::string Trim(const std::string& s) {
    const auto b = s.find_first_not_of(" \t\r\n");
    if (b == std::string::npos)
        return {};
    const auto e = s.find_last_not_of(" \t\r\n");
    return s.substr(b, e - b + 1);
}

/**
 * 关闭收尾判定（公开 API 语义）：
 * - State()==Stopped 且无 pending → 0（按期优雅收口）；
 * - State()==StopIncomplete：CoStop 的有限期限内入站 handler 未被证实排空，
 *   网络宿主已同步 Close、业务对象与 owner 保留。本进程随后**等在途
 *   handler 真实终态**（有限轮询 PendingCleanup，不猜时序），再逐对象
 *   CoUninstall 完成收口；全部完成 → 3（迟到完成），仍有未竟 → 4。
 * 在受管协程内调用（CoUninstall* 与 bbtco_sleep 都要求协程上下文）。
 */
bbt_co_async int SettleIncompleteStop(const std::shared_ptr<fw::CoApp>& app) {
    if (app->State() == fw::AppState::Stopped &&
        app->PendingCleanup().empty())
        return 0;
    if (app->State() != fw::AppState::StopIncomplete)
        return 4;

    const auto settle_deadline = std::chrono::steady_clock::now() +
                                 std::chrono::milliseconds{15000};
    while (!app->PendingCleanup().empty()) {
        if (std::chrono::steady_clock::now() >= settle_deadline)
            return 4;
        bbt_co_await bbtco_sleep(10);
    }
    auto svc_handle = app->FindService(lifecycle::LifecycleGateService::kServiceName);
    if (!svc_handle) {
        std::fprintf(stderr, "fixture: FindService failed: %s\n",
                     svc_handle.error().message.c_str());
        return 4;
    }
    auto un_svc = bbt_co_await app->CoUninstall(
        svc_handle.value(),
        fw::LifecycleOptions{}.SetDeadline(
            std::chrono::steady_clock::now() + std::chrono::milliseconds{5000}));
    if (!un_svc) {
        std::fprintf(stderr, "fixture: CoUninstall(service) failed: %s\n",
                     un_svc.error().message.c_str());
        return 4;
    }
    auto comp_handle = app->FindComponent<CloseJournal>("close-journal");
    if (!comp_handle) {
        std::fprintf(stderr, "fixture: FindComponent failed: %s\n",
                     comp_handle.error().message.c_str());
        return 4;
    }
    auto un_comp = bbt_co_await app->CoUninstall(
        comp_handle.value(),
        fw::LifecycleOptions{}.SetDeadline(
            std::chrono::steady_clock::now() + std::chrono::milliseconds{5000}));
    if (!un_comp) {
        std::fprintf(stderr, "fixture: CoUninstall(component) failed: %s\n",
                     un_comp.error().message.c_str());
        return 4;
    }
    return app->PendingCleanup().empty() ? 3 : 4;
}

bbt_co_async void WaitFlag(const std::shared_ptr<std::atomic_bool>& flag,
                           const std::shared_ptr<bbt::co::sync::CoWaiter>& waiter) {
    while (!flag->load(std::memory_order_acquire)) {
        const auto status = bbt_co_await waiter->WaitWithCallback({}, [flag, waiter] {
            if (flag->load(std::memory_order_acquire))
                waiter->Notify();
            return true;
        });
        if (status != bbt::co::WaitStatus::Completed)
            break;
    }
}

} // namespace

/**
 * Protobuf 编解码与入站分发需要 512KB 协程栈与 4 个静态线程。
 */
void setup_runtime() {
    g_bbt_coroutine_config->m_cfg_static_thread_num = 4;
    g_bbt_coroutine_config->m_cfg_stack_size = 512 * 1024;
}

int bbtco_main(int argc, char* argv[]) {
    if (argc < 7 || std::strcmp(argv[1], "fixture") != 0)
        return 90;
    const std::string port_file = argv[2];
    const std::string meta_file = argv[3];
    const std::string journal_path = argv[4];
    const std::size_t max_inflight = std::strtoul(argv[5], nullptr, 10);
    const long step_budget = std::strtol(argv[6], nullptr, 10);

    g_journal.open(journal_path, std::ios::out | std::ios::trunc);
    if (!g_journal) {
        std::fprintf(stderr, "fixture: cannot open journal %s\n",
                     journal_path.c_str());
        return 6;
    }
    lifecycle::SetJournal(&Journal);

    const std::uint16_t port = PickLoopbackPort();
    if (port == 0) {
        std::fprintf(stderr, "fixture: cannot pick a free loopback port\n");
        return 6;
    }
    const std::string endpoint = "127.0.0.1:" + std::to_string(port);

    fw::AppLimits limits;
    limits.max_objects = 64;
    limits.max_bindings = 64;
    limits.max_observers = 64;
    auto options = fw::AppOptions{}
                       .SetAppLimits(limits)
                       .SetNetworkLimits(inf::NetworkLimits{
                           /*max_connections*/ 64, /*max_inflight*/ 64,
                           /*max_header_bytes*/ 16 * 1024,
                           /*max_body_bytes*/ 4096,
                           /*incoming_timeout*/ std::chrono::milliseconds{30000}})
                       .Listen("127.0.0.1:" + std::to_string(port))
                       .SetLocalIdentity("lifecycle-fixture")
                       .SetShutdownBudget(std::chrono::milliseconds{
                           step_budget > 0 ? step_budget : 1})
                       .SetLifecycleBudget(std::chrono::milliseconds{3000});

    auto app = fw::CoApp::Create(std::move(options), "lifecycle-fixture");
    if (!app) {
        std::fprintf(stderr, "fixture: CoApp::Create failed\n");
        return 4;
    }
    auto install_svc = bbt_co_await app->CoInstallService<
        lifecycle::LifecycleGateService>(
        fw::ServiceOptions{}
            .SetExecution(fw::ExecutionPolicy::Concurrent)
            .SetMaxInflight(max_inflight));
    if (!install_svc) {
        std::fprintf(stderr, "fixture: CoInstallService failed: %s\n",
                     install_svc.error().message.c_str());
        return 2;
    }
    auto install_comp = bbt_co_await app->CoInstallComponent<CloseJournal>(
        "close-journal", CloseJournal::Options{});
    if (!install_comp) {
        std::fprintf(stderr, "fixture: CoInstallComponent failed: %s\n",
                     install_comp.error().message.c_str());
        return 2;
    }
    auto started = bbt_co_await app->CoStart(
        fw::LifecycleOptions{}.SetDeadline(
            std::chrono::steady_clock::now() + std::chrono::seconds{5}));
    if (!started) {
        std::fprintf(stderr, "fixture: CoStart failed: %s\n",
                     started.error().message.c_str());
        return 2;
    }
    const std::string bound = app->BoundEndpoint();
    if (bound != endpoint) {
        std::fprintf(stderr,
                     "fixture: bind mismatch: picked=%s bound='%s'\n",
                     endpoint.c_str(), bound.c_str());
        (void)bbt_co_await app->CoStop(fw::LifecycleOptions{}.SetDeadline(
            std::chrono::steady_clock::now() + std::chrono::seconds{3}));
        return 5;
    }

    {
        std::ofstream f(port_file, std::ios::out | std::ios::trunc);
        f << port;
    }
    {
        std::ofstream f(meta_file, std::ios::out | std::ios::trunc);
        f << "process=lifecycle\n";
        f << "service=" << lifecycle::LifecycleGateService::kServiceName
          << "\n";
        f << "method_hold=Hold\nmethod_fast=Fast\n";
        f << "request_schema="
          << bbt::example::v1::GetValueRequest::descriptor()->full_name()
          << "\n";
        f << "response_schema="
          << bbt::example::v1::GetValueResponse::descriptor()->full_name()
          << "\n";
        f << "local_identity=lifecycle-fixture\n";
        f << "max_inflight=" << max_inflight << "\n";
        f << "step_budget_ms=" << step_budget << "\n";
        f << "auth_state=" << kAuthState << "\n";
    }
    Journal(std::string("event=ready endpoint=") + endpoint +
            " max_inflight=" + std::to_string(max_inflight) +
            " step_budget_ms=" + std::to_string(step_budget) +
            " auth_state=" + kAuthState);
    std::fprintf(stderr, "lifecycle fixture up endpoint=%s max_inflight=%zu\n",
                 endpoint.c_str(), max_inflight);

    auto run_done = std::make_shared<std::atomic_bool>(false);
    auto observer_done = std::make_shared<std::atomic_bool>(false);
    auto observer_waiter = bbt::co::sync::CoWaiter::Create();
    bbtco [app, run_done, observer_done, observer_waiter]() {
        int last = -1;
        while (true) {
            const int now = static_cast<int>(app->State());
            if (now != last) {
                last = now;
                Journal("event=shutdown_state state=" + std::to_string(now) +
                        " pending=" +
                        std::to_string(app->PendingCleanup().size()) +
                        " auth_state=" + kAuthState);
            }
            if (run_done->load(std::memory_order_acquire) &&
                (now == static_cast<int>(fw::AppState::Stopped) ||
                 now == static_cast<int>(fw::AppState::StopIncomplete)))
                break;
            bbt_co_await bbtco_sleep(10);
        }
        observer_done->store(true, std::memory_order_release);
        observer_waiter->Notify();
    };

    auto stdin_done = std::make_shared<std::atomic_bool>(false);
    auto stdin_waiter = bbt::co::sync::CoWaiter::Create();
    bbtco [app, stdin_done, stdin_waiter]() {
        std::string buf;
        char chunk[128];
        bool quit = false;
        while (!quit) {
            const ssize_t n = bbt_co_await framework_example::CoReadFixtureStdin(chunk, sizeof(chunk));
            if (n <= 0)
                break;
            buf.append(chunk, static_cast<std::size_t>(n));
            for (std::size_t pos = buf.find('\n'); pos != std::string::npos; pos = buf.find('\n')) {
                const std::string cmd = Trim(buf.substr(0, pos));
                buf.erase(0, pos + 1);
                if (cmd == "quit") {
                    quit = true;
                    break;
                } else if (cmd == "shutdown") {
                    Journal(std::string("event=shutdown_requested auth_state=") + kAuthState);
                    app->RequestShutdown();
                } else if (cmd == "open") {
                    Journal(std::string("event=gate_opened auth_state=") + kAuthState);
                    lifecycle::Gate().Open();
                }
            }
        }
        if (!quit && !buf.empty()) {
            const std::string cmd = Trim(buf);
            if (cmd == "shutdown") {
                Journal(std::string("event=shutdown_requested auth_state=") + kAuthState);
                app->RequestShutdown();
            } else if (cmd == "open") {
                Journal(std::string("event=gate_opened auth_state=") + kAuthState);
                lifecycle::Gate().Open();
            }
        }
        app->RequestShutdown();
        stdin_done->store(true, std::memory_order_release);
        stdin_waiter->Notify();
    };

    const auto waited = bbt_co_await app->CoWaitShutdownRequest();
    (void)waited;
    (void)bbt_co_await app->CoStop(fw::LifecycleOptions{}.SetDeadline(
        std::chrono::steady_clock::now() + std::chrono::milliseconds{step_budget}));
    const int rc = bbt_co_await SettleIncompleteStop(app);

    bbt_co_await WaitFlag(stdin_done, stdin_waiter);
    run_done->store(true, std::memory_order_release);
    bbt_co_await WaitFlag(observer_done, observer_waiter);

    const int state = static_cast<int>(app->State());
    Journal(std::string("event=shutdown rc=") + std::to_string(rc) +
            " state=" + std::to_string(state) + " owner_closed=" +
            (CloseJournal::s_stop_calls.load() > 0 ? "1" : "0") + " pending=" +
            std::to_string(app->PendingCleanup().size()) + " failures=" +
            std::to_string(app->LifecycleFailures().size()) +
            " auth_state=" + kAuthState);
    std::fprintf(stderr,
                 "lifecycle fixture rc=%d state=%d owner_closed=%d\n", rc,
                 state, CloseJournal::s_stop_calls.load() > 0 ? 1 : 0);
    return rc;
}

BBT_FRAMEWORK_MAIN_WITH_SETUP_AND_ARGS()
