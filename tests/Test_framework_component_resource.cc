/**
 * 内置 Redis 资源组件的直接快照、热重载、并发互斥、停服互斥与观察通知验收（framework.component_resource）。
 */

#define BOOST_TEST_MODULE framework.component_resource
#include <boost/test/included/unit_test.hpp>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <exception>
#include <memory>
#include <mutex>
#include <netinet/in.h>
#include <stdexcept>
#include <string>
#include <sys/socket.h>
#include <system_error>
#include <thread>
#include <unistd.h>
#include <utility>
#include <vector>

#include <bbt/coroutine/coroutine.hpp>

#include <bbt/framework/Framework.hpp>
#include <bbt/framework/RedisNetResource.hpp>
#include <bbt/framework/internal/CoAppSeam.hpp>
#include "TestEngineFixture.hpp"

namespace fw = bbt::framework;
namespace inf = bbt::infra;
using fw::ErrorCode;
using Clock = std::chrono::steady_clock;
using namespace std::chrono_literals;

namespace {

class Socket {
public:
    explicit Socket(int fd) : m_fd(fd) { BOOST_REQUIRE_GE(fd, 0); }
    Socket(const Socket&) = delete;
    Socket& operator=(const Socket&) = delete;
    ~Socket() { Close(); }
    int Get() const { return m_fd; }
    void Close() {
        if (m_fd >= 0)
            ::close(std::exchange(m_fd, -1));
    }

private:
    int m_fd;
};

std::uint16_t ListenLoopback(const Socket& listener) {
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    BOOST_REQUIRE_EQUAL(::bind(listener.Get(), reinterpret_cast<const sockaddr*>(&address), sizeof(address)), 0);
    BOOST_REQUIRE_EQUAL(::listen(listener.Get(), 8), 0);
    socklen_t length = sizeof(address);
    BOOST_REQUIRE_EQUAL(::getsockname(listener.Get(), reinterpret_cast<sockaddr*>(&address), &length), 0);
    return ntohs(address.sin_port);
}

/**
 * 声明 Redis 资源依赖的最小服务：仅作为绑定 subject。
 */
class RedisUser final : public fw::CoService<fw::RedisNetResource> {
public:
    static constexpr std::string_view kServiceName = "redis_user";
    explicit RedisUser(fw::detail::ConstructKey k)
        : fw::CoService<fw::RedisNetResource>(k) {}

protected:
    ~RedisUser() noexcept override = default;
    friend class fw::detail::Registry;
};

fw::AppOptions MakeAppOptions() {
    return fw::AppOptions{}
        .SetAppLimits({64, 64, 64})
        .SetShutdownBudget(std::chrono::milliseconds(500))
        .SetLifecycleBudget(std::chrono::milliseconds(500));
}

template <class F>
bool RunInManagedCoroutine(F&& fn,
                           std::chrono::milliseconds budget = std::chrono::milliseconds{8000}) {
    if (bbt::co::IsInCoroutineContext()) {
        fn();
        return true;
    }
    if (!g_scheduler->IsInitialized()) {
        g_bbt_coroutine_config->m_cfg_stack_size = 256 * 1024;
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

}

static void resource_close_releases_published_client_body(const framework_test::TestEngineFixture& engine) {
    auto app = fw::MakeCoAppWithHostGateForTest(MakeAppOptions(), "component-resource", engine.Gate());

    std::error_code addr_ec;
    auto address = inf::net::Address::Ip("127.0.0.1", 6379, addr_ec);
    BOOST_REQUIRE_MESSAGE(!addr_ec, "地址须为数值 IPv4/IPv6: " << addr_ec.message());

    BOOST_REQUIRE(bbt_co_await app->CoInstallComponent<fw::RedisNetResource>(
        "cache", fw::RedisNetResource::Options{}.SetAddress(address)));
    BOOST_REQUIRE(bbt_co_await app->CoInstallService<RedisUser>(
        fw::ServiceOptions{}.SetMaxInflight(1)));

    auto svc = app->FindService("redis_user");
    BOOST_REQUIRE(svc);
    BOOST_REQUIRE(bbt_co_await app->CoBindComponent<fw::RedisNetResource>(svc.value(), "cache"));

    /* AC3.1 & AC4.4: Installed 态 Client() 与 CoReload() 返回 Closed */
    auto pre_owner = app->GetComponent<fw::RedisNetResource>("cache");
    BOOST_REQUIRE(pre_owner);
    auto pre_cli = pre_owner.value()->Client();
    BOOST_CHECK(!pre_cli && pre_cli.error().code == ErrorCode::Closed);
    auto pre_reload = bbt_co_await pre_owner.value()->CoReload(
        fw::RedisNetResource::Options{}.SetAddress(address),
        fw::RedisNetResource::ReloadOptions{}.SetVerifyConnect(false));
    BOOST_CHECK(!pre_reload && pre_reload.error().code == ErrorCode::Closed);

    BOOST_REQUIRE(bbt_co_await app->CoStart());
    const auto bound = app->GetRegistryStats();
    BOOST_CHECK_EQUAL(bound.services.running, 1U);
    BOOST_CHECK_EQUAL(bound.components.running, 1U);
    BOOST_CHECK_EQUAL(bound.active_bindings, 1U);

    auto owner = app->GetComponent<fw::RedisNetResource>("cache");
    BOOST_REQUIRE(owner);
    auto cli = owner.value()->Client();
    BOOST_REQUIRE(cli && cli.value());

    /**
     * AC4.4: 原生线程调用 CoReload 返回 InvalidContext
     */
    {
        fw::result<void> native_res = fw::result<void>::ok();
        std::thread native([&] {
            native_res = bbt_co_await owner.value()->CoReload(
                fw::RedisNetResource::Options{}.SetAddress(address),
                fw::RedisNetResource::ReloadOptions{}.SetVerifyConnect(false));
        });
        native.join();
        BOOST_REQUIRE(!native_res);
        BOOST_CHECK(native_res.error().code == ErrorCode::InvalidContext);
    }

    /* AC1.2: 仍有激活使用者时拒绝卸载、暂停、停止目标组件 */
    auto comp_h = app->FindComponent<fw::RedisNetResource>("cache");
    BOOST_REQUIRE(comp_h);
    auto blocked = bbt_co_await app->CoUninstallComponent<fw::RedisNetResource>("cache");
    BOOST_CHECK(!blocked && blocked.error().code == ErrorCode::Overloaded);
    auto blocked_stop = bbt_co_await app->CoStopObject(comp_h.value());
    BOOST_CHECK(!blocked_stop && blocked_stop.error().code == ErrorCode::Overloaded);
    auto blocked_pause = bbt_co_await app->CoPauseObject(comp_h.value());
    BOOST_CHECK(!blocked_pause && blocked_pause.error().code == ErrorCode::Overloaded);

    /**
     * AC2.4 & AC3.1: 持有 CoApp::GetComponent 强引用不阻塞 CoStop，关闭后返回 Closed
     */
    BOOST_REQUIRE(bbt_co_await app->CoStop());
    BOOST_CHECK(app->State() == fw::AppState::Stopped);
    BOOST_CHECK(!comp_h.value().IsValid());
    auto late_cli = owner.value()->Client();
    BOOST_CHECK(!late_cli && late_cli.error().code == ErrorCode::Closed);
    auto late_reload = bbt_co_await owner.value()->CoReload(
        fw::RedisNetResource::Options{}.SetAddress(address),
        fw::RedisNetResource::ReloadOptions{}.SetVerifyConnect(false));
    BOOST_CHECK(!late_reload && late_reload.error().code == ErrorCode::Closed);
}

BOOST_AUTO_TEST_CASE(resource_close_releases_published_client) {
    framework_test::TestEngineFixture engine;
    BOOST_REQUIRE(RunInManagedCoroutine([&] { resource_close_releases_published_client_body(engine); }));
}

static void redis_reload_semantics_and_exclusion_body(const framework_test::TestEngineFixture& engine) {
    auto app = fw::MakeCoAppWithHostGateForTest(MakeAppOptions(), "redis-reload", engine.Gate());

    /**
     * 启动一个静默监听 socket，模拟可达但握手缓慢/超时的目标（测试并发互斥与停服等待）
     */
    Socket slow_listener(::socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0));
    const auto slow_port = ListenLoopback(slow_listener);

    std::error_code ec;
    const auto addr_a = inf::net::Address::Ip("127.0.0.1", 6379, ec);
    BOOST_REQUIRE(!ec);
    const auto slow_addr = inf::net::Address::Ip("127.0.0.1", slow_port, ec);
    BOOST_REQUIRE(!ec);

    BOOST_REQUIRE(bbt_co_await app->CoInstallComponent<fw::RedisNetResource>(
        "cache", fw::RedisNetResource::Options{}.SetAddress(addr_a)));
    auto comp_h = app->FindComponent<fw::RedisNetResource>("cache");
    BOOST_REQUIRE(comp_h);

    struct ObservedEvents {
        std::mutex mtx;
        std::vector<fw::ObjectStateEvent> events;
    };
    auto obs = std::make_shared<ObservedEvents>();
    auto wait_event = [obs](auto pred, fw::ObjectStateEvent* out = nullptr) {
        const auto until = Clock::now() + 2s;
        while (Clock::now() < until) {
            {
                std::lock_guard<std::mutex> lk(obs->mtx);
                for (auto it = obs->events.rbegin(); it != obs->events.rend(); ++it) {
                    if (pred(*it)) {
                        if (out)
                            *out = *it;
                        return true;
                    }
                }
            }
            bbtco_sleep(1);
        }
        return false;
    };
    auto last_event = [obs]() -> fw::ObjectStateEvent {
        std::lock_guard<std::mutex> lk(obs->mtx);
        BOOST_REQUIRE(!obs->events.empty());
        return obs->events.back();
    };
    auto token = bbt_co_await app->CoObserve(app->Handle(), comp_h.value(), [obs](const fw::ObjectStateEvent& ev) {
        std::lock_guard<std::mutex> lk(obs->mtx);
        obs->events.push_back(ev);
    });
    BOOST_REQUIRE(token);

    BOOST_REQUIRE(bbt_co_await app->CoStart());
    fw::ObjectStateEvent running_ev{};
    BOOST_REQUIRE(wait_event([](const fw::ObjectStateEvent& ev) { return ev.state == fw::ObjectState::Running; }, &running_ev));
    const auto running_rev = running_ev.revision;
    auto owner = app->GetComponent<fw::RedisNetResource>("cache");
    BOOST_REQUIRE(owner);
    auto snap1 = owner.value()->Client();
    BOOST_REQUIRE(snap1 && snap1.value());

    /**
     * AC4.1 & AC5.1: 非法地址或探活超时失败时保留旧快照且不派发 Reloaded 事件
     */
    {
        auto invalid_addr = bbt_co_await owner.value()->CoReload(
            fw::RedisNetResource::Options{}.SetAddress(inf::net::Address{}),
            fw::RedisNetResource::ReloadOptions{}.SetVerifyConnect(false));
        BOOST_CHECK(!invalid_addr && invalid_addr.error().code == ErrorCode::InvalidArgument);
        auto still = owner.value()->Client();
        BOOST_REQUIRE(still);
        BOOST_CHECK(still.value().get() == snap1.value().get());
        BOOST_CHECK_EQUAL(last_event().revision, running_rev);

        bbt::infra::redis::RedisHandshake probe_hs;
        probe_hs.protocol = bbt::infra::redis::RedisProtocol::Resp3;
        auto probe_fail = bbt_co_await owner.value()->CoReload(
            fw::RedisNetResource::Options{}.SetAddress(slow_addr).SetHandshake(probe_hs),
            fw::RedisNetResource::ReloadOptions{}.SetVerifyConnect(true).SetDeadline(Clock::now() + 80ms));
        BOOST_CHECK_MESSAGE(
            !probe_fail && (probe_fail.error().code == ErrorCode::TimedOut || probe_fail.error().code == ErrorCode::OutcomeUnknown),
            "probe_fail actual=" << (probe_fail ? "OK" : std::to_string(static_cast<int>(probe_fail.error().code)) + ": " + probe_fail.error().message));
        auto still2 = owner.value()->Client();
        BOOST_REQUIRE(still2);
        BOOST_CHECK(still2.value().get() == snap1.value().get());
        BOOST_CHECK_EQUAL(last_event().revision, running_rev);

        auto expired = bbt_co_await owner.value()->CoReload(
            fw::RedisNetResource::Options{}.SetAddress(slow_addr),
            fw::RedisNetResource::ReloadOptions{}.SetVerifyConnect(false).SetDeadline(Clock::now() - 10ms));
        BOOST_CHECK(!expired && expired.error().code == ErrorCode::TimedOut);
        auto still3 = owner.value()->Client();
        BOOST_REQUIRE(still3);
        BOOST_CHECK(still3.value().get() == snap1.value().get());
        BOOST_CHECK_EQUAL(last_event().revision, running_rev);
    }

    /**
     * AC4.2 & AC5.1: 懒建连重载成功原子切换快照、关闭旧客户端、派发 Reloaded 事件
     */
    {
        auto ok = bbt_co_await owner.value()->CoReload(
            fw::RedisNetResource::Options{}.SetAddress(slow_addr),
            fw::RedisNetResource::ReloadOptions{}.SetVerifyConnect(false));
        BOOST_REQUIRE(ok);
        auto snap2 = owner.value()->Client();
        BOOST_REQUIRE(snap2 && snap2.value());
        BOOST_CHECK(snap2.value().get() != snap1.value().get());
        BOOST_CHECK(snap1.value()->Stats().closed);
        fw::ObjectStateEvent ev{};
        BOOST_REQUIRE(wait_event([running_rev](const fw::ObjectStateEvent& item) {
            return item.kind == fw::ObjectEventKind::Reloaded && item.revision > running_rev;
        },
                                 &ev));
        BOOST_CHECK(ev.kind == fw::ObjectEventKind::Reloaded);
        BOOST_CHECK(ev.state == fw::ObjectState::Running);
        BOOST_CHECK_GT(ev.revision, running_rev);
    }

    /**
     * AC4.3: 慢重载进行中并发 CoReload 返回 Overloaded；CoStop 短期限返回 StopIncomplete，完成后可正常收口。
     * 独立创建监听 socket，避免 accept 到前序超时探活的残留连接。
     */
    {
        Socket concurrent_listener(::socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0));
        const auto concurrent_port = ListenLoopback(concurrent_listener);
        std::error_code concurrent_ec;
        const auto concurrent_addr = inf::net::Address::Ip("127.0.0.1", concurrent_port, concurrent_ec);
        BOOST_REQUIRE(!concurrent_ec);

        struct ConcurrentState {
            std::atomic<bool> done{false};
            fw::result<void> outcome = fw::result<void>::ok();
        };
        auto state = std::make_shared<ConcurrentState>();
        bbt::infra::redis::RedisHandshake resp3_hs;
        resp3_hs.protocol = bbt::infra::redis::RedisProtocol::Resp3;
        bool submitted = false;
        g_scheduler->RegistCoroutineTask([state, res = owner.value(), concurrent_addr, resp3_hs] {
            state->outcome = bbt_co_await res->CoReload(
                fw::RedisNetResource::Options{}.SetAddress(concurrent_addr).SetHandshake(resp3_hs),
                fw::RedisNetResource::ReloadOptions{}.SetVerifyConnect(true).SetDeadline(Clock::now() + 400ms));
            state->done.store(true, std::memory_order_release);
        },
                                         submitted);
        BOOST_REQUIRE(submitted);

        /**
         * 用独立端口上真实 TCP 连接与 HELLO 3 握手字节作为同步屏障，确保本轮慢重载已进入建连阶段。
         */
        bbtco_wait_for(concurrent_listener.Get(), bbtco_emev_readable, 2000);
        Socket peer(::accept4(concurrent_listener.Get(), nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC));
        bbtco_wait_for(peer.Get(), bbtco_emev_readable, 2000);
        char handshake{};
        BOOST_REQUIRE_EQUAL(::recv(peer.Get(), &handshake, 1, MSG_DONTWAIT), 1);
        auto concurrent = bbt_co_await owner.value()->CoReload(
            fw::RedisNetResource::Options{}.SetAddress(addr_a),
            fw::RedisNetResource::ReloadOptions{}.SetVerifyConnect(false));
        BOOST_CHECK(!concurrent && concurrent.error().code == ErrorCode::Overloaded);

        BOOST_REQUIRE(bbt_co_await app->CoStop(fw::LifecycleOptions{}.SetDeadline(Clock::now() + 40ms)));
        BOOST_CHECK(app->State() == fw::AppState::StopIncomplete);

        /**
         * P1-02: 停止等待重载超时返回 StopIncomplete 后，资源须已立即封口拒新
         */
        BOOST_CHECK(owner.value()->IsClosed());
        auto closed_cli = owner.value()->Client();
        BOOST_CHECK(!closed_cli && closed_cli.error().code == ErrorCode::Closed);

        peer.Close();
        const auto until = Clock::now() + 2s;
        while (!state->done.load(std::memory_order_acquire) && Clock::now() < until)
            bbtco_sleep(5);
        BOOST_REQUIRE(state->done.load(std::memory_order_acquire));
        BOOST_CHECK(!state->outcome);
    }

    BOOST_REQUIRE(bbt_co_await token.value().CoRevoke(Clock::now() + 2s));
    BOOST_REQUIRE(bbt_co_await app->CoStop(fw::LifecycleOptions{}.SetDeadline(Clock::now() + 2s)));
    BOOST_CHECK(app->State() == fw::AppState::Stopped);
}

BOOST_AUTO_TEST_CASE(redis_reload_semantics_and_exclusion) {
    framework_test::TestEngineFixture engine;
    BOOST_REQUIRE(RunInManagedCoroutine([&] { redis_reload_semantics_and_exclusion_body(engine); }));
}

static void service_uninstall_collects_service_scope_component_body(const framework_test::TestEngineFixture& engine) {
    auto app = fw::MakeCoAppWithHostGateForTest(MakeAppOptions(), "component-resource", engine.Gate());

    std::error_code addr_ec;
    auto address = inf::net::Address::Ip("127.0.0.1", 6379, addr_ec);
    BOOST_REQUIRE_MESSAGE(!addr_ec, "地址须为数值 IPv4/IPv6: " << addr_ec.message());

    BOOST_REQUIRE(bbt_co_await app->CoInstallService<RedisUser>(
        fw::ServiceOptions{}.SetMaxInflight(1)));
    auto svc = app->FindService("redis_user");
    BOOST_REQUIRE(svc);

    fw::ComponentOptions placement;
    placement.SetScope(fw::ComponentScope::Service).SetOwner(svc.value());
    BOOST_REQUIRE(bbt_co_await app->CoInstallComponent<fw::RedisNetResource>(
        "cache", fw::RedisNetResource::Options{}.SetAddress(address), placement));
    BOOST_REQUIRE(bbt_co_await app->CoInstallComponent<fw::RedisNetResource>(
        "shared", fw::RedisNetResource::Options{}.SetAddress(address)));
    BOOST_REQUIRE(bbt_co_await app->CoBindComponent<fw::RedisNetResource>(
        svc.value(), "cache", placement));
    BOOST_REQUIRE(bbt_co_await app->CoStart());

    auto owner = app->GetComponent<fw::RedisNetResource>("cache", placement);
    BOOST_REQUIRE(owner);
    auto blocked = bbt_co_await app->CoUninstallComponent<fw::RedisNetResource>("cache", placement);
    BOOST_CHECK(!blocked && blocked.error().code == ErrorCode::Overloaded);

    /**
     * 联动卸载服务时自动回收私有组件，不影响共享组件
     */
    BOOST_REQUIRE(bbt_co_await app->CoUninstallService<RedisUser>());
    BOOST_CHECK(!app->FindService("redis_user"));
    BOOST_CHECK(!app->FindComponent<fw::RedisNetResource>("cache", placement));
    auto late = owner.value()->Client();
    BOOST_CHECK(!late && late.error().code == ErrorCode::Closed);

    BOOST_REQUIRE(bbt_co_await app->CoInstallService<RedisUser>(
        fw::ServiceOptions{}.SetMaxInflight(1)));
    auto svc2 = app->FindService("redis_user");
    BOOST_REQUIRE(svc2);
    BOOST_REQUIRE(bbt_co_await app->CoBindComponent<fw::RedisNetResource>(svc2.value(), "shared"));
    BOOST_REQUIRE(bbt_co_await app->CoStartObject(svc2.value()));
    BOOST_REQUIRE(bbt_co_await app->CoStop());
}

BOOST_AUTO_TEST_CASE(service_uninstall_collects_service_scope_component) {
    framework_test::TestEngineFixture engine;
    BOOST_REQUIRE(RunInManagedCoroutine([&] { service_uninstall_collects_service_scope_component_body(engine); }));
}
