#include <chrono>
#include <cstdio>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <unistd.h>
#include <utility>
#include <bbt/coroutine/coroutine.hpp>
#include <bbt/framework/Framework.hpp>
#include <bbt/framework/HostRuntime.hpp>
#include <bbt/framework/RedisNetResource.hpp>

namespace fw = bbt::framework;
namespace inf = bbt::infra;
using Clock = std::chrono::steady_clock;
using namespace std::chrono_literals;

namespace {
void Check(bool ok, const char* step) {
    if (!ok)
        throw std::runtime_error(step);
}

template <typename T>
T Value(fw::result<T> result, const char* step) {
    if (!result)
        throw std::runtime_error(std::string(step) + ": " + result.error().message);
    if constexpr (!std::is_void_v<T>)
        return std::move(result).value();
}

template <int N>
class RedisConsumer final : public fw::CoService<fw::RedisNetResource> {
public:
    static constexpr std::string_view kServiceName = N == 1 ? "redis.writer" : "redis.reader";
    explicit RedisConsumer(fw::detail::ConstructKey key) : fw::CoService<fw::RedisNetResource>(key) {}

protected:
    ~RedisConsumer() noexcept override = default;
    friend class fw::detail::Registry;
};

class PingService final : public fw::CoService<> {
public:
    static constexpr std::string_view kServiceName = "redis.independent";
    explicit PingService(fw::detail::ConstructKey key) : fw::CoService<>(key) {}
    fw::CoRpcResp Ping(fw::CoRpcReq) { return fw::CoRpcResp::From(std::int32_t{29}); }
    static constexpr auto kRpcMethods = fw::RpcMethods(fw::Method<&PingService::Ping>("ping"));

protected:
    ~PingService() noexcept override = default;
    friend class fw::detail::Registry;
};

bbt_co_async void ExpectCommand(char expected) {
    bbtco_wait_for(STDIN_FILENO, bbtco_emev_readable, 4000);
    char command{};
    Check(::read(STDIN_FILENO, &command, 1) == 1 && command == expected, "missing RPC confirmation");
}

bbt_co_async void Exercise(fw::CoApp& app) {
    auto writer = Value(app.FindService(RedisConsumer<1>::kServiceName), "find Redis writer");
    auto reader = Value(app.FindService(RedisConsumer<2>::kServiceName), "find Redis reader");
    auto a = Value(bbt_co_await app.CoBindComponent<fw::RedisNetResource>(writer, "cache"), "bind writer");
    auto b = Value(bbt_co_await app.CoBindComponent<fw::RedisNetResource>(reader, "cache"), "bind reader");
    auto first = Value(a.Borrow(), "borrow writer");
    auto second = Value(b.Borrow(), "borrow reader");
    auto owner = a.lock();
    Check(owner && first.TryGet() == owner.get() && second.TryGet() == owner.get(), "both borrowers must share one Redis component");

    std::printf("ready=%s\n", app.BoundEndpoint().c_str());
    std::fflush(stdout);
    bbt_co_await ExpectCommand('r');

    const inf::CallOptions call{Clock::now() + 3s};
    Value(bbt_co_await first.Get().WithClient([&](auto& client) {
        Value(bbt_co_await client.Connect(call), "Connect");
        Value(bbt_co_await client.Set("counter", "41", call), "Set");
        Check(Value(bbt_co_await client.HSet("hash", "field", "from-writer", call), "HSet"), "HSet must add field");
        Check(Value(bbt_co_await client.Get("counter", call), "writer Get") == "41", "writer must read back its value");
    }), "writer WithClient");

    first.Release();
    Check(!first.Valid() && first.TryGet() == nullptr, "released borrow still exposes component");
    bool released = false;
    try {
        (void)first.Get();
    } catch (const std::logic_error&) {
        released = true;
    }
    Check(released, "Get must reject released borrow");

    Value(bbt_co_await second.Get().WithClient([&](auto& client) {
        Check(Value(bbt_co_await client.Get("counter", call), "Get") == "41", "reader must see writer value");
        Check(Value(bbt_co_await client.HGet("hash", "field", call), "HGet") == "from-writer", "reader must see writer field");
        Check(Value(bbt_co_await client.Incr("counter", call), "Incr") == 42, "Incr value");
        Check(Value(bbt_co_await client.Expire("counter", 60s, call), "Expire"), "Expire must change counter");
        const auto ttl = Value(bbt_co_await client.Ttl("counter", call), "Ttl");
        Check(ttl.state == inf::redis::TtlResult::State::Expires && ttl.remaining > 0ms && ttl.remaining <= 60s, "Ttl range");
        Check(Value(bbt_co_await client.Delete({"counter"}, call), "Delete") == 1, "Delete count");
        Check(!Value(bbt_co_await client.Get("counter", call), "Get deleted counter"), "counter must be absent");
        const auto stats = client.Stats();
        Check(stats.connected && stats.connects_total == 1 && stats.commands_total == 10 && stats.commands_failed_total == 0,
              "shared client must show both borrowers' commands and only one connection");
        std::printf("redis commands=%llu connections=%llu released-borrow=rejected\n",
                    static_cast<unsigned long long>(stats.commands_total), static_cast<unsigned long long>(stats.connects_total));
    }), "reader WithClient");
    second.Release();

    Value(bbt_co_await app.CoUnbindComponent<fw::RedisNetResource>(writer, "cache"), "unbind writer");
    Value(bbt_co_await app.CoUnbindComponent<fw::RedisNetResource>(reader, "cache"), "unbind reader");
    Value(bbt_co_await app.CoUninstallComponent<fw::RedisNetResource>("cache"), "uninstall Redis");
    Check(owner->IsClosed(), "Redis must be closed after uninstall");
    const auto late = bbt_co_await owner->WithClient([](auto&) { throw std::runtime_error("closed client callback ran"); });
    Check(!late && late.error().code == fw::ErrorCode::Closed, "old owner must return Closed");

    std::puts("redis-uninstalled=Closed");
    std::fflush(stdout);
    bbt_co_await ExpectCommand('s');
}
}

void setup_runtime() {
    fw::PrepareHostRuntime();
}
int bbtco_main_host_hook(bbt::co::HostHookContext& ctx) {
    return fw::HostHook(ctx);
}

bbt_co_async int bbtco_main(int argc, char** argv) {
    try {
        Check(argc == 2, "expected Redis port");
        auto app = fw::CoApp::Create(fw::AppOptions{}
                                         .Listen("127.0.0.1:0")
                                         .SetLocalIdentity("redis-component-probe")
                                         .SetAppLimits({64, 64, 64})
                                         .SetNetworkLimits({64, 64, 16 * 1024, 64 * 1024, 3000ms})
                                         .SetLifecycleBudget(5s)
                                         .SetShutdownBudget(3s),
                                     "redis-component-probe");
        std::error_code error;
        const auto address = inf::net::Address::Ip("127.0.0.1", static_cast<std::uint16_t>(std::stoi(argv[1])), error);
        Check(!error, "invalid Redis address");
        Value(bbt_co_await app->CoInstallComponent<fw::RedisNetResource>("cache", fw::RedisNetResource::Options{}.SetAddress(address)),
              "install Redis");
        const auto service = fw::ServiceOptions{}.SetExecution(fw::ExecutionPolicy::Concurrent).SetMaxInflight(8);
        Value(bbt_co_await app->CoInstallService<RedisConsumer<1>>(service), "install Redis writer");
        Value(bbt_co_await app->CoInstallService<RedisConsumer<2>>(service), "install Redis reader");
        Value(bbt_co_await app->CoInstallService<PingService>(service), "install RPC service");
        Value(bbt_co_await app->CoStart(), "start app");
        bbt_co_await Exercise(*app);
        Value(bbt_co_await app->CoStop(), "stop app");
        Check(app->State() == fw::AppState::Stopped, "CoStop did not reach Stopped");
        return 0;
    } catch (const std::exception& e) {
        std::fprintf(stderr, "Redis component probe: %s\n", e.what());
        return 1;
    }
}

int main(int argc, char** argv) {
    bbt::co::RuntimeOptions runtime;
    runtime.default_stack = bbt::co::StackRequest{256 * 1024, true};
    return bbt::co::RuntimeMain::RunWithSetupArgsAndHostHook(
               argc, argv, &setup_runtime, &bbtco_main, &bbtco_main_host_hook, runtime)
        .exit_code;
}
