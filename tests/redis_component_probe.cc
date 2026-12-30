#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <memory>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <unistd.h>
#include <utility>
#include <bbt/coroutine/coroutine.hpp>
#include <bbt/coroutine/sync/CoWaiter.hpp>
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

class ProbeGate {
public:
    ProbeGate() : m_waiter(bbt::co::sync::CoWaiter::Create()) {}

    void Open() {
        m_open.store(true, std::memory_order_release);
        m_waiter->Notify();
    }

    bool Wait(std::chrono::milliseconds budget) {
        if (m_open.load(std::memory_order_acquire))
            return true;
        bbt::co::WaitOptions opts;
        opts.deadline = Clock::now() + budget;
        const auto status = m_waiter->WaitWithCallback(opts, [this] {
            if (m_open.load(std::memory_order_acquire))
                m_waiter->Notify();
            return true;
        });
        return status == bbt::co::WaitStatus::Completed && m_open.load(std::memory_order_acquire);
    }

private:
    std::atomic<bool> m_open{false};
    bbt::co::sync::CoWaiter::SPtr m_waiter;
};

struct WorkState {
    ProbeGate go;
    ProbeGate done;
    std::string error;
    std::uintptr_t comp_addr = 0;
    std::uintptr_t cli_addr = 0;
};

template <int N>
class RedisConsumer final : public fw::CoService<fw::RedisNetResource> {
public:
    struct Options {
        std::shared_ptr<WorkState> state;
    };
    static constexpr std::string_view kServiceName = N == 1 ? "redis.writer" : "redis.reader";
    explicit RedisConsumer(fw::detail::ConstructKey key, Options options)
        : fw::CoService<fw::RedisNetResource>(key), m_state(std::move(options.state)) {}

protected:
    ~RedisConsumer() noexcept override = default;

    bbt_co_async fw::result<void> OnStart() override {
        auto state = m_state;
        return SpawnTask(N == 1 ? "writer-task" : "reader-task", [this, state](fw::ObjectStopToken token) {
            const auto until = Clock::now() + 8s;
            while (!token.IsStopRequested() && Clock::now() < until) {
                if (state->go.Wait(20ms))
                    break;
            }
            if (token.IsStopRequested() || !state->go.Wait(1ms)) {
                state->done.Open();
                return;
            }
            try {
                auto comp = Value(GetComponent<fw::RedisNetResource>("cache"), "service GetComponent");
                Check(comp != nullptr, "service component must be non-null");
                state->comp_addr = reinterpret_cast<std::uintptr_t>(comp);
                auto client = Value(comp->Client(), "service get Redis client");
                state->cli_addr = reinterpret_cast<std::uintptr_t>(client.get());
                const inf::CallOptions call{Clock::now() + 3s};
                if constexpr (N == 1) {
                    Value(bbt_co_await client->Connect(call), "Connect");
                    Value(bbt_co_await client->Set("counter", "41", call), "Set");
                    Check(Value(bbt_co_await client->HSet("hash", "field", "from-writer", call), "HSet"), "HSet must add field");
                    Check(Value(bbt_co_await client->Get("counter", call), "writer Get") == "41", "writer must read back its value");
                } else {
                    Check(Value(bbt_co_await client->Get("counter", call), "Get") == "41", "reader must see writer value");
                    Check(Value(bbt_co_await client->HGet("hash", "field", call), "HGet") == "from-writer", "reader must see writer field");
                    Check(Value(bbt_co_await client->Incr("counter", call), "Incr") == 42, "Incr value");
                    Check(Value(bbt_co_await client->Expire("counter", 60s, call), "Expire"), "Expire must change counter");
                    const auto ttl = Value(bbt_co_await client->Ttl("counter", call), "Ttl");
                    Check(ttl.state == inf::redis::TtlResult::State::Expires && ttl.remaining > 0ms && ttl.remaining <= 60s, "Ttl range");
                    Check(Value(bbt_co_await client->Delete({"counter"}, call), "Delete") == 1, "Delete count");
                    Check(!Value(bbt_co_await client->Get("counter", call), "Get deleted counter"), "counter must be absent");
                }
            } catch (const std::exception& e) {
                state->error = e.what();
            }
            state->done.Open();
        });
    }

private:
    std::shared_ptr<WorkState> m_state;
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

bbt_co_async void Exercise(fw::CoApp& app, fw::ObjectHandle writer, fw::ObjectHandle reader,
                           const std::shared_ptr<WorkState>& writer_state,
                           const std::shared_ptr<WorkState>& reader_state) {
    auto owner = Value(app.GetComponent<fw::RedisNetResource>("cache"), "get Redis owner");
    Check(owner != nullptr, "owner must be non-null");

    std::printf("ready=%s\n", app.BoundEndpoint().c_str());
    std::fflush(stdout);
    bbt_co_await ExpectCommand('r');

    writer_state->go.Open();
    Check(writer_state->done.Wait(5s), "writer task timed out");
    Check(writer_state->error.empty(), writer_state->error.c_str());

    reader_state->go.Open();
    Check(reader_state->done.Wait(5s), "reader task timed out");
    Check(reader_state->error.empty(), reader_state->error.c_str());

    Check(writer_state->comp_addr == reinterpret_cast<std::uintptr_t>(owner.get()), "writer component mismatch");
    Check(reader_state->comp_addr == writer_state->comp_addr, "both services must share one Redis component");
    Check(reader_state->cli_addr == writer_state->cli_addr, "both services must share one Redis client");

    auto client = Value(owner->Client(), "get Redis client for stats");
    const auto stats = client->Stats();
    Check(stats.connected && stats.connects_total == 1 && stats.commands_total == 10 && stats.commands_failed_total == 0,
          "shared client must show both callers' commands and only one connection");
    std::printf("redis commands=%llu connections=%llu shared-client=yes\n",
                static_cast<unsigned long long>(stats.commands_total), static_cast<unsigned long long>(stats.connects_total));

    Value(bbt_co_await app.CoStopObject(writer, fw::LifecycleOptions{}.SetDeadline(Clock::now() + 2s)), "stop writer");
    Value(bbt_co_await app.CoStopObject(reader, fw::LifecycleOptions{}.SetDeadline(Clock::now() + 2s)), "stop reader");
    Value(bbt_co_await app.CoUnbindComponent<fw::RedisNetResource>(writer, "cache"), "unbind writer");
    Value(bbt_co_await app.CoUnbindComponent<fw::RedisNetResource>(reader, "cache"), "unbind reader");
    Value(bbt_co_await app.CoUninstallComponent<fw::RedisNetResource>("cache"), "uninstall Redis");
    Check(owner->IsClosed(), "Redis must be closed after uninstall");
    const auto late = owner->Client();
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
                                         .SetAppLimits({64, 64, 64, 64})
                                         .SetNetworkLimits({64, 64, 16 * 1024, 64 * 1024, 3000ms})
                                         .SetLifecycleBudget(5s)
                                         .SetShutdownBudget(3s),
                                     "redis-component-probe");
        std::error_code error;
        const auto address = inf::net::Address::Ip("127.0.0.1", static_cast<std::uint16_t>(std::stoi(argv[1])), error);
        Check(!error, "invalid Redis address");
        Value(bbt_co_await app->CoInstallComponent<fw::RedisNetResource>("cache", fw::RedisNetResource::Options{}.SetAddress(address)),
              "install Redis");
        auto writer_state = std::make_shared<WorkState>();
        auto reader_state = std::make_shared<WorkState>();
        const auto service = fw::ServiceOptions{}.SetExecution(fw::ExecutionPolicy::Concurrent).SetMaxInflight(8);
        auto writer_opts = service;
        writer_opts.SetConfig(RedisConsumer<1>::Options{writer_state});
        auto reader_opts = service;
        reader_opts.SetConfig(RedisConsumer<2>::Options{reader_state});
        Value(bbt_co_await app->CoInstallService<RedisConsumer<1>>(writer_opts), "install Redis writer");
        Value(bbt_co_await app->CoInstallService<RedisConsumer<2>>(reader_opts), "install Redis reader");
        Value(bbt_co_await app->CoInstallService<PingService>(service), "install RPC service");
        auto writer = Value(app->FindService(RedisConsumer<1>::kServiceName), "find Redis writer");
        auto reader = Value(app->FindService(RedisConsumer<2>::kServiceName), "find Redis reader");
        Value(bbt_co_await app->CoBindComponent<fw::RedisNetResource>(writer, "cache"), "bind writer");
        Value(bbt_co_await app->CoBindComponent<fw::RedisNetResource>(reader, "cache"), "bind reader");
        Value(bbt_co_await app->CoStart(), "start app");
        bbt_co_await Exercise(*app, writer, reader, writer_state, reader_state);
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
