#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <memory>
#include <netinet/in.h>
#include <stdexcept>
#include <string>
#include <sys/socket.h>
#include <unistd.h>
#include <utility>
#include <bbt/coroutine/coroutine.hpp>
#include <bbt/framework/Framework.hpp>
#include <bbt/framework/MongoDbResource.hpp>

namespace fw = bbt::framework;
namespace mongo = bbt::infra::mongo;
using Clock = std::chrono::steady_clock;
using namespace std::chrono_literals;

namespace {
void Check(bool ok, const char* step) {
    if (!ok)
        throw std::runtime_error(step);
}

template <typename T>
T Take(fw::result<T> result, const char* step) {
    if (!result)
        throw std::runtime_error(std::string(step) + ": " + result.error().message);
    return std::move(result).value();
}

void RequireOk(fw::result<void> result, const char* step) {
    if (!result)
        throw std::runtime_error(std::string(step) + ": " + result.error().message);
}

template <typename T>
void RequireClosed(const fw::result<T>& result, const char* step) {
    Check(!result && result.error().code == fw::ErrorCode::Closed, step);
}

class Socket {
public:
    explicit Socket(int fd) : m_fd(fd) { Check(fd >= 0, "open loopback socket"); }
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

class MongoUser final : public fw::CoService<fw::MongoDbResource> {
public:
    static constexpr std::string_view kServiceName = "mongo.user";
    explicit MongoUser(fw::detail::ConstructKey key) : fw::CoService<fw::MongoDbResource>(key) {}

protected:
    ~MongoUser() noexcept override = default;
    friend class fw::detail::Registry;
};

std::uint16_t Listen(const Socket& listener) {
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    Check(::bind(listener.Get(), reinterpret_cast<const sockaddr*>(&address), sizeof(address)) == 0, "bind silent listener");
    Check(::listen(listener.Get(), 8) == 0, "listen on silent port");
    socklen_t length = sizeof(address);
    Check(::getsockname(listener.Get(), reinterpret_cast<sockaddr*>(&address), &length) == 0, "read silent listener port");
    return ntohs(address.sin_port);
}

std::atomic<int> g_creates{0};
std::atomic<int> g_shutdowns{0};
std::weak_ptr<mongo::MongoClient> g_original;
std::atomic<bool> g_identity_matches{true};
std::atomic<bool> g_driver_timeout{false};
std::atomic<bool> g_driver_reclaimed{false};

struct Operation {
    std::atomic<bool> done{false};
    bool closed = false;
};

template <typename Fn>
std::shared_ptr<Operation> Submit(Fn fn) {
    auto op = std::make_shared<Operation>();
    bbtco [op, fn = std::move(fn)]() mutable {
        try {
            auto invoke = std::move(fn);
            const auto result = bbt_co_await invoke();
            op->closed = !result && result.error().code == fw::ErrorCode::Closed;
        } catch (const std::exception& e) {
            std::fprintf(stderr, "Mongo worker operation threw: %s\n", e.what());
        }
        op->done.store(true);
    };
    return op;
}

bbt_co_async int VerifySlowStop() {
    Socket listener(::socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0));
    const auto port = Listen(listener);
    auto app = fw::CoApp::Create(fw::AppOptions{}.SetAppLimits({64, 64, 64, 64}).SetLifecycleBudget(3s).SetShutdownBudget(5s),
                                 "mongo-resource");
    mongo::MongoClientOptions config{};
    config.uri = "mongodb://127.0.0.1:" + std::to_string(port) +
                 "/?directConnection=true&serverSelectionTimeoutMS=800&socketTimeoutMS=800&connectTimeoutMS=800";
    config.worker_threads = 2;
    config.max_queue = 8;
    config.server_selection_timeout = 800ms;
    config.socket_timeout = 800ms;
    config.connect_timeout = 800ms;
    config.wait_queue_timeout = 800ms;
    RequireOk(bbt_co_await app->CoInstallComponent<fw::MongoDbResource>(
                  "docs", fw::MongoDbResource::Options{}.SetConfig(config).SetDatabase("qa").SetCollection("docs")),
              "install Mongo");
    RequireOk(bbt_co_await app->CoInstallService<MongoUser>(fw::ServiceOptions{}.SetMaxInflight(1)), "install Mongo user");
    RequireOk(bbt_co_await app->CoStart(), "start Mongo app");
    const auto user = Take(app->FindService(MongoUser::kServiceName), "find Mongo user");
    auto handle = Take(bbt_co_await app->CoBindComponent<fw::MongoDbResource>(user, "docs"), "bind Mongo");
    auto resource = handle.lock();
    Check(resource && !resource->IsClosed() && !resource->IsReclaimed(), "Mongo must be published and open");
    RequireOk(bbt_co_await app->CoUnbindComponent<fw::MongoDbResource>(user, "docs"), "unbind Mongo before stop");
    auto named_db = Take(resource->Database("named"), "named database");
    auto default_db = Take(resource->DefaultDatabase(), "default database");
    auto named_coll = Take(resource->Collection("named", "items"), "named collection");
    auto default_coll = Take(resource->DefaultCollection(), "default collection");
    const auto command = Take(mongo::Document::FromJson(R"({"ping":1})"), "build ping document");
    const auto filter = Take(mongo::Document::FromJson("{}"), "build empty filter");
    const bbt::infra::CallOptions call{Clock::now() + 4s};
    auto db_op = Submit([db = named_db, command, call] { return bbt_co_await db->RunCommand(command, call); });
    auto coll_op = Submit([coll = default_coll, filter, call] { return bbt_co_await coll->FindOne(filter, call); });

    /**
     * 读到真实 driver 握手字节且两项操作已被 worker 接纳后才启动关闭，不发任何回复。
     */
    bbtco_wait_for(listener.Get(), bbtco_emev_readable, 2000);
    Socket peer(::accept4(listener.Get(), nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC));
    bbtco_wait_for(peer.Get(), bbtco_emev_readable, 2000);
    char handshake{};
    Check(::recv(peer.Get(), &handshake, 1, MSG_DONTWAIT) == 1, "expected real Mongo handshake bytes");
    const auto observe_until = Clock::now() + 250ms;
    auto before = Take(resource->Stats(), "published client stats");
    while (before.inflight_ops != 2 && Clock::now() < observe_until) {
        bbtco_sleep(1);
        before = Take(resource->Stats(), "published client stats");
    }
    Check(before.submitted_total == 2 && before.inflight_ops == 2 && before.busy_workers == 2 &&
              !db_op->done && !coll_op->done,
          "both operations must still be active at the stop barrier");
    std::printf("Mongo driver sent handshake, active=%zu, workers=%zu\n", before.inflight_ops, before.busy_workers);

    const auto first_uninstall = bbt_co_await app->CoUninstallComponent<fw::MongoDbResource>(
        "docs", {}, fw::LifecycleOptions{}.SetDeadline(Clock::now() + 30ms));
    Check(!first_uninstall && first_uninstall.error().code == fw::ErrorCode::TimedOut,
          "AC5: short-deadline CoUninstallComponent must directly return TimedOut");
    Check(resource->IsClosed() && !resource->IsReclaimed(), "first stop must seal without reclaiming");
    {
        auto original = g_original.lock();
        Check(g_creates == 1 && original != nullptr, "original client lost at first stop");
        const auto closing = original->Stats();
        Check(!closing.running && !closing.closed && closing.submitted_total == 2 && closing.pending_reclaim_ops != 0,
              "original client must retain physical driver work");
        std::printf("first uninstall: TimedOut IsClosed=1 IsReclaimed=0 creates=%d pending=%zu\n",
                    g_creates.load(), closing.pending_reclaim_ops);
    }

    const auto first_stop = bbt_co_await app->CoStop(fw::LifecycleOptions{}.SetDeadline(Clock::now() + 30ms));
    RequireOk(first_stop, "CoStop reports incomplete via AppState::StopIncomplete");
    const auto failures = app->LifecycleFailures();
    const auto timeout = std::find_if(failures.begin(), failures.end(), [&](const auto& failure) {
        return failure.object_id == resource->Handle().Id() && failure.operation == "stop" && failure.code == fw::ErrorCode::TimedOut;
    });
    Check(app->State() == fw::AppState::StopIncomplete && !app->PendingCleanup().empty() && timeout != failures.end(),
          "first CoStop must record Mongo timeout and remain StopIncomplete");

    RequireClosed(resource->Database("late"), "new named DB must return Closed");
    RequireClosed(resource->DefaultDatabase(), "new default DB must return Closed");
    RequireClosed(resource->Collection("late", "items"), "new named collection must return Closed");
    RequireClosed(resource->DefaultCollection(), "new default collection must return Closed");
    RequireClosed(resource->Stats(), "public stats must be sealed");
    const bbt::infra::CallOptions late{Clock::now() + 100ms};
    RequireClosed(bbt_co_await named_db->RunCommand(command, late), "old named DB operation must return Closed");
    RequireClosed(bbt_co_await default_db->RunCommand(command, late), "old default DB operation must return Closed");
    RequireClosed(bbt_co_await named_coll->FindOne(filter, late), "old named collection operation must return Closed");
    RequireClosed(bbt_co_await default_coll->FindOne(filter, late), "old default collection operation must return Closed");
    while ((!db_op->done || !coll_op->done) && Clock::now() < late.deadline)
        bbtco_sleep(1);
    Check(db_op->done && coll_op->done && db_op->closed && coll_op->closed, "in-flight callers must settle as Closed");
    named_db.reset();
    default_db.reset();
    named_coll.reset();
    default_coll.reset();
    {
        auto original = g_original.lock();
        Check(original && original.use_count() == 2 && original->Stats().submitted_total == before.submitted_total,
              "late calls must not enqueue work; only the component may retain the client");
    }
    std::puts("new/old handles=Closed, no new work, client retained without handle owners");

    peer.Close();
    listener.Close();
    const auto retry_deadline = Clock::now() + 5s;
    RequireOk(bbt_co_await app->CoStop(fw::LifecycleOptions{}.SetDeadline(retry_deadline)), "resume Mongo stop");
    Check(app->State() == fw::AppState::Stopped && resource->IsClosed() && resource->IsReclaimed(), "retry must reach Stopped and reclaim Mongo");
    Check(g_creates == 1 && g_shutdowns == 3 && g_identity_matches && g_driver_timeout && g_driver_reclaimed,
          "expected one Create, three Shutdown calls on the same client, then real physical reclamation");
    Check(g_original.expired(), "reclaimed client still has an owner");
    std::puts("resumed: Stopped IsReclaimed=1 creates=1 same-client-shutdowns=3 workers=0 owner-released=1");
    return 0;
}
}

/**
 * 仅测试链接观测公开客户端入口：不注入错误、变更期限或持有额外 owner。
 */
#define REAL(symbol) REAL_IMPL(symbol)
#define REAL_IMPL(symbol) __real_##symbol
#define WRAP(symbol) WRAP_IMPL(symbol)
#define WRAP_IMPL(symbol) __wrap_##symbol

extern "C" fw::result<std::shared_ptr<mongo::MongoClient>> REAL(MONGO_CREATE)(mongo::MongoClientOptions);
extern "C" fw::result<std::shared_ptr<mongo::MongoClient>> WRAP(MONGO_CREATE)(mongo::MongoClientOptions options) {
    auto client = REAL(MONGO_CREATE)(std::move(options));
    if (g_creates.fetch_add(1) == 0 && client)
        g_original = client.value();
    return client;
}

extern "C" fw::result<void> REAL(MONGO_SHUTDOWN)(mongo::MongoClient*, bbt::co::Deadline, std::optional<fw::Error>);
extern "C" fw::result<void> WRAP(MONGO_SHUTDOWN)(mongo::MongoClient* self, bbt::co::Deadline deadline, std::optional<fw::Error> reason) {
    if (g_original.lock().get() != self)
        g_identity_matches = false;
    const int call = ++g_shutdowns;
    auto result = REAL(MONGO_SHUTDOWN)(self, deadline, std::move(reason));
    if (call == 1)
        g_driver_timeout = !result && result.error().code == fw::ErrorCode::TimedOut;
    if (call == 3 && result) {
        const auto stats = self->Stats();
        g_driver_reclaimed = stats.closed && stats.live_workers == 0 && stats.pending_reclaim_ops == 0;
    }
    return result;
}

bbt_co_async int VerifyFailedStartBlocksRetryUntilReclaimed() {
    g_creates.store(0);
    g_shutdowns.store(0);
    g_original.reset();
    g_identity_matches.store(true);

    auto app = fw::CoApp::Create(fw::AppOptions{}.SetAppLimits({64, 64, 64, 64}).SetLifecycleBudget(3s).SetShutdownBudget(5s),
                                 "mongo-failed-start-retry");
    mongo::MongoClientOptions config{};
    config.uri = "mongodb://127.0.0.1:27017/?directConnection=true";
    config.worker_threads = 1;
    config.max_queue = 4;
    config.server_selection_timeout = 300ms;
    config.connect_timeout = 300ms;
    config.socket_timeout = 300ms;
    config.wait_queue_timeout = 300ms;

    /**
     * 含 NUL 的库名使 OnStart 在 MongoClient::Create + Start 之后、GetDatabase 失败并进入 Closing。
     */
    const std::string bad_db("bad\0db", 6);
    RequireOk(bbt_co_await app->CoInstallComponent<fw::MongoDbResource>(
                  "bad_docs", fw::MongoDbResource::Options{}.SetConfig(config).SetDatabase(bad_db)),
              "install failing Mongo");
    const auto handle = Take(app->FindComponent<fw::MongoDbResource>("bad_docs"), "find failing Mongo");
    const auto first_start = bbt_co_await app->CoStart();
    Check(!first_start && first_start.error().code == fw::ErrorCode::InvalidArgument,
          "OnStart must fail at invalid database name after creating client");
    Check(g_creates.load() == 1, "first failed start must create exactly one client");

    /* P1-02：旧客户端尚未完成回收前，重试启动必须被拒绝，不得新建第二代客户端覆盖旧 owner。 */
    const auto retry_start = bbt_co_await app->CoStartObject(handle);
    Check(!retry_start && retry_start.error().code == fw::ErrorCode::Overloaded,
          "retry start while previous failed client is still Closing must return Overloaded");
    Check(g_creates.load() == 1, "rejected retry must not construct a second MongoClient");

    RequireOk(bbt_co_await app->CoStop(fw::LifecycleOptions{}.SetDeadline(Clock::now() + 5s)),
              "stop app to reclaim failed Mongo client");
    Check(app->State() == fw::AppState::Stopped, "app must reach Stopped after reclaiming failed Mongo");
    Check(g_shutdowns.load() == 1 && g_identity_matches.load() && g_original.expired(),
          "CoStop must reclaim the exact failed client without leaking");
    std::puts("failed-start-retry: rejected with Overloaded, creates=1, reclaimed cleanly");
    return 0;
}

bbt_co_async int bbtco_main() {
    try {
        if (const int rc = bbt_co_await VerifySlowStop(); rc != 0)
            return rc;
        return bbt_co_await VerifyFailedStartBlocksRetryUntilReclaimed();
    } catch (const std::exception& e) {
        std::fprintf(stderr, "Mongo component probe: %s\n", e.what());
        return 1;
    }
}

BBTCO_MAIN_WITH_OPTIONS(([] {
    bbt::co::RuntimeOptions runtime;
    runtime.default_stack = bbt::co::StackRequest{256 * 1024, true};
    return runtime;
}()))
