/**
 * examples/dual_service/storage_main.cc — svc_a：存储服务进程。
 *
 * 业务形态：单进程托管一个 Concurrent 服务 "storage"，真实后端经
 * CoApp::CoInstallComponent 装配为 RedisNetResource（"cache"）和
 * MongoDbResource（"docs"），handler 经 GetComponent + Borrow 取用。
 * Redis 与 RPC 共用 App 宿主网络；网络就绪后显式启动服务，Redis Connect
 * 失败时不发布服务。Redis 只接受数值 IPv4/IPv6，两端地址均由 CLI 传入。
 *
 * 方法表：
 * put(key, value)   写 Redis SET + Mongo 更新或插入；空 key → InvalidArgument。
 * get(key)          先查 Redis，miss 回退 Mongo；都未命中 → 业务错误
 * NotFound（非传输错误）。
 * del(key)          Redis DEL + Mongo DeleteOne；命中回 int32 1。
 * sleep_ms(ms)      挂起至多 ms 毫秒（等待一个永不完成的信号，deadline
 * 取自入站上下文——调用方预算到期时如实 TimedOut）。
 *
 * 资源预算：put/get/del 的 Redis/Mongo 出站 deadline 取本请求入站上下文
 * deadline（入站已按 min(传输硬看门, now+budget) 收敛），不使用无限
 * deadline——调用方预算耗尽时后端调用随之受限，不悬挂在无界等待上。
 *
 * 优雅关闭：SIGINT/SIGTERM → watcher 协程调用 RequestShutdown → 主协程
 * CoWaitShutdownRequest 返回后 CoStop。退出码 0 = 已收口，2 = 安装/启动
 * 失败，4 = App 创建或收口失败，64 = 用法错误。
 */

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <string>
#include <system_error>
#include <vector>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/coroutine/sync/CoWaiter.hpp>
#include <bbt/coroutine/syntax/Async.hpp>

#include <bbt/infra/mongo/Types.hpp>
#include <bbt/infra/net/Address.hpp>

#include <bbt/framework/Framework.hpp>
#include <bbt/framework/CoApp.hpp>
#include <bbt/framework/HostRuntime.hpp>
#include <bbt/framework/MongoDbResource.hpp>
#include <bbt/framework/RedisNetResource.hpp>

#include "SignalShutdown.hpp"

namespace fw = bbt::framework;
namespace co = bbt::co;
namespace inf = bbt::infra;

namespace {

fw::CoRpcResp ArgErr(const char* what) {
    return fw::CoRpcResp::Error(
        fw::MakeError(fw::ErrorCode::InvalidArgument, what));
}

/**
 * 缺资源统一错误：声明式绑定在 CoInstallService 期已展开，缺失即框架
 * invariant 被破坏，如实透出绑定/借用侧的原错误，不降级为泛化错误。
 */
fw::CoRpcResp ResErr(const fw::Error& err) {
    return fw::CoRpcResp::Error(err);
}

/**
 * Mongo 值文档：把 string value 编进 {_id:key, v:value} 的最小 BSON。
 * Document 是 owning bytes；只编码本服务用的 string 元素。
 */
void BsonPutI32(std::vector<std::uint8_t>& b, std::int32_t v) {
    b.push_back(static_cast<std::uint8_t>(v & 0xFF));
    b.push_back(static_cast<std::uint8_t>((v >> 8) & 0xFF));
    b.push_back(static_cast<std::uint8_t>((v >> 16) & 0xFF));
    b.push_back(static_cast<std::uint8_t>((v >> 24) & 0xFF));
}
void BsonPutCStr(std::vector<std::uint8_t>& b, std::string_view s) {
    for (char c : s)
        b.push_back(static_cast<std::uint8_t>(c));
    b.push_back(0x00);
}
void BsonElemString(std::vector<std::uint8_t>& b,
                    std::string_view key, std::string_view val) {
    /**
     * type: string
     */
    b.push_back(0x02);
    BsonPutCStr(b, key);
    BsonPutI32(b, static_cast<std::int32_t>(val.size() + 1));
    BsonPutCStr(b, val);
}
inf::mongo::Document DocKey(std::string_view key) {
    std::vector<std::uint8_t> body;
    BsonElemString(body, "_id", key);
    std::vector<std::uint8_t> bytes;
    const std::int32_t total =
        static_cast<std::int32_t>(body.size() + 5);
    bytes.reserve(static_cast<std::size_t>(total));
    BsonPutI32(bytes, total);
    bytes.insert(bytes.end(), body.begin(), body.end());
    bytes.push_back(0x00);
    return inf::mongo::Document{std::move(bytes)};
}

/**
 * update 文档：{$set:{v:value}}。
 */
inf::mongo::Document DocSet(std::string_view val) {
    std::vector<std::uint8_t> inner;
    BsonElemString(inner, "v", val);
    std::vector<std::uint8_t> body;
    /**
     * $set 是嵌入文档元素（type 0x03）。
     */
    body.push_back(0x03);
    BsonPutCStr(body, "$set");
    BsonPutI32(body, static_cast<std::int32_t>(inner.size() + 5));
    body.insert(body.end(), inner.begin(), inner.end());
    body.push_back(0x00);
    std::vector<std::uint8_t> bytes;
    const std::int32_t total =
        static_cast<std::int32_t>(body.size() + 5);
    bytes.reserve(static_cast<std::size_t>(total));
    BsonPutI32(bytes, total);
    bytes.insert(bytes.end(), body.begin(), body.end());
    bytes.push_back(0x00);
    return inf::mongo::Document{std::move(bytes)};
}

inf::mongo::Document DocValue(std::string_view key, std::string_view val) {
    std::vector<std::uint8_t> body;
    BsonElemString(body, "_id", key);
    BsonElemString(body, "v", val);
    std::vector<std::uint8_t> bytes;
    BsonPutI32(bytes, static_cast<std::int32_t>(body.size() + 5));
    bytes.insert(bytes.end(), body.begin(), body.end());
    bytes.push_back(0x00);
    return inf::mongo::Document{std::move(bytes)};
}

/* Redis 建连有独立预算；外层服务启动仍受生命周期期限约束。 */
constexpr auto kRedisConnectBudget = std::chrono::milliseconds{5000};

/**
 * 资源调用统一取入站预算：Redis/Mongo 出站不得用无限 deadline——本请求从
 * wire 继承来的 deadline（上游已按 min(传输硬看门, now+budget) 收敛）就是
 * 后端调用的上限；无受管请求上下文即如实失败，不退化为无限等待。
 */
class StorageSvc final
    : public fw::CoService<fw::RedisNetResource, fw::MongoDbResource> {
public:
    static constexpr std::string_view kServiceName = "storage";

    explicit StorageSvc(fw::detail::ConstructKey key)
        : fw::CoService<fw::RedisNetResource, fw::MongoDbResource>(key) {}

    /**
     * 服务启动：此时声明绑定的组件已 Running，借 "cache" 显式 Connect
     * ——只有建连成功本服务才算启动；失败原错误透出（组件随启动失败
     * 回退收口，不留半装配句柄）。
     */
    bbt_co_async fw::result<void> OnStart() override {
        auto h = GetComponent<fw::RedisNetResource>("cache");
        if (!h)
            return fw::result<void>::err(std::move(h.error()));
        auto b = h.value().Borrow();
        if (!b)
            return fw::result<void>::err(std::move(b.error()));
        const inf::CallOptions o{
            std::chrono::steady_clock::now() + kRedisConnectBudget};
        auto connected = bbt_co_await b.value().Get().WithClient(
            [&](auto& cli) { return bbt_co_await cli.Connect(o); });
        if (!connected)
            return fw::result<void>::err(std::move(connected.error()));
        return fw::result<void>::ok();
    }

    fw::result<inf::CallOptions> ResourceBudget() {
        auto ctx = fw::CurrentRequestContext();
        if (!ctx)
            return fw::result<inf::CallOptions>::err(fw::MakeError(
                fw::ErrorCode::InvalidContext,
                "storage: no managed request context for resource budget"));
        inf::CallOptions o;
        o.deadline = ctx.value()->deadline;
        return fw::result<inf::CallOptions>::ok(o);
    }

    fw::CoRpcResp Put(fw::CoRpcReq req) {
        auto args = req.Parse<std::string, std::string>();
        if (!args)
            return fw::CoRpcResp::Error(args.error());
        auto& [key, value] = args.value();
        if (key.empty())
            return ArgErr("storage.put: empty key");
        auto cache = GetComponent<fw::RedisNetResource>("cache");
        if (!cache)
            return ResErr(cache.error());
        auto cache_b = cache.value().Borrow();
        if (!cache_b)
            return ResErr(cache_b.error());
        auto docs = GetComponent<fw::MongoDbResource>("docs");
        if (!docs)
            return ResErr(docs.error());
        auto docs_b = docs.value().Borrow();
        if (!docs_b)
            return ResErr(docs_b.error());
        auto budget = ResourceBudget();
        if (!budget)
            return fw::CoRpcResp::Error(budget.error());
        const inf::CallOptions& o = budget.value();

        /**
         * 真实双写：Redis SET 与 Mongo 写入都确认才回复成功；两者不具备原子性。
         */
        if (auto r = bbt_co_await cache_b.value().Get().WithClient(
                [&](auto& cli) { return bbt_co_await cli.Set(key, value, o); });
            !r)
            return fw::CoRpcResp::Error(r.error());
        auto coll = docs_b.value().Get().DefaultCollection();
        if (!coll)
            return fw::CoRpcResp::Error(coll.error());
        auto changed = bbt_co_await coll.value()->UpdateOne(DocKey(key), DocSet(value), o);
        if (!changed)
            return fw::CoRpcResp::Error(changed.error());
        if (!changed.value().acknowledged || !changed.value().matched_count.has_value())
            return fw::CoRpcResp::Error(fw::MakeError(fw::ErrorCode::OutcomeUnknown, "storage.put: mongo match count unknown"));
        if (*changed.value().matched_count == 0) {
            auto inserted = bbt_co_await coll.value()->InsertOne(DocValue(key, value), o);
            if (!inserted)
                return fw::CoRpcResp::Error(inserted.error());
            if (!inserted.value().acknowledged)
                return fw::CoRpcResp::Error(fw::MakeError(fw::ErrorCode::OutcomeUnknown, "storage.put: mongo insert unacknowledged"));
        }
        std::printf("[svc_a] put key=%s (redis+mongo)\n", key.c_str());
        return fw::CoRpcResp::From(value);
    }

    fw::CoRpcResp Get(fw::CoRpcReq req) {
        auto args = req.Parse<std::string>();
        if (!args)
            return fw::CoRpcResp::Error(args.error());
        if (args.value().empty())
            return ArgErr("storage.get: empty key");
        auto cache = GetComponent<fw::RedisNetResource>("cache");
        if (!cache)
            return ResErr(cache.error());
        auto cache_b = cache.value().Borrow();
        if (!cache_b)
            return ResErr(cache_b.error());
        auto docs = GetComponent<fw::MongoDbResource>("docs");
        if (!docs)
            return ResErr(docs.error());
        auto docs_b = docs.value().Borrow();
        if (!docs_b)
            return ResErr(docs_b.error());
        auto budget = ResourceBudget();
        if (!budget)
            return fw::CoRpcResp::Error(budget.error());
        const inf::CallOptions& o = budget.value();
        /**
         * 真实读路径：Redis GET 命中即回；miss 回退 Mongo FindOne。
         */
        auto hit = bbt_co_await cache_b.value().Get().WithClient(
            [&](auto& cli) { return bbt_co_await cli.Get(args.value(), o); });
        if (!hit)
            return fw::CoRpcResp::Error(hit.error());
        if (hit.value().has_value())
            return fw::CoRpcResp::From(hit.value().value());
        auto coll = docs_b.value().Get().DefaultCollection();
        if (!coll)
            return fw::CoRpcResp::Error(coll.error());
        auto doc = bbt_co_await coll.value()->FindOne(DocKey(args.value()), o);
        if (!doc)
            return fw::CoRpcResp::Error(doc.error());
        if (doc.value().has_value()) {
            /**
             * 命中 Mongo 即算命中（值本体在文档字节里，示例只证真实往返）。
             */
            return fw::CoRpcResp::From(
                std::string{"mongo-hit:"} + args.value());
        }
        /**
         * 两端都未命中：业务错误 NotFound，不是传输失败。
         */
        return fw::CoRpcResp::Error(fw::MakeError(
            fw::ErrorCode::NotFound,
            "storage.get: key '" + args.value() + "' not found"));
    }

    fw::CoRpcResp Del(fw::CoRpcReq req) {
        auto args = req.Parse<std::string>();
        if (!args)
            return fw::CoRpcResp::Error(args.error());
        auto cache = GetComponent<fw::RedisNetResource>("cache");
        if (!cache)
            return ResErr(cache.error());
        auto cache_b = cache.value().Borrow();
        if (!cache_b)
            return ResErr(cache_b.error());
        auto docs = GetComponent<fw::MongoDbResource>("docs");
        if (!docs)
            return ResErr(docs.error());
        auto docs_b = docs.value().Borrow();
        if (!docs_b)
            return ResErr(docs_b.error());
        auto budget = ResourceBudget();
        if (!budget)
            return fw::CoRpcResp::Error(budget.error());
        const inf::CallOptions& o = budget.value();
        auto rn = bbt_co_await cache_b.value().Get().WithClient(
            [&](auto& cli) { return bbt_co_await cli.Delete({args.value()}, o); });
        if (!rn)
            return fw::CoRpcResp::Error(rn.error());
        auto coll = docs_b.value().Get().DefaultCollection();
        if (!coll)
            return fw::CoRpcResp::Error(coll.error());
        auto mn = bbt_co_await coll.value()->DeleteOne(DocKey(args.value()), o);
        if (!mn)
            return fw::CoRpcResp::Error(mn.error());
        if (!mn.value().acknowledged || !mn.value().deleted_count.has_value())
            return fw::CoRpcResp::Error(fw::MakeError(fw::ErrorCode::OutcomeUnknown, "storage.del: mongo delete count unknown"));
        const bool removed = rn.value() > 0 || *mn.value().deleted_count > 0;
        return fw::CoRpcResp::From(static_cast<std::int32_t>(removed ? 1 : 0));
    }

    fw::CoRpcResp SleepMs(fw::CoRpcReq req) {
        auto args = req.Parse<std::int32_t>();
        if (!args)
            return fw::CoRpcResp::Error(args.error());
        if (args.value() < 0)
            return ArgErr("storage.sleep_ms: negative ms");
        auto ctx = fw::CurrentRequestContext();
        if (!ctx)
            return fw::CoRpcResp::Error(ctx.error());
        /**
         * 在永不通知的 CoWaiter 上带预算等待：等价于协作式 sleep，入站
         * deadline 到期以 TimedOut 如实返回，协程级 RequestCancel 到达则
         * 返回 Cancelled（deadline 取入站预算，本示例不另叠 ms 上限）。
         */
        auto gate = co::sync::CoWaiter::Create();
        co::WaitOptions wo;
        wo.deadline = ctx.value()->deadline;
        const auto st = gate->Wait(wo);
        if (st != co::WaitStatus::Completed)
            return fw::CoRpcResp::Error(fw::MakeError(
                st == co::WaitStatus::TimedOut
                    ? fw::ErrorCode::TimedOut
                    : fw::ErrorCode::Cancelled,
                "storage.sleep_ms: interrupted"));
        return fw::CoRpcResp::From(args.value());
    }

    static constexpr auto kRpcMethods = fw::RpcMethods(
        fw::Method<&StorageSvc::Put>("put"),
        fw::Method<&StorageSvc::Get>("get"),
        fw::Method<&StorageSvc::Del>("del"),
        fw::Method<&StorageSvc::SleepMs>("sleep_ms"));

protected:
    ~StorageSvc() noexcept override = default;

private:
    friend class bbt::framework::detail::Registry;
};

/**
 * 十进制端口解析：只接受 1..65535 的数字串。刻意不走 std::stoi——异常未捕获
 * 会让进程 terminate，而非法端口是普通用法错误，应给诊断后正常退出。
 */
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
    if (value == 0)
        return false;
    *out = static_cast<std::uint16_t>(value);
    return true;
}

/**
 * "host:port" → (host, port)；port 段缺失/非法 → port=0（调用方据此给诊断退出，
 * infra 的 net::Address::Ip 仍是同一个 0/非法值的后端兜底）。不静默猜测、
 * 不抛异常。
 */
std::pair<std::string, std::uint16_t> SplitAddr(const std::string& addr) {
    const auto pos = addr.rfind(':');
    if (pos == std::string::npos)
        return {addr, 0};
    std::uint16_t port = 0;
    if (!ParsePort(addr.c_str() + pos + 1, &port))
        return {addr.substr(0, pos), 0};
    return {addr.substr(0, pos), port};
}

}

void setup_runtime() {
    g_bbt_coroutine_config->m_cfg_static_thread_num = 4;
    g_bbt_coroutine_config->m_cfg_stack_size = 64 * 1024;
}

int bbtco_main(int argc, char* argv[]) {
    if (argc != 4) {
        std::fprintf(stderr,
                     "usage: svc_a <listen_port> <redis_addr host:port> <mongo_uri>\n");
        /**
         * EX_USAGE
         */
        return 64;
    }
    std::uint16_t port = 0;
    if (!ParsePort(argv[1], &port)) {
        std::fprintf(stderr,
                     "[svc_a] FATAL: 非法 listen_port \"%s\"（需要 1..65535 的十进制端口）\n",
                     argv[1]);
        /**
         * EX_USAGE
         */
        return 64;
    }
    const auto [rhost, rport] = SplitAddr(argv[2]);
    if (rhost.empty() || rport == 0) {
        std::fprintf(stderr,
                     "[svc_a] FATAL: 非法 redis_addr \"%s\"（需要 host:port，端口 1..65535）\n",
                     argv[2]);
        /**
         * EX_USAGE
         */
        return 64;
    }
    const std::string mongo_uri = argv[3];

    /**
     * Redis 地址只接受数值 IPv4/IPv6：host:port 注入若含主机名/非法段在
     * 装配前如实退出（EX_USAGE），不静默猜测。
     */
    std::error_code raddr_ec;
    auto redis_address = inf::net::Address::Ip(rhost, rport, raddr_ec);
    if (raddr_ec || !redis_address.Valid()) {
        std::fprintf(stderr,
                     "[svc_a] FATAL: 非法 redis_addr \"%s\"（新入口只接受数值 "
                     "IPv4/IPv6: %s）\n",
                     argv[2], raddr_ec.message().c_str());
        /**
         * EX_USAGE
         */
        return 64;
    }

    /*
     * Mongo：新 owner/句柄入口——MongoClientOptions 只携带连接预算，
     * database/collection 目标值由 MongoDbResource::Options 绑定为集合
     * 句柄（组件 OnStart 创建并启动客户端，随后取得集合）。
     */
    inf::mongo::MongoClientOptions mcfg;
    mcfg.uri = mongo_uri;
    mcfg.worker_threads = 2;
    mcfg.max_queue = 256;
    mcfg.server_selection_timeout = std::chrono::milliseconds{5000};
    mcfg.connect_timeout = std::chrono::milliseconds{5000};
    mcfg.socket_timeout = std::chrono::milliseconds{5000};
    mcfg.wait_queue_timeout = std::chrono::milliseconds{5000};

    dual_service::InstallSignals();

    fw::AppLimits limits;
    limits.max_objects = 128;
    limits.max_bindings = 128;
    limits.max_observers = 64;
    auto options = fw::AppOptions{}
                       .SetAppLimits(limits)
                       .SetNetworkLimits(inf::NetworkLimits{
                           /*max_connections*/ 128,
                           /*max_inflight*/ 64,
                           /*max_header_bytes*/ 16384,
                           /*max_body_bytes*/ 65536,
                           /*incoming_timeout*/ std::chrono::milliseconds{30000}})
                       .Listen("127.0.0.1:" + std::to_string(port))
                       .SetLocalIdentity("dual-storage")
                       .SetShutdownBudget(std::chrono::milliseconds{2000})
                       .SetLifecycleBudget(std::chrono::milliseconds{30000});

    auto app = fw::CoApp::Create(std::move(options), "dual-storage");
    if (!app) {
        std::fprintf(stderr, "[svc_a] CoApp::Create failed\n");
        return 4;
    }
    const int rc = [&]() bbt_co_async {
        auto cache = bbt_co_await app->CoInstallComponent<fw::RedisNetResource>(
            "cache", fw::RedisNetResource::Options{}.SetAddress(redis_address));
        if (!cache) {
            std::fprintf(stderr, "[svc_a] CoInstallComponent(cache) failed: %s\n", cache.error().message.c_str());
            return 2;
        }
        auto docs = bbt_co_await app->CoInstallComponent<fw::MongoDbResource>(
            "docs", fw::MongoDbResource::Options{}
                        .SetConfig(mcfg)
                        .SetDatabase("bbt_dual_service")
                        .SetCollection("kv"));
        if (!docs) {
            std::fprintf(stderr, "[svc_a] CoInstallComponent(docs) failed: %s\n", docs.error().message.c_str());
            return 2;
        }
        const auto startup = fw::LifecycleOptions{}.SetDeadline(
            std::chrono::steady_clock::now() + std::chrono::seconds{30});
        auto started = bbt_co_await app->CoStart(startup);
        if (!started) {
            std::fprintf(stderr, "[svc_a] CoStart failed: %s\n", started.error().message.c_str());
            return 2;
        }

        /**
         * Redis 的拨号源在 CoStart 完成后才可用；服务 OnStart 仍须建连成功才发布。
         */
        auto installed = bbt_co_await app->CoInstallService<StorageSvc>(
            fw::ServiceOptions{}.SetExecution(fw::ExecutionPolicy::Concurrent).SetMaxInflight(64).BindComponent<fw::RedisNetResource>("cache").BindComponent<fw::MongoDbResource>("docs"));
        if (!installed) {
            std::fprintf(stderr, "[svc_a] CoInstallService failed: %s\n", installed.error().message.c_str());
            return 2;
        }
        auto service = app->FindService(StorageSvc::kServiceName);
        auto activated = service ? bbt_co_await app->CoStartObject(service.value(), startup)
                                 : fw::result<void>::err(std::move(service.error()));
        if (!activated) {
            std::fprintf(stderr, "[svc_a] storage start failed: %s\n", activated.error().message.c_str());
            return 2;
        }
        std::printf("[svc_a] storage service on %s (redis=%s:%u)\n",
                    app->BoundEndpoint().c_str(), rhost.c_str(), static_cast<unsigned>(rport));
        std::fflush(stdout);
        return bbt_co_await dual_service::CoWaitForSignalShutdown(app) ? 0 : 4;
    }();
    const auto stopped = bbt_co_await app->CoStop(fw::LifecycleOptions{}.SetDeadline(
        std::chrono::steady_clock::now() + std::chrono::seconds{5}));
    for (const auto& f : app->LifecycleFailures())
        std::fprintf(stderr, "[svc_a] lifecycle_failure: %s\n", f.message.c_str());
    const int exit_code = rc != 0 || (stopped && app->State() == fw::AppState::Stopped) ? rc : 4;
    std::printf("[svc_a] exit rc=%d\n", exit_code);
    std::fflush(stdout);
    return exit_code;
}

BBT_FRAMEWORK_MAIN_WITH_SETUP_AND_ARGS()
