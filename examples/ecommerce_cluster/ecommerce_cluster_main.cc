/**
 * 电商集群示例入口：按 argv 装配 gateway/order/catalog/settlement 角色。
 *
 * 四个角色是独立的真实进程（各自 CoApp、各自监听动态 loopback 端口）：
 * gateway    对外入口：只装配 GatewayService；动态发现 OrderService；
 * order      装配 OrderService；动态发现 CatalogService；把自己注册为 OrderService；
 * catalog    装配 CatalogService；把自己注册为 CatalogService；
 * settlement 装配独立结算服务；仅存储模式启用并拥有账单资源。
 *
 * 业务只给逻辑服务名，目标地址由宿主路由门从 DynamicRouteTable 解析；
 * 进程里没有任何实例地址注入（没有静态路由）。
 *
 * 宿主入口统一走 BBT_FRAMEWORK_MAIN_WITH_SETUP_AND_ARGS()：先安装资源组件并
 * CoStart 发布单一共享网络引擎，ConsulDiscoveryResource 借用同一共享网络源拉取
 * 首个权威快照并启动 watch，再在共享 Engine 已 Running 后安装并 CoStartObject
 * 角色服务（确保存储模式 Redis 建连发生在 Engine Running 之后并增量发布方法表），
 * 最后完成自注册与 event=ready 发布；stdin EOF 触发注销与 CoStop 收口，由标准宿主
 * 负责物理回收共享 Engine。
 */

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <exception>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include <unistd.h>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/coroutine/detail/GlobalConfig.hpp>

#include <bbt/framework/CoApp.hpp>
#include <bbt/framework/DynamicRouteTable.hpp>
#include <bbt/framework/ExecutionPolicy.hpp>
#include <bbt/framework/HostRuntime.hpp>

#include "../FixtureStdin.hpp"
#include "discovery.hpp"
#include "services/catalog/catalog_service.hpp"
#include "services/common/node_identity.hpp"
#include "services/common/storage.hpp"
#include "services/gateway/gateway_service.hpp"
#include "services/order/order_service.hpp"
#include "services/settlement/settlement_service.hpp"
#ifdef EC_STORAGE_AVAILABLE
#include <bbt/framework/MongoDbResource.hpp>
#include <bbt/framework/RedisNetResource.hpp>
#include <bbt/infra/mongo/Types.hpp>
#include <bbt/infra/net/Address.hpp>
#endif

using namespace bbt::framework;

namespace {

using ecommerce::ConsulDiscoveryComponent;
using ecommerce::ConsulDiscoveryResource;

constexpr const char* kUsage =
    "usage: ecommerce_cluster <gateway|order|catalog|settlement> --consul <http://127.0.0.1:PORT>\n"
    "  [--instance-id <id>] [--storage --redis host:port --mongo URI --database name --key-prefix prefix]\n";

struct Args {
    std::string mode;
    std::string consul;
    std::string instance_id;
    bool storage{false};
    std::string redis;
    std::string mongo;
    std::string database;
    std::string key_prefix;
};

bool ParseArgs(int argc, char* argv[], Args* out) {
    if (argc < 2)
        return false;
    out->mode = argv[1];
    for (int i = 2; i < argc; ++i) {
        const std::string arg = argv[i];
        if (arg == "--consul" && i + 1 < argc) {
            out->consul = argv[++i];
        } else if (arg == "--instance-id" && i + 1 < argc) {
            out->instance_id = argv[++i];
        } else if (arg == "--storage") {
            out->storage = true;
        } else if (arg == "--redis" && i + 1 < argc) {
            out->redis = argv[++i];
        } else if (arg == "--mongo" && i + 1 < argc) {
            out->mongo = argv[++i];
        } else if (arg == "--database" && i + 1 < argc) {
            out->database = argv[++i];
        } else if (arg == "--key-prefix" && i + 1 < argc) {
            out->key_prefix = argv[++i];
        } else {
            return false;
        }
    }
    if (out->consul.empty())
        return false;
    return out->mode == "gateway" || out->mode == "order" ||
           out->mode == "catalog" || (out->mode == "settlement" && out->storage);
}

void Journal(const std::string& line) {
    std::printf("%s\n", line.c_str());
    std::fflush(stdout);
}

ServiceOptions ConcurrentOptions() {
    return ServiceOptions{}
        .SetExecution(ExecutionPolicy::Concurrent)
        .SetMaxInflight(64);
}

/**
 * "host:port" 的端口段解析：只接受 1..65535 的数字串，不抛异常。返回 0 表示非法。
 */
std::uint16_t ParseEndpointPort(const std::string& endpoint) {
    const auto colon = endpoint.rfind(':');
    if (colon == std::string::npos)
        return 0;
    const std::string port_text = endpoint.substr(colon + 1);
    if (port_text.empty())
        return 0;
    unsigned long value = 0;
    for (const char c : port_text) {
        if (c < '0' || c > '9')
            return 0;
        value = value * 10 + static_cast<unsigned long>(c - '0');
        if (value > 65535)
            return 0;
    }
    return static_cast<std::uint16_t>(value);
}

}

/**
 * handler 内做 protobuf 编解码 + 出站调用，协程栈在调度器启动前设为 512KB。
 */
void setup_runtime() {
    g_bbt_coroutine_config->m_cfg_stack_size = 512 * 1024;
}

int bbtco_main(int argc, char* argv[]) {
    Args args;
    if (!ParseArgs(argc, argv, &args)) {
        std::fputs(kUsage, stderr);
        return 90;
    }

    if (args.storage) {
#ifndef EC_STORAGE_AVAILABLE
        std::fputs("storage dependencies unavailable\n", stderr);
        return 65;
#else
        if (args.database.empty() || args.key_prefix.empty() || args.mongo.empty() || args.redis.empty()) {
            std::fputs("storage requires --redis host:port --mongo URI --database name --key-prefix prefix\n", stderr);
            return 65;
        }
#endif
    }

    ecommerce::Storage().enabled = args.storage;
    ecommerce::Storage().key_prefix = args.key_prefix;
    const std::string pid = std::to_string(::getpid());
    const std::string service =
        args.mode == "gateway"
            ? std::string(ecommerce::kGatewayService)
        : args.mode == "order"      ? std::string(ecommerce::kOrderService)
        : args.mode == "settlement" ? std::string(ecommerce::kSettlementService)
                                    : std::string(ecommerce::kCatalogService);
    ecommerce::MutableNodeInfo().instance_id =
        args.instance_id.empty()
            ? ecommerce::MakeInstanceId(service)
            : args.instance_id;
    ecommerce::MutableNodeInfo().process_id = pid;

    /**
     * gateway 发现 order；order 发现 catalog；存储模式两者还发现 settlement。
     * catalog 和 settlement 为链路末端，仅登记自己。
     */
    std::vector<std::string> watches;
    std::string register_as;
    if (args.mode == "gateway") {
        watches.emplace_back(ecommerce::kOrderService);
        if (args.storage)
            watches.emplace_back(ecommerce::kSettlementService);
    } else if (args.mode == "order") {
        watches.emplace_back(ecommerce::kCatalogService);
        if (args.storage)
            watches.emplace_back(ecommerce::kSettlementService);
        register_as = std::string(ecommerce::kOrderService);
    } else {
        register_as = args.mode == "settlement" ? std::string(ecommerce::kSettlementService)
                                                : std::string(ecommerce::kCatalogService);
    }

#ifdef EC_STORAGE_AVAILABLE
    /**
     * Redis 只接受数值 IPv4/IPv6（net::Address::Ip 不解析主机名）。
     */
    std::optional<bbt::infra::net::Address> redis_address;
    if (args.storage && args.mode == "catalog") {
        const auto colon = args.redis.rfind(':');
        if (colon == std::string::npos)
            return 65;
        unsigned long port = 0;
        std::size_t consumed = 0;
        const auto port_text = args.redis.substr(colon + 1);
        try {
            port = std::stoul(port_text, &consumed);
        } catch (const std::exception&) {
            return 65;
        }
        if (consumed != port_text.size() || port == 0 || port > 65535)
            return 65;
        std::error_code address_error;
        auto address = bbt::infra::net::Address::Ip(
            args.redis.substr(0, colon), static_cast<std::uint16_t>(port), address_error);
        if (address_error || !address.Valid())
            return 65;
        redis_address = std::move(address);
    }
    bbt::infra::mongo::MongoClientOptions mongo_config;
    std::string mongo_collection;
    if (args.storage && (args.mode == "order" || args.mode == "settlement")) {
        mongo_collection = args.mode == "order" ? "orders" : "bills";
        mongo_config.uri = args.mongo;
        mongo_config.worker_threads = 2;
        mongo_config.max_queue = 64;
        mongo_config.server_selection_timeout = std::chrono::milliseconds{2000};
        mongo_config.connect_timeout = std::chrono::milliseconds{2000};
        mongo_config.socket_timeout = std::chrono::milliseconds{2000};
        mongo_config.wait_queue_timeout = std::chrono::milliseconds{2000};
    }
#endif

    auto table = std::make_shared<DynamicRouteTable>();
    ConsulDiscoveryComponent::Options discovery_options;
    discovery_options.agent_url = args.consul;
    discovery_options.watch_services = watches;
    discovery_options.request_timeout = std::chrono::milliseconds{3000};
    discovery_options.query_wait = std::chrono::milliseconds{2000};

    auto created_discovery = ConsulDiscoveryComponent::Create(std::move(discovery_options), table);
    if (!created_discovery) {
        std::fprintf(stderr, "consul-discovery create failed: %s\n",
                     created_discovery.error().message.c_str());
        return 4;
    }
    auto discovery = std::move(created_discovery).value();

    AppLimits limits;
    limits.max_objects = 64;
    limits.max_bindings = 64;
    limits.max_observers = 64;
    auto options = AppOptions{}
                       .SetAppLimits(limits)
                       .SetNetworkLimits(bbt::infra::NetworkLimits{
                           64, 64, 16 * 1024, 64 * 1024, std::chrono::milliseconds{30000}})
                       .Listen("127.0.0.1:0")
                       .SetShutdownBudget(std::chrono::milliseconds{8000})
                       .SetLifecycleBudget(std::chrono::milliseconds{30000})
                       .SetLocalIdentity(std::string("ecommerce-") + args.mode)
                       .SetDynamicRoutes(table);

    auto app = CoApp::Create(std::move(options), "ecommerce-" + args.mode);
    if (!app) {
        std::fprintf(stderr, "ecommerce_cluster: CoApp::Create failed\n");
        return 4;
    }

    auto discovery_installed = bbt_co_await app->CoInstallComponent<ConsulDiscoveryResource>(
        "discovery", discovery);
    if (!discovery_installed) {
        std::fprintf(stderr, "ecommerce_cluster: CoInstallComponent(discovery) failed: %s\n",
                     discovery_installed.error().message.c_str());
        return 2;
    }

#ifdef EC_STORAGE_AVAILABLE
    std::optional<ObjectHandle> redis_handle;
    std::optional<ObjectHandle> mongo_handle;
    if (redis_address) {
        auto installed = bbt_co_await app->CoInstallComponent<RedisNetResource>(
            "cache", RedisNetResource::Options{}.SetAddress(*redis_address));
        if (!installed) {
            std::fprintf(stderr, "ecommerce_cluster: CoInstallComponent(cache) failed: %s\n",
                         installed.error().message.c_str());
            return 2;
        }
        redis_handle = installed.value();
    }
    if (!mongo_collection.empty()) {
        auto installed = bbt_co_await app->CoInstallComponent<MongoDbResource>(
            mongo_collection,
            MongoDbResource::Options{}
                .SetConfig(mongo_config)
                .SetDatabase(args.database)
                .SetCollection(mongo_collection));
        if (!installed) {
            std::fprintf(stderr, "ecommerce_cluster: CoInstallComponent(%s) failed: %s\n",
                         mongo_collection.c_str(), installed.error().message.c_str());
            return 2;
        }
        mongo_handle = installed.value();
    }
#endif

    const auto stop_app = [&]() -> int {
        auto stopped = bbt_co_await app->CoStop(
            LifecycleOptions{}.SetDeadline(
                std::chrono::steady_clock::now() + std::chrono::seconds{8}));
        for (const auto& failure : app->LifecycleFailures())
            std::fprintf(stderr, "ecommerce_cluster: lifecycle_failure: %s\n",
                         failure.message.c_str());
        return stopped && app->State() == AppState::Stopped ? 0 : 4;
    };

    const auto start_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds{30};
    auto started = bbt_co_await app->CoStart(
        LifecycleOptions{}.SetDeadline(start_deadline));
    if (!started) {
        std::fprintf(stderr, "ecommerce_cluster: CoStart failed: %s\n",
                     started.error().message.c_str());
        for (const auto& failure : app->LifecycleFailures())
            std::fprintf(stderr, "ecommerce_cluster: lifecycle_failure: %s\n",
                         failure.message.c_str());
        const int stop_rc = bbt_co_await stop_app();
        if (stop_rc != 0) {
            std::fprintf(stderr, "ecommerce_cluster: CoStop after failed CoStart did not reach Stopped\n");
            return stop_rc;
        }
        return 2;
    }

    if (auto watched = bbt_co_await discovery->StartWatching(); !watched) {
        std::fprintf(stderr, "consul-discovery start failed: %s\n",
                     watched.error().message.c_str());
        (void)bbt_co_await stop_app();
        return 4;
    }

    /*
     * 在共享 Engine 已 Running 后再安装并启动角色服务：存储模式的 CatalogService::OnStart
     * 会在共享网络就绪后连接 Redis，并按实例增量发布到活跃分发表。
     */
    auto svc_options = ConcurrentOptions();
    result<ObjectHandle> svc_installed =
        args.mode == "gateway"
            ? bbt_co_await app->CoInstallService<ecommerce::GatewayService>(svc_options)
        : args.mode == "order"
            ? bbt_co_await app->CoInstallService<ecommerce::OrderService>(svc_options)
        : args.mode == "settlement"
            ? bbt_co_await app->CoInstallService<ecommerce::SettlementService>(svc_options)
            : bbt_co_await app->CoInstallService<ecommerce::CatalogService>(svc_options);
    if (!svc_installed) {
        std::fprintf(stderr, "ecommerce_cluster: CoInstallService(%s) failed: %s\n",
                     args.mode.c_str(), svc_installed.error().message.c_str());
        (void)bbt_co_await stop_app();
        return 2;
    }
#ifdef EC_STORAGE_AVAILABLE
    if (redis_handle) {
        if (auto bound = app->CoBindRole(svc_installed.value(), "cache", *redis_handle); !bound) {
            std::fprintf(stderr, "ecommerce_cluster: CoBindRole(cache) failed: %s\n",
                         bound.error().message.c_str());
            (void)bbt_co_await stop_app();
            return 2;
        }
    }
    if (mongo_handle) {
        if (auto bound = app->CoBindRole(svc_installed.value(), mongo_collection, *mongo_handle); !bound) {
            std::fprintf(stderr, "ecommerce_cluster: CoBindRole(%s) failed: %s\n",
                         mongo_collection.c_str(), bound.error().message.c_str());
            (void)bbt_co_await stop_app();
            return 2;
        }
    }
#endif
    auto svc_handle = app->FindService(service);
    if (!svc_handle) {
        std::fprintf(stderr, "ecommerce_cluster: FindService(%s) failed: %s\n",
                     service.c_str(), svc_handle.error().message.c_str());
        (void)bbt_co_await stop_app();
        return 2;
    }
    if (auto svc_started = bbt_co_await app->CoStartObject(
            svc_handle.value(), LifecycleOptions{}.SetDeadline(start_deadline));
        !svc_started) {
        std::fprintf(stderr, "ecommerce_cluster: CoStartObject(%s) failed: %s\n",
                     service.c_str(), svc_started.error().message.c_str());
        (void)bbt_co_await stop_app();
        return 2;
    }

    const std::string endpoint = app->BoundEndpoint();
    const std::uint16_t port = ParseEndpointPort(endpoint);
    if (endpoint.empty() || port == 0) {
        std::fprintf(stderr, "ecommerce_cluster: invalid bound endpoint '%s'\n",
                     endpoint.c_str());
        (void)bbt_co_await stop_app();
        return 4;
    }

    bool register_failed = false;
    if (!register_as.empty()) {
        auto registered = bbt_co_await discovery->RegisterSelf(
            register_as, ecommerce::Node().instance_id, "127.0.0.1", port);
        if (!registered) {
            Journal("event=register_failed mode=" + args.mode +
                    " error=" + registered.error().message);
            register_failed = true;
        }
    }

    Journal("event=ready mode=" + args.mode +
            " service=" + service +
            " instance=" + ecommerce::Node().instance_id +
            " endpoint=" + endpoint +
            " pid=" + pid +
            " registered=" + (register_failed ? "0" : "1"));

    if (!register_failed)
        (void)bbt_co_await framework_example::CoWaitForFixtureEof();

    if (!register_as.empty() && !register_failed) {
        auto deregistered = bbt_co_await discovery->DeregisterSelf();
        if (!deregistered)
            Journal("event=deregister_failed mode=" + args.mode +
                    " error=" + deregistered.error().message);
    }

    const int rc = bbt_co_await stop_app();
    if (register_failed)
        return 7;
    Journal("event=stopped mode=" + args.mode +
            " instance=" + ecommerce::Node().instance_id +
            " rc=" + std::to_string(rc));
    return rc;
}

BBT_FRAMEWORK_MAIN_WITH_SETUP_AND_ARGS()
