#pragma once

#include <atomic>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <vector>

#include <bbt/framework/CoApp.hpp>
#include <bbt/framework/internal/InboundDispatcher.hpp>

namespace bbt::framework {

class INetworkHost;
struct AppRuntimeState;

/**
 * @brief CoApp 拥有网络装配与发布簿；入站与出站回调独立持有 runtime，不借用 CoApp。
 * types 与 service_descriptions 统一由 Registry::Mutex() 保护，
 * 避免独立发布锁；不持锁跨协程等待。
 */
struct CoApp::NetworkState : public bbt::co::CoRuntimeOnly {
    std::weak_ptr<CoApp> self_app;
    std::vector<std::shared_ptr<const detail::RegisteredType>> types;
    std::shared_ptr<INetworkHost> host;
    std::shared_ptr<AppRuntimeState> runtime;

    /* 各次发布共享累计值；旧分发仍可在摘表后记账。 */
    const std::shared_ptr<InboundDispatcher::Totals> dispatcher_totals{std::make_shared<InboundDispatcher::Totals>()};

    /* 按实例保存描述直到卸载；表在安装完成后只读。 */
    std::map<ObjectId, std::shared_ptr<const InboundDispatcher::ServiceDescription>> service_descriptions;

    /* HTTP 路由快照版本与构建测试屏障（受 Registry::Mutex() 保护；hook 在锁外调用）。 */
    std::uint64_t http_route_version{0};
    std::function<void()> http_publish_build_hook_for_test;

    /* 宿主启动与回滚阶段读写；跨线程/协程借用读取需 acquire/release 同步。 */
    std::atomic_bool network_published{false};
    std::atomic_bool network_needed{false};
};

}
