#pragma once

#include <atomic>
#include <map>
#include <memory>
#include <mutex>
#include <vector>

#include <bbt/framework/CoApp.hpp>
#include <bbt/framework/internal/InboundDispatcher.hpp>

namespace bbt::framework {

class INetworkHost;
class InfraHttpHost;
struct AppRuntimeState;

/**
 * @brief CoApp 拥有网络装配与发布簿；入站与出站回调独立持有 runtime，不借用 CoApp。
 * 同时访问发布簿和 Registry 时先取发布锁，不持锁跨协程等待。
 */
struct CoApp::NetworkState : public bbt::co::CoRuntimeOnly {
    std::weak_ptr<CoApp> self_app;
    std::vector<std::shared_ptr<const detail::RegisteredType>> types;
    std::mutex publication_mutex;
    std::shared_ptr<INetworkHost> host;

    /* 仅默认装配路径持有具体宿主。 */
    std::shared_ptr<InfraHttpHost> default_host;
    std::shared_ptr<bbt::infra::net::ISource> seam_network_source;

    /* 测试缝不要求显式配置监听。 */
    bool seam_host{false};
    std::shared_ptr<AppRuntimeState> runtime;

    /* 各次发布共享累计值；旧分发仍可在摘表后记账。 */
    const std::shared_ptr<InboundDispatcher::Totals> dispatcher_totals{std::make_shared<InboundDispatcher::Totals>()};

    struct PendingOrderedGrants {
        std::uint64_t generation = 0;
        std::vector<OrderedGrant> grants;
    };

    /* 按实例保存描述与待发布有序授权直到卸载，有序入口只在首次发布时创建。 */
    std::map<ObjectId, std::shared_ptr<InboundDispatcher::ServiceDescription>> service_descriptions;
    std::map<ObjectId, PendingOrderedGrants> pending_ordered_grants;

    /* 宿主启动与回滚阶段读写，不属于发布簿临界区。 */
    bool network_published{false};
    std::atomic_bool network_needed{false};
};

}
