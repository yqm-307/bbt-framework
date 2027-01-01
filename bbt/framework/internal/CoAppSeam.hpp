/**
 * @file
 * CoApp 测试缝（机器面，internal/）。
 *
 * 业务路径只用 CoApp::Create(AppOptions)——宿主与出站由框架默认装配
 * （InfraHttpHost）。本头暴露的注入点
 * 给框架自身测试用：替换网络宿主（INetworkHost 桩）或出站发送
 * （逻辑 endpoint → 对端真实地址的解析），业务侧不出现这些参数。
 *
 * 测试缝 CoApp 只能经 MakeCoAppForTest 构造——对应的 CoApp 私有构造
 * 普通 public 业务 API 拿不到。
 */

#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <string_view>

#include <bbt/infra/http/Server.hpp>
#include <bbt/infra/rpc/Request.hpp>
#include <bbt/infra/rpc/Response.hpp>

#include <bbt/coroutine/syntax/Async.hpp>

#include <bbt/framework/Object.hpp>
#include <bbt/framework/Result.hpp>

namespace bbt::infra::net {
class ISource;
}

namespace bbt::framework {

class CoApp;
class INetworkHost;
namespace detail {
class HostGate;
}

/**
 * 应用级出站发送注入点（测试缝）：经路由门解析出的目标地址 +
 * 完整 envelope + 已适配的 infra::CallOptions → 回复 envelope。
 * 业务路径由框架默认 RpcEgress 供给，不暴露本类型。真实出站可挂起
 * 当前协程，缝签名按协程可挂起函数声明，消费端经 bbt_co_await 解包。
 */
using RpcSendAppFn = std::function<result<bbt::infra::rpc::Response>(
    std::string_view,
    const bbt::infra::rpc::Request&,
    const bbt::infra::CallOptions&)>;

/**
 * CoApp 测试缝：显式注入网络宿主与出站发送。host 为空 → CoStart 校验
 * 失败（与业务路径「宿主由框架装配」同口径：空宿主不是合法配置）。
 * rpc_send 为空 → 受管出站如实 RuntimeUnavailable。
 */
struct CoAppSeam {
    std::shared_ptr<INetworkHost> host;
    RpcSendAppFn rpc_send;
    std::shared_ptr<bbt::infra::net::ISource> network_source{};
};

/**
 * 测试侧唯一构造口：把测试缝交给 CoApp。业务入口 CoApp::Create 在
 * CoApp.hpp；本工厂仅框架测试经本头获得。
 */
bbt_co_domain_only std::shared_ptr<CoApp> MakeCoAppForTest(AppOptions options,
                                                           CoAppSeam seam);

/**
 * 保留默认接纳、出站与诊断装配，仅替换单次运行的宿主门。
 */
bbt_co_domain_only std::shared_ptr<CoApp> MakeCoAppWithHostGateForTest(AppOptions options, std::string name,
                                                                       std::shared_ptr<detail::HostGate> gate);

/**
 * 测试侧入站分发观察口：转发到 CoApp 的私有 dispatch_inbound（经
 * InboundDispatcher 与 RequestScope 的真实分发链路，不绕过 Dispatcher）。
 * 业务路径不直接调用 dispatch_inbound；本入口仅框架测试用于断言
 * envelope→Dispatcher→handler→reply 全链，不新增业务可见面。
 */
bbt_co_async result<bbt::infra::rpc::Response> DispatchInboundForTest(
    CoApp& app,
    const bbt::infra::rpc::Request& request);

/**
 * 访问真实 Registry，供测试在其锁内断言簿记不变量。
 */
bbt_co_domain_only std::shared_ptr<detail::Registry> RegistryForTest(const CoApp& app);

/**
 * 读取当前发布的 HTTP 分发快照，供测试构造旧快照竞争场景。
 */
bbt_co_domain_only std::shared_ptr<const bbt::infra::http::ServerHandler> HttpHandlerForTest(const CoApp& app);

/**
 * 注入 HTTP 路由发布构建完成后的测试屏障（锁外调用，仅框架测试使用）。
 */
bbt_co_domain_only void SetHttpPublishBuildHookForTest(CoApp& app, std::function<void()> hook);

}
