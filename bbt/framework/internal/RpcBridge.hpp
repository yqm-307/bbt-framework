#pragma once
/**
 * V2 接线：运行时状态只处理业务 Request/Response，wire 与会话由 infra 持有。
 */

#include <memory>
#include <string_view>

#include <bbt/infra/common/NetworkTypes.hpp>
#include <bbt/infra/rpc/Options.hpp>
#include <bbt/infra/rpc/Request.hpp>
#include <bbt/infra/rpc/Response.hpp>

#include <bbt/coroutine/object/CoRuntimeOnly.hpp>
#include <bbt/coroutine/syntax/Async.hpp>

#include <bbt/framework/Result.hpp>

namespace bbt::framework {
class InfraHttpHost;
struct AppRuntimeState;

/**
 * @brief 安装框架业务入口；宿主负责有界 admission 转移与回复寿命。
 */
bbt_co_domain_only void InstallRpcAdmission(InfraHttpHost& host, std::shared_ptr<AppRuntimeState> state);

/**
 * @brief 借用宿主唯一会话 owner，不另建传输或关闭共享资源。
 */
class RpcEgress {
public:
    explicit RpcEgress(std::weak_ptr<InfraHttpHost> host);
    bbt_co_async result<bbt::infra::rpc::Response> Call(std::string_view target,
                                                        const bbt::infra::rpc::Request& request,
                                                        const bbt::infra::CallOptions& options);
    bbt_co_async result<void> Send(std::string_view target,
                                   const bbt::infra::rpc::Request& request,
                                   const bbt::infra::rpc::SendOptions& options);

private:
    std::weak_ptr<InfraHttpHost> m_host;
};
}
