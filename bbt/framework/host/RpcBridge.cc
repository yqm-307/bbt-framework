#include <bbt/framework/internal/RpcBridge.hpp>

#include <cstdint>
#include <utility>

#include <bbt/framework/internal/AppRuntimeState.hpp>
#include <bbt/framework/internal/ErrorDomainRule.hpp>
#include <bbt/framework/internal/InfraHttpHost.hpp>

namespace bbt::framework {
bbt_co_domain_only void InstallRpcAdmission(InfraHttpHost& host, std::shared_ptr<AppRuntimeState> state) {
    struct Admission : public bbt::co::CoRuntimeOnly {
        explicit Admission(std::shared_ptr<AppRuntimeState> runtime_state)
            : state(std::move(runtime_state)) {}

        std::shared_ptr<AppRuntimeState> state;

        bbt_co_async result<bbt::infra::rpc::Response> operator()(
            const bbt::infra::rpc::Request& request, const std::function<void()>& on_dispatched,
            std::uint64_t local_attempt_id) const {
            return bbt_co_await state->Dispatch(request, on_dispatched, local_attempt_id);
        }
    };
    host.InstallRpcHandler(Admission{std::move(state)});
}

RpcEgress::RpcEgress(std::weak_ptr<InfraHttpHost> host) : m_host(std::move(host)) {}

bbt_co_async result<bbt::infra::rpc::Response> RpcEgress::Call(std::string_view target,
                                                               const bbt::infra::rpc::Request& request, const bbt::infra::CallOptions& options) {
    auto host = m_host.lock();
    if (!host || !host->has_rpc_client())
        return result<bbt::infra::rpc::Response>::err(MakeError(
            ErrorCode::RuntimeUnavailable, "rpc egress: host client unavailable"));
    if (request.Payload().size() > host->network_limits().max_body_bytes)
        return result<bbt::infra::rpc::Response>::err(MakeError(
            ErrorCode::InvalidArgument, "rpc egress: request body exceeds host limit"));
    auto reply = bbt_co_await host->RpcCall(target, request, options);
    if (!reply) {
        if (auto valid = ValidateErrorAtBoundary(reply.error()); !valid)
            return result<bbt::infra::rpc::Response>::err(std::move(valid.error()));
    }
    return reply;
}

bbt_co_async result<void> RpcEgress::Send(std::string_view target, const bbt::infra::rpc::Request& request,
                                          const bbt::infra::rpc::SendOptions& options) {
    auto host = m_host.lock();
    if (!host || !host->has_rpc_client())
        return result<void>::err(MakeError(
            ErrorCode::RuntimeUnavailable, "rpc egress: host client unavailable"));
    if (request.Payload().size() > host->network_limits().max_body_bytes)
        return result<void>::err(MakeError(
            ErrorCode::InvalidArgument, "rpc egress: request body exceeds host limit"));
    return bbt_co_await host->RpcSend(target, request, options);
}
}
