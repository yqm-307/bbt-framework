#include <bbt/framework/internal/InfraHttpHost.hpp>

#include <utility>

#include <boost/scope/scope_exit.hpp>
#include <bbt/coroutine/coroutine.hpp>
#include <bbt/infra/net/TcpClient.hpp>
#include <bbt/infra/net/TcpServer.hpp>
#include <bbt/infra/rpc/Client.hpp>
#include <bbt/infra/rpc/Server.hpp>

namespace bbt::framework {
namespace {
namespace rpc = bbt::infra::rpc;
constexpr std::size_t kRpcOwnerStackBytes = 256 * 1024;
constexpr std::size_t kRpcSubmitterStackBytes = 256 * 1024;
}

/**
 * 出站槽只持有弱句柄。封口和接纳用同一把锁，owner 在接纳计数归零后才释放协议对象。
 */
struct InfraHttpHost::RpcEgressSlot {
    std::optional<rpc::RpcInvoker> Acquire() {
        std::lock_guard<std::mutex> lock(mtx);
        if (!open || invoker.Expired())
            return std::nullopt;
        ++active_egress;
        return invoker;
    }

    void Release() {
        bool idle;
        {
            std::lock_guard<std::mutex> lock(mtx);
            idle = --active_egress == 0;
        }
        if (idle)
            egress_idle.Notify();
    }

    std::mutex mtx;
    rpc::RpcInvoker invoker;
    std::size_t active_egress{0};
    bbt::co::sync::CoWaiter egress_idle;
    bool open{true};
};

std::shared_ptr<InfraHttpHost::RpcEgressSlot> InfraHttpHost::_CreateRpcEgressSlot() {
    static_assert(!bbt::co::HasCoDomainRestriction_v<InfraHttpHost::RpcEgressSlot>);
    static_assert(!bbt::co::HasCoDomainRestriction_v<rpc::RpcInvoker>);
    return std::make_shared<RpcEgressSlot>();
}

void InfraHttpHost::_CloseRpcEgressSlot(const std::shared_ptr<RpcEgressSlot>& slot) {
    if (!slot)
        return;
    std::lock_guard<std::mutex> lock(slot->mtx);
    slot->open = false;
    slot->invoker = rpc::RpcInvoker{};
}

void InfraHttpHost::_SubmitRpcOwner(const std::shared_ptr<HandlerState>& state,
                                    const std::shared_ptr<bbt::infra::net::TcpClient>& dialer,
                                    const std::shared_ptr<bbt::infra::net::TcpServer>& acceptor,
                                    const rpc::ClientOptions& client_options,
                                    const std::optional<rpc::ServerOptions>& server_options) {
    const auto publish_released = [state](result<void> done) {
        {
            std::lock_guard<std::mutex> lock(state->mtx);
            if (!state->rpc_start)
                state->rpc_start = done;
            state->rpc_done = std::move(done);
            state->rpc_owner_pending = false;
        }
        state->drain_waiter.Notify();
    };
    try {
        bool submitted = false;
        // NOLINTNEXTLINE(coroutine-sugar) -- RPC owner uses an explicit stack size (SyntaxMacro.hpp gap).
        g_scheduler->RegistCoroutineTask(kRpcOwnerStackBytes, [state, dialer, acceptor, client_options, server_options, publish_released] {
            auto done = bbt_co_await _ServeRpc(state, dialer, acceptor, client_options, server_options);
            publish_released(std::move(done));
        }, submitted);
        if (submitted)
            return;
    } catch (...) {
    }
    _CloseRpcEgressSlot(state->rpc_egress);
    publish_released(result<void>::err(MakeError(ErrorCode::RuntimeUnavailable, "cannot submit RPC owner")));
}

bbt_co_async result<void> InfraHttpHost::_ServeRpc(const std::shared_ptr<HandlerState>& state,
                                                   const std::shared_ptr<bbt::infra::net::TcpClient>& dialer,
                                                   const std::shared_ptr<bbt::infra::net::TcpServer>& acceptor,
                                                   const rpc::ClientOptions& client_options,
                                                   const std::optional<rpc::ServerOptions>& server_options) {
    const auto& slot = state->rpc_egress;
    std::shared_ptr<rpc::CoRpcClient> client;
    std::shared_ptr<rpc::CoRpcServer> server;
    std::optional<Error> reason;
    try {
        {
            std::lock_guard<std::mutex> lock(state->mtx);
            if (state->close_reason)
                reason = *state->close_reason;
        }
        if (!reason) {
            auto created_client = rpc::CoRpcClient::Create(dialer, client_options);
            if (!created_client)
                reason = std::move(created_client.error());
            else
                client = std::move(created_client).value();
        }
        if (!reason) {
            std::lock_guard<std::mutex> lock(state->mtx);
            if (state->close_reason) {
                reason = *state->close_reason;
            } else {
                std::lock_guard<std::mutex> slot_lock(slot->mtx);
                slot->invoker = client->Invoker();
                state->rpc_client_ready = true;
            }
        }
        if (!reason && server_options) {
            auto created_server = rpc::CoRpcServer::Create(
                acceptor, client, [state](rpc::AdmissionItem&& item) { return _AdmitRpc(state, std::move(item)); }, *server_options);
            if (!created_server) {
                reason = std::move(created_server.error());
            } else {
                server = std::move(created_server).value();
                bool submitted = false;
                // NOLINTNEXTLINE(coroutine-sugar) -- RPC submitter uses an explicit stack size (SyntaxMacro.hpp gap).
                g_scheduler->RegistCoroutineTask(kRpcSubmitterStackBytes, [state] { bbt_co_await _SubmitRpcWorkers(state); }, submitted);
                if (!submitted) {
                    reason = MakeError(ErrorCode::RuntimeUnavailable, "inbound rpc: cannot start submitter");
                } else {
                    {
                        std::lock_guard<std::mutex> lock(state->mtx);
                        if (state->close_reason)
                            reason = *state->close_reason;
                    }
                    if (!reason) {
                        if (auto started = server->Start(); !started)
                            reason = std::move(started.error());
                    }
                }
            }
        }
        if (!reason) {
            {
                std::lock_guard<std::mutex> lock(state->mtx);
                if (state->close_reason) {
                    reason = *state->close_reason;
                } else {
                    state->rpc_server_ready = static_cast<bool>(server);
                    state->rpc_start = result<void>::ok();
                }
            }
            if (!reason)
                state->drain_waiter.Notify();
        }
        while (!reason) {
            bool seal_server = false;
            {
                std::lock_guard<std::mutex> lock(state->mtx);
                if (state->close_reason) {
                    reason = *state->close_reason;
                    break;
                }
                if (state->rpc_owner_fault_for_test) {
                    reason = std::move(*state->rpc_owner_fault_for_test);
                    state->rpc_owner_fault_for_test.reset();
                    break;
                }
                seal_server = server && state->rpc_seal_server_requested && !state->rpc_server_sealed;
            }
            if (seal_server) {
                (void)server->Close();
                {
                    std::lock_guard<std::mutex> lock(state->mtx);
                    state->rpc_server_sealed = true;
                }
                state->drain_waiter.Notify();
            }

            /**
             * Notify 不记账；登记等待后重查控制值，覆盖检查与挂起之间到达的通知。
             */
            const auto waited = bbt_co_await state->rpc_stop.WaitWithCallback(
                {},
                [state] {
                    bool ready;
                    {
                        std::lock_guard<std::mutex> lock(state->mtx);
                        ready = state->close_reason.has_value() ||
                                state->rpc_owner_fault_for_test.has_value() ||
                                (state->rpc_server_ready && state->rpc_seal_server_requested && !state->rpc_server_sealed);
                    }
                    if (ready)
                        state->rpc_stop.Notify();
                    return true;
                },
                nullptr);
            if (waited != bbt::co::WaitStatus::Completed)
                reason = MakeError(ErrorCode::RuntimeUnavailable, "RPC owner stop wait failed");
        }
    } catch (...) {
        reason = MakeError(ErrorCode::InternalError, "RPC owner failed");
    }
    std::optional<Error> broadcast_reason;
    {
        std::lock_guard<std::mutex> lock(state->mtx);
        state->open = false;
        _CloseRpcEgressSlot(slot);
        if (state->close_reason)
            reason = state->close_reason;
        else if (state->rpc_start)
            state->close_reason = reason;
        if (state->close_reason)
            broadcast_reason = state->close_reason;
    }
    if (broadcast_reason)
        _CloseIngresses(state, *broadcast_reason);
    _NotifyAllOwners(state);

    if (server)
        (void)server->Close(*reason);
    if (client)
        (void)client->Close(*reason);

    const auto egress_idle = [&slot] {
        std::lock_guard<std::mutex> lock(slot->mtx);
        return slot->active_egress == 0;
    };
    while (!egress_idle()) {
        try {
            if (bbt_co_await slot->egress_idle.WaitWithCallback(
                    {},
                    [&] {
                        if (egress_idle())
                            slot->egress_idle.Notify();
                        return true;
                    },
                    nullptr) == bbt::co::WaitStatus::Completed)
                continue;
        } catch (...) {
        }

        /**
         * 等待失败或取消不是排空凭据；让出执行权，直到已接纳调用归还计数。
         */
        bbtco_yield;
    }
    const bool had_server = static_cast<bool>(server);
    server.reset();
    client.reset();
    {
        std::lock_guard<std::mutex> lock(state->mtx);
        state->rpc_client_ready = false;
        state->rpc_server_ready = false;
        if (had_server)
            state->rpc_server_sealed = true;
    }
    return result<void>::err(std::move(*reason));
}

bbt_co_async result<rpc::Response> InfraHttpHost::RpcCall(
    std::string_view target, const rpc::Request& request, const bbt::infra::CallOptions& options) {
    if (!bbt::co::IsInCoroutineContext())
        return result<rpc::Response>::err(MakeError(ErrorCode::InvalidContext, "RPC call requires coroutine context"));
    std::shared_ptr<RpcEgressSlot> slot;
    {
        std::lock_guard<std::mutex> lock(m_state->mtx);
        if (!m_state->rpc_client_ready)
            return result<rpc::Response>::err(MakeError(ErrorCode::RuntimeUnavailable, "rpc egress: host client unavailable"));
        slot = m_state->rpc_egress;
    }
    if (request.Payload().size() > m_limits.max_body_bytes)
        return result<rpc::Response>::err(MakeError(ErrorCode::InvalidArgument, "rpc egress: request body exceeds host limit"));
    auto invoker = slot ? slot->Acquire() : std::nullopt;
    if (!invoker)
        return result<rpc::Response>::err(MakeError(ErrorCode::RuntimeUnavailable, "rpc egress: host client unavailable"));
    auto release = boost::scope::make_scope_exit([&] { slot->Release(); });
    auto reply = bbt_co_await invoker->Call(target, request, options);
    if (!reply) {
        if (auto valid = bbt::infra::ValidateErrorDetails(reply.error()); !valid)
            return result<rpc::Response>::err(std::move(valid.error()));
    }
    return reply;
}
}
