#include <bbt/framework/internal/InfraHttpHost.hpp>

#include <chrono>
#include <utility>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/infra/net/TcpServer.hpp>

namespace bbt::framework {
namespace {
namespace http = bbt::infra::http;
constexpr std::size_t kHttpOwnerStackBytes = 256 * 1024;
}

void InfraHttpHost::_SubmitHttpOwner(const std::shared_ptr<HandlerState>& state,
                                     const std::shared_ptr<bbt::infra::net::TcpServer>& acceptor,
                                     const http::ServerOptions& server_options) {
    const auto publish_released = [state](result<void> done) {
        {
            std::lock_guard<std::mutex> lock(state->mtx);
            if (!state->http_start)
                state->http_start = done;
            if (!state->http_drained && !state->http_drain_result)
                state->http_drain_result = done;
            state->http_done = std::move(done);
            state->http_owner_pending = false;
            state->http_server_ready = false;
            state->http_server_sealed = true;
        }
        state->drain_waiter.Notify();
    };
    try {
        bool submitted = false;
        // NOLINTNEXTLINE(coroutine-sugar) -- HTTP owner uses an explicit stack size (SyntaxMacro.hpp gap).
        g_scheduler->RegistCoroutineTask(
            kHttpOwnerStackBytes,
            [state, acceptor, server_options, publish_released] {
                auto done = bbt_co_await _ServeHttp(state, acceptor, server_options);
                publish_released(std::move(done));
            },
            submitted);
        if (submitted)
            return;
    } catch (...) {
    }
    publish_released(result<void>::err(MakeError(ErrorCode::RuntimeUnavailable, "cannot submit HTTP owner")));
}

/**
 * http::Server 继承 CoRuntimeOnly，严格只驻留在本受管协程局部变量中。
 */
bbt_co_async result<void> InfraHttpHost::_ServeHttp(const std::shared_ptr<HandlerState>& state,
                                                    const std::shared_ptr<bbt::infra::net::TcpServer>& acceptor,
                                                    const http::ServerOptions& server_options) {
    std::shared_ptr<http::Server> server;
    std::optional<Error> reason;
    try {
        HttpDispatch handler;
        {
            std::lock_guard<std::mutex> lock(state->mtx);
            if (state->close_reason)
                reason = *state->close_reason;
            handler = state->http;
        }
        if (!reason && !handler)
            reason = MakeError(ErrorCode::InvalidArgument, "http ingress: handler not installed");
        if (!reason) {
            auto created = http::Server::Create(acceptor, std::move(handler), server_options);
            if (!created)
                reason = std::move(created.error());
            else
                server = std::move(created).value();
        }
        if (!reason) {
            if (auto started = server->Start(); !started)
                reason = std::move(started.error());
        }
        if (!reason) {
            {
                std::lock_guard<std::mutex> lock(state->mtx);
                if (state->close_reason) {
                    reason = *state->close_reason;
                } else {
                    state->http_server_ready = true;
                    state->http_start = result<void>::ok();
                }
            }
            if (!reason)
                state->drain_waiter.Notify();
        }
        while (!reason) {
            bool stop_accepting = false;
            bool do_drain = false;
            bbt::co::Deadline drain_deadline = bbt::co::Deadline::max();
            {
                std::lock_guard<std::mutex> lock(state->mtx);
                if (state->close_reason) {
                    reason = *state->close_reason;
                    break;
                }
                if (state->http_owner_fault_for_test) {
                    reason = std::move(*state->http_owner_fault_for_test);
                    state->http_owner_fault_for_test.reset();
                    break;
                }
                if (state->http_stop_accepting_requested && !state->http_server_sealed) {
                    stop_accepting = true;
                    state->http_server_sealed = true;
                }
                if (state->http_drain_requested && !state->http_drained) {
                    do_drain = true;
                    drain_deadline = state->http_drain_deadline;
                }
            }
            if (stop_accepting && server)
                server->StopAccepting();
            if (do_drain && server) {
                auto drained = bbt_co_await server->Shutdown(drain_deadline);
                {
                    std::lock_guard<std::mutex> lock(state->mtx);
                    state->http_drain_requested = false;
                    state->http_drain_result = drained;
                    if (drained)
                        state->http_drained = true;
                    if (state->close_reason) {
                        reason = *state->close_reason;
                        state->drain_waiter.Notify();
                        break;
                    }
                }
                state->drain_waiter.Notify();
                continue;
            }
            const auto waited = bbt_co_await state->http_stop.WaitWithCallback(
                {},
                [state] {
                    bool ready = false;
                    {
                        std::lock_guard<std::mutex> lock(state->mtx);
                        ready = state->close_reason.has_value() ||
                                state->http_owner_fault_for_test.has_value() ||
                                (state->http_stop_accepting_requested && !state->http_server_sealed) ||
                                (state->http_drain_requested && !state->http_drained);
                    }
                    if (ready)
                        state->http_stop.Notify();
                    return true;
                },
                nullptr);
            if (waited != bbt::co::WaitStatus::Completed)
                reason = MakeError(ErrorCode::RuntimeUnavailable, "HTTP owner stop wait failed");
        }
    } catch (...) {
        reason = MakeError(ErrorCode::InternalError, "HTTP owner failed");
    }

    {
        std::lock_guard<std::mutex> lock(state->mtx);
        state->open = false;
        if (state->close_reason)
            reason = state->close_reason;
        else if (state->http_start)
            state->close_reason = reason;
        if (state->close_reason)
            _CloseRpcEgressSlot(state->rpc_egress);
    }
    _NotifyAllOwners(state);

    if (server) {
        (void)server->Close(*reason);
        for (;;) {
            const auto st = server->Stats();
            if (st.tasks == 0 && st.inflight == 0)
                break;
            auto drained = bbt_co_await server->Shutdown(
                std::chrono::steady_clock::now() + std::chrono::milliseconds{50}, *reason);
            if (drained)
                break;
            if (drained.error().code != ErrorCode::TimedOut)
                break;
        }
        server.reset();
    }
    return result<void>::err(std::move(*reason));
}

}
