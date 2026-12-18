#include <bbt/framework/internal/InfraHttpHost.hpp>

#include <algorithm>
#include <chrono>
#include <utility>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/infra/net/TcpServer.hpp>

namespace bbt::framework {
namespace {
using Clock = std::chrono::steady_clock;
constexpr auto kDrainSlice = std::chrono::milliseconds{10};
constexpr std::size_t kOwnerStackBytes = 256 * 1024;
}

void InfraHttpHost::_SubmitHttpOwner(std::shared_ptr<HandlerState> state,
                                     std::shared_ptr<bbt::infra::net::TcpServer> acceptor,
                                     bbt::infra::NetworkLimits limits) {
    const auto publish_released = [state](result<void> done) {
        {
            std::lock_guard<std::mutex> lock(state->mtx);
            if (!state->http_start)
                state->http_start = done;
            state->http_done = std::move(done);
            state->http_owner_pending = false;
        }
        state->cv.notify_all();
    };
    try {
        bool submitted = false;
        // NOLINTNEXTLINE(coroutine-sugar) -- HTTP owner uses an explicit stack size.
        g_scheduler->RegistCoroutineTask(kOwnerStackBytes, [state, acceptor = std::move(acceptor), limits, publish_released] {
            try {
                auto done = bbt_co_await _ServeHttp(state, acceptor, limits);
                publish_released(std::move(done));
            } catch (...) {
                publish_released(result<void>::err(MakeError(ErrorCode::InternalError, "HTTP owner failed")));
            }
        }, submitted);
        if (submitted)
            return;
    } catch (...) {
    }
    publish_released(result<void>::err(MakeError(ErrorCode::RuntimeUnavailable, "cannot submit HTTP owner")));
}

bbt_co_async result<void> InfraHttpHost::_ServeHttp(const std::shared_ptr<HandlerState>& state,
                                                    const std::shared_ptr<bbt::infra::net::TcpServer>& acceptor,
                                                    const bbt::infra::NetworkLimits& limits) {
    namespace http = bbt::infra::http;
    {
        std::lock_guard<std::mutex> lock(state->mtx);
        if (state->close_reason)
            return result<void>::err(*state->close_reason);
    }
    http::ServerOptions options;
    options.limits = limits;
    options.max_target_bytes = std::min(options.max_target_bytes, limits.max_header_bytes);
    auto created = http::Server::Create(acceptor, [state](bbt::infra::IncomingCallContext ctx, http::IncomingRequest request) { return _InvokeHttp(state, std::move(ctx), std::move(request)); }, options);
    if (!created)
        return result<void>::err(std::move(created.error()));
    auto server = std::move(created).value();
    if (auto started = server->Start(); !started)
        return started;
    {
        std::lock_guard<std::mutex> lock(state->mtx);
        state->http_start = result<void>::ok();
    }
    state->cv.notify_all();

    bool sealed = false;
    for (;;) {
        bool stop;
        std::optional<Error> interrupt;
        std::optional<bbt::coroutine::Deadline> deadline;
        {
            std::lock_guard<std::mutex> lock(state->mtx);
            stop = !state->open;
            interrupt = state->close_reason;
            deadline = state->http_deadline;
        }
        if (interrupt) {
            (void)server->Close(*interrupt);
            server.reset();
            return result<void>::err(std::move(*interrupt));
        }
        if (stop && !sealed) {
            server->StopAccepting();
            sealed = true;
        }

        /*
         * 单一 owner 不把 Server 借给中断任务；有限切片让同一 owner 在
         * 排空期间响应立即关闭，又不为本次排空延长原绝对期限。
         */
        const auto now = Clock::now();
        if (deadline && *deadline > now) {
            auto drained = bbt_co_await server->Shutdown(std::min(*deadline, now + kDrainSlice));
            if (drained || drained.error().code != ErrorCode::TimedOut) {
                server.reset();
                return drained;
            }
            continue;
        }
        const auto waited = bbt_co_await state->http_stop.WaitWithCallback(
            {},
            [state, sealed] {
                bool ready;
                {
                    std::lock_guard<std::mutex> lock(state->mtx);
                    ready = state->close_reason.has_value() || (!sealed && !state->open) ||
                            (state->http_deadline && *state->http_deadline > Clock::now());
                }
                if (ready)
                    state->http_stop.Notify();
                return true;
            },
            nullptr);
        if (waited != bbt::coroutine::WaitStatus::Completed)
            return result<void>::err(MakeError(ErrorCode::RuntimeUnavailable, "HTTP owner stop wait failed"));
    }
}
}
