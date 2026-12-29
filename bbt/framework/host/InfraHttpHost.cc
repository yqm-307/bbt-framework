#include <bbt/framework/internal/InfraHttpHost.hpp>

#include <algorithm>
#include <chrono>
#include <exception>
#include <utility>
#include <vector>
#include <boost/scope/scope_exit.hpp>
#include <bbt/coroutine/coroutine.hpp>
#include <bbt/framework/internal/ErrorDomainRule.hpp>
#include <bbt/infra/net/TcpClient.hpp>
#include <bbt/infra/net/TcpServer.hpp>

namespace bbt::framework {
namespace {
namespace net = bbt::infra::net;
constexpr std::size_t kRpcTaskStackBytes = 256 * 1024;

Error EngineError(std::error_code ec, const char* what) {
    return MakeError(ErrorCode::RuntimeUnavailable,
                     std::string(what) + ": " + (ec ? ec.message() : "invalid engine phase"));
}
}

InfraHttpHost::InfraHttpHost(bbt::infra::NetworkLimits limits, bbt::infra::ListenAddress listen,
                             std::string local_identity, detail::HostGate::OnRunFailure on_failure,
                             std::shared_ptr<net::Engine> engine, std::shared_ptr<detail::HostGate> host_gate)
    : m_limits(std::move(limits)), m_listen(std::move(listen)), m_local_identity(std::move(local_identity)), m_state(std::make_shared<HandlerState>()), m_on_run_failure(std::move(on_failure)), m_borrows_engine(static_cast<bool>(engine)), m_host_gate(std::move(host_gate)), m_engine(std::move(engine)) {
    m_state->max_inflight = m_limits.max_inflight;
}

void InfraHttpHost::InstallHandler(bbt::infra::http::ServerHandler handler) {
    m_state->http = std::move(handler);
}
void InfraHttpHost::InstallRpcHandler(RpcDispatch handler) {
    m_state->rpc = std::move(handler);
}

result<void> InfraHttpHost::Create() {
    namespace rpc = bbt::infra::rpc;
    if (!bbt::co::IsInCoroutineContext())
        return result<void>::err(MakeError(ErrorCode::InvalidContext, "network host setup requires a coroutine"));
    std::lock_guard<std::mutex> lock(m_state->mtx);
    if (m_state->close_reason)
        return result<void>::err(*m_state->close_reason);
    if (m_dialer)
        return result<void>::ok();

    const bool protocol_enabled = !m_listen.host.empty() || !m_local_identity.empty();
    std::optional<rpc::ClientOptions> client_options;
    if (protocol_enabled) {
        if (auto valid = bbt::infra::ValidateNetworkLimits(m_limits); !valid)
            return valid;
        if (!m_listen.host.empty() && m_state->http && m_state->rpc)
            return result<void>::err(MakeError(ErrorCode::InvalidArgument, "host: HTTP and RPC cannot share a listener"));

        rpc::ClientOptions opts;
        opts.SetLocalIdentity(m_local_identity)
            .SetTrustedNetworkPlaintext(true)
            .SetMaxSessions(std::min(m_limits.max_connections, rpc::kMaxMaxSessions))
            .SetMaxFrameBytes(m_limits.max_body_bytes);
        if (auto valid = opts.Validate(); !valid)
            return valid;
        client_options = std::move(opts);
    }

    net::EngineConfig config;
    config.runtime_progress = net::RuntimeProgress::Independent;
    config.options.num_event_loop = 1;
    if (!m_listen.host.empty() && (m_state->http || m_state->rpc)) {
        std::error_code ec;
        auto address = net::Address::Ip(m_listen.host, m_listen.port, ec);
        if (ec)
            return result<void>::err(MakeError(ErrorCode::InvalidArgument, "invalid listen address: " + ec.message()));
        config.listen_addresses.push_back(std::move(address));
    }
    std::optional<rpc::ServerOptions> server_options;
    if (m_state->rpc && !config.listen_addresses.empty()) {
        server_options.emplace()
            .SetListenAddress(config.listen_addresses.front())
            .SetMaxFrameBytes(m_limits.max_body_bytes)
            .SetMaxConnections(m_limits.max_connections)
            .SetMaxInflight(m_limits.max_inflight)
            .SetMaxHandlerBytes(m_limits.max_body_bytes)
            .SetIncomingTimeout(m_limits.incoming_timeout);
        if (auto valid = server_options->Validate(); !valid)
            return valid;
    }

    auto engine = m_borrows_engine ? m_engine : net::Engine::Create(std::shared_ptr<net::RawHandler>{});
    auto dialer = std::make_shared<net::TcpClient>(engine);
    std::shared_ptr<net::TcpServer> acceptor;
    if (!config.listen_addresses.empty()) {
        acceptor = std::make_shared<net::TcpServer>(engine);
        if (!m_borrows_engine) {
            if (auto ec = acceptor->EnableAcceptHandoff(std::min<std::size_t>(m_limits.max_connections, 64)))
                return result<void>::err(EngineError(ec, "EnableAcceptHandoff failed"));
        }
    }
    m_state->rpc_egress = _CreateRpcEgressSlot();
    m_engine = std::move(engine);
    m_acceptor = std::move(acceptor);
    m_dialer = std::move(dialer);
    m_config = std::move(config);
    m_rpc_client_options = std::move(client_options);
    m_rpc_server_options = std::move(server_options);
    return result<void>::ok();
}

result<bbt::infra::http::Response> InfraHttpHost::_InvokeHttp(
    const std::shared_ptr<HandlerState>& state, bbt::infra::IncomingCallContext ctx,
    bbt::infra::http::IncomingRequest request) {
    const auto id = bbt::co::GetLocalCoroutineId();
    {
        std::lock_guard<std::mutex> lock(state->mtx);
        if (!state->open) {
            return result<bbt::infra::http::Response>::err(
                state->close_reason ? *state->close_reason
                                    : MakeError(ErrorCode::RuntimeUnavailable,
                                                "inbound handler: host closed"));
        }
        state->active_handlers.insert(id);
        ++state->inflight;
    }
    auto guard = boost::scope::make_scope_exit([state, id] {
        {
            std::lock_guard<std::mutex> lock(state->mtx);
            state->active_handlers.erase(id);
            --state->inflight;
        }
        state->drain_waiter.Notify();
    });
    return state->http(std::move(ctx), std::move(request));
}

#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
void InfraHttpHost::QueuedRpc::EndHandoff(diagnostics::RelationPhase phase) noexcept {
    if (handoff_token.valid())
        diagnostics::detail::RecordRelationEnd(std::exchange(handoff_token, {}), phase);
}
#endif

result<void> InfraHttpHost::_AdmitRpc(const std::shared_ptr<HandlerState>& state,
                                      bbt::infra::rpc::AdmissionItem&& item) {
#ifdef BBT_INFRA_ENABLE_DIAGNOSTICS
    const std::uint64_t local_attempt_id = item.local_attempt_id;
#else
    const std::uint64_t local_attempt_id = 0;
#endif
    {
        std::lock_guard<std::mutex> lock(state->mtx);
        if (!state->open)
            return result<void>::err(state->close_reason.value_or(
                MakeError(ErrorCode::Closed, "inbound rpc: host sealed")));
        if (state->inflight >= state->max_inflight)
            return result<void>::err(MakeError(ErrorCode::Overloaded, "inbound rpc: queue full"));
        state->queue.push_back({std::move(item), local_attempt_id});
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
        if (const auto gen = diagnostics::detail::ActiveGeneration(); gen != 0) {
            auto& queued = state->queue.back();
            const auto& request = queued.item.request;
            queued.handoff_token = diagnostics::detail::RecordRelationBegin(
                gen, diagnostics::RelationKind::InboundHandoff, diagnostics::RelationPhase::Queued,
                request.Service(), 0, {}, 0, 0, 0, 0, 0, request.RequestId(), {},
                static_cast<std::uint32_t>(state->queue.size()), false, nullptr, local_attempt_id);
        }
#endif
        ++state->pending_rpc_submissions;
        ++state->inflight;
    }
    state->rpc_work.Notify();
    return result<void>::ok();
}

bbt_co_async void InfraHttpHost::_SubmitRpcWorkers(const std::shared_ptr<HandlerState>& state) {
    for (;;) {
        bool pending;
        bool closed;
        {
            std::lock_guard<std::mutex> lock(state->mtx);
            pending = state->pending_rpc_submissions != 0;
            closed = state->close_reason.has_value();
            if (pending)
                --state->pending_rpc_submissions;
            else if (!state->open)
                return;
        }
        if (!pending) {
            try {
                if (bbt_co_await state->rpc_work.WaitWithCallback(
                        {},
                        [state] {
                            bool ready;
                            {
                                std::lock_guard<std::mutex> lock(state->mtx);
                                ready = state->pending_rpc_submissions != 0 || !state->open;
                            }
                            if (ready)
                                state->rpc_work.Notify();
                            return true;
                        },
                        nullptr) == bbt::co::WaitStatus::Completed)
                    continue;
            } catch (...) {
                (void)0;
            }
            {
                std::lock_guard<std::mutex> lock(state->mtx);
                state->open = false;
                if (!state->close_reason)
                    state->close_reason = MakeError(ErrorCode::RuntimeUnavailable, "inbound rpc: submitter wait failed");
                _CloseRpcEgressSlot(state->rpc_egress);
            }
            state->drain_waiter.Notify();
            state->http_stop.Notify();
            state->rpc_stop.Notify();
            continue;
        }

        /**
         * A cold stack can suspend registration. Never do this in AdmissionHandler or with a host lock held.
         */
        if (!closed) {
            try {
                // NOLINTNEXTLINE(coroutine-sugar) -- RPC workers require the explicit stack size.
                g_scheduler->RegistCoroutineTask(kRpcTaskStackBytes, [state] { bbt_co_await _RunRpc(state); });
                continue;
            } catch (...) {
                (void)0;
            }
        }
        bbt_co_await _RunRpc(state, true);
    }
}

bbt_co_async void InfraHttpHost::_RunRpc(const std::shared_ptr<HandlerState>& state, bool submit_failed) {
    namespace rpc = bbt::infra::rpc;
    QueuedRpc queued{};
    auto& item = queued.item;
    bool taken = false;
    bool call = false;

    /**
     * 业务和回复实际返回后才减计数；Close 不提前宣布排空。
     */
    auto done = boost::scope::make_scope_exit([&] {
        if (!taken)
            return;
        if (call && item.lease)
            (void)item.lease->Release();
        {
            std::lock_guard<std::mutex> lock(state->mtx);
            --state->inflight;
        }
        state->drain_waiter.Notify();
    });
    auto reply = result<rpc::Response>::err(MakeError(ErrorCode::InternalError,
                                                      "inbound rpc: handler failed"));

    /**
     * 同步取队列、校验与 Actor 入队共用一把门，不能颠倒有序流。
     * 业务分发必须先调用 dispatched 解锁，再执行或等待方法。
     */
    {
        std::unique_lock<std::mutex> dispatch_lock(state->dispatch_mtx);
        const auto dispatched = [&] {
            if (dispatch_lock.owns_lock())
                dispatch_lock.unlock();
        };
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
        auto finish_handoff = boost::scope::make_scope_exit([&]() noexcept {
            queued.EndHandoff(diagnostics::RelationPhase::Failed);
        });
#endif
        try {
            std::optional<Error> closed;
            {
                std::lock_guard<std::mutex> lock(state->mtx);
                queued = std::move(state->queue.front());
                state->queue.pop_front();
                taken = true;
                call = item.request.Reply() == rpc::ReplyMode::Required;
                closed = state->close_reason;
            }
            if (closed) {
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
                queued.EndHandoff(diagnostics::RelationPhase::Cancelled);
#endif
                reply = result<rpc::Response>::err(*closed);
            } else if (submit_failed) {
                reply = result<rpc::Response>::err(MakeError(ErrorCode::RuntimeUnavailable,
                                                             "inbound rpc: scheduler unavailable"));
            } else if (item.request.Context().deadline <= std::chrono::steady_clock::now()) {
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
                queued.EndHandoff(diagnostics::RelationPhase::Cancelled);
#endif
                reply = result<rpc::Response>::err(MakeError(ErrorCode::TimedOut,
                                                             "inbound rpc: expired while queued"));
            } else {
                const std::function<void()> on_dispatched = dispatched;
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
                queued.EndHandoff(diagnostics::RelationPhase::Completed);
#endif
                reply = state->rpc(item.request, on_dispatched, queued.local_attempt_id);
            }
        } catch (const std::exception& e) {
            reply = result<rpc::Response>::err(MakeError(ErrorCode::InternalError, e.what()));
        } catch (...) {
            reply = result<rpc::Response>::err(MakeError(ErrorCode::InternalError,
                                                         "inbound rpc: non-standard handler exception"));
        }
    }

    /**
     * SendAccepted/Send lease 属 infra；业务完成不是第二次接纳终态。
     */
    if (!call || !item.reply)
        return;
    if (!reply) {
        auto error = std::move(reply.error());
        if (auto valid = ValidateErrorAtBoundary(error); !valid)
            error = std::move(valid.error());
        auto written = bbt_co_await item.reply->Fail(std::move(error));

        /**
         * 断链/超时已由 infra 记录；无论写结果如何均须归还 lease。
         */
        (void)written;
    } else {
        auto written = bbt_co_await item.reply->Complete(std::move(reply).value());
        (void)written;
    }
}

bbt_co_async result<void> InfraHttpHost::_WaitFor(bbt::co::Deadline deadline,
                                                  const std::function<bool()>& ready,
                                                  const char* timeout_message) {
    auto is_ready = [&] {
        std::lock_guard<std::mutex> lock(m_state->mtx);
        return ready();
    };

    /**
     * Notify 不具粘性：登记等待后必须复核持久谓词。
     */
    while (!is_ready()) {
        const auto status = bbt_co_await m_state->drain_waiter.WaitWithCallback({deadline}, [&] {
            if (is_ready())
                m_state->drain_waiter.Notify();
            return true;
        });
        using WS = bbt::co::WaitStatus;
        switch (status) {
        case WS::Completed:
            break;
        case WS::TimedOut:
            return result<void>::err(MakeError(ErrorCode::TimedOut, timeout_message));
        case WS::Cancelled:
            return result<void>::err(MakeError(ErrorCode::Cancelled, "network host wait cancelled"));
        case WS::AlreadyWaiting:
            return result<void>::err(MakeError(ErrorCode::Overloaded, "network host already has a waiter"));
        case WS::InvalidContext:
            return result<void>::err(MakeError(ErrorCode::InvalidContext, "network host wait requires a coroutine"));
        case WS::RuntimeUnavailable:
            return result<void>::err(MakeError(ErrorCode::RuntimeUnavailable, "network host waiter unavailable"));
        }
    }
    return result<void>::ok();
}

bbt_co_async result<void> InfraHttpHost::Start(bbt::co::Deadline deadline) {
    if (!bbt::co::IsInCoroutineContext())
        return result<void>::err(MakeError(ErrorCode::InvalidContext, "network host startup requires a coroutine"));
    if (deadline == bbt::co::Deadline::max())
        return result<void>::err(MakeError(ErrorCode::InvalidArgument, "network host startup requires a finite deadline"));
    if (std::chrono::steady_clock::now() >= deadline)
        return result<void>::err(MakeError(ErrorCode::TimedOut, "network host startup deadline expired"));
    {
        std::lock_guard<std::mutex> lock(m_state->mtx);
        if (m_state->close_reason)
            return result<void>::err(*m_state->close_reason);
        if (!m_dialer || m_started)
            return result<void>::err(MakeError(ErrorCode::RuntimeUnavailable, "network host cannot start"));
        m_started = true;
    }
    auto started = bbt_co_await _Start(deadline);
    if (!started)
        Close(started.error());
    return started;
}

bbt_co_async result<void> InfraHttpHost::_Start(bbt::co::Deadline deadline) {
    const auto engine = SharedEngine();
    if (!m_borrows_engine) {
        auto& gate = m_host_gate ? *m_host_gate : detail::HostGate::RuntimeGate();
        if (auto published = gate.Publish(engine, std::move(m_config), m_on_run_failure); !published)
            return published;
    }
    if (auto running = bbt_co_await engine->CoWaitRunning({deadline}); !running)
        return running;

    std::vector<net::Address> addresses;
    if (m_acceptor) {
        if (auto error = engine->LocalAddresses(addresses); error || addresses.empty()) {
            const auto run_error = engine->LastError();
            return result<void>::err(EngineError(run_error ? run_error : error, "LocalAddresses failed"));
        }
    }
    if (m_acceptor && m_state->http) {
        {
            std::lock_guard<std::mutex> lock(m_state->mtx);
            if (m_state->close_reason)
                return result<void>::err(*m_state->close_reason);
            m_state->http_owner_pending = true;
        }
        _SubmitHttpOwner(m_state, m_acceptor, m_limits);
        auto waited = bbt_co_await _WaitFor(deadline, [this] { return m_state->http_start || m_state->close_reason; }, "HTTP owner startup timed out");
        if (!waited)
            return waited;
        std::lock_guard<std::mutex> lock(m_state->mtx);
        if (m_state->close_reason)
            return result<void>::err(*m_state->close_reason);
        if (!*m_state->http_start)
            return *m_state->http_start;
    }
    if (m_rpc_client_options) {
        {
            std::lock_guard<std::mutex> lock(m_state->mtx);
            if (m_state->close_reason)
                return result<void>::err(*m_state->close_reason);
            m_state->rpc_owner_pending = true;
        }
        _SubmitRpcOwner(m_state, m_dialer, m_acceptor, *m_rpc_client_options, m_rpc_server_options);
        auto waited = bbt_co_await _WaitFor(deadline, [this] { return m_state->rpc_start || m_state->close_reason; }, "RPC owner startup timed out");
        if (!waited)
            return waited;
        std::lock_guard<std::mutex> lock(m_state->mtx);
        if (m_state->close_reason)
            return result<void>::err(*m_state->close_reason);
        if (!*m_state->rpc_start)
            return *m_state->rpc_start;
    }
    std::lock_guard<std::mutex> lock(m_state->mtx);
    if (m_state->close_reason)
        return result<void>::err(*m_state->close_reason);
    if (engine->Phase() != net::EnginePhase::Running)
        return result<void>::err(EngineError(engine->LastError(), "Engine exited during protocol startup"));
    if (m_acceptor && !addresses.empty()) {
        m_bound = {m_listen.host, addresses.front().Port()};
        m_bound_ready = true;
    }
    return result<void>::ok();
}

void InfraHttpHost::StopAccepting() noexcept {
    {
        std::lock_guard<std::mutex> lock(m_state->mtx);
        m_state->open = false;
    }
    m_state->rpc_work.Notify();
    m_state->http_stop.Notify();
}

bool InfraHttpHost::IsCurrentHandler() const {
    const auto id = bbt::co::GetLocalCoroutineId();
    std::lock_guard<std::mutex> lock(m_state->mtx);
    return id != 0 && m_state->active_handlers.count(id) != 0;
}

bbt_co_async result<void> InfraHttpHost::WaitHandlersDone(bbt::co::Deadline deadline) {
    if (!bbt::co::IsInCoroutineContext() || IsCurrentHandler())
        return result<void>::err(MakeError(ErrorCode::InvalidContext, "handler drain requires an independent coroutine"));
    bool http;
    {
        std::lock_guard<std::mutex> lock(m_state->mtx);
        if (m_state->close_reason)
            return result<void>::err(*m_state->close_reason);
        http = m_state->http_start.has_value();
        if (http) {
            if (deadline == bbt::co::Deadline::max())
                return result<void>::err(MakeError(ErrorCode::InvalidArgument, "HTTP drain requires a finite deadline"));
            m_state->http_deadline = deadline;
        }
    }
    StopAccepting();
    if (http) {
        auto waited = bbt_co_await _WaitFor(deadline, [this] { return m_state->close_reason || (m_state->http_done && m_state->inflight == 0); }, "HTTP owner has not drained");
        if (!waited)
            return waited;
        std::lock_guard<std::mutex> lock(m_state->mtx);
        return m_state->close_reason ? result<void>::err(*m_state->close_reason) : *m_state->http_done;
    }

    auto drained = bbt_co_await _WaitFor(deadline, [this] { return m_state->inflight == 0 || m_state->close_reason; }, "inbound handlers still running");
    if (!drained)
        return drained;
    {
        std::lock_guard<std::mutex> lock(m_state->mtx);
        if (m_state->close_reason)
            return result<void>::err(*m_state->close_reason);
        if (!m_state->rpc_server_ready)
            return result<void>::ok();
        m_state->rpc_seal_server_requested = true;
    }
    m_state->rpc_stop.Notify();
    auto sealed = bbt_co_await _WaitFor(deadline, [this] { return m_state->rpc_server_sealed || m_state->close_reason || !m_state->rpc_owner_pending; }, "RPC server has not sealed");
    if (!sealed)
        return sealed;
    std::lock_guard<std::mutex> lock(m_state->mtx);
    if (m_state->close_reason)
        return result<void>::err(*m_state->close_reason);
    return m_state->rpc_done ? *m_state->rpc_done : result<void>::ok();
}

void InfraHttpHost::Close(bbt::infra::Error reason) noexcept {
    {
        std::lock_guard<std::mutex> lock(m_state->mtx);
        m_state->open = false;
        m_bound_ready = false;
        if (!m_state->close_reason)
            m_state->close_reason = std::move(reason);
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
        for (auto& queued : m_state->queue)
            queued.EndHandoff(diagnostics::RelationPhase::Cancelled);
#endif
        _CloseRpcEgressSlot(m_state->rpc_egress);
    }
    m_state->drain_waiter.Notify();
    m_state->rpc_work.Notify();
    m_state->http_stop.Notify();
    m_state->rpc_stop.Notify();
}

bbt_co_async result<void> InfraHttpHost::CoWaitOwnersReleased(bbt::co::Deadline deadline) {
    if (!bbt::co::IsInCoroutineContext() || IsCurrentHandler() || !CloseReason())
        return result<void>::err(MakeError(ErrorCode::InvalidContext, "owner release wait requires a closing host and an independent coroutine"));
    auto settled = bbt_co_await _WaitFor(deadline, [this] { return !m_state->http_owner_pending && !m_state->rpc_owner_pending && m_state->inflight == 0; }, "protocol owners or inbound handlers have not settled");
    if (!settled)
        return settled;

    /**
     * 只释放协议宿主侧引用；共享 Engine 的 Run 与物理回收仍归原生宿主。
     */
    std::lock_guard<std::mutex> lock(m_state->mtx);
    m_acceptor.reset();
    m_dialer.reset();
    m_engine.reset();
    return result<void>::ok();
}

InfraHttpHost::~InfraHttpHost() noexcept {
    Close(MakeError(ErrorCode::Closed, "framework host destroyed"));
}

std::optional<Error> InfraHttpHost::CloseReason() const noexcept {
    std::lock_guard<std::mutex> lock(m_state->mtx);
    return m_state->close_reason;
}
std::optional<bbt::infra::ListenAddress> InfraHttpHost::bound_address() const {
    std::lock_guard<std::mutex> lock(m_state->mtx);
    return m_bound_ready ? std::optional<bbt::infra::ListenAddress>{m_bound} : std::nullopt;
}
std::string InfraHttpHost::bound_endpoint() const {
    const auto address = bound_address();
    return address ? address->host + ":" + std::to_string(address->port) : std::string{};
}
bool InfraHttpHost::http_owner_released() const {
    std::lock_guard<std::mutex> lock(m_state->mtx);
    return m_state->http_done.has_value();
}
std::shared_ptr<net::Engine> InfraHttpHost::SharedEngine() const {
    std::lock_guard<std::mutex> lock(m_state->mtx);
    return m_engine;
}
std::shared_ptr<net::TcpClient> InfraHttpHost::Dialer() const {
    std::lock_guard<std::mutex> lock(m_state->mtx);
    return m_dialer;
}
bool InfraHttpHost::has_rpc_client() const {
    std::lock_guard<std::mutex> lock(m_state->mtx);
    return m_state->rpc_client_ready;
}
bool InfraHttpHost::has_rpc_server() const {
    std::lock_guard<std::mutex> lock(m_state->mtx);
    return m_state->rpc_server_ready;
}
bool InfraHttpHost::rpc_server_closed() const {
    std::lock_guard<std::mutex> lock(m_state->mtx);
    return m_state->rpc_server_sealed;
}
bool InfraHttpHost::rpc_owner_released() const {
    std::lock_guard<std::mutex> lock(m_state->mtx);
    return m_state->rpc_done.has_value();
}
}
