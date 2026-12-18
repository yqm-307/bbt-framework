#include <bbt/framework/internal/InfraHttpHost.hpp>

#include <algorithm>
#include <chrono>
#include <exception>
#include <future>
#include <thread>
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
constexpr std::chrono::milliseconds kEngineRunWait{5000};
constexpr std::size_t kRpcTaskStackBytes = 256 * 1024;
bbt::infra::Error EngineError(std::error_code ec, const char* what) {
    return MakeError(ErrorCode::RuntimeUnavailable,
                     std::string(what) + ": " + (ec ? ec.message() : "invalid engine phase"));
}
result<void> RunEngine(const std::shared_ptr<net::Engine>& engine,
                       net::EngineConfig config, std::thread& runner,
                       std::shared_future<std::error_code>& finished) {
    std::promise<std::error_code> done;
    auto completion = done.get_future().share();
    runner = std::thread([engine, config = std::move(config), done = std::move(done)]() mutable {
        std::error_code ec;
        try {
            ec = engine->Run(std::move(config));
        } catch (...) {
            ec = std::make_error_code(std::errc::io_error);
        }
        done.set_value_at_thread_exit(ec);
    });
    finished = std::move(completion);
    const auto deadline = std::chrono::steady_clock::now() + kEngineRunWait;
    while (engine->Phase() != net::EnginePhase::Running) {
        if (finished.wait_for(std::chrono::milliseconds{0}) == std::future_status::ready)
            return result<void>::err(EngineError({}, "Engine Run failed before Running"));
        if (std::chrono::steady_clock::now() >= deadline)
            return result<void>::err(EngineError(std::make_error_code(std::errc::timed_out), "Engine startup"));
        std::this_thread::sleep_for(std::chrono::milliseconds{1});
    }
    return result<void>::ok();
}
}

struct InfraHttpHost::NativeEngineHolder {
    explicit NativeEngineHolder(std::shared_ptr<HandlerState> handlers)
        : state(std::move(handlers)) {}

    result<void> Finalize(bbt::coroutine::Deadline deadline, bool on_reaper, bool& needs_reaper);

    const std::shared_ptr<HandlerState> state;

    /* 原生操作串行；Close 与查询不取操作锁。 */
    std::timed_mutex operations;
    std::mutex mtx;
    std::condition_variable reclaimed;
    std::shared_ptr<net::Engine> engine;
    std::shared_ptr<net::TcpServer> acceptor;
    std::shared_ptr<net::TcpClient> dialer;
    bbt::infra::rpc::ClientOptions rpc_client_options;
    std::optional<bbt::infra::rpc::ServerOptions> rpc_server_options;
    std::optional<Error> close_error;
    std::thread runner;
    std::shared_future<std::error_code> finished;

    /* 仅回收队列锁内使用；析构移交时不分配队列节点。 */
    std::shared_ptr<NativeEngineHolder> next;
    bool submitted{false};
};

class InfraHttpHost::NativeEngineReaper {
public:
    /**
     * 进程级 worker 不参与静态析构顺序；它 join 的是各代 Engine Run，
     * 自身活到进程退出，以便仍有宿主析构时也可移交。
     */
    static NativeEngineReaper& Instance() {
        static auto* const reaper = new NativeEngineReaper;
        return *reaper;
    }

    void Submit(const std::shared_ptr<NativeEngineHolder>& holder) noexcept {
        {
            std::lock_guard<std::mutex> lock(m_mtx);
            if (holder->submitted)
                return;
            holder->submitted = true;
            _Push(holder);
        }
        m_cv.notify_one();
    }

private:
    NativeEngineReaper() {
        std::thread([this] { _Run(); }).detach();
    }

    void _Push(const std::shared_ptr<NativeEngineHolder>& holder) {
        if (m_tail)
            m_tail->next = holder;
        else
            m_head = holder;
        m_tail = holder.get();
    }

    void _Run() {
        using namespace std::chrono_literals;
        for (;;) {
            std::shared_ptr<NativeEngineHolder> holder;
            {
                std::unique_lock<std::mutex> lock(m_mtx);
                m_cv.wait(lock, [this] { return m_head != nullptr; });
                holder = std::move(m_head);
                m_head = std::move(holder->next);
                if (!m_head)
                    m_tail = nullptr;
            }
            try {
                bool ignored = false;
                if (holder->Finalize(std::chrono::steady_clock::now() + 25ms, true, ignored))
                    continue;
            } catch (...) {
            }
            std::this_thread::sleep_for(10ms);
            std::lock_guard<std::mutex> lock(m_mtx);
            _Push(holder);
        }
    }

    std::mutex m_mtx;
    std::condition_variable m_cv;
    std::shared_ptr<NativeEngineHolder> m_head;
    NativeEngineHolder* m_tail{nullptr};
};

InfraHttpHost::InfraHttpHost(bbt::infra::NetworkLimits limits, bbt::infra::ListenAddress listen,
                             std::string local_identity)
    : m_limits(std::move(limits)), m_listen(std::move(listen)), m_local_identity(std::move(local_identity)), m_state(std::make_shared<HandlerState>()), m_native(std::make_shared<NativeEngineHolder>(m_state)) {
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
    std::lock_guard<std::timed_mutex> native(m_native->operations);
    if (m_native->engine || CloseReason())
        return result<void>::err(MakeError(ErrorCode::Closed, "network host already created or closed"));
    if (auto valid = bbt::infra::ValidateNetworkLimits(m_limits); !valid)
        return valid;

    /**
     * 一个端口只能安装一种接纳协议；HTTP 能力不承载 RPC 信封。
     */
    if (m_state->http && m_state->rpc)
        return result<void>::err(MakeError(ErrorCode::InvalidArgument,
                                           "host: HTTP and RPC cannot share a listener"));
    rpc::ClientOptions client_options;
    client_options.SetLocalIdentity(m_local_identity)
        .SetTrustedNetworkPlaintext(true)
        .SetMaxSessions(std::min(m_limits.max_connections, rpc::kMaxMaxSessions))
        .SetMaxFrameBytes(m_limits.max_body_bytes);
    if (auto valid = client_options.Validate(); !valid)
        return valid;
    std::optional<rpc::ServerOptions> server_options;
    if (m_state->rpc) {
        std::error_code ec;
        auto address = net::Address::Ip(m_listen.host, m_listen.port, ec);
        if (ec)
            return result<void>::err(EngineError(ec, "invalid listen address"));
        server_options.emplace()
            .SetListenAddress(address)
            .SetMaxFrameBytes(m_limits.max_body_bytes)
            .SetMaxConnections(m_limits.max_connections)
            .SetMaxInflight(m_limits.max_inflight)
            .SetMaxHandlerBytes(m_limits.max_body_bytes)
            .SetIncomingTimeout(m_limits.incoming_timeout);
        if (auto valid = server_options->Validate(); !valid)
            return valid;
    }

    (void)NativeEngineReaper::Instance();
    auto engine = net::Engine::Create(std::shared_ptr<net::RawHandler>{});
    auto dialer = std::make_shared<net::TcpClient>(engine);
    std::shared_ptr<net::TcpServer> acceptor;
    if (m_state->http || server_options) {
        acceptor = std::make_shared<net::TcpServer>(engine);
        if (auto ec = acceptor->EnableAcceptHandoff(std::min<std::size_t>(m_limits.max_connections, 64)))
            return result<void>::err(EngineError(ec, "EnableAcceptHandoff failed"));
    }
    auto slot = _CreateRpcEgressSlot();
    std::lock_guard<std::mutex> state_lock(m_state->mtx);
    if (m_state->close_reason)
        return result<void>::err(*m_state->close_reason);
    std::lock_guard<std::mutex> lock(m_native->mtx);
    m_native->engine = std::move(engine);
    m_native->acceptor = std::move(acceptor);
    m_native->dialer = std::move(dialer);
    m_native->rpc_client_options = std::move(client_options);
    m_native->rpc_server_options = std::move(server_options);
    m_state->rpc_egress = std::move(slot);
    return result<void>::ok();
}

result<bbt::infra::http::Response> InfraHttpHost::_InvokeHttp(
    const std::shared_ptr<HandlerState>& state, bbt::infra::IncomingCallContext ctx,
    bbt::infra::http::IncomingRequest request) {
    const auto id = bbt::coroutine::GetLocalCoroutineId();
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
        state->cv.notify_all();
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
                        nullptr) == bbt::coroutine::WaitStatus::Completed)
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
            state->cv.notify_all();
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
        state->cv.notify_all();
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

result<void> InfraHttpHost::Start() {
    std::unique_lock<std::timed_mutex> native(m_native->operations);
    if (!m_native->engine || m_native->runner.joinable() || CloseReason())
        return result<void>::err(MakeError(ErrorCode::RuntimeUnavailable, "network host cannot start"));
    auto started = _StartNative();
    native.unlock();
    if (!started)
        Close(started.error());
    return started;
}

result<void> InfraHttpHost::_StartNative() {
    bbt::infra::net::EngineConfig config;
    config.runtime_progress = bbt::infra::net::RuntimeProgress::Independent;
    config.options.num_event_loop = 1;
    std::error_code ec;
    auto address = bbt::infra::net::Address::Ip(m_listen.host, m_listen.port, ec);
    if (ec)
        return result<void>::err(EngineError(ec, "invalid listen address"));
    if (m_native->acceptor)
        config.listen_addresses = {address};
    if (auto started = RunEngine(m_native->engine, config, m_native->runner, m_native->finished); !started)
        return started;
    std::vector<bbt::infra::net::Address> addresses;
    if (auto error = m_native->engine->LocalAddresses(addresses); error || (m_native->acceptor && addresses.empty()))
        return result<void>::err(EngineError(error, "LocalAddresses failed"));
    if (m_state->http) {
        {
            std::lock_guard<std::mutex> lock(m_state->mtx);
            if (m_state->close_reason)
                return result<void>::err(*m_state->close_reason);
            m_state->http_owner_pending = true;
        }
        _SubmitHttpOwner(m_state, m_native->acceptor, m_limits);
        std::unique_lock<std::mutex> lock(m_state->mtx);
        if (!m_state->cv.wait_for(lock, kEngineRunWait, [this] {
                return m_state->http_start.has_value() || m_state->close_reason.has_value();
            }))
            return result<void>::err(MakeError(ErrorCode::TimedOut, "HTTP owner startup timed out"));
        if (m_state->close_reason)
            return result<void>::err(*m_state->close_reason);
        if (!*m_state->http_start)
            return result<void>::err(m_state->http_start->error());
    }
    {
        std::lock_guard<std::mutex> lock(m_state->mtx);
        if (m_state->close_reason)
            return result<void>::err(*m_state->close_reason);
        m_state->rpc_owner_pending = true;
    }
    _SubmitRpcOwner(m_state, m_native->dialer, m_native->acceptor,
                    m_native->rpc_client_options, m_native->rpc_server_options);
    std::unique_lock<std::mutex> state_lock(m_state->mtx);
    if (!m_state->cv.wait_for(state_lock, kEngineRunWait, [this] {
            return m_state->rpc_start.has_value() || m_state->close_reason.has_value();
        }))
        return result<void>::err(MakeError(ErrorCode::TimedOut, "RPC owner startup timed out"));
    if (m_state->close_reason)
        return result<void>::err(*m_state->close_reason);
    if (!*m_state->rpc_start)
        return result<void>::err(m_state->rpc_start->error());
    std::lock_guard<std::mutex> lock(m_mtx);
    if (!addresses.empty()) {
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
    const auto id = bbt::coroutine::GetLocalCoroutineId();
    std::lock_guard<std::mutex> lock(m_state->mtx);
    return id != 0 && m_state->active_handlers.count(id) != 0;
}

result<void> InfraHttpHost::WaitHandlersDone(bbt::coroutine::Deadline deadline) {
    if (bbt::coroutine::IsInCoroutineContext())
        return result<void>::err(MakeError(ErrorCode::InvalidContext, "handler drain requires a native control thread"));
    {
        std::unique_lock<std::mutex> lock(m_state->mtx);
        if (m_state->close_reason)
            return result<void>::err(*m_state->close_reason);
        if (m_state->http_start) {
            if (deadline == bbt::coroutine::Deadline::max())
                return result<void>::err(MakeError(ErrorCode::InvalidArgument, "HTTP drain requires a finite deadline"));
            if (!m_state->http_deadline || deadline > *m_state->http_deadline)
                m_state->http_deadline = deadline;
            m_state->open = false;
            lock.unlock();
            m_state->http_stop.Notify();
            lock.lock();
            if (!m_state->cv.wait_until(lock, deadline, [this] {
                    return m_state->http_done.has_value() || m_state->close_reason.has_value();
                }))
                return result<void>::err(MakeError(ErrorCode::TimedOut, "HTTP owner has not drained"));
            if (m_state->close_reason)
                return result<void>::err(*m_state->close_reason);
            return *m_state->http_done;
        }
        const auto handlers_done = [this] { return m_state->inflight == 0 || m_state->close_reason.has_value(); };
        if (deadline == bbt::coroutine::Deadline::max())
            m_state->cv.wait(lock, handlers_done);
        else if (!m_state->cv.wait_until(lock, deadline, handlers_done))
            return result<void>::err(
                MakeError(ErrorCode::TimedOut, "inbound handlers still running"));
        if (m_state->close_reason)
            return result<void>::err(*m_state->close_reason);
        /**
         * 排空已证实：同一把业务门内拒绝后续接纳，避免「检查归零 → 封口」
         * 之间又进入一个 handler。
         */
        m_state->open = false;
        const bool seal_rpc = m_state->rpc_server_ready || static_cast<bool>(m_state->rpc);
        if (seal_rpc)
            m_state->rpc_seal_server_requested = true;
        lock.unlock();
        m_state->rpc_work.Notify();

        /**
         * 业务排空后，由 RPC owner 封口 Server；Engine 仍负责物理回收。
         */
        if (seal_rpc) {
            m_state->rpc_stop.Notify();
            lock.lock();
            const auto sealed = [this] {
                return m_state->rpc_server_sealed || m_state->close_reason.has_value() || !m_state->rpc_owner_pending;
            };
            if (deadline == bbt::coroutine::Deadline::max())
                m_state->cv.wait(lock, sealed);
            else if (!m_state->cv.wait_until(lock, deadline, sealed))
                return result<void>::err(MakeError(ErrorCode::TimedOut, "RPC server has not sealed"));
            if (m_state->close_reason)
                return result<void>::err(*m_state->close_reason);
            if (m_state->rpc_done && !*m_state->rpc_done)
                return result<void>::err(m_state->rpc_done->error());
        }
    }
    return result<void>::ok();
}
void InfraHttpHost::Close() noexcept {
    Close(MakeError(ErrorCode::Closed, "framework host: closed by owner"));
}

void InfraHttpHost::Close(bbt::infra::Error reason) noexcept {
    try {
        {
            std::lock_guard<std::mutex> lock(m_state->mtx);
            m_state->open = false;
            if (!m_state->close_reason)
                m_state->close_reason = std::move(reason);
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS

            /**
             * 封口后队列中的请求不能进入业务；结束关系不依赖 worker 继续排空。
             */
            for (auto& queued : m_state->queue)
                queued.EndHandoff(diagnostics::RelationPhase::Cancelled);
#endif
            _CloseRpcEgressSlot(m_state->rpc_egress);
        }
        m_state->cv.notify_all();
        m_state->rpc_work.Notify();
        m_state->http_stop.Notify();
        m_state->rpc_stop.Notify();
        {
            std::lock_guard<std::mutex> lock(m_mtx);
            m_bound_ready = false;
        }
    } catch (...) {
    }
}

result<void> InfraHttpHost::FinalizeNative(bbt::coroutine::Deadline deadline) {
    if (bbt::coroutine::IsInCoroutineContext())
        return result<void>::err(MakeError(ErrorCode::InvalidContext, "Engine finalization requires a native control thread"));
    bool needs_reaper = false;
    auto finalized = m_native->Finalize(deadline, false, needs_reaper);
    if (!needs_reaper)
        return finalized;

    /**
     * infra 的同代解绑重试没有期限参数。把它交给回收线程；调用方只在原期限内等证据。
     */
    NativeEngineReaper::Instance().Submit(m_native);
    std::unique_lock<std::mutex> lock(m_native->mtx);
    if (!m_native->reclaimed.wait_until(lock, deadline, [this] { return !m_native->engine; }))
        return result<void>::err(MakeError(ErrorCode::TimedOut, "Engine native retry has not completed"));
    return result<void>::ok();
}

result<void> InfraHttpHost::NativeEngineHolder::Finalize(
    bbt::coroutine::Deadline deadline, bool on_reaper, bool& needs_reaper) {
    std::unique_lock<std::timed_mutex> native(operations, std::defer_lock);
    if (deadline == bbt::coroutine::Deadline::max())
        native.lock();
    else if (!native.try_lock_until(deadline))
        return result<void>::err(MakeError(ErrorCode::TimedOut, "Engine native control is still active"));

    {
        std::unique_lock<std::mutex> lock(state->mtx);
        if (!state->close_reason)
            return result<void>::err(MakeError(ErrorCode::InvalidContext, "Engine finalization requires a close request"));
        if (!engine)
            return result<void>::ok();
        const auto settled = [this] {
            return !state->http_owner_pending && !state->rpc_owner_pending && state->inflight == 0;
        };
        if (deadline == bbt::coroutine::Deadline::max())
            state->cv.wait(lock, settled);
        else if (!state->cv.wait_until(lock, deadline, settled))
            return result<void>::err(MakeError(ErrorCode::TimedOut, "protocol owners or inbound handlers have not settled"));
    }

    if (std::chrono::steady_clock::now() >= deadline)
        return result<void>::err(MakeError(ErrorCode::TimedOut, "Engine finalization deadline expired"));
    engine->Close();
    if (runner.joinable()) {
        if (finished.wait_until(deadline) != std::future_status::ready)
            return result<void>::err(MakeError(ErrorCode::TimedOut, "Engine Run has not returned"));
        runner.join();
    }
    std::error_code ec;
    if (engine->Phase() == net::EnginePhase::Closing) {
        if (!on_reaper) {
            needs_reaper = true;
            return result<void>::err(EngineError(engine->LastError(), "Engine needs native retry"));
        }
        ec = engine->FinalizeNative();
    }
    const auto phase = engine->Phase();
    {
        std::lock_guard<std::mutex> lock(mtx);
        if (phase != net::EnginePhase::Stopped &&
            !(phase == net::EnginePhase::Idle && !finished.valid())) {
            close_error = EngineError(ec, "Engine did not reach Stopped");
            return result<void>::err(*close_error);
        }
        close_error.reset();
        acceptor.reset();
        dialer.reset();
        engine.reset();
    }
    reclaimed.notify_all();
    return result<void>::ok();
}

InfraHttpHost::~InfraHttpHost() noexcept {
    Close();

    /**
     * 不从析构路径等待 owner、业务或 Run。持有传输与在途状态的整代移交给原生回收线程。
     */
    if (egress_engine())
        NativeEngineReaper::Instance().Submit(m_native);
}

std::optional<bbt::infra::Error> InfraHttpHost::CloseReason() const noexcept {
    std::lock_guard<std::mutex> lock(m_state->mtx);
    return m_state->close_reason;
}
std::optional<bbt::infra::ListenAddress> InfraHttpHost::bound_address() const {
    std::lock_guard<std::mutex> lock(m_mtx);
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
std::shared_ptr<bbt::infra::net::Engine> InfraHttpHost::egress_engine() const {
    std::lock_guard<std::mutex> lock(m_native->mtx);
    return m_native->engine;
}
std::shared_ptr<bbt::infra::net::TcpClient> InfraHttpHost::dialer() const {
    std::lock_guard<std::mutex> lock(m_native->mtx);
    return m_native->dialer;
}
std::optional<bbt::infra::Error> InfraHttpHost::close_error() const {
    std::lock_guard<std::mutex> lock(m_native->mtx);
    return m_native->close_error;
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
