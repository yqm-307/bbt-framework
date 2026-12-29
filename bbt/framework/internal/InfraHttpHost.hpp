#pragma once

/**
 * @brief 协议宿主：装配共享传输，HTTP 和 RPC 协议对象只留在受管 owner 上。
 * Close 只关业务门和协议；共享 Engine 由运行它的原生宿主管理。
 */
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <type_traits>
#include <unordered_set>
#include <utility>
#include <bbt/coroutine/sync/CoWaiter.hpp>
#include <bbt/coroutine/syntax/Async.hpp>
#include <bbt/infra/http/Server.hpp>
#include <bbt/infra/net/Engine.hpp>
#include <bbt/infra/rpc/Admission.hpp>
#include <bbt/infra/rpc/Options.hpp>
#include <bbt/infra/rpc/Request.hpp>
#include <bbt/infra/rpc/Response.hpp>
#include <bbt/framework/internal/NetworkHost.hpp>
#include <bbt/framework/internal/HostGate.hpp>

#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
#include <bbt/framework/internal/DiagHooks.hpp>
#endif

namespace bbt::infra::net {
class TcpClient;
class TcpServer;
}

namespace bbt::framework {
class InfraHttpHost final : public INetworkHost {
    using UncorrelatedRpcDispatch = std::function<result<bbt::infra::rpc::Response>(
        const bbt::infra::rpc::Request&, const std::function<void()>&)>;

public:
    InfraHttpHost(bbt::infra::NetworkLimits limits, bbt::infra::ListenAddress listen,
                  std::string local_identity, detail::HostGate::OnRunFailure on_failure = {},
                  std::shared_ptr<bbt::infra::net::Engine> engine = {},
                  std::shared_ptr<detail::HostGate> host_gate = {});
    ~InfraHttpHost() noexcept override;
    void InstallHandler(bbt::infra::http::ServerHandler handler);

    /**
     * @brief 业务入口必须在任何可挂起操作之前调用 on_dispatched（同步校验或入邮箱后）。
     *
     * local_attempt_id 只用于本地诊断关联；0 表示没有关联标识。
     */
    using RpcDispatch = std::function<result<bbt::infra::rpc::Response>(
        const bbt::infra::rpc::Request& request, const std::function<void()>& on_dispatched,
        std::uint64_t local_attempt_id)>;

    void InstallRpcHandler(RpcDispatch handler);

    /**
     * @brief 允许不读取本地尝试标识的业务入口沿用双参数签名。
     *
     * @param handler 由宿主保存；空回调清除已安装的入口。
     */
    template <typename Handler, std::enable_if_t<std::is_convertible_v<Handler, UncorrelatedRpcDispatch> &&
                                                     !std::is_convertible_v<Handler, RpcDispatch>,
                                                 int> = 0>
    void InstallRpcHandler(Handler&& handler) {
        UncorrelatedRpcDispatch dispatch(std::forward<Handler>(handler));
        if (!dispatch) {
            InstallRpcHandler({});
            return;
        }
        InstallRpcHandler([dispatch = std::move(dispatch)](const bbt::infra::rpc::Request& request,
                                                           const std::function<void()>& on_dispatched, std::uint64_t) {
            return dispatch(request, on_dispatched);
        });
    }

    bool has_rpc_client() const;
    bool has_rpc_server() const;
    bool rpc_server_closed() const;
    bool rpc_owner_released() const;

    /**
     * 只在协程内经非拥有句柄转发；关闭时 owner 等待已接纳的调用退出。
     */
    bbt_co_async result<bbt::infra::rpc::Response> RpcCall(
        std::string_view target, const bbt::infra::rpc::Request& request, const bbt::infra::CallOptions& options);
    bbt_co_async result<void> RpcSend(
        std::string_view target, const bbt::infra::rpc::Request& request, const bbt::infra::rpc::SendOptions& options);

    /**
     * @brief 幂等装配拨号源；无监听地址时不装配入站角色。Start 才发布并等待共享 Engine。
     */
    result<void> Create() override;
    bbt_co_async result<void> Start(bbt::co::Deadline deadline) override;
    void StopAccepting() noexcept override;
    bbt_co_async result<void> WaitHandlersDone(bbt::co::Deadline deadline) override;
    bool IsCurrentHandler() const override;

    /**
     * 只封口并发布首因，不等待业务完成或回收 Engine。
     */
    void Close(bbt::infra::Error reason) noexcept override;
    bbt_co_async result<void> CoWaitOwnersReleased(bbt::co::Deadline deadline) override;
    std::optional<bbt::infra::Error> CloseReason() const noexcept override;
    std::optional<bbt::infra::ListenAddress> bound_address() const;
    std::string bound_endpoint() const;
    std::shared_ptr<bbt::infra::net::Engine> SharedEngine() const;
    std::shared_ptr<bbt::infra::net::TcpClient> Dialer() const;
    const bbt::infra::NetworkLimits& network_limits() const noexcept { return m_limits; }
    bool http_owner_released() const;

private:
    struct RpcEgressSlot;

    struct QueuedRpc {
        bbt::infra::rpc::AdmissionItem item;
        std::uint64_t local_attempt_id;
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
        diagnostics::detail::RelationToken handoff_token{};

        void EndHandoff(diagnostics::RelationPhase phase) noexcept;
#endif
    };

    struct HandlerState {
        std::mutex mtx;

        /* 只串行同步派发与 Actor 入队；业务进入可挂起阶段前解锁。 */
        std::mutex dispatch_mtx;

        /* CoApp 串行化生命周期转换；waiter 仅需单等待槽位。 */
        bbt::co::sync::CoWaiter drain_waiter;
        std::size_t inflight{0};
        bool open{true};

        /* Close 发布；保留首因。 */
        std::optional<bbt::infra::Error> close_reason;
        bbt::infra::http::ServerHandler http;
        std::unordered_set<std::uint64_t> active_handlers;
        RpcDispatch rpc;
        std::deque<QueuedRpc> queue;

        /* One unclaimed worker submission per newly admitted item, under mtx. */
        std::size_t pending_rpc_submissions{0};
        bbt::co::sync::CoWaiter rpc_work;
        std::size_t max_inflight{0};

        /* 仅传控制值；所有字段（除信号）由 mtx 保护。 */
        bbt::co::sync::CoWaiter http_stop;
        std::optional<bbt::co::Deadline> http_deadline;
        std::optional<result<void>> http_start;
        std::optional<result<void>> http_done;
        bool http_owner_pending{false};

        /* 仅在 Create 发布一次；同时取锁时，mtx 先于出站槽锁。 */
        std::shared_ptr<RpcEgressSlot> rpc_egress;
        bbt::co::sync::CoWaiter rpc_stop;
        std::optional<result<void>> rpc_start;
        std::optional<result<void>> rpc_done;
        bool rpc_owner_pending{false};
        bool rpc_seal_server_requested{false};
        bool rpc_server_sealed{false};
        bool rpc_client_ready{false};
        bool rpc_server_ready{false};
    };
    bbt_co_async result<void> _Start(bbt::co::Deadline deadline);
    bbt_co_async result<void> _WaitFor(bbt::co::Deadline deadline, const std::function<bool()>& ready,
                                       const char* timeout_message);
    static void _SubmitHttpOwner(std::shared_ptr<HandlerState> state,
                                 std::shared_ptr<bbt::infra::net::TcpServer> acceptor,
                                 bbt::infra::NetworkLimits limits);
    bbt_co_async static result<void> _ServeHttp(const std::shared_ptr<HandlerState>& state,
                                                const std::shared_ptr<bbt::infra::net::TcpServer>& acceptor,
                                                const bbt::infra::NetworkLimits& limits);
    static std::shared_ptr<RpcEgressSlot> _CreateRpcEgressSlot();
    static void _CloseRpcEgressSlot(const std::shared_ptr<RpcEgressSlot>& slot);
    static void _SubmitRpcOwner(const std::shared_ptr<HandlerState>& state,
                                const std::shared_ptr<bbt::infra::net::TcpClient>& dialer,
                                const std::shared_ptr<bbt::infra::net::TcpServer>& acceptor,
                                const bbt::infra::rpc::ClientOptions& client_options,
                                const std::optional<bbt::infra::rpc::ServerOptions>& server_options);
    bbt_co_async static result<void> _ServeRpc(const std::shared_ptr<HandlerState>& state,
                                               const std::shared_ptr<bbt::infra::net::TcpClient>& dialer,
                                               const std::shared_ptr<bbt::infra::net::TcpServer>& acceptor,
                                               const bbt::infra::rpc::ClientOptions& client_options,
                                               const std::optional<bbt::infra::rpc::ServerOptions>& server_options);
    static result<bbt::infra::http::Response> _InvokeHttp(
        const std::shared_ptr<HandlerState>&, bbt::infra::IncomingCallContext,
        bbt::infra::http::IncomingRequest);
    static result<void> _AdmitRpc(const std::shared_ptr<HandlerState>&,
                                  bbt::infra::rpc::AdmissionItem&&);
    bbt_co_async static void _SubmitRpcWorkers(const std::shared_ptr<HandlerState>&);
    bbt_co_async static void _RunRpc(const std::shared_ptr<HandlerState>&, bool submit_failed = false);
    const bbt::infra::NetworkLimits m_limits;
    const bbt::infra::ListenAddress m_listen;
    const std::string m_local_identity;
    const std::shared_ptr<HandlerState> m_state;
    const detail::HostGate::OnRunFailure m_on_run_failure;
    const bool m_borrows_engine;
    const std::shared_ptr<detail::HostGate> m_host_gate;
    std::shared_ptr<bbt::infra::net::Engine> m_engine;
    std::shared_ptr<bbt::infra::net::TcpServer> m_acceptor;
    std::shared_ptr<bbt::infra::net::TcpClient> m_dialer;
    bbt::infra::net::EngineConfig m_config;
    std::optional<bbt::infra::rpc::ClientOptions> m_rpc_client_options;
    std::optional<bbt::infra::rpc::ServerOptions> m_rpc_server_options;
    bool m_started{false};
    bool m_bound_ready{false};
    bbt::infra::ListenAddress m_bound{};
};
}
