#pragma once

/**
 * @brief 原生网络控制面。HTTP 和 RPC 协议对象只存在于受管 owner 的栈上。
 * 宿主先关闭业务门，再以值通知 owner；只有 owner 确认释放后才关闭 Engine。
 */
#include <chrono>
#include <cstddef>
#include <condition_variable>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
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

namespace bbt::infra::net {
class TcpClient;
class TcpServer;
}

namespace bbt::framework {
class InfraHttpHost final : public INetworkHost {
public:
    InfraHttpHost(bbt::infra::NetworkLimits limits, bbt::infra::ListenAddress listen,
                  std::string local_identity);
    ~InfraHttpHost() noexcept override;
    void InstallHandler(bbt::infra::http::ServerHandler handler);

    /**
     * 业务入口必须在任何可挂起操作之前调用 on_dispatched（同步校验/入邮箱后）。
     */
    using RpcDispatch = std::function<result<bbt::infra::rpc::Response>(const bbt::infra::rpc::Request&, const std::function<void()>&)>;
    void InstallRpcHandler(RpcDispatch handler);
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
    result<void> Create() override;
    result<void> Start() override;
    void StopAccepting() noexcept override;
    result<void> WaitHandlersDone(bbt::coroutine::Deadline deadline) override;
    bool IsCurrentHandler() const override;

    /**
     * 只封口并发布首因，不等待业务完成或回收 Engine。
     */
    void Close() noexcept override;
    void Close(bbt::infra::Error reason) noexcept override;
    result<void> FinalizeNative(bbt::coroutine::Deadline deadline) override;
    std::optional<bbt::infra::Error> CloseReason() const noexcept override;
    std::optional<bbt::infra::ListenAddress> bound_address() const;
    std::string bound_endpoint() const;
    std::shared_ptr<bbt::infra::net::Engine> egress_engine() const;
    std::shared_ptr<bbt::infra::net::TcpClient> dialer() const;
    const bbt::infra::NetworkLimits& network_limits() const noexcept { return m_limits; }
    std::optional<bbt::infra::Error> close_error() const;
    bool http_owner_released() const;

private:
    struct NativeEngineHolder;
    struct RpcEgressSlot;
    class NativeEngineReaper;

    struct HandlerState {
        std::mutex mtx;

        /* 只串行同步派发与 Actor 入队；业务进入可挂起阶段前解锁。 */
        std::mutex dispatch_mtx;
        std::condition_variable cv;
        std::size_t inflight{0};
        bool open{true};

        /* Close 发布；保留首因。 */
        std::optional<bbt::infra::Error> close_reason;
        bbt::infra::http::ServerHandler http;
        std::unordered_set<std::uint64_t> active_handlers;
        RpcDispatch rpc;
        std::deque<bbt::infra::rpc::AdmissionItem> queue;

        /* One unclaimed worker submission per newly admitted item, under mtx. */
        std::size_t pending_rpc_submissions{0};
        bbt::coroutine::sync::CoWaiter rpc_work;
        std::size_t max_inflight{0};

        /* 仅传控制值；所有字段（除信号）由 mtx 保护。 */
        bbt::coroutine::sync::CoWaiter http_stop;
        std::optional<bbt::coroutine::Deadline> http_deadline;
        std::optional<result<void>> http_start;
        std::optional<result<void>> http_done;
        bool http_owner_pending{false};

        /* 仅在 Create 发布一次；同时取锁时，mtx 先于出站槽锁。 */
        std::shared_ptr<RpcEgressSlot> rpc_egress;
        bbt::coroutine::sync::CoWaiter rpc_stop;
        std::optional<result<void>> rpc_start;
        std::optional<result<void>> rpc_done;
        bool rpc_owner_pending{false};
        bool rpc_seal_server_requested{false};
        bool rpc_server_sealed{false};
        bool rpc_client_ready{false};
        bool rpc_server_ready{false};
    };
    result<void> _StartNative();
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
    const std::shared_ptr<NativeEngineHolder> m_native;
    mutable std::mutex m_mtx;
    bool m_bound_ready{false};
    bbt::infra::ListenAddress m_bound{};
};
}
