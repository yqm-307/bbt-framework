#include <bbt/framework/internal/AppRuntimeState.hpp>

#include <chrono>
#include <utility>

#include <bbt/framework/internal/CallOptionsAdapter.hpp>
#include <bbt/framework/internal/InboundDispatcher.hpp>
#include <bbt/framework/internal/NetworkHost.hpp>

namespace bbt::framework {

result<std::string> AppRuntimeState::FindRoute(
    std::string_view service) const {
    if (dynamic_routes && dynamic_routes->HasService(service))
        return dynamic_routes->Resolve(service);

    const auto it = routes.find(std::string(service));
    if (it == routes.end())
        return result<std::string>::err(MakeError(
            ErrorCode::NotFound,
            "find_route: no configured target for service '" +
                std::string(service) + "'"));
    return result<std::string>::ok(it->second);
}

bbt_co_async result<bbt::infra::rpc::Response> AppRuntimeState::Send(
    const bbt::infra::rpc::Request& env,
    const bbt::infra::CallOptions& options, const CallTarget& selection) const {
    using Reply = result<bbt::infra::rpc::Response>;
    if (!bbt::co::IsInCoroutineContext())
        return Reply::err(MakeError(ErrorCode::InvalidContext, "rpc send requires a managed coroutine"));
    if (IsRpcCoroutineCancelled())
        return Reply::err(MakeError(ErrorCode::Cancelled, "rpc send cancelled before routing"));
    if (options.deadline <= std::chrono::steady_clock::now())
        return Reply::err(MakeError(ErrorCode::TimedOut, "rpc send budget expired before routing"));

    const bool local = selection.kind == CallTargetKind::Local;
    std::string target;
    if (local) {
        target = "local://" + env.Service();
    } else if (selection.kind == CallTargetKind::Remote && !selection.endpoint.empty()) {
        target = "tcp://" + selection.endpoint;
    } else {
        auto endpoint = FindRoute(env.Service());
        if (!endpoint)
            return Reply::err(std::move(endpoint.error()));
        target = "tcp://" + endpoint.value();
    }

    /**
     * 公开出站策略在路由授权之后、发送之前调用一次。策略只见只读事实
     * （已解析目标 + 不可改写 envelope + 已适配绝对期限），只能 Allow/Reject
     * 或收紧期限；无策略（nullptr）时逐字保持既有行为。
     */
    bbt::infra::CallOptions opt = options;
    if (rpc_policy) {
        auto d = rpc_policy->Preflight(
            RpcCallView{target, env, opt.deadline});
        if (!d)
            return result<bbt::infra::rpc::Response>::err(d.error());
        const auto& decision = d.value();

        if (decision.kind == RpcPolicyDecision::Kind::Reject)
            return result<bbt::infra::rpc::Response>::err(decision.reject_error);

        /**
         * 只收紧：框架取 min(原期限, 收紧值)，绝不放大策略结果。
         */
        if (decision.tightened_deadline.has_value() &&
            *decision.tightened_deadline < opt.deadline)
            opt.deadline = *decision.tightened_deadline;
    }
    if (IsRpcCoroutineCancelled())
        return Reply::err(MakeError(ErrorCode::Cancelled, "rpc send cancelled before dispatch"));
    if (opt.deadline <= std::chrono::steady_clock::now())
        return Reply::err(MakeError(ErrorCode::TimedOut, "rpc send budget expired before dispatch"));
    if (local) {
        auto request = std::make_unique<bbt::infra::rpc::Request>(env);
        bbt::infra::rpc::detail::RequestContextAccess::Set(*request, {opt.deadline, local_identity, {}});
        return bbt_co_await Dispatch(*request, {}, 0, true);
    }
    auto egress = host.lock();
    if (!egress)
        return result<bbt::infra::rpc::Response>::err(MakeError(
            ErrorCode::RuntimeUnavailable,
            "rpc egress: host client unavailable"));
    return bbt_co_await egress->RpcCall(target, env, opt);
}

void AppRuntimeState::Publish(std::shared_ptr<InboundDispatcher> d) {
    std::lock_guard<std::mutex> lock(mtx);
    /**
     * 最后开放接纳
     */
    dispatcher = std::move(d);
}

/**
 * 放弃指向业务对象的全部边：闭包/表项仍自持的副本不受本调用影响。
 * 先在锁内摘除，锁外析构旧分发与 HTTP 快照。
 */
void AppRuntimeState::Release() noexcept {
    std::shared_ptr<InboundDispatcher> old_dispatcher;
    std::shared_ptr<const bbt::infra::http::ServerHandler> old_http;
    {
        std::lock_guard<std::mutex> lock(mtx);
        old_dispatcher = std::move(dispatcher);
        old_http = std::move(http_handler);
    }
}

void AppRuntimeState::PublishHttp(std::shared_ptr<const bbt::infra::http::ServerHandler> handler) {
    std::shared_ptr<const bbt::infra::http::ServerHandler> old_http;
    {
        std::lock_guard<std::mutex> lock(mtx);
        old_http = std::exchange(http_handler, std::move(handler));
    }
}

std::shared_ptr<const bbt::infra::http::ServerHandler> AppRuntimeState::GetHttpHandler() const {
    std::lock_guard<std::mutex> lock(mtx);
    return http_handler;
}

bbt::infra::result<bbt::infra::http::Response> AppRuntimeState::DispatchHttp(
    bbt::infra::IncomingCallContext context,
    bbt::infra::http::IncomingRequest request) const {
    auto handler = GetHttpHandler();
    if (!handler || !*handler) {
        bbt::infra::http::Response resp;
        resp.status_code = 503;
        resp.headers.emplace_back("Content-Type", "text/plain; charset=utf-8");
        resp.body = "service unavailable";
        return bbt::infra::result<bbt::infra::http::Response>::ok(std::move(resp));
    }
    return (*handler)(std::move(context), std::move(request));
}

std::shared_ptr<InboundDispatcher> AppRuntimeState::GetDispatcher() const {
    std::lock_guard lock(mtx);
    return dispatcher;
}

void AppRuntimeState::RemoveDispatch(const std::string& service) noexcept {
    if (auto dispatcher = GetDispatcher())
        dispatcher->RemoveService(service);
}

bbt_co_async result<bbt::infra::rpc::Response> AppRuntimeState::Dispatch(
    const bbt::infra::rpc::Request& request, const std::function<void()>& on_dispatched,
    std::uint64_t local_attempt_id, bool local) const {
    auto dispatcher = GetDispatcher();
    if (!dispatcher)
        return result<bbt::infra::rpc::Response>::err(MakeError(
            ErrorCode::RuntimeUnavailable,
            "dispatch runtime not published or already released"));
    return bbt_co_await dispatcher->Dispatch(request, on_dispatched, local_attempt_id, local);
}

}
