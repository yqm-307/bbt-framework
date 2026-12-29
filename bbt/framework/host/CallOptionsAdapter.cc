#include <bbt/framework/internal/CallOptionsAdapter.hpp>

#include <algorithm>

#include <bbt/coroutine/detail/Processer.hpp>

namespace bbt::framework {

/**
 * 锁定的 coroutine 版本不提供当前取消令牌接口。直接读取协程级 RequestCancel 的状态，
 * 不创建 waiter、不挂起；把版本相关的运行时查询隔离在此处。
 */
bool IsRpcCoroutineCancelled() noexcept {
    const auto worker = bbt::co::detail::Processer::TryGetLocalProcesser();
    const auto* coroutine = worker ? worker->GetCurrentCoroutine() : nullptr;
    return coroutine && coroutine->IsCancelRequested();
}

result<bbt::co::Deadline> ResolveCallDeadline(
    const RequestContext* parent,
    std::optional<bbt::co::Deadline> deadline,
    bbt::co::Deadline now) {
    using bbt::co::Deadline;

    auto effective = deadline.value_or(Deadline::max());
    if (parent)
        effective = std::min(effective, parent->deadline);
    if (effective == Deadline::max())
        return result<Deadline>::err(MakeError(
            ErrorCode::InvalidArgument,
            parent ? "no finite call budget inherited from parent request"
                   : "top-level call requires a finite deadline"));
    if (effective <= now)
        return result<Deadline>::err(MakeError(
            ErrorCode::TimedOut,
            "call budget already expired before egress io"));
    return result<Deadline>::ok(effective);
}

}
