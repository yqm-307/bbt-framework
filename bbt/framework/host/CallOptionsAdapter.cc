#include <bbt/framework/internal/CallOptionsAdapter.hpp>

#include <algorithm>

#include <bbt/coroutine/detail/Processer.hpp>

namespace bbt::framework {

/**
 * 上游契约缺口（已登记，待 bbtools-coroutine 提供公开无挂起取消状态查询接口后替换）：
 * 锁定的 coroutine 版本（65da45e885c77ad9445d3d45abd8b0cdc89f59a1）未公开当前协程
 * 取消状态查询 API，此处仅集中隔离对 detail/Processer.hpp 的内部耦合，不创建 waiter、
 * 不挂起，也不将内部细节暴露为 framework 公共契约。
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
