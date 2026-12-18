#pragma once

#include <cstdint>
#include <memory>

#include <bbt/coroutine/object/CoRuntimeOnly.hpp>
#include <bbt/framework/RequestContext.hpp>
#include <bbt/framework/Stats.hpp>

#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
#include <bbt/framework/internal/DiagHooks.hpp>
#endif

namespace bbt::framework {

/**
 * @brief 将请求上下文绑定到当前受管协程，挂起恢复或跨 worker 时仍可读取。
 *
 * 内层作用域遮蔽外层；必须在所属协程退出前析构。不支持原生线程绑定。
 */
class RequestScope : public bbt::coroutine::CoRuntimeOnly {
public:
    /**
     * @brief 绑定当前协程；上下文为空或不在受管协程时不登记。
     *
     * @param ctx 由作用域共享持有的请求上下文。
     */
    explicit RequestScope(std::shared_ptr<const RequestContext> ctx);

    ~RequestScope();
    RequestScope(const RequestScope&) = delete;
    RequestScope& operator=(const RequestScope&) = delete;

private:
    std::shared_ptr<const RequestContext> ctx_;
    std::uint64_t co_id_{0};
    std::uint64_t token_{0};
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
    [[maybe_unused]] std::uint8_t m_diag_flag : 1;
    diagnostics::detail::RelationToken diag_token_;
#endif
};

}
