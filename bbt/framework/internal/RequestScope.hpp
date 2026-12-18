#pragma once

#include <cstdint>
#include <memory>
#include <string_view>

#include <bbt/coroutine/object/CoRuntimeOnly.hpp>
#include <bbt/framework/RequestContext.hpp>
#include <bbt/framework/Stats.hpp>

#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
#include <bbt/framework/internal/DiagHooks.hpp>
#endif

namespace bbt::framework {

/**
 * @brief 入站执行的本地诊断标识；服务名只借用到作用域构造返回。
 */
struct RequestScopeDiagMeta {
    std::string_view service_name{};
    std::uint64_t service_generation{0};
    std::uint64_t local_attempt_id{0};
};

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
     * @param diag_meta 可选的本地诊断标识；服务名仅在构造调用期间借用。
     */
    explicit RequestScope(std::shared_ptr<const RequestContext> ctx, RequestScopeDiagMeta diag_meta = {});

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
