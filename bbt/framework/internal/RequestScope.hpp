#pragma once

#include <cstdint>
#include <memory>

#include <bbt/coroutine/object/CoRuntimeOnly.hpp>
#include <bbt/framework/RequestContext.hpp>

namespace bbt::framework {

/**
 * @brief 将请求上下文绑定到当前受管协程，挂起恢复或跨 worker 时仍可读取。
 *
 * 内层作用域遮蔽外层；必须在所属协程退出前析构。不支持原生线程绑定。
 */
class RequestScope : public bbt::coroutine::CoRuntimeOnly {
public:
    /**
     * ctx 为 null 或没有受管协程时不登记。
     */
    explicit RequestScope(std::shared_ptr<const RequestContext> ctx);
    ~RequestScope();
    RequestScope(const RequestScope&) = delete;
    RequestScope& operator=(const RequestScope&) = delete;

private:
    std::shared_ptr<const RequestContext> ctx_;
    std::uint64_t co_id_{0};
    std::uint64_t token_{0};
};

}
