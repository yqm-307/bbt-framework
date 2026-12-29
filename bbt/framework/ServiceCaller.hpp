#pragma once

#include <cstdint>
#include <memory>
#include <string_view>
#include <utility>
#include <vector>

#include <bbt/coroutine/syntax/Async.hpp>
#include <bbt/framework/CallOptions.hpp>
#include <bbt/framework/CoRpc.hpp>
#include <bbt/framework/Object.hpp>
#include <bbt/framework/Result.hpp>
#include <bbt/framework/Route.hpp>

namespace bbt::framework {

struct AppRuntimeState;
class CoServiceBase;

/**
 * @brief 可显式交给组件的服务出站能力，不延长源服务或 App 寿命。
 * 使用时须在受管协程内；未接线或失效时不消耗有序票据。
 */
class ServiceCaller : public bbt::co::CoRuntimeOnly {
public:
    /**
     * @brief 按 options.target 选择目标，继承当前请求预算或使用显式有限期限。
     */
    bbt_co_async result<CoRpcResp> Call(
        std::string_view service_name, std::string_view method_name,
        const CoRpcReq& request, const RouteFields& custom = {}, const CallOptions& options = {}) const;

    /**
     * @brief 使用 protobuf descriptor 和 ProtoCodec 发送请求并解码回复。
     */
    template <class Req, class Resp>
    bbt_co_async result<Resp> Call(
        std::string_view service_name, std::string_view method_name,
        const Req& request, const RouteFields& custom = {}, const CallOptions& options = {}) const;

private:
    explicit ServiceCaller(ObjectHandle source, bool require_request_context = false)
        : m_source(std::move(source)),
          m_require_request_context(require_request_context) {}

    std::shared_ptr<AppRuntimeState> _AcquireEgress() const;
    bbt_co_async result<std::vector<std::uint8_t>> _CallSend(
        std::string_view service_name, std::string_view method_name,
        std::string_view request_schema, std::string_view response_schema,
        std::vector<std::uint8_t> payload, const RouteFields& custom, const CallOptions& options) const;

    ObjectHandle m_source;
    bool m_require_request_context = false;
    friend class CoServiceBase;
};

}

#include <bbt/framework/__TServiceCaller.hpp>
