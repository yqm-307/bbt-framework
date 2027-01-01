#pragma once

#include <bbt/framework/internal/ServiceBase.hpp>

namespace bbt::framework {

template <class Req, class Resp>
bbt_co_async result<Resp> CoServiceBase::call(
    std::string_view service_name,
    std::string_view method_name,
    const Req& request,
    const RouteFields& custom,
    const CallOptions& options) {
    return bbt_co_await ServiceCaller{Handle(), true}.Call<Req, Resp>(service_name, method_name, request, custom, options);
}

}
