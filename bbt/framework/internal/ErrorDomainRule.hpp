/**
 * @file
 * framework.actor 域专属错误语义校验（机器面，internal/）。
 *
 * 分层约定（与 infra 侧分工）：
 * - infra::ValidateErrorDetails 只做通用结构校验：条目/键/值上限、UTF-8
 * 良构、重复键；不登记任何上层域的保留键表。
 * - 本头承载 framework.actor 域的保留键语义：`expected_sequence` 只允许
 * 出现在该域、值必须是无符号十进制字符串；其他域写入该键按未知保留键
 * 拒绝（语义与 infra 旧实现逐字对齐，不静默放宽）。
 * - 落实边界：本模块在终态入缓存点（OrderedIngress::Complete）、
 * 入站分发出口（InboundDispatcher::Dispatch）、RPC 回复出站边界
 * （InfraHttpHost::_RunRpc）与 RPC 出站错误返回（InfraHttpHost::RpcCall）校验。
 *
 * 规则为编译期直接校验，不引入动态注册或多余表结构。
 */

#pragma once

#include <bbt/framework/Result.hpp>
#include <bbt/infra/common/Result.hpp>

#include <string_view>

namespace bbt::framework {

/**
 * framework.actor 域的保留键常量。域字符串本身与 OrderedTypes.hpp 的
 * kOrderedErrorDomain 同源；此处重复为 string_view 常量，便于不依赖
 * OrderedTypes.hpp 的校验调用方使用。
 */
inline constexpr std::string_view kErrorDomainFrameworkActor =
    "framework.actor";
inline constexpr std::string_view kErrorDetailExpectedSequence =
    "expected_sequence";

namespace detail {

inline bool IsUnsignedDecimal(std::string_view s) noexcept {
    if (s.empty())
        return false;
    for (char ch : s)
        if (ch < '0' || ch > '9')
            return false;
    return true;
}

} // namespace detail

/**
 * 上层域语义校验：在 infra 通用结构校验之外，检查域专属保留键的归属与
 * 值格式。违规拒绝为 ProtocolError。调用前不要求先过
 * infra::ValidateErrorDetails——本函数不替代结构校验。
 */
inline result<void> ValidateErrorDomainRules(const Error& error) {
    for (const auto& [key, val] : error.details) {
        if (key != kErrorDetailExpectedSequence)
            continue;
        if (error.domain != kErrorDomainFrameworkActor)
            return result<void>::err(MakeError(ErrorCode::ProtocolError,
                                               "reserved key outside its owning domain"));
        if (!detail::IsUnsignedDecimal(val))
            return result<void>::err(MakeError(ErrorCode::ProtocolError,
                                               "reserved key value has invalid format"));
    }
    return result<void>::ok();
}

/**
 * 完整边界校验 = infra 通用结构校验 + framework 域语义校验。
 * actor 错误构造点与出站边界统一走本函数；任何违规整体拒绝为
 * ProtocolError，不截断后继续。
 */
inline result<void> ValidateErrorAtBoundary(const Error& error) {
    auto r = bbt::infra::ValidateErrorDetails(error);
    if (!r)
        return r;
    return ValidateErrorDomainRules(error);
}

} // namespace bbt::framework
