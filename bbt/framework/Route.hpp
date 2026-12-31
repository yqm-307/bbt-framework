/**
 * @brief 用服务名和方法名指定调用目标，用 custom 传递有大小限制的路由字段。
 * 不支持的路由策略或字段由路由层以 UnsupportedRoute 拒绝。
 */
#pragma once

#include <string>
#include <utility>
#include <vector>

#include <bbt/framework/Result.hpp>

namespace bbt::framework {

/**
 * custom 路由字段的固定载体。
 */
struct RouteFields {
    std::vector<std::pair<std::string, std::string>> values;
};

}
