#pragma once

#include <optional>
#include <string>
#include <utility>

#include <bbt/coroutine/object/CoRuntimeOnly.hpp>
#include <bbt/coroutine/sync/WaitTypes.hpp>
#include <bbt/infra/common/CoWait.hpp>

namespace bbt::framework {

enum class CallTargetKind {
    Route,
    Local,
    Remote
};

/**
 * @brief 显式选择逻辑路由、本进程分发或远端 TCP；远端失败不回落到本地。
 */
struct CallTarget {
    CallTargetKind kind = CallTargetKind::Route;
    std::string endpoint;

    static CallTarget Route() { return {CallTargetKind::Route, {}}; }
    static CallTarget Local() { return {CallTargetKind::Local, {}}; }
    static CallTarget Remote(std::string target_endpoint = {}) {
        return {CallTargetKind::Remote, std::move(target_endpoint)};
    }
};

/**
 * @brief 单次出站调用的选项（期限与目标选择）；仅限受管协程域内使用。
 */
struct CallOptions : public bbt::co::CoRuntimeOnly {
    std::optional<bbt::co::Deadline> deadline;
    CallTarget target = CallTarget::Route();
};

}
