#pragma once

#include <system_error>
#include <bbt/coroutine/runtime/RuntimeMain.hpp>

namespace bbt::framework {

/**
 * @brief 在 RuntimeMain 的 setup 阶段预约宿主，避免主任务先于 hook 发布。
 */
bbt_co_native_only void PrepareHostRuntime();

/**
 * @brief 提交后在原生 main 线程运行共享 Engine；未发布时保留主任务退出码。
 */
bbt_co_native_only int HostHook(bbt::co::HostHookContext& ctx) noexcept;

/**
 * @brief 原生侧重试同一待回收 Engine；只有确认 Stopped 才释放责任。
 */
bbt_co_native_only std::error_code FinalizePendingEngine() noexcept;

/**
 * @brief 是否仍有一个已从 Run 返回、尚未确认物理收口的 Engine。
 */
bbt_co_native_only bool HasPendingEngine() noexcept;

}

/**
 * @brief 从 bbtco_main() 进入带共享网络宿主的 Co Runtime。
 */
#define BBT_FRAMEWORK_MAIN()                                           \
    int main() {                                                       \
        return ::bbt::co::RuntimeMain::RunWithSetupAndHostHook(        \
                   &::bbt::framework::PrepareHostRuntime, &bbtco_main, \
                   &::bbt::framework::HostHook)                        \
            .exit_code;                                                \
    }

/**
 * @brief 同上，透传 argc/argv 至 bbtco_main。
 */
#define BBT_FRAMEWORK_MAIN_WITH_ARGS()                                             \
    int main(int argc, char** argv) {                                              \
        return ::bbt::co::RuntimeMain::RunWithSetupArgsAndHostHook(                \
                   argc, argv, &::bbt::framework::PrepareHostRuntime, &bbtco_main, \
                   &::bbt::framework::HostHook)                                    \
            .exit_code;                                                            \
    }

/**
 * @brief 在 Runtime Start 前运行应用的 setup_runtime()。
 */
#define BBT_FRAMEWORK_MAIN_WITH_SETUP()                         \
    int main() {                                                \
        return ::bbt::co::RuntimeMain::RunWithSetupAndHostHook( \
                   +[] {                                        \
                       setup_runtime();                         \
                       ::bbt::framework::PrepareHostRuntime();  \
                   },                                           \
                   &bbtco_main, &::bbt::framework::HostHook)    \
            .exit_code;                                         \
    }

/**
 * @brief 在 Runtime Start 前运行 setup_runtime()，并透传 argc/argv。
 */
#define BBT_FRAMEWORK_MAIN_WITH_SETUP_AND_ARGS()                    \
    int main(int argc, char** argv) {                               \
        return ::bbt::co::RuntimeMain::RunWithSetupArgsAndHostHook( \
                   argc, argv,                                      \
                   +[] {                                            \
                       setup_runtime();                             \
                       ::bbt::framework::PrepareHostRuntime();      \
                   },                                               \
                   &bbtco_main, &::bbt::framework::HostHook)        \
            .exit_code;                                             \
    }
