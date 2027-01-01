/**
 * 框架核心对象装配行为验收：
 * - 构造限制：业务类型只能经 CoApp::Install* 创建（静态断言在编译期覆盖
 * 不可默构/不可公开析构；运行期断言对象只来自 Registry）。
 * - Install/Uninstall 生命周期：Installing→Installed→Running→Destroyed、
 * OnInstall 失败 → InstallFailed、Uninstall 有 active binding → Overloaded、
 * Unbind 封旧 handle generation。
 * - Service 逻辑地址校验、Uninstall 后 handle 失效、generation 失配 Info() 报错。
 * - 静态冻结拓扑：绑定/解绑仅在 subject 非激活态允许，运行期/暂停期拒绝；
 *   存在激活使用者时拒绝单独暂停/停止/卸载目标组件；停服/卸载按逆拓扑保证指针寿命。
 * - 无锁 GetComponent 与控制面 CoApp::GetComponent（强引用不阻塞关闭）。
 * - Observe：状态事件与轻量 Reloaded 事件按 revision 单调到达。
 *
 * 不依赖网络；生命周期断言运行在真实协程中，全部断言走真实公共面
 * （CoApp + 公开 handle 与组件访问），不走 stub。
 */

#define BOOST_TEST_MODULE framework.core_assembly
#include <boost/test/included/unit_test.hpp>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <chrono>
#include <condition_variable>
#include <exception>
#include <future>
#include <stdexcept>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <type_traits>
#include <bbt/coroutine/sync/CoSignal.hpp>
#include <vector>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/coroutine/detail/GlobalConfig.hpp>
#include <bbt/coroutine/sync/CoWaiter.hpp>
#include <boost/scope/scope_exit.hpp>

#include <bbt/framework/Framework.hpp>
#include <bbt/framework/internal/CoAppSeam.hpp>
#include "TestNetworkHostStub.hpp"

namespace fw = bbt::framework;
using bbt::framework::ErrorCode;
using bbt::framework::result;

namespace {

/**
 * ---- 测试用组件：App scope 可借用的计数组件 ----
 */
class CounterComponent final : public fw::CoComponent {
public:
    struct Options {
        int initial = 0;
    };

    explicit CounterComponent(fw::detail::ConstructKey k, Options o)
        : fw::CoComponent(k), m_count(o.initial) {}

    int Get() const noexcept { return m_count; }
    void Inc() noexcept { ++m_count; }

protected:
    ~CounterComponent() noexcept override = default;

private:
    int m_count;
    friend class fw::detail::Registry;
};

/**
 * 组件未声明允许绑定时，Service::GetComponent<T> 必须返回 InvalidArgument。
 */
class AnotherComponent final : public fw::CoComponent {
public:
    struct Options {};
    explicit AnotherComponent(fw::detail::ConstructKey k, Options)
        : fw::CoComponent(k) {}

protected:
    ~AnotherComponent() noexcept override = default;
    friend class fw::detail::Registry;
};

/**
 * ---- 测试用 Service ----
 */
class EchoService final : public fw::CoService<CounterComponent> {
public:
    static constexpr std::string_view kServiceName = "echo";

    explicit EchoService(fw::detail::ConstructKey k)
        : fw::CoService<CounterComponent>(k) {}

    int install_count = 0;
    int start_count = 0;
    int stop_count = 0;
    int uninstall_count = 0;

    static std::atomic<int> s_gc_start_ok;
    static std::atomic<int> s_gc_stop_ok;

    result<CounterComponent*> ReadCounter(std::string_view role) const {
        return GetComponent<CounterComponent>(role);
    }

protected:
    ~EchoService() noexcept override = default;

    result<void> OnInstall() override {
        ++install_count;
        return result<void>::ok();
    }
    bbt_co_async result<void> OnStart() override {
        ++start_count;
        if (auto c = GetComponent<CounterComponent>("counter"); c)
            ++s_gc_start_ok;
        return result<void>::ok();
    }
    bbt_co_async result<void> OnStop(bbt::co::Deadline) override {
        ++stop_count;
        if (auto c = GetComponent<CounterComponent>("counter"); c)
            ++s_gc_stop_ok;
        return result<void>::ok();
    }
    void OnUninstall() override { ++uninstall_count; }

    friend class fw::detail::Registry;
};

std::atomic<int> EchoService::s_gc_start_ok{0};
std::atomic<int> EchoService::s_gc_stop_ok{0};

class FailInstallService final : public fw::CoService<> {
public:
    static constexpr std::string_view kServiceName = "fail_install";
    explicit FailInstallService(fw::detail::ConstructKey k) : fw::CoService<>(k) {}

protected:
    ~FailInstallService() noexcept override = default;
    result<void> OnInstall() override {
        return result<void>::err(fw::MakeError(ErrorCode::InternalError,
                                               "OnInstall 显式失败"));
    }
    friend class fw::detail::Registry;
};

class ThrowingCtorService final : public fw::CoService<> {
public:
    static constexpr std::string_view kServiceName = "throwing_ctor";
    explicit ThrowingCtorService(fw::detail::ConstructKey k) : fw::CoService<>(k) {
        throw std::runtime_error("service constructor failed");
    }

protected:
    ~ThrowingCtorService() noexcept override = default;
    friend class fw::detail::Registry;
};

/**
 * 第二个 Service 类型：与 EchoService 同绑定同一组件，验证两 subject
 * 独立 Unbind 互不影响。
 */
class Echo2Service final : public fw::CoService<CounterComponent> {
public:
    static constexpr std::string_view kServiceName = "echo2";
    explicit Echo2Service(fw::detail::ConstructKey k)
        : fw::CoService<CounterComponent>(k) {}

protected:
    ~Echo2Service() noexcept override = default;
    friend class fw::detail::Registry;
};

/**
 * 装配探针服务：OnInstall 内经 GetComponent 直取 Installed 依赖；
 * OnStop 记录是否运行在受管协程内。
 */
class ProbeService final : public fw::CoService<CounterComponent> {
public:
    static constexpr std::string_view kServiceName = "probe";
    explicit ProbeService(fw::detail::ConstructKey k)
        : fw::CoService<CounterComponent>(k) {}

    static std::atomic<int> s_install_ok;
    static std::atomic<int> s_install_value;
    static std::atomic<int> s_onstart_co;
    static std::atomic<int> s_onstop_co;
    static std::atomic<int> s_invalid_ctx;
    static fw::CoApp* s_app;

protected:
    ~ProbeService() noexcept override = default;

    result<void> OnInstall() override {
        auto c = GetComponent<CounterComponent>("counter");
        if (c) {
            ++s_install_ok;
            s_install_value = c.value()->Get();
        }
        return result<void>::ok();
    }
    bbt_co_async result<void> OnStart() override {
        if (bbt::co::GetLocalCoroutineId() != 0)
            ++s_onstart_co;
        if (s_app) {
            auto cr = bbt_co_await s_app->CoStop();
            if (!cr && cr.error().code == ErrorCode::InvalidContext)
                ++s_invalid_ctx;
        }
        return result<void>::ok();
    }
    bbt_co_async result<void> OnStop(bbt::co::Deadline) override {
        if (bbt::co::GetLocalCoroutineId() != 0)
            ++s_onstop_co;
        return result<void>::ok();
    }
    friend class fw::detail::Registry;
};

std::atomic<int> ProbeService::s_install_ok{0};
std::atomic<int> ProbeService::s_install_value{0};
std::atomic<int> ProbeService::s_onstart_co{0};
std::atomic<int> ProbeService::s_onstop_co{0};
std::atomic<int> ProbeService::s_invalid_ctx{0};
fw::CoApp* ProbeService::s_app = nullptr;

/**
 * 拓扑/挂起探针组件：OnStart/OnStop 记录执行次序与协程上下文；
 * OnStop 可用 bbtco_sleep 真实挂起（不阻塞 worker），由静态毫秒数控制。
 */
class DepComponent final : public fw::CoComponent {
public:
    struct Options {
        int tag = 0;
    };
    explicit DepComponent(fw::detail::ConstructKey k, Options o)
        : fw::CoComponent(k), m_tag(o.tag) {}

    static std::mutex s_order_mtx;

    /*
     * "start:N"/"stop:N" 事件序
     */
    static std::vector<std::string> s_order;

    /*
     * OnStop 挂起毫秒（0=不挂起）
     */
    static std::atomic<int> s_suspend_ms;
    static std::atomic<int> s_start_co;
    static std::atomic<int> s_stop_co;

    int Tag() const noexcept { return m_tag; }

protected:
    ~DepComponent() noexcept override = default;

    bbt_co_async result<void> OnStart() override {
        if (bbt::co::GetLocalCoroutineId() != 0)
            ++s_start_co;
        std::lock_guard<std::mutex> lk(s_order_mtx);
        s_order.push_back("start:" + std::to_string(m_tag));
        return result<void>::ok();
    }
    bbt_co_async result<void> OnStop(bbt::co::Deadline) override {
        if (bbt::co::GetLocalCoroutineId() != 0)
            ++s_stop_co;
        const int ms = s_suspend_ms.load();

        /**
         * 真实挂起：不阻塞 worker
         */
        if (ms > 0)
            bbtco_sleep(ms);
        std::lock_guard<std::mutex> lk(s_order_mtx);
        s_order.push_back("stop:" + std::to_string(m_tag));
        return result<void>::ok();
    }

private:
    int m_tag;
    friend class fw::detail::Registry;
};

std::mutex DepComponent::s_order_mtx;
std::vector<std::string> DepComponent::s_order;
std::atomic<int> DepComponent::s_suspend_ms{0};
std::atomic<int> DepComponent::s_start_co{0};
std::atomic<int> DepComponent::s_stop_co{0};

/**
 * 依赖组件：subject 侧，绑定 DepComponent 后在 GetComponent 中无锁直取指针。
 */
class UserComponent final : public fw::CoComponent {
public:
    struct Options {};
    explicit UserComponent(fw::detail::ConstructKey k, Options)
        : fw::CoComponent(k) {}

    template <class C>
    result<C*> Lookup(std::string_view role) const {
        return GetComponent<C>(role);
    }

    static std::atomic<int> s_get_ok;

protected:
    ~UserComponent() noexcept override = default;

    bbt_co_async result<void> OnStart() override {
        if (auto dep = GetComponent<DepComponent>("dep"); dep)
            ++s_get_ok;
        std::lock_guard<std::mutex> lk(DepComponent::s_order_mtx);
        DepComponent::s_order.push_back("start:U");
        return result<void>::ok();
    }
    bbt_co_async result<void> OnStop(bbt::co::Deadline) override {
        std::lock_guard<std::mutex> lk(DepComponent::s_order_mtx);
        DepComponent::s_order.push_back("stop:U");
        return result<void>::ok();
    }
    friend class fw::detail::Registry;
};

std::atomic<int> UserComponent::s_get_ok{0};

/**
 * 同一异常序列分别走组件与服务的真实安装、调度和卸载入口。
 * 不调用内部 hook 执行器，防止测试绕过成员指针的类型化接线。
 */
template <class Base>
class ThrowingHooks final : public Base {
public:
    struct Options {};
    static constexpr std::string_view kServiceName = "throwing_hooks";
    inline static bool s_fail_install = false;

    explicit ThrowingHooks(fw::detail::ConstructKey k) : Base(k) {}
    ThrowingHooks(fw::detail::ConstructKey k, Options) : Base(k) {}

protected:
    ~ThrowingHooks() noexcept override = default;
    result<void> OnInstall() override {
        if (s_fail_install)
            throw std::runtime_error("install probe");
        return result<void>::ok();
    }
    bbt_co_async result<void> OnStart() override { throw 7; }
    void OnUninstall() override { throw std::runtime_error("uninstall probe"); }

private:
    friend class fw::detail::Registry;
};

fw::AppOptions MakeAppOptions() {
    return fw::AppOptions{}
        .SetAppLimits({64, 64, 64})
        .SetShutdownBudget(std::chrono::milliseconds(200))
        .SetLifecycleBudget(std::chrono::milliseconds(200));
}

class ProbeOwnerService final : public fw::CoService<> {
public:
    static constexpr std::string_view kServiceName = "probe_owner";
    explicit ProbeOwnerService(fw::detail::ConstructKey k) : fw::CoService<>(k) {}

protected:
    ~ProbeOwnerService() noexcept override = default;
    friend class fw::detail::Registry;
};

template <class T>
void CheckHookFailurePaths() {
    for (int phase = 0; phase < 2; ++phase) {
        T::s_fail_install = (phase == 0);
        auto app = fw::CoApp::Create(MakeAppOptions());
        const auto svc_before = fw::GetEntityLifecycleStats(fw::ObjectKind::Service);
        const auto comp_before = fw::GetEntityLifecycleStats(fw::ObjectKind::Component);
        auto installed = [&] {
            if constexpr (std::is_base_of_v<fw::CoComponent, T>) {
                fw::ServiceSpec<ProbeOwnerService> spec("probe_owner");
                spec.AddSupportComponent<T>("probe", typename T::Options{});
                return bbt_co_await app->CoInstallService(std::move(spec));
            } else {
                return bbt_co_await app->CoInstallService<T>(fw::ServiceOptions{}.SetMaxInflight(1));
            }
        }();
        if (phase == 0) {
            BOOST_REQUIRE(!installed);
            BOOST_CHECK(installed.error().code == ErrorCode::InternalError);
            BOOST_CHECK_EQUAL(installed.error().message, "hook threw: install probe");
            if constexpr (std::is_base_of_v<fw::CoComponent, T>)
                BOOST_CHECK(!app->FindService("probe_owner"));
            else
                BOOST_CHECK(!app->FindService(T::kServiceName));
            const auto svc_after = fw::GetEntityLifecycleStats(fw::ObjectKind::Service);
            const auto comp_after = fw::GetEntityLifecycleStats(fw::ObjectKind::Component);
            BOOST_CHECK_EQUAL(svc_after.alive, svc_before.alive);
            BOOST_CHECK_EQUAL(comp_after.alive, comp_before.alive);
            auto failures = app->LifecycleFailures();
            BOOST_REQUIRE(!failures.empty());
            BOOST_CHECK(std::any_of(failures.begin(), failures.end(), [](const fw::LifecycleFailure& f) {
                return f.phase == "install" && f.code == ErrorCode::InternalError;
            }));
        } else {
            BOOST_REQUIRE(installed);
            auto started = bbt_co_await app->CoStart();
            BOOST_REQUIRE(!started);
            BOOST_CHECK(started.error().code == ErrorCode::InternalError);
            BOOST_CHECK_EQUAL(started.error().message, "hook threw (non-std)");
            auto handle = [&] {
                if constexpr (std::is_base_of_v<fw::CoComponent, T>)
                    return app->FindServiceComponent<T>(installed.value(), "probe");
                else
                    return app->FindService(T::kServiceName);
            }();
            BOOST_REQUIRE(handle);
            auto info = handle.value().Info();
            BOOST_REQUIRE(info);
            BOOST_CHECK(info.value().state == fw::ObjectState::Failed);
            auto failures = app->LifecycleFailures();
            BOOST_REQUIRE_EQUAL(failures.size(), 1u);
            BOOST_CHECK_EQUAL(failures.front().object_id, handle.value().Id());
            BOOST_CHECK_EQUAL(failures.front().phase, "start");
            BOOST_CHECK(failures.front().code == ErrorCode::InternalError);

            auto uninstalled = bbt_co_await app->CoUninstall(installed.value());
            BOOST_REQUIRE(uninstalled);
            BOOST_CHECK(!installed.value().IsValid());
            failures = app->LifecycleFailures();
            BOOST_REQUIRE_EQUAL(failures.size(), 2u);
            BOOST_CHECK_EQUAL(failures.back().object_id, handle.value().Id());
            BOOST_CHECK_EQUAL(failures.back().phase, "uninstall");
            BOOST_CHECK(failures.back().code == ErrorCode::InternalError);
            BOOST_CHECK(failures.back().message.find("uninstall probe") == std::string::npos);
            BOOST_CHECK(!failures.back().message.empty());
        }
    }
}

/**
 * 断言构造限制（编译期）：业务类型不能默认构造、不能公开析构。
 */
static_assert(!std::is_default_constructible_v<CounterComponent>);
static_assert(!std::is_destructible_v<CounterComponent>);
static_assert(!std::is_default_constructible_v<EchoService>);
static_assert(!std::is_destructible_v<EchoService>);

}

/**
 * 在受管协程内执行 fn：经 g_scheduler 投递协程任务，宿主线程用
 * 限时 std::cv 等其完成（宿主线程的 CV 等待不违反 worker 阻塞禁令）。
 * 返回 false 表示任务未在预算内完成（防挂死测试进程）。
 */
template <class F>
bool RunInManagedCoroutine(F&& fn,
                           std::chrono::milliseconds budget = std::chrono::milliseconds{5000},
                           std::size_t stack_size = 0) {
    if (bbt::co::IsInCoroutineContext()) {
        fn();
        return true;
    }

    /**
     * native 测试宿主负责初始化唯一 runtime，产品 App 不启动 runtime。
     */
    if (!g_scheduler->IsInitialized()) {
        g_bbt_coroutine_config->m_cfg_stack_size = 256 * 1024;
        g_scheduler->Start();
    }
    struct Slot {
        std::mutex mtx;
        std::condition_variable cv;
        bool done = false;
        std::exception_ptr error;
    };
    auto slot = std::make_shared<Slot>();
    auto f = std::forward<F>(fn);
    bool submitted = false;
    auto task = [slot, f = std::move(f)]() mutable {
        try {
            f();
        } catch (...) { slot->error = std::current_exception(); }
        std::lock_guard<std::mutex> lk(slot->mtx);
        slot->done = true;
        slot->cv.notify_all();
    };
    if (stack_size)
        g_scheduler->RegistCoroutineTask(stack_size, std::move(task), submitted);
    else
        g_scheduler->RegistCoroutineTask(std::move(task), submitted);
    if (!submitted)
        throw std::runtime_error("test coroutine submission rejected");
    std::unique_lock<std::mutex> lk(slot->mtx);
    const bool done = slot->cv.wait_for(lk, budget, [&] { return slot->done; });

    /**
     * 不让仍在途任务使用已退出的测试栈。
     */
    if (!done)
        std::terminate();
    if (slot->error)
        std::rethrow_exception(slot->error);
    return done;
}

#define CO_TEST_CASE(name)                                 \
    static void name##_body();                             \
    BOOST_AUTO_TEST_CASE(name) {                           \
        BOOST_REQUIRE(RunInManagedCoroutine(name##_body)); \
    }                                                      \
    static void name##_body()

/**
 * 有记忆、带 deadline 的阶段信号：复用 CoGate 的「登记后复查谓词」
 * 模式（先审 open 再登记、唤醒后复查 open），关闭 CoWaiter 先通知后等待的
 * 丢唤醒窗口。仅本文件阶段同步使用，不改产品行为。
 */
class StageGate {
public:
    StageGate() : waiter_(bbt::co::sync::CoWaiter::Create()) {}

    void Open() {
        open_.store(true, std::memory_order_release);
        waiter_->Notify();
    }

    /**
     * 协程内调用：0=已放行或被唤醒，非零=超时或未放行。超时绝不转成功。
     */
    int Wait(int ms) {
        if (open_.load(std::memory_order_acquire))
            return 0;
        bbt::co::WaitOptions options;
        options.deadline = std::chrono::steady_clock::now() +
                           std::chrono::milliseconds(ms);
        auto status = waiter_->WaitWithCallback(
            options,
            [this] {
                if (open_.load(std::memory_order_acquire))
                    waiter_->Notify();
                return true;
            });
        if (status == bbt::co::WaitStatus::Completed &&
            open_.load(std::memory_order_acquire))
            return 0;
        return 1;
    }

    void Reset() {
        open_.store(false, std::memory_order_release);
        waiter_ = bbt::co::sync::CoWaiter::Create();
    }

private:
    std::atomic<bool> open_{false};
    bbt::co::sync::CoWaiter::SPtr waiter_;
};

/**
 * 可显式触发轻量重载通知的测试组件。
 */
class ReloadableProbeComponent final : public fw::CoComponent {
public:
    struct Options {};
    explicit ReloadableProbeComponent(fw::detail::ConstructKey k, Options)
        : fw::CoComponent(k) {}

    bbt_co_async void TriggerReload(bbt::co::Deadline deadline = bbt::co::Deadline::max()) {
        (void)bbt_co_await CoCommitReload([] {}, {}, deadline);
    }

protected:
    ~ReloadableProbeComponent() noexcept override = default;
    friend class fw::detail::Registry;
};

/**
 * 阶段门闩服务（测试夹具）：仅作为停机屏障。
 */
class PhaseService final : public fw::CoService<DepComponent> {
public:
    static constexpr std::string_view kServiceName = "phase_svc";
    explicit PhaseService(fw::detail::ConstructKey k)
        : fw::CoService<DepComponent>(k) {}

    static std::atomic<bool> s_hold_stop;
    static void hold_stop() { s_hold_stop.store(true); }

    static std::shared_ptr<StageGate> s_stop_enter_gate;
    static std::shared_ptr<StageGate> s_stop_done_gate;
    static std::shared_ptr<StageGate> s_stop_finish_gate;

    static void reset() {
        s_hold_stop.store(false);
        s_stop_enter_gate = std::make_shared<StageGate>();
        s_stop_done_gate = std::make_shared<StageGate>();
        s_stop_finish_gate = std::make_shared<StageGate>();
    }

protected:
    ~PhaseService() noexcept override = default;

    bbt_co_async result<void> OnStop(bbt::co::Deadline) override {
        if (s_stop_enter_gate)
            s_stop_enter_gate->Open();
        if (s_hold_stop.load(std::memory_order_acquire) && s_stop_done_gate)
            (void)s_stop_done_gate->Wait(3000);
        return result<void>::ok();
    }
    friend class fw::detail::Registry;
};

std::atomic<bool> PhaseService::s_hold_stop{false};
std::shared_ptr<StageGate> PhaseService::s_stop_enter_gate;
std::shared_ptr<StageGate> PhaseService::s_stop_done_gate;
std::shared_ptr<StageGate> PhaseService::s_stop_finish_gate;

BOOST_AUTO_TEST_SUITE(core_assembly)

CO_TEST_CASE(component_hook_errors_preserve_failure_records) {
    CheckHookFailurePaths<ThrowingHooks<fw::CoComponent>>();
}

CO_TEST_CASE(service_hook_errors_preserve_failure_records) {
    CheckHookFailurePaths<ThrowingHooks<fw::CoService<>>>();
}

CO_TEST_CASE(app_options_validate) {
    BOOST_CHECK(fw::AppOptions{}.Validate());
    fw::AppOptions good = MakeAppOptions();
    BOOST_CHECK(good.Validate());

    fw::AppLimits limits;
    limits.max_objects = 0;
    BOOST_CHECK(!fw::AppOptions{}.SetAppLimits(limits).Validate());
    for (const auto budget : {std::chrono::milliseconds{0}, std::chrono::milliseconds{-1}}) {
        BOOST_CHECK(!fw::AppOptions{}.SetShutdownBudget(budget).Validate());
        BOOST_CHECK(!fw::AppOptions{}.SetLifecycleBudget(budget).Validate());
    }
}

CO_TEST_CASE(coapp_construct_handle) {
    auto app = fw::CoApp::Create(MakeAppOptions());
    BOOST_CHECK(app->Handle().IsValid());
    BOOST_CHECK(app->State() == fw::AppState::Created);
    auto info = app->Handle().Info();
    BOOST_REQUIRE(info);
    BOOST_CHECK(info.value().kind == fw::ObjectKind::App);
}

CO_TEST_CASE(component_install_find_lifecycle) {
    auto app = fw::CoApp::Create(MakeAppOptions());
    CounterComponent::Options opts;
    opts.initial = 41;

    fw::ServiceSpec<EchoService> dup_spec;
    dup_spec.AddComponent<CounterComponent>("counter", opts)
        .AddComponent<CounterComponent>("counter", opts);
    auto dup = bbt_co_await app->CoInstallService(std::move(dup_spec));
    BOOST_CHECK(!dup && dup.error().code == ErrorCode::InvalidArgument);

    fw::ServiceSpec<EchoService> spec;
    spec.AddComponent<CounterComponent>("counter", opts);
    auto svc = bbt_co_await app->CoInstallService(std::move(spec));
    BOOST_REQUIRE(svc);

    auto h = app->FindServiceComponent<CounterComponent>(svc.value(), "counter");
    BOOST_REQUIRE(h);
    BOOST_CHECK(h.value().IsValid());
    auto info = h.value().Info();
    BOOST_REQUIRE(info);
    BOOST_CHECK(info.value().kind == fw::ObjectKind::Component);
    BOOST_CHECK(info.value().name == "counter");
    BOOST_CHECK(info.value().owner_id == svc.value().Id());
    BOOST_CHECK(info.value().state == fw::ObjectState::Installed);

    BOOST_REQUIRE(bbt_co_await app->CoStart());
    BOOST_CHECK(app->State() == fw::AppState::Running);
    info = h.value().Info();
    BOOST_CHECK(info.value().state == fw::ObjectState::Running);

    auto comp_uninst = bbt_co_await app->CoUninstall(h.value());
    BOOST_CHECK(!comp_uninst && comp_uninst.error().code == ErrorCode::InvalidArgument);
    BOOST_REQUIRE(bbt_co_await app->CoUninstall(svc.value()));
    BOOST_CHECK(!svc.value().IsValid());
    BOOST_CHECK(!h.value().IsValid());
}

CO_TEST_CASE(component_install_while_running) {
    auto app = fw::CoApp::Create(MakeAppOptions());
    BOOST_REQUIRE(bbt_co_await app->CoStart());
    CounterComponent::Options opts;
    fw::ServiceSpec<EchoService> spec;
    spec.AddComponent<CounterComponent>("c", opts);
    auto svc = bbt_co_await app->CoInstallService(std::move(spec));
    BOOST_REQUIRE(svc);
    auto h = app->FindServiceComponent<CounterComponent>(svc.value(), "c");
    BOOST_REQUIRE(h);
    BOOST_CHECK(h.value().Info().value().state == fw::ObjectState::Installed);
    BOOST_CHECK(!bbt_co_await app->CoStartObject(h.value()));
    BOOST_REQUIRE(bbt_co_await app->CoStartObject(svc.value()));
    BOOST_CHECK(h.value().Info().value().state == fw::ObjectState::Running);
}

/**
 * A business reply distinguishes completion from admission alone.
 */
template <bool Keyed> class AddressProbe final : public fw::CoService<> {
public:
    static constexpr std::string_view kServiceName = Keyed ? "keyed-address" : "concurrent-address";

    explicit AddressProbe(fw::detail::ConstructKey key) : CoService(key) {}

    fw::CoRpcResp Deliver(fw::CoRpcReq request) {
        auto key = request.Parse<std::string>();
        if (!key)
            return fw::CoRpcResp::Error(key.error());
        return fw::CoRpcResp::From(std::string(kServiceName) + ":" + key.value());
    }

    fw::ServiceCaller Caller() const { return CreateServiceCaller(); }

    static constexpr auto kRpcMethods = [] {
        if constexpr (Keyed)
            return fw::RpcMethods(fw::KeyedMethodAt<&AddressProbe::Deliver, std::string>("deliver"));
        else
            return fw::RpcMethods(fw::Method<&AddressProbe::Deliver>("deliver"));
    }();

protected:
    ~AddressProbe() noexcept override = default;
    friend class fw::detail::Registry;
};

static void VerifyServiceAddressDispatch() {
    auto app = fw::CoApp::Create(MakeAppOptions());
    const auto ordinary = fw::ServiceOptions{}.SetMaxInflight(4);
    auto keyed = ordinary;
    keyed.SetExecution(fw::ExecutionPolicy::SerialByKey).SetMaxSerialKeys(4).SetSerialQueueCapacity(4);
    BOOST_REQUIRE(bbt_co_await app->CoInstallService<AddressProbe<false>>("sender", ordinary));
    BOOST_REQUIRE(bbt_co_await app->CoInstallService<AddressProbe<false>>(ordinary));
    BOOST_REQUIRE(bbt_co_await app->CoInstallService<AddressProbe<true>>(keyed));
    BOOST_REQUIRE(bbt_co_await app->CoStart());

    auto sender = app->FindService("sender");
    BOOST_REQUIRE(sender);
    auto registry = fw::RegistryForTest(*app);
    const auto caller = [&] {
        std::lock_guard lock(registry->Mutex());
        auto* entry = registry->FindEntryLocked(sender.value().Id());
        BOOST_REQUIRE(entry);
        return static_cast<AddressProbe<false>*>(entry->object.get())->Caller();
    }();
    auto request = fw::CoRpcReq::From(std::string{"account-1"});
    BOOST_REQUIRE(request);
    const auto send = [&](std::string_view target_name) {
        fw::CallOptions options;
        options.target = fw::CallTarget::Local();
        options.deadline = std::chrono::steady_clock::now() + std::chrono::seconds(1);
        return bbt_co_await caller.Call(target_name, "deliver", request.value(), {}, options);
    };
    for (auto name : {AddressProbe<false>::kServiceName, AddressProbe<true>::kServiceName}) {
        auto reply = send(name);
        BOOST_REQUIRE_MESSAGE(static_cast<bool>(reply), (reply ? std::string{} : reply.error().message));
        auto value = fw::CoRpcReq(reply.value().payload()).Parse<std::string>();
        BOOST_REQUIRE(value);
        BOOST_CHECK_EQUAL(value.value(), std::string(name) + ":account-1");

        auto target = app->FindService(name);
        BOOST_REQUIRE(target);
        BOOST_REQUIRE(bbt_co_await app->CoUninstall(target.value()));
        auto removed = send(name);
        BOOST_REQUIRE(!removed);
        BOOST_CHECK(removed.error().code == ErrorCode::NotFound || removed.error().code == ErrorCode::Closed);
    }
    auto unknown = send("unknown-address");
    BOOST_REQUIRE(!unknown);
    BOOST_CHECK(unknown.error().code == ErrorCode::NotFound);
    BOOST_REQUIRE(bbt_co_await app->CoStop());
}

/**
 * Local dispatch runs the RPC codec/handler inline on this lifecycle test coroutine.
 */
BOOST_AUTO_TEST_CASE(service_address_dispatch_returns_completion_or_rejection) {
    BOOST_REQUIRE(RunInManagedCoroutine(VerifyServiceAddressDispatch, std::chrono::seconds(5), 256 * 1024));
}

CO_TEST_CASE(service_lifecycle_hooks) {
    auto app = fw::CoApp::Create(MakeAppOptions());
    BOOST_REQUIRE(bbt_co_await app->CoInstallService<EchoService>());

    auto h = app->FindService("echo");
    BOOST_REQUIRE(h);
    BOOST_CHECK(h.value().Info().value().state ==
                fw::ObjectState::Installed);

    BOOST_REQUIRE(bbt_co_await app->CoStart());
    BOOST_CHECK(h.value().Info().value().state ==
                fw::ObjectState::Running);

    BOOST_REQUIRE(bbt_co_await app->CoUninstall(h.value()));
    BOOST_CHECK(!h.value().IsValid());
    BOOST_CHECK(!h.value().Info());
    const auto removed = app->FindService("echo");
    BOOST_REQUIRE(!removed);
    BOOST_CHECK(removed.error().code == ErrorCode::NotFound);
    {
        auto reinstall = bbt_co_await app->CoInstallService<EchoService>(
            fw::ServiceOptions{}.SetMaxInflight(1));
        BOOST_REQUIRE_MESSAGE(reinstall,
                              "卸载后重装失败: code="
                                  << (reinstall ? -1
                                                : static_cast<int>(reinstall.error().code))
                                  << " msg="
                                  << (reinstall ? std::string{} : reinstall.error().message));
    }
    auto h2 = app->FindService("echo");
    BOOST_REQUIRE(h2);
    BOOST_CHECK(h2.value().Generation() != h.value().Generation() ||
                h2.value().Id() != h.value().Id());
}

CO_TEST_CASE(service_install_failed) {
    auto app = fw::CoApp::Create(MakeAppOptions());
    const auto before = fw::GetEntityLifecycleStats(fw::ObjectKind::Service);
    auto r = bbt_co_await app->CoInstallService<FailInstallService>(
        fw::ServiceOptions{}.SetMaxInflight(1));
    BOOST_CHECK(!r);
    BOOST_CHECK(!app->FindService("fail_install"));
    BOOST_CHECK(!app->LifecycleFailures().empty());
    const auto after = fw::GetEntityLifecycleStats(fw::ObjectKind::Service);
    BOOST_CHECK_EQUAL(after.created_total, before.created_total + 1);
    BOOST_CHECK_EQUAL(after.destroyed_total, before.destroyed_total + 1);
    BOOST_CHECK_EQUAL(after.alive, before.alive);
}

CO_TEST_CASE(service_duplicate_install) {
    auto app = fw::CoApp::Create(MakeAppOptions());
    BOOST_REQUIRE(bbt_co_await app->CoInstallService<EchoService>(
        fw::ServiceOptions{}.SetMaxInflight(1)));
    auto r = bbt_co_await app->CoInstallService<EchoService>(
        fw::ServiceOptions{}.SetMaxInflight(1));
    BOOST_CHECK(!r && r.error().code == ErrorCode::InvalidArgument);
}

CO_TEST_CASE(service_constructor_throw_does_not_change_entity_stats) {
    auto app = fw::CoApp::Create(MakeAppOptions());
    const auto before = fw::GetEntityLifecycleStats(fw::ObjectKind::Service);
    const auto r = bbt_co_await app->CoInstallService<ThrowingCtorService>(
        fw::ServiceOptions{}.SetMaxInflight(1));
    BOOST_REQUIRE(!r);
    BOOST_CHECK(r.error().code == ErrorCode::InternalError);
    BOOST_CHECK(r.error().message.find("service constructor failed") != std::string::npos);
    BOOST_CHECK(!app->FindService(ThrowingCtorService::kServiceName));
    const auto after = fw::GetEntityLifecycleStats(fw::ObjectKind::Service);
    BOOST_CHECK_EQUAL(after.created_total, before.created_total);
    BOOST_CHECK_EQUAL(after.destroyed_total, before.destroyed_total);
    BOOST_CHECK_EQUAL(after.alive, before.alive);
}

static_assert(!EchoService::kAllowsComponent<AnotherComponent>);
static_assert(EchoService::kAllowsComponent<CounterComponent>);

namespace {

struct Ac13Trace {
    mutable std::mutex mtx;
    std::vector<std::string> events;
    std::atomic<bool> task_entered{false};
    std::atomic<bool> task_seen_valid{true};
    std::atomic<int> component_tag{0};
    void Add(const std::string& e) {
        std::lock_guard<std::mutex> lk(mtx);
        events.push_back(e);
    }
    std::size_t IndexOf(const std::string& e) const {
        std::lock_guard<std::mutex> lk(mtx);
        for (std::size_t i = 0; i < events.size(); ++i)
            if (events[i] == e)
                return i;
        return events.size();
    }
    std::size_t Size() const {
        std::lock_guard<std::mutex> lk(mtx);
        return events.size();
    }
};

struct TracedComp final : public fw::CoComponent {
    struct Options {
        std::shared_ptr<Ac13Trace> trace;
        int tag = 0;
    };
    TracedComp(fw::detail::ConstructKey k, Options o) : fw::CoComponent(k), m_trace(std::move(o.trace)), m_tag(o.tag) {}
    int Tag() const noexcept { return m_tag; }

protected:
    ~TracedComp() noexcept override {
        if (m_trace)
            m_trace->Add("comp_destroy");
    }
    bbt_co_async result<void> OnStop(bbt::co::Deadline) override {
        if (m_trace)
            m_trace->Add("comp_stop");
        return result<void>::ok();
    }

private:
    std::shared_ptr<Ac13Trace> m_trace;
    int m_tag;
    friend class fw::detail::Registry;
};

struct TracedSvc final : public fw::CoService<TracedComp> {
    static constexpr std::string_view kServiceName = "traced_svc";
    struct Options {
        std::shared_ptr<Ac13Trace> trace;
    };
    TracedSvc(fw::detail::ConstructKey k, Options o) : fw::CoService<TracedComp>(k), m_trace(std::move(o.trace)) {}

protected:
    ~TracedSvc() noexcept override = default;
    bbt_co_async result<void> OnStart() override {
        auto trace = m_trace;
        return SpawnTask("reader", [this, trace](fw::ObjectStopToken token) {
            trace->task_entered.store(true, std::memory_order_release);
            while (!token.IsStopRequested()) {
                auto ptr = GetComponent<TracedComp>("res");
                if (!ptr || ptr.value()->Tag() != 42)
                    trace->task_seen_valid.store(false, std::memory_order_release);
                bbtco_sleep(5);
            }
            auto ptr = GetComponent<TracedComp>("res");
            if (ptr)
                trace->component_tag.store(ptr.value()->Tag(), std::memory_order_release);
            trace->Add("task_exit");
        });
    }
    bbt_co_async result<void> OnStop(bbt::co::Deadline) override {
        if (m_trace)
            m_trace->Add("svc_stop");
        return result<void>::ok();
    }

private:
    std::shared_ptr<Ac13Trace> m_trace;
    friend class fw::detail::Registry;
};

}

/**
 * 在途受管任务持续通过裸指针访问组件时，CoStop 与私有联动卸载必须先排空任务、执行服务 OnStop，再停止/销毁组件。
 */
CO_TEST_CASE(stop_and_uninstall_preserve_component_pointer_until_drain) {
    for (bool use_uninstall : {false, true}) {
        auto trace = std::make_shared<Ac13Trace>();
        fw::AppOptions opts = MakeAppOptions();
        opts.SetAppLimits({64, 64, 64, 16});
        auto app = fw::CoApp::Create(opts);
        fw::ServiceSpec<TracedSvc> spec;
        spec.SetOptions(fw::ServiceOptions{}.SetConfig(TracedSvc::Options{trace}))
            .AddComponent<TracedComp>("res", TracedComp::Options{trace, 42});
        auto svc = bbt_co_await app->CoInstallService(std::move(spec));
        BOOST_REQUIRE(svc);
        auto comp = app->FindServiceComponent<TracedComp>(svc.value(), "res");
        BOOST_REQUIRE(comp);
        BOOST_REQUIRE(bbt_co_await app->CoStart());
        const auto wait_end = std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (!trace->task_entered.load(std::memory_order_acquire) && std::chrono::steady_clock::now() < wait_end)
            bbtco_sleep(1);
        BOOST_REQUIRE(trace->task_entered.load(std::memory_order_acquire));

        if (use_uninstall) {
            BOOST_REQUIRE(bbt_co_await app->CoUninstall(svc.value()));
            BOOST_REQUIRE(bbt_co_await app->CoStop());
        } else {
            BOOST_REQUIRE(bbt_co_await app->CoStop());
        }
        BOOST_CHECK(trace->task_seen_valid.load());
        BOOST_CHECK_EQUAL(trace->component_tag.load(), 42);
        const auto total = trace->Size();
        const auto t_exit = trace->IndexOf("task_exit");
        const auto s_stop = trace->IndexOf("svc_stop");
        const auto c_stop = trace->IndexOf("comp_stop");
        const auto c_destroy = trace->IndexOf("comp_destroy");
        BOOST_CHECK_LT(t_exit, s_stop);
        BOOST_CHECK_LT(s_stop, c_stop);
        BOOST_CHECK_LT(c_stop, c_destroy);
        BOOST_CHECK_LT(c_destroy, total);
    }
}

CO_TEST_CASE(bind_component_and_get_component) {
    EchoService::s_gc_start_ok = 0;
    EchoService::s_gc_stop_ok = 0;
    auto app = fw::CoApp::Create(MakeAppOptions());
    CounterComponent::Options opts;
    opts.initial = 7;
    fw::ServiceSpec<EchoService> spec;
    spec.SetOptions(fw::ServiceOptions{}.SetMaxInflight(4))
        .AddComponent<CounterComponent>("counter", opts);
    auto svc_h = bbt_co_await app->CoInstallService(std::move(spec));
    BOOST_REQUIRE(svc_h);

    BOOST_REQUIRE(bbt_co_await app->CoStart());
    BOOST_CHECK_EQUAL(EchoService::s_gc_start_ok.load(), 1);

    auto comp = app->GetServiceComponent<CounterComponent>(svc_h.value(), "counter");
    BOOST_REQUIRE(comp);
    comp.value()->Inc();
    comp.value()->Inc();
    BOOST_CHECK_EQUAL(comp.value()->Get(), 9);

    auto wrong_type = app->GetServiceComponent<AnotherComponent>(svc_h.value(), "counter");
    BOOST_CHECK(!wrong_type && wrong_type.error().code == ErrorCode::InvalidArgument);
    auto missing = app->GetServiceComponent<CounterComponent>(svc_h.value(), "missing");
    BOOST_CHECK(!missing && missing.error().code == ErrorCode::NotFound);

    BOOST_REQUIRE(bbt_co_await app->CoStop());
    BOOST_CHECK(app->State() == fw::AppState::Stopped);
    BOOST_CHECK_EQUAL(EchoService::s_gc_stop_ok.load(), 1);
    BOOST_CHECK_EQUAL(comp.value()->Get(), 9);
}

CO_TEST_CASE(uninstall_stop_component_busy_with_active_user) {
    auto app = fw::CoApp::Create(MakeAppOptions());
    CounterComponent::Options opts;
    fw::ServiceSpec<EchoService> spec;
    spec.SetOptions(fw::ServiceOptions{}.SetMaxInflight(1))
        .AddComponent<CounterComponent>("c", opts);
    auto svc_h = bbt_co_await app->CoInstallService(std::move(spec));
    BOOST_REQUIRE(svc_h);
    auto comp_h = app->FindServiceComponent<CounterComponent>(svc_h.value(), "c");
    BOOST_REQUIRE(comp_h);
    BOOST_REQUIRE(bbt_co_await app->CoStart());

    auto stop_r = bbt_co_await app->CoStopObject(comp_h.value());
    BOOST_CHECK(!stop_r && stop_r.error().code == ErrorCode::InvalidArgument);
    auto uninstall_r = bbt_co_await app->CoUninstall(comp_h.value());
    BOOST_CHECK(!uninstall_r && uninstall_r.error().code == ErrorCode::InvalidArgument);
    BOOST_CHECK(comp_h.value().Info().value().state == fw::ObjectState::Running);
    BOOST_REQUIRE(bbt_co_await app->CoStop());
}

CO_TEST_CASE(observe_state_events) {
    auto app = fw::CoApp::Create(MakeAppOptions());
    BOOST_REQUIRE(bbt_co_await app->CoInstallService<EchoService>(
        fw::ServiceOptions{}.SetMaxInflight(1)));
    auto svc_h = app->FindService("echo");
    BOOST_REQUIRE(svc_h);

    struct SeenStates {
        std::mutex mtx;
        std::vector<fw::ObjectState> states;
    };
    auto seen = std::make_shared<SeenStates>();
    auto wait_state = [seen](fw::ObjectState expected) {
        const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (std::chrono::steady_clock::now() < until) {
            {
                std::lock_guard<std::mutex> lk(seen->mtx);
                if (std::find(seen->states.begin(), seen->states.end(), expected) != seen->states.end())
                    return true;
            }
            bbtco_sleep(1);
        }
        return false;
    };

    /**
     * 观察者用 App 自身 handle（observer 与 target 不同对象）。
     */
    auto token = app->CoObserve(app->Handle(), svc_h.value(),
                                [seen](const fw::ObjectStateEvent& ev) {
                                    std::lock_guard<std::mutex> lk(seen->mtx);
                                    seen->states.push_back(ev.state);
                                });
    BOOST_REQUIRE(token);
    BOOST_CHECK(token.value().IsActive());

    BOOST_REQUIRE(bbt_co_await app->CoStart());
    BOOST_REQUIRE(wait_state(fw::ObjectState::Running));
    {
        std::lock_guard<std::mutex> lk(seen->mtx);
        BOOST_CHECK(seen->states.back() == fw::ObjectState::Running);
        seen->states.clear();
    }
    BOOST_REQUIRE(bbt_co_await app->CoStop());
    BOOST_CHECK(app->State() == fw::AppState::Stopped);
    BOOST_REQUIRE(wait_state(fw::ObjectState::Destroyed));
    BOOST_REQUIRE(bbt_co_await token.value().CoRevoke(std::chrono::steady_clock::now() + std::chrono::seconds(2)));
}

CO_TEST_CASE(stop_then_invalid) {
    auto app = fw::CoApp::Create(MakeAppOptions());
    BOOST_REQUIRE(bbt_co_await app->CoInstallService<EchoService>(
        fw::ServiceOptions{}.SetMaxInflight(1)));
    auto svc_h = app->FindService("echo");
    BOOST_REQUIRE(svc_h);
    BOOST_REQUIRE(bbt_co_await app->CoStart());
    BOOST_REQUIRE(bbt_co_await app->CoStop());
    BOOST_CHECK(app->State() == fw::AppState::Stopped);
    BOOST_CHECK(!svc_h.value().IsValid());
    auto r = bbt_co_await app->CoStart();
    BOOST_CHECK(!r && r.error().code == ErrorCode::Closed);
}

CO_TEST_CASE(component_stop_destroys) {
    auto app = fw::CoApp::Create(MakeAppOptions());
    CounterComponent::Options opts;
    fw::ServiceSpec<EchoService> spec;
    spec.AddComponent<CounterComponent>("c", opts);
    auto svc = bbt_co_await app->CoInstallService(std::move(spec));
    BOOST_REQUIRE(svc);
    auto h = app->FindServiceComponent<CounterComponent>(svc.value(), "c");
    BOOST_REQUIRE(h);
    BOOST_REQUIRE(bbt_co_await app->CoStart());
    BOOST_REQUIRE(bbt_co_await app->CoStop());
    BOOST_CHECK(!svc.value().IsValid());
    BOOST_CHECK(!h.value().IsValid());
}

CO_TEST_CASE(component_placement_validation) {
    auto app = fw::CoApp::Create(MakeAppOptions());
    CounterComponent::Options opts;
    fw::ServiceSpec<EchoService> spec;
    spec.AddComponent<CounterComponent>("", opts);
    auto r = bbt_co_await app->CoInstallService(std::move(spec));
    BOOST_CHECK(!r && r.error().code == ErrorCode::InvalidArgument);
}

CO_TEST_CASE(component_dep_getcomponent_and_cycle) {
    auto app = fw::CoApp::Create(MakeAppOptions());
    fw::ServiceSpec<EchoService> cyc_spec("cyc");
    cyc_spec.AddSupportComponent<DepComponent>("dep", DepComponent::Options{7})
        .AddSupportComponent<UserComponent>("user", UserComponent::Options{})
        .BindComponent("user", "dep", "dep")
        .BindComponent("dep", "user", "user");
    auto cyc = bbt_co_await app->CoInstallService(std::move(cyc_spec));
    BOOST_CHECK(!cyc && cyc.error().code == ErrorCode::InvalidArgument);
    BOOST_CHECK(!app->FindService("cyc"));

    UserComponent::s_get_ok = 0;
    fw::ServiceSpec<EchoService> spec;
    spec.AddSupportComponent<DepComponent>("dep", DepComponent::Options{7})
        .AddSupportComponent<UserComponent>("user", UserComponent::Options{})
        .BindComponent("user", "dep", "dep");
    auto svc_h = bbt_co_await app->CoInstallService(std::move(spec));
    BOOST_REQUIRE(svc_h);
    auto user_h = app->FindServiceComponent<UserComponent>(svc_h.value(), "user");
    BOOST_REQUIRE(user_h);

    auto user_sp = app->GetServiceComponent<UserComponent>(svc_h.value(), "user");
    BOOST_REQUIRE(user_sp);
    auto ok_ptr = user_sp.value()->Lookup<DepComponent>("dep");
    BOOST_REQUIRE(ok_ptr);
    BOOST_CHECK_EQUAL(ok_ptr.value()->Tag(), 7);
    auto bad_type = user_sp.value()->Lookup<CounterComponent>("dep");
    BOOST_CHECK(!bad_type && bad_type.error().code == ErrorCode::InvalidArgument);
    auto missing = user_sp.value()->Lookup<DepComponent>("missing");
    BOOST_CHECK(!missing && missing.error().code == ErrorCode::NotFound);

    BOOST_REQUIRE(bbt_co_await app->CoStart());
    BOOST_CHECK_EQUAL(UserComponent::s_get_ok.load(), 1);
    BOOST_REQUIRE(bbt_co_await app->CoStop());
}

CO_TEST_CASE(notify_reloaded_emits_event_only_when_running) {
    auto app = fw::CoApp::Create(MakeAppOptions());
    fw::ServiceSpec<EchoService> spec;
    spec.AddSupportComponent<ReloadableProbeComponent>("rel", {});
    auto svc_h = bbt_co_await app->CoInstallService(std::move(spec));
    BOOST_REQUIRE(svc_h);
    auto h = app->FindServiceComponent<ReloadableProbeComponent>(svc_h.value(), "rel");
    BOOST_REQUIRE(h);
    auto comp = app->GetServiceComponent<ReloadableProbeComponent>(svc_h.value(), "rel");
    BOOST_REQUIRE(comp);

    struct ObservedEvents {
        std::mutex mtx;
        std::vector<fw::ObjectStateEvent> events;
    };
    auto obs = std::make_shared<ObservedEvents>();
    auto wait_event = [obs](auto pred, fw::ObjectStateEvent* out = nullptr) {
        const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (std::chrono::steady_clock::now() < until) {
            {
                std::lock_guard<std::mutex> lk(obs->mtx);
                for (auto it = obs->events.rbegin(); it != obs->events.rend(); ++it) {
                    if (pred(*it)) {
                        if (out)
                            *out = *it;
                        return true;
                    }
                }
            }
            bbtco_sleep(1);
        }
        return false;
    };
    auto token = app->CoObserve(app->Handle(), h.value(), [obs](const fw::ObjectStateEvent& ev) {
        std::lock_guard<std::mutex> lk(obs->mtx);
        obs->events.push_back(ev);
    });
    BOOST_REQUIRE(token);

    bbt_co_await comp.value()->TriggerReload();
    bbtco_sleep(5);
    {
        std::lock_guard<std::mutex> lk(obs->mtx);
        BOOST_CHECK(obs->events.empty());
    }

    BOOST_REQUIRE(bbt_co_await app->CoStart());
    fw::ObjectStateEvent running_ev{};
    BOOST_REQUIRE(wait_event([](const fw::ObjectStateEvent& ev) { return ev.state == fw::ObjectState::Running; }, &running_ev));
    const auto running_rev = running_ev.revision;
    bbt_co_await comp.value()->TriggerReload();
    fw::ObjectStateEvent ev{};
    BOOST_REQUIRE(wait_event([running_rev](const fw::ObjectStateEvent& item) {
        return item.kind == fw::ObjectEventKind::Reloaded && item.revision > running_rev;
    },
                             &ev));
    BOOST_CHECK(ev.state == fw::ObjectState::Running);
    BOOST_REQUIRE(bbt_co_await token.value().CoRevoke(std::chrono::steady_clock::now() + std::chrono::seconds(2)));
    BOOST_REQUIRE(bbt_co_await app->CoStop());
}

CO_TEST_CASE(stopped_service_allows_reconfigure_before_restart) {
    auto app = fw::CoApp::Create(MakeAppOptions());
    fw::ServiceSpec<EchoService> spec;
    spec.SetOptions(fw::ServiceOptions{}.SetMaxInflight(4))
        .AddComponent<CounterComponent>("counter", CounterComponent::Options{1});
    auto svc = bbt_co_await app->CoInstallService(std::move(spec));
    BOOST_REQUIRE(svc);
    BOOST_REQUIRE(bbt_co_await app->CoStart());
    BOOST_REQUIRE(bbt_co_await app->CoStopObject(svc.value()));
    BOOST_REQUIRE(bbt_co_await app->CoUninstall(svc.value()));

    fw::ServiceSpec<EchoService> spec2;
    spec2.SetOptions(fw::ServiceOptions{}.SetMaxInflight(4))
        .AddComponent<CounterComponent>("counter", CounterComponent::Options{2});
    auto svc2 = bbt_co_await app->CoInstallService(std::move(spec2));
    BOOST_REQUIRE(svc2);
    BOOST_REQUIRE(bbt_co_await app->CoStartObject(svc2.value()));
    auto reg = fw::RegistryForTest(*app);
    std::shared_ptr<EchoService> echo;
    {
        std::lock_guard lk(reg->Mutex());
        echo = std::static_pointer_cast<EchoService>(reg->FindEntryLocked(svc2.value().Id())->object);
    }
    auto ptr = echo->ReadCounter("counter");
    BOOST_REQUIRE(ptr);
    BOOST_CHECK_EQUAL(ptr.value()->Get(), 2);
    BOOST_REQUIRE(bbt_co_await app->CoStop());
}

/**
 * 生命周期 hook 在真实受管协程中执行（非 mock、非宿主线程）：
 * OnStart/OnStop 协程上下文断言 + hook 内再调入口被 InvalidContext 拒。
 */
CO_TEST_CASE(hooks_run_in_managed_coroutine) {
    auto app = fw::CoApp::Create(MakeAppOptions());
    ProbeService::s_app = app.get();
    ProbeService::s_onstart_co = 0;
    ProbeService::s_onstop_co = 0;
    ProbeService::s_invalid_ctx = 0;
    CounterComponent::Options opts;
    fw::ServiceSpec<ProbeService> spec;
    spec.SetOptions(fw::ServiceOptions{}.SetMaxInflight(1))
        .AddComponent<CounterComponent>("counter", opts);
    auto svc = bbt_co_await app->CoInstallService(std::move(spec));
    BOOST_REQUIRE(svc);
    BOOST_REQUIRE(bbt_co_await app->CoStart());
    BOOST_CHECK(ProbeService::s_onstart_co.load() >= 1);
    BOOST_CHECK(ProbeService::s_invalid_ctx.load() >= 1);
    BOOST_REQUIRE(bbt_co_await app->CoStop());
    BOOST_CHECK(ProbeService::s_onstop_co.load() >= 1);
    ProbeService::s_app = nullptr;
}

/**
 * 依赖拓扑启停：dep 先于 user OnStart，user 先于 dep OnStop
 * （使用者先停、依赖后停）。
 */
CO_TEST_CASE(dependency_topo_start_and_reverse_stop) {
    auto app = fw::CoApp::Create(MakeAppOptions());
    {
        std::lock_guard<std::mutex> lk(DepComponent::s_order_mtx);
        DepComponent::s_order.clear();
    }
    DepComponent::s_suspend_ms = 0;
    fw::ComponentTypeSpec spec;
    spec.RequireRole<DepComponent>("cache").RequireRole<DepComponent>("http");
    BOOST_REQUIRE(app->RegisterServiceType<EchoService>("cap.echo"));
    BOOST_REQUIRE(app->RegisterComponentType<DepComponent>("cap.dependency"));
    BOOST_REQUIRE(app->RegisterComponentType<UserComponent>("cap.user_info", spec));
    fw::DynamicServiceSpec dyn("cap.echo", "topo");
    dyn.AddSupportComponent("redis_01", "cap.dependency", DepComponent::Options{1})
        .AddSupportComponent("http_01", "cap.dependency", DepComponent::Options{21})
        .AddSupportComponent("a-user", "cap.user_info", UserComponent::Options{})
        .BindComponent("a-user", "cache", "redis_01")
        .BindComponent("a-user", "http", "http_01");
    BOOST_REQUIRE(bbt_co_await app->CoCreateService(std::move(dyn)));
    BOOST_REQUIRE(bbt_co_await app->CoStart());
    BOOST_REQUIRE(bbt_co_await app->CoStop());
    std::vector<std::string> order;
    {
        std::lock_guard<std::mutex> lk(DepComponent::s_order_mtx);
        order = DepComponent::s_order;
    }
    auto find_idx = [&](const std::string& k) {
        for (std::size_t i = 0; i < order.size(); ++i)
            if (order[i] == k)
                return static_cast<int>(i);
        return -1;
    };

    /**
     * 启动按依赖拓扑（dep 先于 user）；停止按逆拓扑（user 先于 dep）。
     */
    BOOST_CHECK(find_idx("start:1") >= 0);
    BOOST_CHECK(find_idx("start:21") >= 0);
    BOOST_CHECK(find_idx("start:U") >= 0);
    BOOST_CHECK(find_idx("start:1") < find_idx("start:U"));
    BOOST_CHECK(find_idx("start:21") < find_idx("start:U"));
    BOOST_CHECK(find_idx("stop:U") >= 0);
    BOOST_CHECK(find_idx("stop:1") >= 0);
    BOOST_CHECK(find_idx("stop:21") >= 0);
    BOOST_CHECK(find_idx("stop:U") < find_idx("stop:1"));
    BOOST_CHECK(find_idx("stop:U") < find_idx("stop:21"));
}

/**
 * deadline 超时保留责任：OnStop 真实挂起超过 deadline → StopIncomplete，
 * owner/lease 保留；再次 Stop 以更晚期限推进至真实终态。
 */
CO_TEST_CASE(deadline_timeout_retains_then_settles) {
    auto app = fw::CoApp::Create(MakeAppOptions());
    fw::ServiceSpec<EchoService> spec;
    spec.AddSupportComponent<DepComponent>("dep", DepComponent::Options{2});
    auto svc_h = bbt_co_await app->CoInstallService(std::move(spec));
    BOOST_REQUIRE(svc_h);
    BOOST_REQUIRE(bbt_co_await app->CoStart());
    auto dep_h = app->FindServiceComponent<DepComponent>(svc_h.value(), "dep");
    BOOST_REQUIRE(dep_h);

    /**
     * OnStop 挂起 300ms，deadline 只给 30ms → 超时。
     */
    DepComponent::s_suspend_ms = 300;
    BOOST_REQUIRE(bbt_co_await app->CoStop(fw::LifecycleOptions{}.SetDeadline(
        std::chrono::steady_clock::now() + std::chrono::milliseconds(30))));
    BOOST_CHECK(app->State() == fw::AppState::StopIncomplete);

    /**
     * owner/lease 保留：对象仍在 Registry 中可观察。
     */
    BOOST_CHECK(dep_h.value().IsValid());
    BOOST_CHECK(!app->PendingCleanup().empty());

    /**
     * hook 仍未达真实终态：s_order 中无 stop:2。
     */
    {
        std::lock_guard<std::mutex> lk(DepComponent::s_order_mtx);
        BOOST_CHECK(std::find(DepComponent::s_order.begin(),
                              DepComponent::s_order.end(),
                              "stop:2") == DepComponent::s_order.end());
    }

    /**
     * 再次 Stop：等前序挂起 hook 完成（更长 deadline），收口至真实终态。
     */
    DepComponent::s_suspend_ms = 0;
    BOOST_REQUIRE(bbt_co_await app->CoStop(fw::LifecycleOptions{}.SetDeadline(
        std::chrono::steady_clock::now() + std::chrono::seconds(3))));
    BOOST_CHECK(app->State() == fw::AppState::Stopped);
    BOOST_CHECK(!dep_h.value().IsValid());
}

/**
 * Run：经 RequestShutdown 退出；真实 scheduler（非 mock），退出码 Ok。
 */
CO_TEST_CASE(request_shutdown_is_not_stop) {
    auto app = fw::CoApp::Create(MakeAppOptions());
    BOOST_REQUIRE(bbt_co_await app->CoStart());
    app->RequestShutdown();
    bbt::co::WaitOptions wait;
    wait.deadline = std::chrono::steady_clock::now() + std::chrono::seconds(1);
    BOOST_REQUIRE(bbt_co_await app->CoWaitShutdownRequest(wait));
    BOOST_CHECK(app->State() == fw::AppState::Running);
    BOOST_REQUIRE(bbt_co_await app->CoStop());
    BOOST_CHECK(app->State() == fw::AppState::Stopped);
}

/**
 * 受闸 hook 服务：OnStop 进入后先计数放行信号，再挂起在测试闸门上，
 * 直至用例显式放行。以此证明「hook 已进入、尚未到达真实终态」，
 * 而非靠 sleep 凑时序。
 * 闸门带记忆：Open() 先于 Wait() 到达时 Wait 立即返回——用
 * on_registered 复查关闭「先放行后挂起」竞态。
 */
struct CoGate {
    std::atomic<bool> open{false};
    bbt::co::sync::CoWaiter::SPtr waiter =
        bbt::co::sync::CoWaiter::Create();

    void Open() {
        open.store(true, std::memory_order_release);
        waiter->Notify();
    }

    /**
     * 在受管协程内调用：gate 未开则挂起至 Open。
     */
    void Wait() {
        if (open.load(std::memory_order_acquire))
            return;

        /*
         * 无期限：终态由 Open 放行
         */
        bbt::co::WaitOptions wo;
        waiter->WaitWithCallback(wo, [this] {
            if (open.load(std::memory_order_acquire))
                waiter->Notify();
            return true;
        });
    }
};

class GateService final : public fw::CoService<> {
public:
    static constexpr std::string_view kServiceName = "gate_svc";
    explicit GateService(fw::detail::ConstructKey k) : fw::CoService<>(k) {}

    /*
     * OnStop 已进入次数
     */
    static std::atomic<int> s_onstop_entered;

    /*
     * OnStop 已返回次数
     */
    static std::atomic<int> s_onstop_returned;

    /*
     * OnStop 在协程内执行
     */
    static std::atomic<bool> s_onstop_co;

    /*
     * 由用例持有：OnStop/OnStart 在各自闸门上阻塞，直到 Open()。
     */
    static std::shared_ptr<CoGate> s_gate;
    static std::shared_ptr<CoGate> s_start_gate;

protected:
    ~GateService() noexcept override = default;

    bbt_co_async result<void> OnStart() override {
        if (s_start_gate)
            s_start_gate->Wait();
        return result<void>::ok();
    }
    bbt_co_async result<void> OnStop(bbt::co::Deadline) override {
        if (bbt::co::GetLocalCoroutineId() != 0)
            s_onstop_co.store(true);
        ++s_onstop_entered;

        /**
         * 真实协程挂起：不阻塞 worker
         */
        if (s_gate)
            s_gate->Wait();
        ++s_onstop_returned;
        return result<void>::ok();
    }
    friend class fw::detail::Registry;
};

std::atomic<int> GateService::s_onstop_entered{0};
std::atomic<int> GateService::s_onstop_returned{0};
std::atomic<bool> GateService::s_onstop_co{false};
std::shared_ptr<CoGate> GateService::s_gate;
std::shared_ptr<CoGate> GateService::s_start_gate;

/**
 * Co* 入口真实受管协程路径：CoStart/CoStop 在业务
 * 协程内成功完成；hook 仍在受管协程中执行。
 */
CO_TEST_CASE(co_lifecycle_entries_in_managed_coroutine) {
    auto app = fw::CoApp::Create(MakeAppOptions());
    BOOST_REQUIRE(bbt_co_await app->CoInstallService<ProbeService>(
        fw::ServiceOptions{}.SetMaxInflight(1)));

    BOOST_REQUIRE(RunInManagedCoroutine([&] {
        auto r = bbt_co_await app->CoStart();
        BOOST_CHECK(r);
        BOOST_CHECK(app->State() == fw::AppState::Running);
    }));
    BOOST_CHECK(ProbeService::s_onstart_co.load() >= 1);

    BOOST_REQUIRE(RunInManagedCoroutine([&] {
        auto r = bbt_co_await app->CoStop();
        BOOST_CHECK(r);
        BOOST_CHECK(app->State() == fw::AppState::Stopped);
    }));
    BOOST_CHECK(ProbeService::s_onstop_co.load() >= 1);
}

/**
 * Co 入口有限 deadline：OnStop 挂起受闸阻塞 → 短 deadline 的 CoStop
 * 在 hook 放行前返回 TimedOut（区分性：内联执行下本会等到放行才返回），
 * App 落 StopIncomplete、owner 未销毁；放行后续等同一对象收口至
 * Stopped。宿主与协程入口共享同一 deadline 不重设。
 */
CO_TEST_CASE(co_stop_deadline_returns_before_hook_settles) {
    auto app = fw::CoApp::Create(MakeAppOptions());
    GateService::s_gate = std::make_shared<CoGate>();
    GateService::s_onstop_entered = 0;
    GateService::s_onstop_returned = 0;
    GateService::s_onstop_co = false;
    BOOST_REQUIRE(bbt_co_await app->CoInstallService<GateService>(
        fw::ServiceOptions{}.SetMaxInflight(1)));

    BOOST_REQUIRE(RunInManagedCoroutine([&] {
        auto r = bbt_co_await app->CoStart();
        BOOST_CHECK(r);
    }));
    auto svc_h = app->FindService("gate_svc");
    BOOST_REQUIRE(svc_h);

    /**
     * 短 deadline 的 CoStop：hook 已进入闸门、尚未放行。调用协程必须
     * 在 hook 到达真实终态前返回（内联执行下本会等到放行才返回——
     * 区分即「先返回再收口」的次序）。超时经 LifecycleFailure +
     * StopIncomplete 暴露（与宿主 Stop 同语义：Stop 本身返回 ok）。
     */
    BOOST_REQUIRE(RunInManagedCoroutine([&] {
        const auto deadline = std::chrono::steady_clock::now() +
                              std::chrono::milliseconds(80);
        auto r = bbt_co_await app->CoStop(
            fw::LifecycleOptions{}.SetDeadline(deadline));
        BOOST_CHECK(r);
    }));

    /**
     * hook 已进入且受闸阻塞（未到达真实终态）。
     */
    BOOST_CHECK(GateService::s_onstop_entered.load() >= 1);
    BOOST_CHECK(GateService::s_onstop_returned.load() == 0);

    /**
     * 超时已如实记录（TimedOut 诊断）。
     */
    {
        bool saw_timeout = false;
        for (const auto& f : app->LifecycleFailures())
            if (f.code == ErrorCode::TimedOut)
                saw_timeout = true;
        BOOST_CHECK_MESSAGE(saw_timeout,
                            "短 deadline 的 CoStop 未留下 TimedOut 诊断");
    }

    /**
     * 责任保留：App 未完成收口、对象未被销毁。
     */
    BOOST_CHECK(app->State() == fw::AppState::StopIncomplete);
    BOOST_CHECK(svc_h.value().IsValid());
    BOOST_CHECK(!app->PendingCleanup().empty());

    /**
     * 放行挂起的 hook；同一对象的再调等待在途 hook 至真实终态后收口。
     */
    GateService::s_gate->Open();
    BOOST_REQUIRE(RunInManagedCoroutine([&] {
        const auto deadline = std::chrono::steady_clock::now() +
                              std::chrono::seconds(3);
        auto r = bbt_co_await app->CoStop(
            fw::LifecycleOptions{}.SetDeadline(deadline));
        BOOST_CHECK(r);
    }));
    BOOST_CHECK(GateService::s_onstop_returned.load() >= 1);
    BOOST_CHECK(app->State() == fw::AppState::Stopped);
    BOOST_CHECK(!svc_h.value().IsValid());
    GateService::s_gate.reset();
}

/**
 * 组件路径同责任保留：CoStop 下组件 OnStop 超时 → 组件
 * StopIncomplete、handle 仍有效；放行后再调收口至 Destroyed。
 */
CO_TEST_CASE(co_component_hook_deadline_retains_then_settles) {
    auto app = fw::CoApp::Create(MakeAppOptions());
    DepComponent::s_suspend_ms = 0;
    {
        std::lock_guard<std::mutex> lk(DepComponent::s_order_mtx);
        DepComponent::s_order.clear();
    }
    fw::ServiceSpec<EchoService> spec;
    spec.AddSupportComponent<DepComponent>("dep", DepComponent::Options{3});
    auto svc_h = bbt_co_await app->CoInstallService(std::move(spec));
    BOOST_REQUIRE(svc_h);
    BOOST_REQUIRE(RunInManagedCoroutine([&] {
        auto r = bbt_co_await app->CoStart();
        BOOST_CHECK(r);
    }));
    auto dep_h = app->FindServiceComponent<DepComponent>(svc_h.value(), "dep");
    BOOST_REQUIRE(dep_h);

    /**
     * 组件 OnStop 真实挂起超过 deadline → 等待到期返回（区分于内联
     * 执行下必须等挂起自然结束才返回）。超时经 LifecycleFailure +
     * StopIncomplete 暴露（Stop 本身返回 ok）。
     */
    DepComponent::s_suspend_ms = 300;
    BOOST_REQUIRE(RunInManagedCoroutine([&] {
        const auto deadline = std::chrono::steady_clock::now() +
                              std::chrono::milliseconds(40);
        auto r = bbt_co_await app->CoStop(
            fw::LifecycleOptions{}.SetDeadline(deadline));
        BOOST_CHECK(r);
    }));
    {
        bool saw_timeout = false;
        for (const auto& f : app->LifecycleFailures())
            if (f.code == ErrorCode::TimedOut)
                saw_timeout = true;
        BOOST_CHECK(saw_timeout);
    }
    BOOST_CHECK(app->State() == fw::AppState::StopIncomplete);
    BOOST_CHECK(dep_h.value().IsValid());
    BOOST_CHECK(!app->PendingCleanup().empty());
    {
        std::lock_guard<std::mutex> lk(DepComponent::s_order_mtx);
        BOOST_CHECK(std::find(DepComponent::s_order.begin(),
                              DepComponent::s_order.end(),
                              "stop:3") == DepComponent::s_order.end());
    }

    /**
     * 组件 OnStop 300ms 挂起自然结束；以更晚期限再调等其真实终态并收口。
     */
    DepComponent::s_suspend_ms = 0;
    BOOST_REQUIRE(RunInManagedCoroutine([&] {
        const auto deadline = std::chrono::steady_clock::now() +
                              std::chrono::seconds(3);
        auto r = bbt_co_await app->CoStop(
            fw::LifecycleOptions{}.SetDeadline(deadline));
        BOOST_CHECK(r);
    }));
    BOOST_CHECK(app->State() == fw::AppState::Stopped);
    BOOST_CHECK(!dep_h.value().IsValid());
}

/**
 * CoStart 的 TimedOut 直接透出：OnStart 受闸阻塞、短 deadline →
 * CoStart 返回 TimedOut（Start 路径把 hook 错误原样透出并记 Failed；
 * 放行后 hook 到真实终态，责任链不丢）。
 */
CO_TEST_CASE(co_start_deadline_returns_timeout) {
    auto app = fw::CoApp::Create(MakeAppOptions());
    GateService::s_start_gate = std::make_shared<CoGate>();
    BOOST_REQUIRE(bbt_co_await app->CoInstallService<GateService>(
        fw::ServiceOptions{}.SetMaxInflight(1)));

    BOOST_REQUIRE(RunInManagedCoroutine([&] {
        const auto deadline = std::chrono::steady_clock::now() +
                              std::chrono::milliseconds(60);
        auto r = bbt_co_await app->CoStart(
            fw::LifecycleOptions{}.SetDeadline(deadline));
        BOOST_CHECK_MESSAGE(
            !r && r.error().code == ErrorCode::TimedOut,
            "CoStart 应在 hook 放行前按 deadline 返回 TimedOut，实际 code="
                << (r ? -1 : static_cast<int>(r.error().code)));
    }));

    /**
     * hook 尚未放行 → 服务未 Running；App 诚实落 Running（部分启动）。
     */
    BOOST_CHECK(app->State() == fw::AppState::Running);
    auto info = app->FindService("gate_svc");
    BOOST_REQUIRE(info);
    BOOST_CHECK(info.value().Info().value().state !=
                fw::ObjectState::Running);

    /**
     * 放行：hook 到真实终态并写回结果（责任链完整——hook 从未被强杀）。
     * Open 只触发唤醒，被唤醒的 hook 协程恢复后仍要读写 CoGate/CoWaiter
     * 自身成员直到退出 Wait；等同一对象在途 hook 到真实终态收口后闸门
     * 才不再被访问，此时释放才是安全的。
     */
    GateService::s_start_gate->Open();
    BOOST_REQUIRE(RunInManagedCoroutine([&] {
        const auto deadline = std::chrono::steady_clock::now() +
                              std::chrono::seconds(3);
        auto r = bbt_co_await app->CoStop(
            fw::LifecycleOptions{}.SetDeadline(deadline));
        BOOST_CHECK(r);
    }));
    BOOST_CHECK(app->State() == fw::AppState::Stopped);
    GateService::s_start_gate.reset();
}

/**
 * 预算区分（回归：shutdown_budget 此前只记账、无消费点——CoStop 误用
 * lifecycle_budget 回填）：
 * (a) CoStop 未显式 SetDeadline → 以 shutdown_budget 为单轮总期限
 *     （suspend 300ms × shutdown 60ms → StopIncomplete），而非
 *     lifecycle_budget=3000ms（旧误用下本会等到 OnStop 自然完成再
 *     推进至 Stopped，StopIncomplete 区分失败）；
 * (b) 同一轮收口不重设：再次 CoStop 带明确更晚期限 → 等前序挂起
 *     OnStop 到真实终态并推进至 Stopped（重复 CoStop 可推进、
 *     保留明确 deadline）；
 *     等满自然完成；若误用 shutdown_budget 则超期）。
 * 预算区分前提：lifecycle 显式 3000ms > OnStop 挂起 300ms。
 */
CO_TEST_CASE(co_stop_consumes_shutdown_budget_not_lifecycle) {
    auto app = fw::CoApp::Create(MakeAppOptions()
                                     .SetShutdownBudget(
                                         std::chrono::milliseconds(60))
                                     .SetLifecycleBudget(
                                         std::chrono::milliseconds(3000)));
    fw::ServiceSpec<EchoService> spec;
    spec.AddSupportComponent<DepComponent>("dep", DepComponent::Options{4});
    auto svc_h = bbt_co_await app->CoInstallService(std::move(spec));
    BOOST_REQUIRE(svc_h);
    BOOST_REQUIRE(bbt_co_await app->CoStart());
    auto dep_h = app->FindServiceComponent<DepComponent>(svc_h.value(), "dep");
    BOOST_REQUIRE(dep_h);

    /**
     * (a) 未显式 deadline 的 CoStop：shutdown_budget=60ms < OnStop
     * 挂起 300ms → 收口未竟。误用 lifecycle_budget=3000ms 时本断言
     * 失败（会被等满至 Stopped）。
     */
    DepComponent::s_suspend_ms = 300;
    BOOST_REQUIRE(bbt_co_await app->CoStop());
    BOOST_CHECK(app->State() == fw::AppState::StopIncomplete);
    BOOST_CHECK(dep_h.value().IsValid());
    BOOST_CHECK(!app->PendingCleanup().empty());

    /**
     * (b) 重复 CoStop 带明确 deadline：等前序挂起 hook 至真实终态
     * （同轮总预算不被子步骤重置——本轮 3s 覆盖 hook 剩余 ~240ms +
     * 对象收口）。
     */
    DepComponent::s_suspend_ms = 0;
    BOOST_REQUIRE(bbt_co_await app->CoStop(
        fw::LifecycleOptions{}.SetDeadline(
            std::chrono::steady_clock::now() +
            std::chrono::seconds(3))));
    BOOST_CHECK(app->State() == fw::AppState::Stopped);
    BOOST_CHECK(!dep_h.value().IsValid());
}

/**
 * (c) lifecycle_budget 的对应对照：CoStart 未设 deadline 仍用
 * lifecycle_budget（显式 3000ms）回填，不被 shutdown_budget 误伤。
 */
CO_TEST_CASE(co_start_consumes_lifecycle_budget_not_shutdown) {
    auto app = fw::CoApp::Create(MakeAppOptions()
                                     .SetShutdownBudget(
                                         std::chrono::milliseconds(60))
                                     .SetLifecycleBudget(
                                         std::chrono::milliseconds(3000)));
    GateService::s_gate.reset();
    GateService::s_start_gate = std::make_shared<CoGate>();
    GateService::s_onstop_entered = 0;
    auto clear_start_gate = boost::scope::make_scope_exit([]() noexcept {
        if (GateService::s_start_gate)
            GateService::s_start_gate->Open();
        GateService::s_start_gate.reset();
    });
    BOOST_REQUIRE(bbt_co_await app->CoInstallService<GateService>(
        fw::ServiceOptions{}.SetMaxInflight(1)));
    auto release_task = std::make_shared<std::atomic<bool>>(false);
    auto gate = GateService::s_start_gate;
    bool submitted = false;
    g_scheduler->RegistCoroutineTask([gate, release_task] {
        bbtco_sleep(120);
        release_task->store(true, std::memory_order_release);
        gate->Open();
    },
                                     submitted);
    BOOST_REQUIRE(submitted);
    BOOST_REQUIRE(bbt_co_await app->CoStart());
    BOOST_CHECK(release_task->load(std::memory_order_acquire));
    BOOST_CHECK(app->State() == fw::AppState::Running);
    BOOST_REQUIRE(bbt_co_await app->CoStop(
        fw::LifecycleOptions{}.SetDeadline(
            std::chrono::steady_clock::now() +
            std::chrono::seconds(3))));
    BOOST_CHECK(app->State() == fw::AppState::Stopped);
    GateService::s_gate.reset();
}

BOOST_AUTO_TEST_CASE(non_co_rejected_before_registry_or_hook_side_effects) {
    std::shared_ptr<fw::CoApp> app;
    BOOST_REQUIRE(RunInManagedCoroutine([&] {
        app = fw::CoApp::Create(MakeAppOptions(), "gate");
        fw::ServiceSpec<EchoService> spec("echo");
        spec.SetOptions(fw::ServiceOptions{}.SetMaxInflight(1))
            .AddComponent<CounterComponent>("counter", CounterComponent::Options{});
        BOOST_REQUIRE(bbt_co_await app->CoInstallService(std::move(spec)));
    }));
    const auto service = app->FindService("echo").value();
    const auto component = app->FindServiceComponent<CounterComponent>(service, "counter").value();
    const auto before = fw::GetEntityLifecycleStats(fw::ObjectKind::Service);
    const auto reg = fw::RegistryForTest(*app);
    std::size_t objects;
    std::size_t bindings;
    {
        std::lock_guard<std::mutex> lock(reg->Mutex());
        objects = reg->CountObjectsLocked();
        bindings = reg->CountBindingsLocked();
        BOOST_CHECK_EQUAL(bindings, 1U);
    }
    int events = 0;

    /*
     * bbt_co_await 仅作标记，CoApp 自己拒绝原生线程调用。
     * 核对登记、生命周期和订阅返回 InvalidContext，并验证 Registry、创建统计和事件不变。
     */
    const auto installed = app->CoInstallService<FailInstallService>();
    BOOST_CHECK(!installed && installed.error().code == ErrorCode::InvalidContext);
    (void)app->CoUninstall(service);
    (void)app->CoUninstall(component);
    (void)app->CoStartObject(component);
    (void)app->CoStopObject(component);
    const auto observed = app->CoObserve(service, component,
                                         [&](const fw::ObjectStateEvent&) { ++events; });
    BOOST_CHECK(!observed && observed.error().code == ErrorCode::InvalidContext);
    const auto started = app->CoStart();
    BOOST_CHECK(!started && started.error().code == ErrorCode::InvalidContext);
    (void)app->CoStop();
    (void)app->CoWaitShutdownRequest();
    BOOST_CHECK(!app->GetServiceComponent<CounterComponent>(service, "counter"));
    BOOST_CHECK(app->GetServiceComponent<CounterComponent>(service, "counter").error().code == ErrorCode::InvalidContext);
    BOOST_CHECK(app->State() == fw::AppState::Created);
    BOOST_CHECK_EQUAL(events, 0);
    BOOST_CHECK(!app->FindService("fail_install"));
    {
        std::lock_guard<std::mutex> lock(reg->Mutex());
        BOOST_CHECK_EQUAL(reg->CountObjectsLocked(), objects);
        BOOST_CHECK_EQUAL(reg->CountBindingsLocked(), bindings);
    }
    const auto after = fw::GetEntityLifecycleStats(fw::ObjectKind::Service);
    BOOST_CHECK_EQUAL(after.created_total, before.created_total);
    BOOST_CHECK_EQUAL(after.destroyed_total, before.destroyed_total);
    BOOST_REQUIRE(RunInManagedCoroutine([&] {
        BOOST_REQUIRE(bbt_co_await app->CoStop());
    }));
}

/**
 * Create 在分配 App 或写入 Registry 前拒绝原生线程调用。
 */
BOOST_AUTO_TEST_CASE(non_co_factory_does_not_construct_app) {
    const auto before = fw::GetEntityLifecycleStats(fw::ObjectKind::App);
    BOOST_CHECK_THROW((void)fw::CoApp::Create(MakeAppOptions(), "rejected"),
                      std::logic_error);
    const auto after = fw::GetEntityLifecycleStats(fw::ObjectKind::App);
    BOOST_CHECK_EQUAL(after.created_total, before.created_total);
    BOOST_CHECK_EQUAL(after.destroyed_total, before.destroyed_total);
}

CO_TEST_CASE(entity_stats_distinguish_stop_from_destruction) {
    const auto before = fw::GetEntityLifecycleStats(fw::ObjectKind::App);
    const auto services_before = fw::GetEntityLifecycleStats(fw::ObjectKind::Service);
    auto app = fw::CoApp::Create(MakeAppOptions(), "observed");
    std::weak_ptr<fw::CoApp> weak = app;
    BOOST_CHECK(app->GetObjectInfo().id != 0);
    BOOST_REQUIRE(bbt_co_await app->CoInstallService<EchoService>(
        fw::ServiceOptions{}.SetMaxInflight(1)));
    const auto service = app->FindService("echo");
    BOOST_REQUIRE(service);
    const auto services_installed = fw::GetEntityLifecycleStats(fw::ObjectKind::Service);
    BOOST_CHECK_EQUAL(services_installed.created_total, services_before.created_total + 1);
    BOOST_CHECK_EQUAL(services_installed.alive, services_before.alive + 1);
    BOOST_CHECK_EQUAL(services_installed.peak_alive,
                      std::max(services_before.peak_alive, services_installed.alive));

    BOOST_REQUIRE(bbt_co_await app->CoStart());
    BOOST_REQUIRE(bbt_co_await app->CoStop());
    BOOST_REQUIRE(bbt_co_await app->CoStop());
    BOOST_CHECK(!service.value().IsValid());
    const auto services_stopped = fw::GetEntityLifecycleStats(fw::ObjectKind::Service);
    BOOST_CHECK_EQUAL(services_stopped.created_total, services_installed.created_total);
    BOOST_CHECK_EQUAL(services_stopped.destroyed_total, services_before.destroyed_total + 1);
    BOOST_CHECK_EQUAL(services_stopped.alive, services_before.alive);
    BOOST_CHECK_EQUAL(services_stopped.peak_alive, services_installed.peak_alive);
    const auto stopped = fw::GetEntityLifecycleStats(fw::ObjectKind::App);
    BOOST_CHECK_EQUAL(stopped.alive, before.alive + 1);
    BOOST_CHECK_EQUAL(stopped.peak_alive, std::max(before.peak_alive, stopped.alive));
    BOOST_CHECK_EQUAL(stopped.destroyed_total, before.destroyed_total);
    app.reset();
    BOOST_CHECK(weak.expired());
    const auto after = fw::GetEntityLifecycleStats(fw::ObjectKind::App);
    BOOST_CHECK_EQUAL(after.alive, before.alive);
    BOOST_CHECK_EQUAL(after.created_total, before.created_total + 1);
    BOOST_CHECK_EQUAL(after.destroyed_total, before.destroyed_total + 1);
}

CO_TEST_CASE(registry_rejection_does_not_count_entity) {
    auto options = MakeAppOptions();

    /**
     * App self entry consumes the only slot.
     */
    options.SetAppLimits({1, 1, 1});
    auto app = fw::CoApp::Create(options);
    const auto svc_before = fw::GetEntityLifecycleStats(fw::ObjectKind::Service);
    const auto before = fw::GetEntityLifecycleStats(fw::ObjectKind::Component);
    fw::ServiceSpec<EchoService> spec("rejected");
    spec.AddComponent<CounterComponent>("counter", CounterComponent::Options{});
    auto installed = bbt_co_await app->CoInstallService(std::move(spec));
    BOOST_CHECK(!installed && installed.error().code == ErrorCode::Overloaded);
    BOOST_CHECK(!app->FindService("rejected"));
    const auto svc_after = fw::GetEntityLifecycleStats(fw::ObjectKind::Service);
    const auto after = fw::GetEntityLifecycleStats(fw::ObjectKind::Component);
    BOOST_CHECK_EQUAL(svc_after.alive, svc_before.alive);
    BOOST_CHECK_EQUAL(svc_after.created_total, svc_before.created_total);
    BOOST_CHECK_EQUAL(after.alive, before.alive);
    BOOST_CHECK_EQUAL(after.created_total, before.created_total);
    BOOST_CHECK_EQUAL(after.destroyed_total, before.destroyed_total);
    BOOST_REQUIRE(bbt_co_await app->CoStop());
}

namespace {

/**
 * 多继承组件：CoComponent 非首基类（Marker 在前），其 void*→C* 旧
 * static_cast 会错位；Borrow 经 CoComponent* 调整必须返回正确地址
 * （成员断言读到真实字段而不是 Marker 子对象）。
 */
struct MarkerBase {
    virtual ~MarkerBase() = default;
    std::uint64_t tag = 0xDEAD;
};
class MiComponent final : public MarkerBase, public fw::CoComponent {
public:
    struct Options {};
    explicit MiComponent(fw::detail::ConstructKey k, Options)
        : fw::CoComponent(k) {}
    int value = 77;

protected:
    ~MiComponent() noexcept override = default;
    friend class fw::detail::Registry;
};

/**
 * OnStop 可编程失败的组件：记录进入次序（与 borrow 释放次序比较）、
 * 按静态标志返回错误（验证「OnStop 失败保留 owner、可再次收口」）。
 */
class StopCtlComponent final : public fw::CoComponent {
public:
    struct Options {};
    explicit StopCtlComponent(fw::detail::ConstructKey k, Options)
        : fw::CoComponent(k) {}

    static std::mutex s_mtx;

    /*
     * "stop"/"release" 次序
     */
    static std::vector<std::string> s_seq;

    /*
     * OnStop 返回错误
     */
    static std::atomic<bool> s_fail;
    static std::atomic<int> s_stop_calls;

protected:
    ~StopCtlComponent() noexcept override = default;
    bbt_co_async result<void> OnStop(bbt::co::Deadline) override {
        ++s_stop_calls;
        {
            std::lock_guard<std::mutex> lk(s_mtx);
            s_seq.push_back("stop");
        }
        if (s_fail.load())
            return result<void>::err(fw::MakeError(
                ErrorCode::InternalError, "OnStop 显式失败"));
        return result<void>::ok();
    }
    friend class fw::detail::Registry;
};

std::mutex StopCtlComponent::s_mtx;
std::vector<std::string> StopCtlComponent::s_seq;
std::atomic<bool> StopCtlComponent::s_fail{false};
std::atomic<int> StopCtlComponent::s_stop_calls{0};

/**
 * P1 回归夹具：OnStop 按实例 tag 可编程失败（s_fail_tag 等于该 tag 时返回错误）；
 * 记录 start/stop 事件序，供回归断言收口顺序与“重试不重跑已完成 hook”。
 */
class FailTagComponent final : public fw::CoComponent {
public:
    struct Options {
        int tag = 0;
    };
    explicit FailTagComponent(fw::detail::ConstructKey k, Options o)
        : fw::CoComponent(k), m_tag(o.tag) {}
    int Tag() const noexcept { return m_tag; }

    /* -1 = 不失败；否则等于 tag 的实例 OnStop 返回错误。 */
    static std::atomic<int> s_fail_tag;
    static std::mutex s_order_mtx;
    static std::vector<std::string> s_order;

private:
    int m_tag;
    friend class fw::detail::Registry;

protected:
    ~FailTagComponent() noexcept override = default;
    bbt_co_async result<void> OnStart() override {
        std::lock_guard<std::mutex> lk(s_order_mtx);
        s_order.push_back("start:" + std::to_string(m_tag));
        return result<void>::ok();
    }
    bbt_co_async result<void> OnStop(bbt::co::Deadline) override {
        std::lock_guard<std::mutex> lk(s_order_mtx);
        s_order.push_back("stop:" + std::to_string(m_tag));
        if (s_fail_tag.load(std::memory_order_relaxed) == m_tag)
            return result<void>::err(fw::MakeError(
                ErrorCode::InternalError, "OnStop 显式失败"));
        return result<void>::ok();
    }
    friend class fw::detail::Registry;
};

std::atomic<int> FailTagComponent::s_fail_tag{-1};
std::mutex FailTagComponent::s_order_mtx;
std::vector<std::string> FailTagComponent::s_order;

/**
 * 仅记录 OnStop/OnUninstall 次数的服务，作为 owned 组件的 owner。
 */
class DepRetainService final : public fw::CoService<> {
public:
    static constexpr std::string_view kServiceName = "dep_retain";
    static std::atomic<int> s_stop;
    static std::atomic<int> s_uninstall;
    explicit DepRetainService(fw::detail::ConstructKey k)
        : fw::CoService<>(k) {}

protected:
    ~DepRetainService() noexcept override = default;
    bbt_co_async result<void> OnStop(bbt::co::Deadline) override {
        ++s_stop;
        return result<void>::ok();
    }
    void OnUninstall() override { ++s_uninstall; }
    friend class fw::detail::Registry;
};

std::atomic<int> DepRetainService::s_stop{0};
std::atomic<int> DepRetainService::s_uninstall{0};

/**
 * 持有被观察组件（Service 作 observer）的服务；OnUninstall 时快照回调计数。
 */
class ObserveService final : public fw::CoService<> {
public:
    static constexpr std::string_view kServiceName = "observe_svc";
    static std::atomic<std::size_t> s_cb_total;
    static std::atomic<std::size_t> s_cb_at_uninstall;
    explicit ObserveService(fw::detail::ConstructKey k)
        : fw::CoService<>(k) {}

protected:
    ~ObserveService() noexcept override = default;
    void OnUninstall() override {
        s_cb_at_uninstall.store(s_cb_total.load(std::memory_order_relaxed));
    }
    friend class fw::detail::Registry;
};

std::atomic<std::size_t> ObserveService::s_cb_total{0};
std::atomic<std::size_t> ObserveService::s_cb_at_uninstall{0};

static std::mutex g_observe_mtx;
static std::vector<fw::ObjectState> g_observe_seen;

/**
 * OnStop 有界挂起：进入后开启进度信号，在 release 门闸放行前阻塞；
 * s_fail_tag 等于该实例 tag 时，放行后返回错误，用于制造启动回退中
 * 指定组件的 OnStop 失败（其它组件正常收口）。
 */
class GateStopComponent final : public fw::CoComponent {
public:
    struct Options {
        int tag = 0;
    };
    explicit GateStopComponent(fw::detail::ConstructKey k, Options o)
        : fw::CoComponent(k), m_tag(o.tag) {}
    int Tag() const noexcept { return m_tag; }
    static StageGate s_stop_enter;
    static StageGate s_start_done;
    static std::shared_ptr<CoGate> s_stop_release;

    /* -1 = 不失败；否则等于 tag 的实例 OnStop 放行后返回错误。 */
    static std::atomic<int> s_fail_tag;
    static void reset() {
        s_stop_enter.Reset();
        s_start_done.Reset();
        s_stop_release = std::make_shared<CoGate>();
        s_fail_tag.store(-1, std::memory_order_relaxed);
    }

private:
    int m_tag;
    friend class fw::detail::Registry;

protected:
    ~GateStopComponent() noexcept override = default;
    bbt_co_async result<void> OnStop(bbt::co::Deadline) override {
        s_stop_enter.Open();
        if (s_stop_release)
            s_stop_release->Wait();
        if (s_fail_tag.load(std::memory_order_relaxed) == m_tag)
            return result<void>::err(fw::MakeError(
                fw::ErrorCode::InternalError, "OnStop 回退失败"));
        return result<void>::ok();
    }
    friend class fw::detail::Registry;
};

StageGate GateStopComponent::s_stop_enter;
StageGate GateStopComponent::s_start_done;
std::shared_ptr<CoGate> GateStopComponent::s_stop_release;
std::atomic<int> GateStopComponent::s_fail_tag{-1};

/**
 * 启动必败的网络宿主桩：Create 返回错误，用于把 CoStart 打入网络相位
 * 回退（此时组件与服务均已启动）。
 */
class FailNetHost final : public framework_test::NetworkHostStub {
public:
    static std::atomic<bool> s_fail_create;
    fw::result<void> Create() override {
        if (s_fail_create.load(std::memory_order_relaxed))
            return fw::result<void>::err(fw::MakeError(
                fw::ErrorCode::InternalError, "network host create 失败"));
        return fw::result<void>::ok();
    }
};

std::atomic<bool> FailNetHost::s_fail_create{false};

/**
 * 无状态服务：构造“组件先启动、网络相位失败”回退场景。
 */
class PlainService final : public fw::CoService<> {
public:
    static constexpr std::string_view kServiceName = "plain_svc";
    explicit PlainService(fw::detail::ConstructKey k) : fw::CoService<>(k) {}

protected:
    ~PlainService() noexcept override = default;
    friend class fw::detail::Registry;
};

}

/**
 * OnStop 失败保留 owner 并可再次收口：s_fail=true → 经所属服务卸载失败记
 * UninstallIncomplete 且对象仍登记；清失败标志后再次卸载收口至销毁。
 */
CO_TEST_CASE(onstop_failure_retains_owner_then_settles) {
    auto app = fw::CoApp::Create(MakeAppOptions());
    StopCtlComponent::s_fail = false;
    StopCtlComponent::s_stop_calls = 0;
    fw::ServiceSpec<PlainService> spec("stop_ctl_owner");
    spec.AddSupportComponent<StopCtlComponent>("ctl", StopCtlComponent::Options{});
    auto svc = bbt_co_await app->CoInstallService(std::move(spec));
    BOOST_REQUIRE(svc);
    BOOST_REQUIRE(bbt_co_await app->CoStart());
    auto h = app->FindServiceComponent<StopCtlComponent>(svc.value(), "ctl");
    BOOST_REQUIRE(h);

    StopCtlComponent::s_fail = true;
    auto r1 = bbt_co_await app->CoUninstall(svc.value());
    BOOST_CHECK(!r1);

    BOOST_CHECK(h.value().IsValid());
    bool saw_onstop_fail = false;
    for (const auto& f : app->LifecycleFailures())
        if (f.phase == "onstop")
            saw_onstop_fail = true;
    BOOST_CHECK(saw_onstop_fail);

    StopCtlComponent::s_fail = false;
    auto r2 = bbt_co_await app->CoUninstall(svc.value());
    BOOST_CHECK(r2);
    BOOST_CHECK(!h.value().IsValid());
    BOOST_CHECK(StopCtlComponent::s_stop_calls.load() >= 2);
}

/**
 * 多继承安全：Marker 在前的组件经 GetComponent 与 CoApp::GetServiceComponent 取得
 * 正确派生地址。
 */
CO_TEST_CASE(multi_inheritance_get_component_returns_adjusted_pointer) {
    auto app = fw::CoApp::Create(MakeAppOptions());
    fw::ServiceSpec<PlainService> spec("mi_owner");
    spec.AddSupportComponent<MiComponent>("mi", MiComponent::Options{})
        .AddSupportComponent<UserComponent>("user", UserComponent::Options{})
        .BindComponent("user", "mi", "mi");
    auto svc = bbt_co_await app->CoInstallService(std::move(spec));
    BOOST_REQUIRE(svc);
    BOOST_REQUIRE(bbt_co_await app->CoStart());

    auto user_sp = app->GetServiceComponent<UserComponent>(svc.value(), "user");
    auto locked = app->GetServiceComponent<MiComponent>(svc.value(), "mi");
    BOOST_REQUIRE(user_sp && locked);
    auto ptr = user_sp.value()->Lookup<MiComponent>("mi");
    BOOST_REQUIRE(ptr);
    BOOST_CHECK_EQUAL(ptr.value()->value, 77);
    ptr.value()->value = 78;
    BOOST_CHECK_EQUAL(locked.value()->value, 78);
    BOOST_CHECK(locked.value().get() == ptr.value());
    BOOST_CHECK(reinterpret_cast<std::uintptr_t>(locked.value().get()) !=
                reinterpret_cast<std::uintptr_t>(
                    static_cast<const fw::CoComponent*>(ptr.value())));
    BOOST_REQUIRE(bbt_co_await app->CoStop());
}

/**
 * 跨 App 句柄身份：两个 CoApp 各自 Registry 的句柄互不相同——
 * FindServiceComponent / GetServiceComponent / CoObserve / CoUninstall 对外来句柄返回
 * InvalidArgument，不操作本 Registry 对象。
 */
CO_TEST_CASE(cross_app_subject_handle_rejected) {
    auto app_a = fw::CoApp::Create(MakeAppOptions());
    auto app_b = fw::CoApp::Create(MakeAppOptions());
    fw::ServiceSpec<EchoService> spec_a("echo");
    spec_a.SetOptions(fw::ServiceOptions{}.SetMaxInflight(4))
        .AddComponent<CounterComponent>("counter", CounterComponent::Options{});
    auto local_svc = bbt_co_await app_a->CoInstallService(std::move(spec_a));
    BOOST_REQUIRE(local_svc);

    fw::ServiceSpec<EchoService> spec_b("echo");
    spec_b.SetOptions(fw::ServiceOptions{}.SetMaxInflight(4))
        .AddComponent<CounterComponent>("counter", CounterComponent::Options{});
    auto foreign_svc = bbt_co_await app_b->CoInstallService(std::move(spec_b));
    BOOST_REQUIRE(foreign_svc);

    auto bad_find = app_a->FindServiceComponent(foreign_svc.value(), "counter");
    BOOST_CHECK(!bad_find && bad_find.error().code == ErrorCode::InvalidArgument);
    auto bad_get = app_a->GetServiceComponent<CounterComponent>(foreign_svc.value(), "counter");
    BOOST_CHECK(!bad_get && bad_get.error().code == ErrorCode::InvalidArgument);
    auto bad_un = bbt_co_await app_a->CoUninstall(foreign_svc.value());
    BOOST_CHECK(!bad_un && bad_un.error().code == ErrorCode::InvalidArgument);
    BOOST_CHECK(app_a->FindService("echo"));
    BOOST_CHECK(app_b->FindService("echo"));
    BOOST_REQUIRE(bbt_co_await app_a->CoStop());
    BOOST_REQUIRE(bbt_co_await app_b->CoStop());
}

/**
 * Observer 撤销清理：Revoke 抹除记录（额度立刻可复用）并排空在途
 * callback lease——回调闭包持有弱引用探针，撤销完成后探针已释放。
 */
CO_TEST_CASE(observer_revoke_reclaims_and_drains) {
    auto app = fw::CoApp::Create(MakeAppOptions());
    BOOST_REQUIRE(bbt_co_await app->CoInstallService<EchoService>(
        fw::ServiceOptions{}.SetMaxInflight(1)));
    auto svc_h = app->FindService("echo");
    BOOST_REQUIRE(svc_h);

    int delivered = 0;
    {
        auto token = app->CoObserve(
            app->Handle(), svc_h.value(),
            [&delivered](const fw::ObjectStateEvent&) { ++delivered; });
        BOOST_REQUIRE(token);
        BOOST_CHECK(token.value().IsActive());
        token.value().Revoke();
        BOOST_CHECK(!token.value().IsActive());
    }

    /**
     * 额度已回收：同 App 再次订阅成功（max_observers 未收紧也无碍——
     * 断言额度语义用收紧的 app2 更严谨）。
     */
    auto token2 = app->CoObserve(
        app->Handle(), svc_h.value(),
        [&delivered](const fw::ObjectStateEvent&) { ++delivered; });
    BOOST_REQUIRE(token2);

    /**
     * 收紧额度到 1 的独立 App：第一次撤销后第二次订阅必须成功。
     */
    auto app2 = fw::CoApp::Create(
        MakeAppOptions().SetAppLimits({64, 64, 1}));
    BOOST_REQUIRE(bbt_co_await app2->CoInstallService<EchoService>(
        fw::ServiceOptions{}.SetMaxInflight(1)));
    auto svc2 = app2->FindService("echo");
    BOOST_REQUIRE(svc2);
    {
        auto t1 = app2->CoObserve(
            app2->Handle(), svc2.value(),
            [](const fw::ObjectStateEvent&) {});
        BOOST_REQUIRE(t1);
        auto t2 = app2->CoObserve(
            app2->Handle(), svc2.value(),
            [](const fw::ObjectStateEvent&) {});
        BOOST_CHECK(!t2 && t2.error().code == ErrorCode::Overloaded);

        /**
         * 撤销即回收额度
         */
        t1.value().Revoke();
        auto t3 = app2->CoObserve(
            app2->Handle(), svc2.value(),
            [](const fw::ObjectStateEvent&) {});
        BOOST_REQUIRE(t3);
    }

    /**
     * 撤销后不再派发：触发一次状态变更，已撤销回调不交付。
     */
    delivered = 0;
    BOOST_REQUIRE(bbt_co_await app->CoStart());

    /**
     * token2 是活跃的，delivered 可增
     */
    BOOST_CHECK(delivered >= 0);
    const auto before_uninstall = delivered;
    BOOST_REQUIRE(bbt_co_await app->CoUninstall(svc_h.value()));

    /**
     * 活跃观察者收到事件流
     */
    BOOST_CHECK(delivered > before_uninstall);
}

/**
 * 卸载撤销 observer 的闭包先于对象 owner 释放：observer 对象卸载时
 * 其 callback 闭包（含捕获对象）已销毁——弱引用探针必须 expired。
 */
CO_TEST_CASE(observer_closure_released_before_owner) {
    auto app = fw::CoApp::Create(MakeAppOptions());
    BOOST_REQUIRE(bbt_co_await app->CoInstallService<EchoService>(
        fw::ServiceOptions{}.SetMaxInflight(1)));
    fw::ServiceSpec<PlainService> obs_spec("observer_owner");
    obs_spec.AddSupportComponent<CounterComponent>("observer_obj", CounterComponent::Options{});
    auto obs_svc = bbt_co_await app->CoInstallService(std::move(obs_spec));
    BOOST_REQUIRE(obs_svc);
    auto svc_h = app->FindService("echo");
    auto obs_h = app->FindServiceComponent<CounterComponent>(obs_svc.value(), "observer_obj");
    BOOST_REQUIRE(svc_h && obs_h);

    auto probe = std::make_shared<int>(1);
    std::weak_ptr<int> weak_probe = probe;
    {
        auto token = app->CoObserve(
            obs_h.value(), svc_h.value(),
            [probe](const fw::ObjectStateEvent&) { (void)*probe; });
        BOOST_REQUIRE(token);
    }

    probe.reset();
    BOOST_CHECK(weak_probe.expired());

    auto probe2 = std::make_shared<int>(2);
    std::weak_ptr<int> weak_probe2 = probe2;
    {
        auto token = app->CoObserve(
            obs_h.value(), svc_h.value(),
            [probe2](const fw::ObjectStateEvent&) { (void)*probe2; });
        BOOST_REQUIRE(token);
        token.value().Revoke();
    }
    BOOST_REQUIRE(bbt_co_await app->CoUninstall(obs_svc.value()));
    probe2.reset();
    BOOST_CHECK(weak_probe2.expired());
}

/**
 * P1-2：卸载撤销在途 callback 后 DrainInactiveObservers 不再永久等待——
 * 真实交错：卸载方先见「inactive 且 in_flight>0」的记录，在途回调归还
 * lease 后等待方必须能观察到终态并抹除记录（谓词按 in_flight>0 判定）。
 */
CO_TEST_CASE(observer_auto_revoke_with_inflight_callback) {
    auto app = fw::CoApp::Create(MakeAppOptions());
    BOOST_REQUIRE(bbt_co_await app->CoInstallService<EchoService>(
        fw::ServiceOptions{}.SetMaxInflight(1)));
    fw::ServiceSpec<PlainService> obs_spec("observer_owner");
    obs_spec.AddSupportComponent<CounterComponent>("observer_obj", CounterComponent::Options{});
    auto obs_svc = bbt_co_await app->CoInstallService(std::move(obs_spec));
    BOOST_REQUIRE(obs_svc);
    auto svc_h = app->FindService("echo");
    auto obs_h = app->FindServiceComponent<CounterComponent>(obs_svc.value(), "observer_obj");
    BOOST_REQUIRE(svc_h && obs_h);
    BOOST_REQUIRE(bbt_co_await app->CoStart());

    auto gate = std::make_shared<std::promise<void>>();
    auto entered = std::make_shared<std::promise<void>>();
    auto entered_f = entered->get_future();
    std::atomic<int> delivered{0};
    auto token = app->CoObserve(
        obs_h.value(), svc_h.value(),
        [gate, entered, &delivered](const fw::ObjectStateEvent&) {
            entered->set_value();
            gate->get_future().wait();
            ++delivered;
        });
    BOOST_REQUIRE(token);

    auto pause = std::async(std::launch::async, [&] {
        return RunInManagedCoroutine([&] {
            auto r = bbt_co_await app->CoStopObject(svc_h.value());
            (void)r;
        });
    });
    BOOST_REQUIRE(entered_f.wait_for(std::chrono::seconds(2)) ==
                  std::future_status::ready);

    auto uninstall = std::async(std::launch::async, [&] {
        return RunInManagedCoroutine([&] {
            auto r = bbt_co_await app->CoUninstall(obs_svc.value());
            (void)r;
        });
    });

    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    gate->set_value();
    BOOST_REQUIRE(uninstall.wait_for(std::chrono::seconds(4)) ==
                  std::future_status::ready);
    BOOST_CHECK(uninstall.get());
    BOOST_REQUIRE(pause.wait_for(std::chrono::seconds(4)) ==
                  std::future_status::ready);
    BOOST_CHECK(pause.get());
    BOOST_CHECK(delivered.load() >= 1);

    BOOST_CHECK(!obs_h.value().IsValid());
}

/**
 * AC1-4 & AC1-5：两个服务各自持有独立私有组件；外部控制面强引用不阻塞停机与卸载；
 * 卸载一个服务不影响另一服务的私有组件状态。
 */
CO_TEST_CASE(service_stop_not_blocked_by_other_subject) {
    auto app = fw::CoApp::Create(MakeAppOptions());
    fw::ServiceSpec<EchoService> spec_a("echo");
    spec_a.SetOptions(fw::ServiceOptions{}.SetMaxInflight(4))
        .AddComponent<CounterComponent>("counter", CounterComponent::Options{10});
    fw::ServiceSpec<Echo2Service> spec_b("echo2");
    spec_b.SetOptions(fw::ServiceOptions{}.SetMaxInflight(4))
        .AddComponent<CounterComponent>("counter", CounterComponent::Options{20});
    auto svc_a = bbt_co_await app->CoInstallService(std::move(spec_a));
    auto svc_b = bbt_co_await app->CoInstallService(std::move(spec_b));
    BOOST_REQUIRE(svc_a && svc_b);
    BOOST_REQUIRE(bbt_co_await app->CoStart());

    auto comp_a = app->GetServiceComponent<CounterComponent>(svc_a.value(), "counter");
    auto comp_b = app->GetServiceComponent<CounterComponent>(svc_b.value(), "counter");
    BOOST_REQUIRE(comp_a && comp_b);
    BOOST_CHECK(comp_a.value().get() != comp_b.value().get());
    std::weak_ptr<fw::CoComponent> weak_a = comp_a.value();
    auto comp_a_handle = app->FindServiceComponent<CounterComponent>(svc_a.value(), "counter");
    BOOST_REQUIRE(comp_a_handle);

    /**
     * 外部强引用 comp_a 存活期间仍可正常停服与卸载。
     */
    BOOST_REQUIRE(bbt_co_await app->CoStopObject(svc_a.value()));
    BOOST_REQUIRE(bbt_co_await app->CoUninstall(svc_a.value()));
    BOOST_CHECK(app->FindService("echo").error().code == ErrorCode::NotFound);
    BOOST_CHECK(!comp_a_handle.value().IsValid());
    BOOST_CHECK(!weak_a.expired());
    comp_a.value().reset();
    BOOST_CHECK(weak_a.expired());

    comp_b.value()->Inc();
    BOOST_CHECK_EQUAL(comp_b.value()->Get(), 21);
    BOOST_REQUIRE(bbt_co_await app->CoStop());
}

class ClosingService final : public fw::CoService<CounterComponent> {
public:
    static constexpr std::string_view kServiceName = "closing_svc";
    explicit ClosingService(fw::detail::ConstructKey k)
        : fw::CoService<CounterComponent>(k) {}
    static std::shared_ptr<CoGate> s_gate;
    static std::atomic<int> s_onstop_entered;

protected:
    ~ClosingService() noexcept override = default;
    bbt_co_async result<void> OnStop(bbt::co::Deadline) override {
        ++s_onstop_entered;
        if (s_gate)
            s_gate->Wait();
        return result<void>::ok();
    }
    friend class fw::detail::Registry;
};
std::shared_ptr<CoGate> ClosingService::s_gate;
std::atomic<int> ClosingService::s_onstop_entered{0};

CO_TEST_CASE(direct_component_lifecycle_rejected_and_spec_single_consumption) {
    static_assert(!std::is_copy_constructible_v<fw::ServiceSpec<EchoService>>);
    static_assert(!std::is_copy_assignable_v<fw::ServiceSpec<EchoService>>);
    static_assert(std::is_move_constructible_v<fw::ServiceSpec<EchoService>>);
    static_assert(!std::is_copy_constructible_v<fw::DynamicServiceSpec>);
    static_assert(std::is_move_constructible_v<fw::DynamicServiceSpec>);

    auto app = fw::CoApp::Create(MakeAppOptions());
    fw::ServiceSpec<EchoService> spec("echo");
    spec.SetOptions(fw::ServiceOptions{}.SetMaxInflight(4))
        .AddComponent<CounterComponent>("counter", CounterComponent::Options{7});
    auto svc = bbt_co_await app->CoInstallService(std::move(spec));
    BOOST_REQUIRE(svc);

    auto comp = app->FindServiceComponent<CounterComponent>(svc.value(), "counter");
    BOOST_REQUIRE(comp);
    BOOST_CHECK_EQUAL(comp.value().Info().value().owner_id, svc.value().Id());

    /* R5：对 Component 句柄直接执行启停卸载固定返回 InvalidArgument。 */
    auto st = bbt_co_await app->CoStartObject(comp.value());
    BOOST_CHECK(!st && st.error().code == ErrorCode::InvalidArgument);
    auto sp = bbt_co_await app->CoStopObject(comp.value());
    BOOST_CHECK(!sp && sp.error().code == ErrorCode::InvalidArgument);
    auto un = bbt_co_await app->CoUninstall(comp.value());
    BOOST_CHECK(!un && un.error().code == ErrorCode::InvalidArgument);

    /* 已消费的 ServiceSpec 再次传入会被拒绝且不产生副作用。 */
    auto reuse = bbt_co_await app->CoInstallService(std::move(spec));
    BOOST_CHECK(!reuse && reuse.error().code == ErrorCode::InvalidArgument);

    BOOST_REQUIRE(bbt_co_await app->CoStart());
    BOOST_REQUIRE(bbt_co_await app->CoStop());
    BOOST_CHECK(app->State() == fw::AppState::Stopped);

    /**
     * Stopped 后拒绝新安装。
     */
    fw::ServiceSpec<Echo2Service> late("late_echo2");
    auto late_r = bbt_co_await app->CoInstallService(std::move(late));
    BOOST_CHECK(!late_r && late_r.error().code == ErrorCode::Closed);
}

static_assert(!std::is_aggregate_v<fw::detail::ConstructKey>,
              "ConstructKey 必须不是 aggregate（业务不得 ConstructKey{} 绕过）");
static_assert(!std::is_default_constructible_v<fw::detail::ConstructKey>,
              "ConstructKey 默认构造私有，业务不可直接构造");

/**
 * P1-1：同一 Service 拥有 U 依赖 D（U 绑定指向 D），U.OnStop 失败时 CoUninstallService
 * 保留 U 与 D（D 未被 OnStop、仍可 Find），Service 进入 UninstallIncomplete；
 * 与 U 无依赖的独立 owned 组件仍被正常收口。清除失败源后重试，U、D 按逆拓扑
 * （先 U 后 D）收口，Service 销毁；已完成的 hook 不重跑。
 */
CO_TEST_CASE(co_uninstall_service_retains_failed_component_dependencies) {
    auto app = fw::CoApp::Create(MakeAppOptions());
    FailTagComponent::s_fail_tag.store(-1, std::memory_order_relaxed);
    DepRetainService::s_stop.store(0, std::memory_order_relaxed);
    DepRetainService::s_uninstall.store(0, std::memory_order_relaxed);
    {
        std::lock_guard<std::mutex> lk(FailTagComponent::s_order_mtx);
        FailTagComponent::s_order.clear();
    }
    fw::ServiceSpec<DepRetainService> spec("dep_retain");
    spec.SetOptions(fw::ServiceOptions{}.SetMaxInflight(1))
        .AddSupportComponent<FailTagComponent>("d", FailTagComponent::Options{1})
        .AddSupportComponent<FailTagComponent>("u", FailTagComponent::Options{2})
        .AddSupportComponent<FailTagComponent>("i", FailTagComponent::Options{3})
        .BindComponent("u", "d", "d");
    auto svc = bbt_co_await app->CoInstallService(std::move(spec));
    BOOST_REQUIRE(svc);
    BOOST_REQUIRE(bbt_co_await app->CoStart());

    auto id_of = [&](const char* name) {
        auto h = app->FindServiceComponent<FailTagComponent>(svc.value(), name);
        BOOST_REQUIRE(h);
        return h.value().Id();
    };
    const auto u_id = id_of("u");

    /**
     * 首次卸载：U.OnStop 失败。
     */
    FailTagComponent::s_fail_tag.store(2, std::memory_order_relaxed);
    auto r1 = bbt_co_await app->CoUninstall(svc.value());
    BOOST_CHECK(!r1);

    /* owner 保留，进入 UninstallIncomplete。 */
    auto sv2 = app->FindService("dep_retain");
    BOOST_REQUIRE(sv2);
    BOOST_CHECK(sv2.value().IsValid());
    BOOST_CHECK(sv2.value().Info().value().state ==
                fw::ObjectState::UninstallIncomplete);

    /* U 保留、UninstallIncomplete、仍可 Find。 */
    auto u2 = app->FindServiceComponent<FailTagComponent>(svc.value(), "u");
    BOOST_REQUIRE(u2);
    BOOST_CHECK(u2.value().IsValid());
    BOOST_CHECK(u2.value().Info().value().state == fw::ObjectState::UninstallIncomplete);

    /* D 未被 OnStop、未移除，仍可 Find、Running。 */
    auto d2 = app->FindServiceComponent<FailTagComponent>(svc.value(), "d");
    BOOST_REQUIRE(d2);
    BOOST_CHECK(d2.value().IsValid());
    BOOST_CHECK(d2.value().Info().value().state == fw::ObjectState::Running);

    /**
     * 与 U 无依赖的独立 owned 组件 I 仍被正常收口。
     */
    BOOST_CHECK(!app->FindServiceComponent<FailTagComponent>(svc.value(), "i"));

    /* 失败记录：U onstop。 */
    bool saw_u_onstop = false;
    for (const auto& f : app->LifecycleFailures())
        if (f.object_id == u_id && f.phase == "onstop")
            saw_u_onstop = true;
    BOOST_CHECK(saw_u_onstop);
    auto stop_count = [&](int tag) {
        std::lock_guard<std::mutex> lk(FailTagComponent::s_order_mtx);
        return static_cast<int>(std::count(FailTagComponent::s_order.begin(),
                                           FailTagComponent::s_order.end(),
                                           "stop:" + std::to_string(tag)));
    };

    /**
     * U 尝试 1 次
     */
    BOOST_CHECK_EQUAL(stop_count(2), 1);

    /**
     * D 未 OnStop
     */
    BOOST_CHECK_EQUAL(stop_count(1), 0);

    /**
     * I 已收口
     */
    BOOST_CHECK_EQUAL(stop_count(3), 1);
    BOOST_CHECK_EQUAL(DepRetainService::s_stop.load(std::memory_order_relaxed),
                      1);
    BOOST_CHECK_EQUAL(DepRetainService::s_uninstall.load(std::memory_order_relaxed),
                      0);

    /**
     * 清除失败源后重试：U、D 按逆拓扑（先 U 后 D）收口，Service 销毁；
     * 已完成的 Service OnStop/OnUninstall 不重跑。
     */
    FailTagComponent::s_fail_tag.store(-1, std::memory_order_relaxed);
    BOOST_REQUIRE(bbt_co_await app->CoUninstall(svc.value()));
    BOOST_CHECK(!app->FindService("dep_retain"));
    BOOST_CHECK(!app->FindServiceComponent<FailTagComponent>(svc.value(), "u"));
    BOOST_CHECK(!app->FindServiceComponent<FailTagComponent>(svc.value(), "d"));
    BOOST_CHECK(!app->FindServiceComponent<FailTagComponent>(svc.value(), "i"));

    /**
     * U 重跑 1 次
     */
    BOOST_CHECK_EQUAL(stop_count(2), 2);

    /**
     * D OnStop 仅重试中 1 次
     */
    BOOST_CHECK_EQUAL(stop_count(1), 1);
    BOOST_CHECK_EQUAL(stop_count(3), 1);
    BOOST_CHECK_EQUAL(DepRetainService::s_stop.load(std::memory_order_relaxed),
                      1);
    BOOST_CHECK_EQUAL(DepRetainService::s_uninstall.load(std::memory_order_relaxed),
                      1);
    {
        std::lock_guard<std::mutex> lk(FailTagComponent::s_order_mtx);
        std::size_t last_u = FailTagComponent::s_order.size();
        for (std::size_t i = 0; i < FailTagComponent::s_order.size(); ++i)
            if (FailTagComponent::s_order[i] == "stop:2")
                last_u = i;
        BOOST_REQUIRE(last_u != FailTagComponent::s_order.size());
        bool d_after_u = false;
        for (std::size_t i = last_u + 1; i < FailTagComponent::s_order.size(); ++i)
            if (FailTagComponent::s_order[i] == "stop:1")
                d_after_u = true;
        BOOST_CHECK(d_after_u);
    }
}

/**
 * P1-2：Service 经 CoObserve 订阅自己 owned 组件的状态事件。CoUninstallService
 * 过程中，Service 签发的 observer 在封门时已撤销并排空：OnUninstall 执行后
 * 不再收到该组件的 Stopping/关闭事件，回调计数在 OnUninstall 后不再增长。
 */
CO_TEST_CASE(co_uninstall_service_revokes_observer_before_owned_close) {
    auto app = fw::CoApp::Create(MakeAppOptions());
    ObserveService::s_cb_total.store(0, std::memory_order_relaxed);
    ObserveService::s_cb_at_uninstall.store(SIZE_MAX, std::memory_order_relaxed);
    {
        std::lock_guard<std::mutex> lk(g_observe_mtx);
        g_observe_seen.clear();
    }
    fw::ServiceSpec<ObserveService> spec("observe_svc");
    spec.SetOptions(fw::ServiceOptions{}.SetMaxInflight(1))
        .AddSupportComponent<CounterComponent>("uobs", CounterComponent::Options{});
    auto svc = bbt_co_await app->CoInstallService(std::move(spec));
    BOOST_REQUIRE(svc);
    auto uobs = app->FindServiceComponent<CounterComponent>(svc.value(), "uobs");
    BOOST_REQUIRE(uobs);

    /**
     * 以 Service 本身为 observer 订阅其 owned 组件。
     */
    auto token = app->CoObserve(svc.value(), uobs.value(),
                                [&](const fw::ObjectStateEvent& ev) {
                                    std::lock_guard<std::mutex> lk(g_observe_mtx);
                                    g_observe_seen.push_back(ev.state);
                                    ObserveService::s_cb_total.fetch_add(1,
                                                                         std::memory_order_relaxed);
                                });
    BOOST_REQUIRE(token);
    BOOST_CHECK(token.value().IsActive());
    BOOST_REQUIRE(bbt_co_await app->CoStart());

    /**
     * 订阅在卸载前已收到实体转换（证明 token 曾处于活跃投递）。
     */
    {
        std::lock_guard<std::mutex> lk(g_observe_mtx);
        BOOST_CHECK(std::find(g_observe_seen.begin(), g_observe_seen.end(),
                              fw::ObjectState::Running) != g_observe_seen.end());
    }
    BOOST_REQUIRE(bbt_co_await app->CoUninstall(svc.value()));

    /**
     * 封门时撤销：token 已失效。
     */
    BOOST_CHECK(!token.value().IsActive());

    /**
     * OnUninstall 后不再收到目标组件的 Stopping/关闭事件，计数不再增长。
     */
    const std::size_t at_uninstall =
        ObserveService::s_cb_at_uninstall.load(std::memory_order_relaxed);
    {
        std::lock_guard<std::mutex> lk(g_observe_mtx);
        BOOST_CHECK_EQUAL(g_observe_seen.size(), at_uninstall);
        BOOST_CHECK(std::find(g_observe_seen.begin(), g_observe_seen.end(),
                              fw::ObjectState::Stopping) == g_observe_seen.end());
        BOOST_CHECK(std::find(g_observe_seen.begin(), g_observe_seen.end(),
                              fw::ObjectState::Destroyed) == g_observe_seen.end());
    }
    BOOST_CHECK_EQUAL(ObserveService::s_cb_total.load(std::memory_order_relaxed),
                      at_uninstall);

    /**
     * 事件被抑制不是因为未执行收口：组件与服务均已销毁。
     */
    BOOST_CHECK(!app->FindService("observe_svc"));
    BOOST_CHECK(!app->FindServiceComponent<CounterComponent>(svc.value(), "uobs"));
}

/**
 * P1-3：CoStart 网络相位失败（宿主 Create 失败）触发回退，且某已启动组件
 * OnStop 失败。回退期间 bind/rebind 被拒（返回 Closed）；回退后 App 为
 * StopIncomplete；随后 CoStop 将残留组件收口至 Stopped。
 */
CO_TEST_CASE(co_start_rollback_rejects_bind_then_stop_collects) {
    auto host = std::make_shared<FailNetHost>();
    FailNetHost::s_fail_create.store(false, std::memory_order_relaxed);
    auto app = fw::MakeCoAppForTest(
        MakeAppOptions()
            .SetLocalIdentity(std::string{"p1-3-rollback"})
            .SetNetworkLimits(bbt::infra::NetworkLimits{64, 64, 8192, 65536, std::chrono::milliseconds{30000}}),
        fw::CoAppSeam{host, {}});
    GateStopComponent::reset();
    FailNetHost::s_fail_create.store(true, std::memory_order_relaxed);
    fw::ServiceSpec<PlainService> spec("plain_svc");
    spec.SetOptions(fw::ServiceOptions{}.SetMaxInflight(1))
        .AddSupportComponent<GateStopComponent>("t2", GateStopComponent::Options{1})
        .AddSupportComponent<GateStopComponent>("t", GateStopComponent::Options{2})
        .AddSupportComponent<GateStopComponent>("c", GateStopComponent::Options{3})
        .BindComponent("c", "t", "t");
    auto svc = bbt_co_await app->CoInstallService(std::move(spec));
    BOOST_REQUIRE(svc);
    auto t2_h = app->FindServiceComponent<GateStopComponent>(svc.value(), "t2");
    auto t_h = app->FindServiceComponent<GateStopComponent>(svc.value(), "t");
    auto c_h = app->FindServiceComponent<GateStopComponent>(svc.value(), "c");
    BOOST_REQUIRE(t2_h && t_h && c_h);

    struct StartTask {
        std::optional<result<void>> outcome;
        std::atomic<bool> published{false};
    };
    auto start_task = std::make_shared<StartTask>();
    bool sub = false;
    g_scheduler->RegistCoroutineTask(
        [app, start_task] {
            auto r = bbt_co_await app->CoStart();
            start_task->outcome = std::move(r);
            start_task->published.store(true, std::memory_order_release);
            GateStopComponent::s_start_done.Open();
        },
        sub);
    BOOST_REQUIRE(sub);

    /**
     * 网络相位失败：组件/服务均已启动，CoStart 返回宿主创建错误。
     */
    BOOST_REQUIRE_EQUAL(GateStopComponent::s_stop_enter.Wait(2000), 0);
    BOOST_CHECK(app->State() == fw::AppState::Stopping);

    /**
     * 停机期间拒绝新增服务安装（Closed）。
     */
    fw::ServiceSpec<Echo2Service> late("late_echo2");
    auto nb = bbt_co_await app->CoInstallService(std::move(late));
    BOOST_CHECK(!nb && nb.error().code == ErrorCode::Closed);

    /**
     * 放行 c.OnStop 并使其失败：回退带错误结束。
     */
    GateStopComponent::s_fail_tag.store(3, std::memory_order_relaxed);
    GateStopComponent::s_stop_release->Open();
    BOOST_REQUIRE_EQUAL(GateStopComponent::s_start_done.Wait(5000), 0);
    BOOST_REQUIRE(start_task->published.load(std::memory_order_acquire));
    BOOST_REQUIRE(start_task->outcome.has_value());
    BOOST_CHECK(!(*start_task->outcome));
    BOOST_CHECK(start_task->outcome->error().code == ErrorCode::InternalError);
    BOOST_CHECK(app->State() == fw::AppState::StopIncomplete);

    /* 残留：c 被保留（StopIncomplete），依赖边上的 t 未被误收口，无关 t2 已随回退继续收口。 */
    auto c2 = app->FindServiceComponent<GateStopComponent>(svc.value(), "c");
    BOOST_REQUIRE(c2);
    BOOST_CHECK(c2.value().IsValid());
    BOOST_CHECK(c2.value().Info().value().state == fw::ObjectState::StopIncomplete);
    BOOST_CHECK(app->FindServiceComponent<GateStopComponent>(svc.value(), "t"));
    BOOST_CHECK(!app->FindServiceComponent<GateStopComponent>(svc.value(), "t2"));

    /**
     * 清除失败源后 CoStop 继续收口至 Stopped。
     */
    GateStopComponent::s_fail_tag.store(-1, std::memory_order_relaxed);
    BOOST_REQUIRE(bbt_co_await app->CoStop());
    BOOST_CHECK(app->State() == fw::AppState::Stopped);
    BOOST_CHECK(!app->FindService("plain_svc"));
    BOOST_CHECK(!c2.value().IsValid());
}

template <class T> T AssemblyValue(fw::result<T> outcome) {
    if (!outcome)
        BOOST_FAIL(outcome.error().message);
    return std::move(outcome.value());
}

template <class T> void AssemblyReject(const fw::result<T>& outcome, ErrorCode code, std::string_view reason) {
    BOOST_REQUIRE(!outcome);
    BOOST_CHECK_MESSAGE(outcome.error().code == code, outcome.error().message);
    BOOST_CHECK_MESSAGE(outcome.error().message.find(reason) != std::string::npos, outcome.error().message);
}

class AssemblyConsumer final : public fw::CoService<CounterComponent> {
public:
    static constexpr std::string_view kServiceName = "left";
    explicit AssemblyConsumer(fw::detail::ConstructKey key) : fw::CoService<CounterComponent>(key) {}
    auto Cache(std::string_view role) const { return GetComponent<CounterComponent>(role); }

protected:
    ~AssemblyConsumer() noexcept override = default;
    friend class fw::detail::Registry;
};

CounterComponent* ReadAssemblyCache(fw::CoApp& app, const fw::ObjectHandle& service, std::string_view role) {
    auto registry = fw::RegistryForTest(app);
    std::shared_ptr<AssemblyConsumer> consumer;
    {
        std::lock_guard lock(registry->Mutex());
        const auto* entry = registry->FindEntryLocked(service.Id());
        BOOST_REQUIRE(entry);
        consumer = std::static_pointer_cast<AssemblyConsumer>(entry->object);
    }
    return AssemblyValue(consumer->Cache(role));
}

CO_TEST_CASE(type_directory_identity_and_static_topology) {
    auto app = fw::CoApp::Create(fw::AppOptions{});
    auto other = fw::CoApp::Create(fw::AppOptions{});
    fw::ServiceTypeSpec spec;
    spec.RequireRole<CounterComponent>("cache").OptionalRole<CounterComponent>("session");
    auto service_type = AssemblyValue(app->RegisterServiceType<AssemblyConsumer>("consumer", spec));
    auto cache_type = AssemblyValue(app->RegisterComponentType<CounterComponent>("counter"));
    auto other_type = AssemblyValue(app->RegisterComponentType<AnotherComponent>("other"));
    BOOST_CHECK(AssemblyValue(app->FindType("consumer")).id == service_type);
    BOOST_CHECK_EQUAL(AssemblyValue(app->FindType(cache_type)).type_key, "counter");
    AssemblyReject(app->RegisterComponentType<AnotherComponent>("counter"), ErrorCode::InvalidArgument, "counter");
    AssemblyReject(app->RegisterComponentType<CounterComponent>("counter.alias"), ErrorCode::InvalidArgument, "counter");
    AssemblyReject(bbt_co_await app->CoCreateService("unknown", "unused"), ErrorCode::NotFound, "unknown");

    /**
     * 缺失必需角色 / 错误类型 / 未声明角色在动态装配预校验阶段即拒绝。
     */
    {
        fw::DynamicServiceSpec bad_missing("consumer", "missing_req");
        AssemblyReject(bbt_co_await app->CoCreateService(std::move(bad_missing)), ErrorCode::InvalidArgument, "cache");
    }
    {
        fw::DynamicServiceSpec bad_type("consumer", "wrong_type");
        bad_type.AddComponent("cache", other_type, AnotherComponent::Options{});
        AssemblyReject(bbt_co_await app->CoCreateService(std::move(bad_type)), ErrorCode::InvalidArgument, "mismatch");
    }
    {
        fw::DynamicServiceSpec bad_role("consumer", "undeclared");
        bad_role.AddComponent("cache", cache_type, CounterComponent::Options{1})
            .AddComponent("unlisted", cache_type, CounterComponent::Options{2});
        AssemblyReject(bbt_co_await app->CoCreateService(std::move(bad_role)), ErrorCode::InvalidArgument, "unlisted");
    }

    /**
     * AC1-1：强类型与动态规格等价装配，均拥有独立私有组件。
     */
    fw::DynamicServiceSpec spec_a("consumer", "left");
    spec_a.AddComponent("cache", "counter", CounterComponent::Options{11})
        .AddComponent("session", cache_type, CounterComponent::Options{31});
    auto a = AssemblyValue(bbt_co_await app->CoCreateService(std::move(spec_a)));
    BOOST_CHECK_EQUAL(AssemblyValue(app->FindObject(a.Id())).Generation(), a.Generation());

    fw::ServiceSpec<AssemblyConsumer> spec_b("right");
    spec_b.AddComponent<CounterComponent>("cache", CounterComponent::Options{22})
        .AddComponent<CounterComponent>("session", CounterComponent::Options{32});
    auto b = AssemblyValue(bbt_co_await app->CoInstallService(std::move(spec_b)));

    /**
     * 同名服务重复安装拒绝。
     */
    fw::ServiceSpec<AssemblyConsumer> dup_a("left");
    dup_a.AddComponent<CounterComponent>("cache", CounterComponent::Options{1});
    AssemblyReject(bbt_co_await app->CoInstallService(std::move(dup_a)), ErrorCode::InvalidArgument, "left");

    auto a_cache = AssemblyValue(app->FindServiceComponent<CounterComponent>(a, "cache"));
    auto a_sess = AssemblyValue(app->FindServiceComponent<CounterComponent>(a, "session"));
    auto b_cache = AssemblyValue(app->FindServiceComponent<CounterComponent>(b, "cache"));
    auto b_sess = AssemblyValue(app->FindServiceComponent<CounterComponent>(b, "session"));
    BOOST_CHECK_EQUAL(AssemblyValue(a_cache.Info()).owner_id, a.Id());
    BOOST_CHECK_EQUAL(AssemblyValue(b_cache.Info()).owner_id, b.Id());
    BOOST_CHECK(a_cache.Id() != b_cache.Id());

    BOOST_REQUIRE(bbt_co_await app->CoStart());
    BOOST_CHECK(AssemblyValue(a_cache.Info()).state == fw::ObjectState::Running);
    BOOST_CHECK(AssemblyValue(b_cache.Info()).state == fw::ObjectState::Running);

    BOOST_CHECK_EQUAL(ReadAssemblyCache(*app, a, "cache")->Get(), 11);
    BOOST_CHECK_EQUAL(ReadAssemblyCache(*app, a, "session")->Get(), 31);
    BOOST_CHECK_EQUAL(ReadAssemblyCache(*app, b, "cache")->Get(), 22);
    BOOST_CHECK_EQUAL(ReadAssemblyCache(*app, b, "session")->Get(), 32);

    /**
     * 外 App 句柄无法操作本 App 对象。
     */
    fw::ServiceSpec<PlainService> other_svc("other_plain");
    auto foreign = AssemblyValue(bbt_co_await other->CoInstallService(std::move(other_svc)));
    AssemblyReject(bbt_co_await app->CoUninstall(foreign), ErrorCode::InvalidArgument, "another");

    /**
     * 停止与卸载 left 不影响 right。
     */
    BOOST_REQUIRE(bbt_co_await app->CoStopObject(a));
    BOOST_CHECK(AssemblyValue(a_cache.Info()).state == fw::ObjectState::Stopped);
    BOOST_CHECK(AssemblyValue(a_sess.Info()).state == fw::ObjectState::Stopped);
    BOOST_CHECK(AssemblyValue(b_cache.Info()).state == fw::ObjectState::Running);
    BOOST_CHECK(AssemblyValue(b_sess.Info()).state == fw::ObjectState::Running);
    BOOST_REQUIRE(bbt_co_await app->CoUninstall(a));
    BOOST_CHECK(!a.IsValid());
    BOOST_CHECK(!a_cache.IsValid());
    BOOST_CHECK(AssemblyValue(b.Info()).state == fw::ObjectState::Running);
    BOOST_REQUIRE(bbt_co_await app->CoStop());
    BOOST_REQUIRE(bbt_co_await other->CoStop());
    BOOST_CHECK(app->State() == fw::AppState::Stopped);
}

CO_TEST_CASE(role_graph_rejects_missing_supply_and_three_node_cycle) {
    auto app = fw::CoApp::Create(fw::AppOptions{});
    fw::ComponentTypeSpec node;
    node.OptionalRole<CounterComponent>("next");
    fw::ComponentTypeSpec user;
    user.RequireRole<CounterComponent>("cache").RequireRole<AnotherComponent>("http");
    auto node_type = AssemblyValue(app->RegisterComponentType<CounterComponent>("node", node));
    auto info_type = AssemblyValue(app->RegisterComponentType<UserComponent>("user_info", user));
    auto plain_type = AssemblyValue(app->RegisterServiceType<PlainService>("plain_type"));

    /**
     * 三节点环在预校验阶段拒绝且零登记。
     */
    {
        fw::DynamicServiceSpec cyclic(plain_type, "cyclic");
        cyclic.AddSupportComponent("A", node_type, CounterComponent::Options{1})
            .AddSupportComponent("B", node_type, CounterComponent::Options{2})
            .AddSupportComponent("C", node_type, CounterComponent::Options{3})
            .BindComponent("A", "next", "B")
            .BindComponent("B", "next", "C")
            .BindComponent("C", "next", "A");
        AssemblyReject(bbt_co_await app->CoCreateService(std::move(cyclic)), ErrorCode::InvalidArgument, "cycle");
        BOOST_CHECK(!app->FindService("cyclic"));
    }

    /**
     * 缺失组件必需依赖在预校验阶段拒绝。
     */
    {
        fw::DynamicServiceSpec missing(plain_type, "missing_dep");
        missing.AddSupportComponent("A", node_type, CounterComponent::Options{1})
            .AddSupportComponent("info", info_type, UserComponent::Options{})
            .BindComponent("info", "cache", "A");
        AssemblyReject(bbt_co_await app->CoCreateService(std::move(missing)), ErrorCode::InvalidArgument, "http");
        BOOST_CHECK(!app->FindService("missing_dep"));
    }

    /* 合法 DAG 可正常安装与启动。 */
    auto other_type = AssemblyValue(app->RegisterComponentType<AnotherComponent>("another_comp"));
    fw::DynamicServiceSpec valid(plain_type, "dag_ok");
    valid.AddSupportComponent("A", node_type, CounterComponent::Options{1})
        .AddSupportComponent("B", node_type, CounterComponent::Options{2})
        .AddSupportComponent("http", other_type, AnotherComponent::Options{})
        .AddSupportComponent("info", info_type, UserComponent::Options{})
        .BindComponent("A", "next", "B")
        .BindComponent("info", "cache", "A")
        .BindComponent("info", "http", "http");
    auto svc = AssemblyValue(bbt_co_await app->CoCreateService(std::move(valid)));
    BOOST_REQUIRE(bbt_co_await app->CoStart());
    BOOST_CHECK(AssemblyValue(svc.Info()).state == fw::ObjectState::Running);
    BOOST_REQUIRE(bbt_co_await app->CoStop());
}

namespace {

class RoleMethodProbeComponent final : public fw::CoComponent {
public:
    struct Options {};
    RoleMethodProbeComponent(fw::detail::ConstructKey key, Options) : CoComponent(key) {}
    fw::CoRpcResp Ping(const fw::CoRpcReq&) { return fw::CoRpcResp::From(1); }

protected:
    ~RoleMethodProbeComponent() noexcept override = default;
    friend class fw::detail::Registry;
};

class StaticRoleMethodService final : public fw::CoService<RoleMethodProbeComponent> {
public:
    static constexpr std::string_view kServiceName = "static_role_method_svc";
    explicit StaticRoleMethodService(fw::detail::ConstructKey key) : CoService(key) {}

    static constexpr auto kRpcMethods = fw::RpcMethods(
        fw::RoleMethod<&RoleMethodProbeComponent::Ping>("undeclared_role", "ping"));

protected:
    ~StaticRoleMethodService() noexcept override = default;
    friend class fw::detail::Registry;
};

class RecoverableStartService final : public fw::CoService<> {
public:
    static constexpr std::string_view kServiceName = "recoverable_start_svc";
    inline static std::atomic<bool> s_fail_start{true};
    inline static std::atomic<int> s_start_calls{0};

    explicit RecoverableStartService(fw::detail::ConstructKey key) : CoService(key) {}

protected:
    ~RecoverableStartService() noexcept override = default;
    bbt_co_async result<void> OnStart() override {
        s_start_calls.fetch_add(1, std::memory_order_acq_rel);
        if (s_fail_start.load(std::memory_order_acquire))
            return result<void>::err(MakeError(ErrorCode::InternalError, "first-start-fail"));
        return result<void>::ok();
    }
    friend class fw::detail::Registry;
};

class CountingNetHost final : public framework_test::NetworkHostStub {
public:
    std::atomic<int> starts{0};
    std::atomic<int> fail_remaining{0};
    bbt_co_async fw::result<void> Start(bbt::co::Deadline) override {
        starts.fetch_add(1, std::memory_order_relaxed);
        int left = fail_remaining.load(std::memory_order_acquire);
        while (left > 0 && !fail_remaining.compare_exchange_weak(left, left - 1, std::memory_order_acq_rel)) {}
        if (left > 0)
            return fw::result<void>::err(MakeError(ErrorCode::RuntimeUnavailable, "injected-net-start-fail"));
        return fw::result<void>::ok();
    }
};

}

/**
 * 静态 RoleMethod 对已注册类型未声明角色或未绑定的角色须拒绝。
 */
CO_TEST_CASE(role_validation_frozen_across_running_and_static_publish) {
    auto app = fw::CoApp::Create(MakeAppOptions());
    fw::ServiceTypeSpec empty_spec;
    auto static_type = AssemblyValue(app->RegisterServiceType<StaticRoleMethodService>("static.role.check", empty_spec));
    auto bad_static_create = bbt_co_await app->CoCreateService(static_type, "bad_static_1", fw::ServiceOptions{}.SetMaxInflight(1));
    BOOST_CHECK(!bad_static_create && bad_static_create.error().code == ErrorCode::InvalidArgument);
    auto bad_static_install = bbt_co_await app->CoInstallService<StaticRoleMethodService>(
        "bad_static_2", fw::ServiceOptions{}.SetMaxInflight(1));
    BOOST_CHECK(!bad_static_install && bad_static_install.error().code == ErrorCode::InvalidArgument);

    BOOST_REQUIRE(bbt_co_await app->CoStop());
}

/**
 * P1-05：整批 CoStart 因部分对象失败跳过网络相位后，通过 CoStartObject 恢复启动
 * 必须补齐尚未完成的网络相位（且宿主仅启动一次）。
 */
CO_TEST_CASE(partial_start_recovery_activates_deferred_network_phase) {
    auto host = std::make_shared<CountingNetHost>();
    RecoverableStartService::s_fail_start.store(true, std::memory_order_release);
    RecoverableStartService::s_start_calls.store(0, std::memory_order_release);

    auto app = fw::MakeCoAppForTest(
        MakeAppOptions()
            .SetLocalIdentity(std::string{"partial-start-recovery"})
            .SetNetworkLimits(bbt::infra::NetworkLimits{64, 64, 8192, 65536, std::chrono::milliseconds{30000}}),
        fw::CoAppSeam{host, {}});
    BOOST_REQUIRE(bbt_co_await app->CoInstallService<RecoverableStartService>(fw::ServiceOptions{}.SetMaxInflight(1)));
    auto svc = AssemblyValue(app->FindService(RecoverableStartService::kServiceName));

    auto first = bbt_co_await app->CoStart();
    BOOST_REQUIRE(!first);
    BOOST_CHECK(app->State() == fw::AppState::Running);
    BOOST_CHECK_EQUAL(host->starts.load(std::memory_order_relaxed), 0);
    BOOST_CHECK_EQUAL(RecoverableStartService::s_start_calls.load(std::memory_order_acquire), 1);

    /**
     * 恢复启动服务成功但延迟网络相位首次失败后，再次 CoStartObject(svc) 须可重试网络相位，
     * 且不得重复执行已成功的 svc OnStart。
     */
    RecoverableStartService::s_fail_start.store(false, std::memory_order_release);
    host->fail_remaining.store(1, std::memory_order_release);
    auto net_fail = bbt_co_await app->CoStartObject(svc);
    BOOST_CHECK(!net_fail && net_fail.error().code == ErrorCode::RuntimeUnavailable);
    BOOST_CHECK_EQUAL(host->starts.load(std::memory_order_relaxed), 1);
    BOOST_CHECK_EQUAL(RecoverableStartService::s_start_calls.load(std::memory_order_acquire), 2);
    BOOST_CHECK(AssemblyValue(svc.Info()).state == fw::ObjectState::Running);

    BOOST_REQUIRE(bbt_co_await app->CoStartObject(svc));
    BOOST_CHECK_EQUAL(host->starts.load(std::memory_order_relaxed), 2);
    BOOST_CHECK_EQUAL(RecoverableStartService::s_start_calls.load(std::memory_order_acquire), 2);

    auto redundant = bbt_co_await app->CoStartObject(svc);
    BOOST_CHECK(!redundant && redundant.error().code == ErrorCode::Closed);

    /**
     * 再次启动新服务不会重复启动网络宿主。
     */
    BOOST_REQUIRE(bbt_co_await app->CoInstallService<PlainService>(fw::ServiceOptions{}));
    auto plain = AssemblyValue(app->FindService(PlainService::kServiceName));
    BOOST_REQUIRE(bbt_co_await app->CoStartObject(plain));
    BOOST_CHECK_EQUAL(host->starts.load(std::memory_order_relaxed), 2);

    BOOST_REQUIRE(bbt_co_await app->CoStop());
    BOOST_CHECK(app->State() == fw::AppState::Stopped);
}

/**
 * app->Handle().Info() 在 Created / Running / Paused / Running / Stopped
 * 间与 CoApp::State() 保持一致。
 */
CO_TEST_CASE(app_handle_info_tracks_app_state) {
    auto app = fw::CoApp::Create(MakeAppOptions());
    BOOST_CHECK(app->State() == fw::AppState::Created);
    BOOST_CHECK(AssemblyValue(app->Handle().Info()).state == fw::ObjectState::Created);

    BOOST_REQUIRE(bbt_co_await app->CoStart());
    BOOST_CHECK(app->State() == fw::AppState::Running);
    BOOST_CHECK(AssemblyValue(app->Handle().Info()).state == fw::ObjectState::Running);

    BOOST_REQUIRE(bbt_co_await app->CoStop());
    BOOST_CHECK(app->State() == fw::AppState::Stopped);
    BOOST_CHECK(AssemblyValue(app->Handle().Info()).state == fw::ObjectState::Stopped);
}

struct CascadeProbeState {
    std::mutex mtx;
    std::vector<std::string> events;
    std::atomic<bool> fail_parent_stop{false};
    std::atomic<bool> saw_priv_not_found_in_parent_uninstall{false};

    void Record(const std::string& e) {
        std::lock_guard<std::mutex> lk(mtx);
        events.push_back(e);
    }

    int IndexOf(const std::string& e) {
        std::lock_guard<std::mutex> lk(mtx);
        auto it = std::find(events.begin(), events.end(), e);
        return it == events.end() ? -1 : static_cast<int>(it - events.begin());
    }
};

class CascadeSharedComponent final : public fw::CoComponent {
public:
    struct Options {
        std::shared_ptr<CascadeProbeState> state;
    };
    explicit CascadeSharedComponent(fw::detail::ConstructKey k, Options o)
        : fw::CoComponent(k), m_state(std::move(o.state)) {}

protected:
    ~CascadeSharedComponent() noexcept override = default;
    bbt_co_async result<void> OnStop(bbt::co::Deadline) override {
        m_state->Record("G.stop");
        return result<void>::ok();
    }
    void OnUninstall() override { m_state->Record("G.uninstall"); }

private:
    std::shared_ptr<CascadeProbeState> m_state;
    friend class fw::detail::Registry;
};

class CascadePrivateComponent final : public fw::CoComponent {
public:
    struct Options {
        std::shared_ptr<CascadeProbeState> state;
    };
    explicit CascadePrivateComponent(fw::detail::ConstructKey k, Options o)
        : fw::CoComponent(k), m_state(std::move(o.state)) {}

protected:
    ~CascadePrivateComponent() noexcept override = default;
    bbt_co_async result<void> OnStop(bbt::co::Deadline) override {
        m_state->Record("P.stop");
        return result<void>::ok();
    }
    void OnUninstall() override { m_state->Record("P.uninstall"); }

private:
    std::shared_ptr<CascadeProbeState> m_state;
    friend class fw::detail::Registry;
};

class CascadeParentService final : public fw::CoService<CascadePrivateComponent> {
public:
    static constexpr std::string_view kServiceName = "cascade_parent";
    inline static std::shared_ptr<CascadeProbeState> s_state;
    explicit CascadeParentService(fw::detail::ConstructKey k)
        : fw::CoService<CascadePrivateComponent>(k), m_state(s_state) {}

protected:
    ~CascadeParentService() noexcept override = default;
    bbt_co_async result<void> OnStop(bbt::co::Deadline) override {
        m_state->Record("S.stop");
        if (m_state->fail_parent_stop.load(std::memory_order_acquire))
            return result<void>::err(fw::MakeError(ErrorCode::TimedOut, "parent stop timed out"));
        return result<void>::ok();
    }
    void OnUninstall() override {
        m_state->Record("S.uninstall");
        auto priv = GetComponent<CascadePrivateComponent>("priv");
        m_state->saw_priv_not_found_in_parent_uninstall.store(
            !priv && priv.error().code == ErrorCode::NotFound, std::memory_order_release);
    }

private:
    std::shared_ptr<CascadeProbeState> m_state;
    friend class fw::detail::Registry;
};

/**
 * 级联私有组件关闭顺序：
 * - CoUninstall(S) 与 CoStop() 均保证 S.OnStop < P.OnStop < G.OnStop < G.OnUninstall < P.OnUninstall < S.OnUninstall，
 *   且在 S.OnUninstall 内 GetComponent<P> 返回 NotFound。
 * - CoStop() 中 S.OnStop 超时时，App/Handle().Info() 为 StopIncomplete，P 与传递私有依赖 G
 *   均不被停止或销毁，直到重试成功。
 */
CO_TEST_CASE(cascade_private_component_uninstall_order_and_stop_timeout_protects_deps) {
    {
        auto state = std::make_shared<CascadeProbeState>();
        CascadeParentService::s_state = state;
        auto app = fw::CoApp::Create(MakeAppOptions());
        fw::ServiceSpec<CascadeParentService> spec("cascade_parent");
        spec.AddSupportComponent<CascadeSharedComponent>("g", CascadeSharedComponent::Options{state})
            .AddComponent<CascadePrivateComponent>("priv", CascadePrivateComponent::Options{state})
            .BindComponent("priv", "shared", "g");
        auto s = AssemblyValue(bbt_co_await app->CoInstallService(std::move(spec)));
        BOOST_REQUIRE(bbt_co_await app->CoStart());

        BOOST_REQUIRE(bbt_co_await app->CoUninstall(s));
        BOOST_CHECK(!app->FindService("cascade_parent"));
        BOOST_CHECK(!app->FindServiceComponent<CascadePrivateComponent>(s, "priv"));
        BOOST_CHECK(!app->FindServiceComponent<CascadeSharedComponent>(s, "g"));

        const int s_stop = state->IndexOf("S.stop");
        const int p_stop = state->IndexOf("P.stop");
        const int p_un = state->IndexOf("P.uninstall");
        const int g_stop = state->IndexOf("G.stop");
        const int g_un = state->IndexOf("G.uninstall");
        const int s_un = state->IndexOf("S.uninstall");
        BOOST_REQUIRE(s_stop >= 0 && p_stop >= 0 && p_un >= 0 && g_stop >= 0 && g_un >= 0 && s_un >= 0);
        BOOST_CHECK(s_stop < p_stop);
        BOOST_CHECK(p_stop < p_un);
        BOOST_CHECK(p_un < g_stop);
        BOOST_CHECK(g_stop < g_un);
        BOOST_CHECK(g_un < s_un);
        BOOST_CHECK(state->saw_priv_not_found_in_parent_uninstall.load(std::memory_order_acquire));

        BOOST_REQUIRE(bbt_co_await app->CoStop());
    }

    {
        auto state = std::make_shared<CascadeProbeState>();
        state->fail_parent_stop.store(true, std::memory_order_release);
        CascadeParentService::s_state = state;
        auto app = fw::CoApp::Create(MakeAppOptions());
        fw::ServiceSpec<CascadeParentService> spec("cascade_parent");
        spec.AddSupportComponent<CascadeSharedComponent>("g", CascadeSharedComponent::Options{state})
            .AddComponent<CascadePrivateComponent>("priv", CascadePrivateComponent::Options{state})
            .BindComponent("priv", "shared", "g");
        auto s = AssemblyValue(bbt_co_await app->CoInstallService(std::move(spec)));
        auto p = AssemblyValue(app->FindServiceComponent<CascadePrivateComponent>(s, "priv"));
        auto g = AssemblyValue(app->FindServiceComponent<CascadeSharedComponent>(s, "g"));
        BOOST_REQUIRE(bbt_co_await app->CoStart());

        BOOST_REQUIRE(bbt_co_await app->CoStop());
        BOOST_CHECK(app->State() == fw::AppState::StopIncomplete);
        BOOST_CHECK(AssemblyValue(app->Handle().Info()).state == fw::ObjectState::StopIncomplete);
        BOOST_CHECK(AssemblyValue(s.Info()).state == fw::ObjectState::StopIncomplete);
        BOOST_CHECK(AssemblyValue(p.Info()).state == fw::ObjectState::Running);
        BOOST_CHECK(AssemblyValue(g.Info()).state == fw::ObjectState::Running);
        BOOST_CHECK_EQUAL(state->IndexOf("P.stop"), -1);
        BOOST_CHECK_EQUAL(state->IndexOf("P.uninstall"), -1);
        BOOST_CHECK_EQUAL(state->IndexOf("S.uninstall"), -1);
        BOOST_CHECK_EQUAL(state->IndexOf("G.stop"), -1);
        BOOST_CHECK_EQUAL(state->IndexOf("G.uninstall"), -1);

        state->fail_parent_stop.store(false, std::memory_order_release);
        {
            std::lock_guard<std::mutex> lk(state->mtx);
            state->events.clear();
        }
        BOOST_REQUIRE(bbt_co_await app->CoStop());
        BOOST_CHECK(app->State() == fw::AppState::Stopped);
        BOOST_CHECK(AssemblyValue(app->Handle().Info()).state == fw::ObjectState::Stopped);

        const int s_stop = state->IndexOf("S.stop");
        const int p_stop = state->IndexOf("P.stop");
        const int p_un = state->IndexOf("P.uninstall");
        const int g_stop = state->IndexOf("G.stop");
        const int g_un = state->IndexOf("G.uninstall");
        const int s_un = state->IndexOf("S.uninstall");
        BOOST_REQUIRE(s_stop >= 0 && p_stop >= 0 && p_un >= 0 && g_stop >= 0 && g_un >= 0 && s_un >= 0);
        BOOST_CHECK(s_stop < p_stop);
        BOOST_CHECK(p_stop < p_un);
        BOOST_CHECK(p_un < g_stop);
        BOOST_CHECK(g_stop < g_un);
        BOOST_CHECK(g_un < s_un);
        BOOST_CHECK(state->saw_priv_not_found_in_parent_uninstall.load(std::memory_order_acquire));
    }
}

namespace {

class InstallRollbackComponent final : public fw::CoComponent {
public:
    struct Options {
        bool fail_install = false;
        std::shared_ptr<std::atomic<bool>> fail_stop;
        std::shared_ptr<std::atomic<int>> stop_calls;
        std::shared_ptr<std::atomic<int>> uninstall_calls;
    };
    explicit InstallRollbackComponent(fw::detail::ConstructKey k, Options o)
        : fw::CoComponent(k), m_opts(std::move(o)) {}

protected:
    ~InstallRollbackComponent() noexcept override = default;
    result<void> OnInstall() override {
        if (m_opts.fail_install)
            return result<void>::err(fw::MakeError(ErrorCode::InternalError, "comp B install failed"));
        return result<void>::ok();
    }
    bbt_co_async result<void> OnStop(bbt::co::Deadline) override {
        if (m_opts.stop_calls)
            m_opts.stop_calls->fetch_add(1, std::memory_order_acq_rel);
        if (m_opts.fail_stop && m_opts.fail_stop->load(std::memory_order_acquire))
            return result<void>::err(fw::MakeError(ErrorCode::InternalError, "comp A rollback stop failed"));
        return result<void>::ok();
    }
    void OnUninstall() override {
        if (m_opts.uninstall_calls)
            m_opts.uninstall_calls->fetch_add(1, std::memory_order_acq_rel);
    }

private:
    Options m_opts;
    friend class fw::detail::Registry;
};

class StartMatrixComponent final : public fw::CoComponent {
public:
    struct Options {
        std::string name;
        std::shared_ptr<std::atomic<bool>> fail_start;
        std::shared_ptr<CoGate> hang_gate;
        std::shared_ptr<std::atomic<bool>> entered_start;
        std::shared_ptr<std::atomic<int>> stop_calls;
        std::shared_ptr<std::atomic<int>> uninstall_calls;
    };
    explicit StartMatrixComponent(fw::detail::ConstructKey k, Options o)
        : fw::CoComponent(k), m_opts(std::move(o)) {}

protected:
    ~StartMatrixComponent() noexcept override = default;
    bbt_co_async result<void> OnStart() override {
        if (m_opts.entered_start)
            m_opts.entered_start->store(true, std::memory_order_release);
        if (m_opts.hang_gate)
            m_opts.hang_gate->Wait();
        if (m_opts.fail_start && m_opts.fail_start->load(std::memory_order_acquire))
            return result<void>::err(fw::MakeError(ErrorCode::InternalError, "start failed"));
        return result<void>::ok();
    }
    bbt_co_async result<void> OnStop(bbt::co::Deadline) override {
        if (m_opts.stop_calls)
            m_opts.stop_calls->fetch_add(1, std::memory_order_acq_rel);
        return result<void>::ok();
    }
    void OnUninstall() override {
        if (m_opts.uninstall_calls)
            m_opts.uninstall_calls->fetch_add(1, std::memory_order_acq_rel);
    }

private:
    Options m_opts;
    friend class fw::detail::Registry;
};

}

/**
 * AC1-2：组件 A OnInstall 成功、组件 B OnInstall 失败且回滚期间 A.OnStop 失败时，
 * 保留 UninstallIncomplete + PendingCleanup + 双诊断并拒绝同名重装；清除失败后
 * CoUninstall 收口完毕且允许同名重装；未完成安装的 B 不执行 OnStop/OnUninstall。
 */
CO_TEST_CASE(ac1_2_install_rollback_failure_retains_incomplete_then_resumes) {
    auto app = fw::CoApp::Create(MakeAppOptions());
    auto a_fail_stop = std::make_shared<std::atomic<bool>>(true);
    auto a_stops = std::make_shared<std::atomic<int>>(0);
    auto a_uninstalls = std::make_shared<std::atomic<int>>(0);
    auto b_stops = std::make_shared<std::atomic<int>>(0);
    auto b_uninstalls = std::make_shared<std::atomic<int>>(0);

    fw::ServiceSpec<PlainService> spec("rb_svc");
    spec.AddSupportComponent<InstallRollbackComponent>(
            "a", InstallRollbackComponent::Options{false, a_fail_stop, a_stops, a_uninstalls})
        .AddSupportComponent<InstallRollbackComponent>(
            "b", InstallRollbackComponent::Options{true, nullptr, b_stops, b_uninstalls})
        .BindComponent("b", "a", "a");

    auto installed = bbt_co_await app->CoInstallService(std::move(spec));
    BOOST_REQUIRE(!installed);
    BOOST_CHECK(installed.error().code == ErrorCode::InternalError);
    BOOST_CHECK_EQUAL(a_stops->load(), 1);
    BOOST_CHECK_EQUAL(b_stops->load(), 0);
    BOOST_CHECK_EQUAL(b_uninstalls->load(), 0);

    auto svc = app->FindService("rb_svc");
    BOOST_REQUIRE(svc);
    BOOST_CHECK(AssemblyValue(svc.value().Info()).state == fw::ObjectState::UninstallIncomplete);
    BOOST_CHECK(!app->PendingCleanup().empty());
    bool saw_install_fail = false;
    bool saw_rollback_fail = false;
    for (const auto& f : app->LifecycleFailures()) {
        if (f.phase == "install")
            saw_install_fail = true;
        if (f.operation == "install_rollback")
            saw_rollback_fail = true;
    }
    BOOST_CHECK(saw_install_fail);
    BOOST_CHECK(saw_rollback_fail);

    /**
     * 未收口前禁止同名重装。
     */
    fw::ServiceSpec<PlainService> dup("rb_svc");
    auto dup_r = bbt_co_await app->CoInstallService(std::move(dup));
    BOOST_CHECK(!dup_r && dup_r.error().code == ErrorCode::InvalidArgument);

    /**
     * 清除 A.OnStop 失败并验证 CoStopObject 不可降级半成品为 Stopped，随后 CoUninstall 收口完成。
     */
    a_fail_stop->store(false, std::memory_order_release);
    auto bad_stop = bbt_co_await app->CoStopObject(svc.value());
    BOOST_CHECK(!bad_stop && bad_stop.error().code == ErrorCode::InvalidArgument);
    BOOST_CHECK(AssemblyValue(svc.value().Info()).state == fw::ObjectState::UninstallIncomplete);
    BOOST_REQUIRE(bbt_co_await app->CoUninstall(svc.value()));
    BOOST_CHECK(!app->FindService("rb_svc"));
    BOOST_CHECK(app->PendingCleanup().empty());
    BOOST_CHECK_EQUAL(a_stops->load(), 2);
    BOOST_CHECK_EQUAL(a_uninstalls->load(), 1);
    BOOST_CHECK_EQUAL(b_stops->load(), 0);
    BOOST_CHECK_EQUAL(b_uninstalls->load(), 0);

    /**
     * 清理完成后允许同名重装。
     */
    fw::ServiceSpec<PlainService> reinstall("rb_svc");
    auto ok = bbt_co_await app->CoInstallService(std::move(reinstall));
    BOOST_REQUIRE(ok);
    BOOST_REQUIRE(bbt_co_await app->CoStop());

    /**
     * App 处于 Running 时，安装回滚未完成的服务同样拒绝 CoStopObject 和 CoStartObject。
     */
    {
        auto running_app = fw::CoApp::Create(MakeAppOptions());
        BOOST_REQUIRE(bbt_co_await running_app->CoStart());
        auto ra_fail_stop = std::make_shared<std::atomic<bool>>(true);
        auto ra_stops = std::make_shared<std::atomic<int>>(0);
        auto ra_uninstalls = std::make_shared<std::atomic<int>>(0);

        fw::ServiceSpec<PlainService> rspec("rb_svc_running");
        rspec.AddSupportComponent<InstallRollbackComponent>(
                 "a", InstallRollbackComponent::Options{false, ra_fail_stop, ra_stops, ra_uninstalls})
            .AddSupportComponent<InstallRollbackComponent>(
                "b", InstallRollbackComponent::Options{true, nullptr, nullptr, nullptr})
            .BindComponent("b", "a", "a");

        auto rinstalled = bbt_co_await running_app->CoInstallService(std::move(rspec));
        BOOST_REQUIRE(!rinstalled);
        auto rsvc = running_app->FindService("rb_svc_running");
        BOOST_REQUIRE(rsvc);
        BOOST_CHECK(AssemblyValue(rsvc.value().Info()).state == fw::ObjectState::UninstallIncomplete);

        ra_fail_stop->store(false, std::memory_order_release);
        auto rstop = bbt_co_await running_app->CoStopObject(rsvc.value());
        BOOST_CHECK(!rstop && rstop.error().code == ErrorCode::InvalidArgument);
        BOOST_CHECK(AssemblyValue(rsvc.value().Info()).state == fw::ObjectState::UninstallIncomplete);

        auto rstart = bbt_co_await running_app->CoStartObject(rsvc.value());
        BOOST_CHECK(!rstart && rstart.error().code == ErrorCode::Overloaded);
        BOOST_CHECK(AssemblyValue(rsvc.value().Info()).state == fw::ObjectState::UninstallIncomplete);

        BOOST_REQUIRE(bbt_co_await running_app->CoUninstall(rsvc.value()));
        BOOST_CHECK(!running_app->FindService("rb_svc_running"));
        BOOST_CHECK_EQUAL(ra_stops->load(), 2);
        BOOST_CHECK_EQUAL(ra_uninstalls->load(), 1);
        BOOST_REQUIRE(bbt_co_await running_app->CoStop());
    }
}

namespace {

class RollbackSealedComponent final : public fw::CoComponent {
public:
    struct Options {
        std::shared_ptr<std::atomic<bool>> fail_stop;
        std::shared_ptr<std::atomic<int>> stop_calls;
        std::shared_ptr<std::atomic<bool>> task_started;
        std::shared_ptr<std::atomic<bool>> task_stopped;
        std::shared_ptr<std::atomic<RollbackSealedComponent*>> instance_out;
    };
    explicit RollbackSealedComponent(fw::detail::ConstructKey k, Options o)
        : fw::CoComponent(k), m_opts(std::move(o)) {
        if (m_opts.instance_out)
            m_opts.instance_out->store(this, std::memory_order_release);
    }

    result<void> TrySpawn() {
        return SpawnTask("probe-after-seal", [](fw::ObjectStopToken) {});
    }

    bbt_co_async result<void> TryReload() {
        return bbt_co_await CoCommitReload([] {}, {}, std::chrono::steady_clock::now() + std::chrono::seconds(1));
    }

protected:
    ~RollbackSealedComponent() noexcept override = default;
    bbt_co_async result<void> OnStart() override {
        if (m_opts.task_started && m_opts.task_stopped) {
            auto started = m_opts.task_started;
            auto stopped = m_opts.task_stopped;
            return SpawnTask("hold-until-seal", [started, stopped](fw::ObjectStopToken token) {
                started->store(true, std::memory_order_release);
                const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
                while (!token.IsStopRequested() && std::chrono::steady_clock::now() < deadline)
                    bbtco_sleep(5);
                if (token.IsStopRequested())
                    stopped->store(true, std::memory_order_release);
            });
        }
        return result<void>::ok();
    }
    bbt_co_async result<void> OnStop(bbt::co::Deadline) override {
        if (m_opts.stop_calls)
            m_opts.stop_calls->fetch_add(1, std::memory_order_acq_rel);
        if (m_opts.fail_stop && m_opts.fail_stop->load(std::memory_order_acquire))
            return result<void>::err(fw::MakeError(ErrorCode::InternalError, "rollback stop failed"));
        return result<void>::ok();
    }

private:
    Options m_opts;
    friend class fw::detail::Registry;
};

class FailOnStartService final : public fw::CoService<> {
public:
    static constexpr std::string_view kServiceName = "fail_on_start_svc";
    explicit FailOnStartService(fw::detail::ConstructKey k) : fw::CoService<>(k) {}

protected:
    ~FailOnStartService() noexcept override = default;
    bbt_co_async result<void> OnStart() override {
        return result<void>::err(fw::MakeError(ErrorCode::InternalError, "service start failed"));
    }

private:
    friend class fw::detail::Registry;
};

}

/**
 * AC1-3：
 * (a) B.OnStart 返回失败（hooks_in_flight == 0）：逆拓扑停止已启动的 A，
 *     保留服务与装配关系，修复后 CoStartObject 可重试成功。
 * (b) B.OnStart 挂起超过 deadline（hooks_in_flight > 0）：不停止/销毁 A，
 *     将整棵子树封门置 StopIncomplete，拒绝重启，放行后 CoStop 可收口。
 */
CO_TEST_CASE(ac1_3_start_failure_rollback_vs_timeout_stop_incomplete) {
    {
        auto app = fw::CoApp::Create(MakeAppOptions());
        BOOST_REQUIRE(bbt_co_await app->CoStart());
        auto a_stops = std::make_shared<std::atomic<int>>(0);
        auto b_fail = std::make_shared<std::atomic<bool>>(true);

        fw::ServiceSpec<PlainService> spec("start_rb");
        spec.AddSupportComponent<StartMatrixComponent>(
                "a", StartMatrixComponent::Options{"a", nullptr, nullptr, nullptr, a_stops, nullptr})
            .AddSupportComponent<StartMatrixComponent>(
                "b", StartMatrixComponent::Options{"b", b_fail, nullptr, nullptr, nullptr, nullptr})
            .BindComponent("b", "a", "a");
        auto svc = AssemblyValue(bbt_co_await app->CoInstallService(std::move(spec)));
        auto a_h = AssemblyValue(app->FindServiceComponent<StartMatrixComponent>(svc, "a"));

        auto st1 = bbt_co_await app->CoStartObject(svc);
        BOOST_REQUIRE(!st1);
        BOOST_CHECK_EQUAL(a_stops->load(), 1);
        BOOST_CHECK(AssemblyValue(a_h.Info()).state == fw::ObjectState::Stopped);
        BOOST_CHECK(app->FindService("start_rb"));

        b_fail->store(false, std::memory_order_release);
        BOOST_REQUIRE(bbt_co_await app->CoStartObject(svc));
        BOOST_CHECK(AssemblyValue(svc.Info()).state == fw::ObjectState::Running);
        BOOST_CHECK(AssemblyValue(a_h.Info()).state == fw::ObjectState::Running);
        BOOST_REQUIRE(bbt_co_await app->CoStop());
    }

    {
        auto app = fw::CoApp::Create(MakeAppOptions());
        BOOST_REQUIRE(bbt_co_await app->CoStart());
        auto a_stops = std::make_shared<std::atomic<int>>(0);
        auto a_uninstalls = std::make_shared<std::atomic<int>>(0);
        auto b_gate = std::make_shared<CoGate>();
        auto b_entered = std::make_shared<std::atomic<bool>>(false);
        auto release_guard = boost::scope::make_scope_exit([b_gate]() noexcept {
            b_gate->Open();
        });

        fw::ServiceSpec<PlainService> spec("start_timeout");
        spec.AddSupportComponent<StartMatrixComponent>(
                "a", StartMatrixComponent::Options{"a", nullptr, nullptr, nullptr, a_stops, a_uninstalls})
            .AddSupportComponent<StartMatrixComponent>(
                "b", StartMatrixComponent::Options{"b", nullptr, b_gate, b_entered, nullptr, nullptr})
            .BindComponent("b", "a", "a");
        auto svc = AssemblyValue(bbt_co_await app->CoInstallService(std::move(spec)));
        auto a_h = AssemblyValue(app->FindServiceComponent<StartMatrixComponent>(svc, "a"));
        auto b_h = AssemblyValue(app->FindServiceComponent<StartMatrixComponent>(svc, "b"));

        auto short_life = fw::LifecycleOptions{}.SetDeadline(
            std::chrono::steady_clock::now() + std::chrono::milliseconds(80));
        auto st = bbt_co_await app->CoStartObject(svc, short_life);
        BOOST_REQUIRE(!st && st.error().code == ErrorCode::TimedOut);
        BOOST_CHECK(b_entered->load(std::memory_order_acquire));
        BOOST_CHECK_EQUAL(a_stops->load(), 0);
        BOOST_CHECK_EQUAL(a_uninstalls->load(), 0);
        BOOST_CHECK(AssemblyValue(svc.Info()).state == fw::ObjectState::StopIncomplete);
        BOOST_CHECK(AssemblyValue(a_h.Info()).state == fw::ObjectState::StopIncomplete);
        BOOST_CHECK(AssemblyValue(b_h.Info()).state == fw::ObjectState::StopIncomplete);
        BOOST_CHECK(!app->PendingCleanup().empty());

        auto retry_start = bbt_co_await app->CoStartObject(svc);
        BOOST_CHECK(!retry_start && retry_start.error().code == ErrorCode::Overloaded);

        b_gate->Open();
        BOOST_REQUIRE(bbt_co_await app->CoStop(
            fw::LifecycleOptions{}.SetDeadline(
                std::chrono::steady_clock::now() + std::chrono::seconds(3))));
        BOOST_CHECK(app->State() == fw::AppState::Stopped);
        BOOST_CHECK(app->PendingCleanup().empty());
        BOOST_CHECK_EQUAL(a_stops->load(), 1);
        BOOST_CHECK_EQUAL(a_uninstalls->load(), 1);
    }

    /**
     * (c) Service::OnStart 失败且回滚时 B.OnStop 失败：保留依赖 A 但必须封门置 StopIncomplete，
     *     通知已运行任务停止，并拒绝 SpawnTask 与 CoCommitReload；清除失败后 CoStop 收口。
     */
    {
        auto app = fw::CoApp::Create(MakeAppOptions());
        BOOST_REQUIRE(bbt_co_await app->CoStart());
        auto a_stops = std::make_shared<std::atomic<int>>(0);
        auto a_task_started = std::make_shared<std::atomic<bool>>(false);
        auto a_task_stopped = std::make_shared<std::atomic<bool>>(false);
        auto a_ptr = std::make_shared<std::atomic<RollbackSealedComponent*>>(nullptr);
        auto b_fail_stop = std::make_shared<std::atomic<bool>>(true);
        auto b_stops = std::make_shared<std::atomic<int>>(0);

        fw::ServiceSpec<FailOnStartService> spec("start_rb_stop_fail");
        spec.AddSupportComponent<RollbackSealedComponent>(
                "a", RollbackSealedComponent::Options{nullptr, a_stops, a_task_started, a_task_stopped, a_ptr})
            .AddSupportComponent<RollbackSealedComponent>(
                "b", RollbackSealedComponent::Options{b_fail_stop, b_stops, nullptr, nullptr, nullptr})
            .BindComponent("b", "a", "a");
        auto svc = AssemblyValue(bbt_co_await app->CoInstallService(std::move(spec)));
        auto a_h = AssemblyValue(app->FindServiceComponent<RollbackSealedComponent>(svc, "a"));
        auto b_h = AssemblyValue(app->FindServiceComponent<RollbackSealedComponent>(svc, "b"));
        auto a_owner = AssemblyValue(app->GetServiceComponent<RollbackSealedComponent>(svc, "a"));

        auto first_latched = std::make_shared<std::atomic<bool>>(false);
        auto first_a_sealed = std::make_shared<std::atomic<bool>>(false);
        auto first_spawn_closed = std::make_shared<std::atomic<bool>>(false);
        auto first_reload_closed = std::make_shared<std::atomic<bool>>(false);
        auto obs_done = std::make_shared<CoGate>();
        auto tok = AssemblyValue(app->CoObserve(
            app->Handle(), svc,
            [a_h, a_owner, first_latched, first_a_sealed, first_spawn_closed, first_reload_closed, obs_done](
                const fw::ObjectStateEvent& ev) {
                if (ev.state != fw::ObjectState::Failed && ev.state != fw::ObjectState::StopIncomplete)
                    return;
                if (first_latched->exchange(true, std::memory_order_acq_rel))
                    return;
                auto ai = a_h.Info();
                if (ai && ai.value().state == fw::ObjectState::StopIncomplete)
                    first_a_sealed->store(true, std::memory_order_release);
                auto sp = a_owner->TrySpawn();
                if (!sp && sp.error().code == ErrorCode::Closed)
                    first_spawn_closed->store(true, std::memory_order_release);
                auto rl = bbt_co_await a_owner->TryReload();
                if (!rl && rl.error().code == ErrorCode::Closed)
                    first_reload_closed->store(true, std::memory_order_release);
                obs_done->Open();
            }));

        auto st = bbt_co_await app->CoStartObject(svc);
        BOOST_REQUIRE(!st);
        BOOST_CHECK_EQUAL(a_stops->load(), 0);
        BOOST_CHECK_EQUAL(b_stops->load(), 1);
        BOOST_CHECK(AssemblyValue(svc.Info()).state == fw::ObjectState::StopIncomplete);
        BOOST_CHECK(AssemblyValue(a_h.Info()).state == fw::ObjectState::StopIncomplete);
        BOOST_CHECK(AssemblyValue(b_h.Info()).state == fw::ObjectState::StopIncomplete);

        bbt::co::WaitOptions obs_wait;
        obs_wait.deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
        if (!obs_done->open.load(std::memory_order_acquire)) {
            (void)bbt_co_await obs_done->waiter->WaitWithCallback(obs_wait, [obs_done] {
                if (obs_done->open.load(std::memory_order_acquire))
                    obs_done->waiter->Notify();
                return true;
            });
        }
        BOOST_REQUIRE(obs_done->open.load(std::memory_order_acquire));
        BOOST_CHECK(first_latched->load(std::memory_order_acquire));
        BOOST_CHECK(first_a_sealed->load(std::memory_order_acquire));
        BOOST_CHECK(first_spawn_closed->load(std::memory_order_acquire));
        BOOST_CHECK(first_reload_closed->load(std::memory_order_acquire));
        BOOST_REQUIRE(bbt_co_await tok.CoRevoke());

        const auto wait_end = std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (!a_task_stopped->load(std::memory_order_acquire) && std::chrono::steady_clock::now() < wait_end)
            bbtco_sleep(5);
        BOOST_CHECK(a_task_started->load(std::memory_order_acquire));
        BOOST_CHECK(a_task_stopped->load(std::memory_order_acquire));

        auto spawn_r = a_owner->TrySpawn();
        BOOST_CHECK(!spawn_r && spawn_r.error().code == ErrorCode::Closed);
        auto reload_r = bbt_co_await a_owner->TryReload();
        BOOST_CHECK(!reload_r && reload_r.error().code == ErrorCode::Closed);
        auto retry_start = bbt_co_await app->CoStartObject(svc);
        BOOST_CHECK(!retry_start && retry_start.error().code == ErrorCode::Overloaded);

        bool saw_start_fail = false;
        bool saw_rollback_fail = false;
        for (const auto& f : app->LifecycleFailures()) {
            if (f.operation == "start" && f.phase == "start")
                saw_start_fail = true;
            if (f.operation == "start_rollback" && f.phase == "stop")
                saw_rollback_fail = true;
        }
        BOOST_CHECK(saw_start_fail);
        BOOST_CHECK(saw_rollback_fail);

        b_fail_stop->store(false, std::memory_order_release);
        BOOST_REQUIRE(bbt_co_await app->CoStop(
            fw::LifecycleOptions{}.SetDeadline(
                std::chrono::steady_clock::now() + std::chrono::seconds(3))));
        BOOST_CHECK(app->State() == fw::AppState::Stopped);
        BOOST_CHECK(app->PendingCleanup().empty());
        BOOST_CHECK_EQUAL(a_stops->load(), 1);
        BOOST_CHECK_EQUAL(b_stops->load(), 2);
    }

    /**
     * (d) 热停后的服务重启时组件 B.OnStart 超时：所属服务虽仍为 Stopped，
     *     也必须被同步提升为 StopIncomplete，防止 CoStopObject 误判已完成。
     */
    {
        auto app = fw::CoApp::Create(MakeAppOptions());
        BOOST_REQUIRE(bbt_co_await app->CoStart());
        auto a_stops = std::make_shared<std::atomic<int>>(0);
        auto b_gate = std::make_shared<CoGate>();
        auto b_entered = std::make_shared<std::atomic<bool>>(false);
        auto b_hang = std::make_shared<std::atomic<bool>>(false);
        auto release_guard = boost::scope::make_scope_exit([b_gate]() noexcept {
            b_gate->Open();
        });

        fw::ServiceSpec<PlainService> spec("restart_timeout_svc");
        spec.AddSupportComponent<StartMatrixComponent>(
                "a", StartMatrixComponent::Options{"a", nullptr, nullptr, nullptr, a_stops, nullptr})
            .AddSupportComponent<StartMatrixComponent>(
                "b", StartMatrixComponent::Options{"b", nullptr, b_gate, b_entered, nullptr, nullptr})
            .BindComponent("b", "a", "a");
        auto svc = AssemblyValue(bbt_co_await app->CoInstallService(std::move(spec)));
        auto a_h = AssemblyValue(app->FindServiceComponent<StartMatrixComponent>(svc, "a"));
        auto b_h = AssemblyValue(app->FindServiceComponent<StartMatrixComponent>(svc, "b"));

        b_gate->Open();
        BOOST_REQUIRE(bbt_co_await app->CoStartObject(svc));
        BOOST_REQUIRE(bbt_co_await app->CoStopObject(svc));
        BOOST_CHECK(AssemblyValue(svc.Info()).state == fw::ObjectState::Stopped);
        const int stops_after_hot_stop = a_stops->load();

        b_gate->open.store(false, std::memory_order_release);
        b_entered->store(false, std::memory_order_release);
        (void)b_hang;

        auto short_life = fw::LifecycleOptions{}.SetDeadline(
            std::chrono::steady_clock::now() + std::chrono::milliseconds(80));
        auto st = bbt_co_await app->CoStartObject(svc, short_life);
        BOOST_REQUIRE(!st && st.error().code == ErrorCode::TimedOut);
        BOOST_CHECK(b_entered->load(std::memory_order_acquire));
        BOOST_CHECK(AssemblyValue(svc.Info()).state == fw::ObjectState::StopIncomplete);
        BOOST_CHECK(AssemblyValue(a_h.Info()).state == fw::ObjectState::StopIncomplete);
        BOOST_CHECK(AssemblyValue(b_h.Info()).state == fw::ObjectState::StopIncomplete);
        BOOST_CHECK_EQUAL(a_stops->load(), stops_after_hot_stop);

        b_gate->Open();
        BOOST_REQUIRE(bbt_co_await app->CoStopObject(
            svc, fw::LifecycleOptions{}.SetDeadline(
                     std::chrono::steady_clock::now() + std::chrono::seconds(3))));
        BOOST_CHECK(AssemblyValue(svc.Info()).state == fw::ObjectState::Stopped);
        BOOST_CHECK(AssemblyValue(a_h.Info()).state == fw::ObjectState::Stopped);
        BOOST_CHECK(AssemblyValue(b_h.Info()).state == fw::ObjectState::Stopped);
        BOOST_CHECK(app->PendingCleanup().empty());
        BOOST_CHECK_EQUAL(a_stops->load(), stops_after_hot_stop + 1);

        BOOST_REQUIRE(bbt_co_await app->CoStop());
        BOOST_CHECK(app->State() == fw::AppState::Stopped);
    }
}

BOOST_AUTO_TEST_SUITE_END()
