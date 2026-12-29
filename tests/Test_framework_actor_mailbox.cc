/**
 * AC21/AC22：直接验证内部串行队列，不经服务装配或有序 RPC 协议。
 * 历史服务配置另行分组，不算队列或协议验收证据。
 */
#define BOOST_TEST_MAIN
#include <boost/test/included/unit_test.hpp>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <exception>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/framework/Framework.hpp>
#include <bbt/framework/CoApp.hpp>

/**
 * 邮箱/方法表是机器面：显式包含 internal 头。
 */
#include <bbt/framework/internal/ActorMailbox.hpp>
#include <bbt/framework/internal/MethodTable.hpp>

namespace fw = bbt::framework;

namespace {

/**
 * ── 测试屏障原语（std CV：线程与协程内 handler 均可用；协程内等待会占住
 * 当前 worker 线程，测试固定 4 个静态 worker，屏障设计保证不死锁）──
 */

/**
 * one-shot 门闩：Open 后所有 Wait 通过；WaitFor 返回是否及时等到。
 */
class TestGate {
public:
    void Open() {
        {
            std::lock_guard<std::mutex> lk(m_mtx);
            m_open = true;
        }
        m_cv.notify_all();
    }
    void Wait() {
        std::unique_lock<std::mutex> lk(m_mtx);
        m_cv.wait(lk, [this] { return m_open; });
    }
    bool WaitFor(std::chrono::milliseconds ms) {
        std::unique_lock<std::mutex> lk(m_mtx);
        return m_cv.wait_for(lk, ms, [this] { return m_open; });
    }

private:
    std::mutex m_mtx;
    std::condition_variable m_cv;
    bool m_open = false;
};

/**
 * count-down 闩：计满后 Wait 通过。
 */
class TestLatch {
public:
    explicit TestLatch(int n) : m_count(n) {}
    void CountDown() {
        {
            std::lock_guard<std::mutex> lk(m_mtx);
            if (--m_count > 0)
                return;
        }
        m_cv.notify_all();
    }
    void Wait() {
        std::unique_lock<std::mutex> lk(m_mtx);
        m_cv.wait(lk, [this] { return m_count == 0; });
    }
    bool WaitFor(std::chrono::milliseconds ms) {
        std::unique_lock<std::mutex> lk(m_mtx);
        return m_cv.wait_for(lk, ms, [this] { return m_count == 0; });
    }

private:
    std::mutex m_mtx;
    std::condition_variable m_cv;
    int m_count;
};

/**
 * 轮询等待谓词成立（带超时）：用于「最终收敛」类断言——被测动作与观测
 * 点之间有调度间隙，立即检查会在慢 runner 上抖动。
 */
template <typename Pred>
bool WaitUntil(Pred&& pred, std::chrono::milliseconds ms) {
    const auto deadline = std::chrono::steady_clock::now() + ms;
    while (std::chrono::steady_clock::now() < deadline) {
        if (pred())
            return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return pred();
}

/**
 * 顺序记录仪：handler 并发/串行写都安全。
 */
struct OrderRecorder {
    void Push(int i) {
        std::lock_guard<std::mutex> lk(m_mtx);
        values.push_back(i);
    }
    std::vector<int> Snapshot() const {
        std::lock_guard<std::mutex> lk(m_mtx);
        return values;
    }
    mutable std::mutex m_mtx;
    std::vector<int> values;
};

/**
 * 全局 fixture：调度器是进程寿命单例，只 Start 一次、无 Stop；4 个静态
 * worker 提供独立调度机会。
 */
struct SchedulerFixture {
    SchedulerFixture() {
        g_bbt_coroutine_config->m_cfg_static_thread_num = 4;
        if (!g_scheduler->IsInitialized())
            g_scheduler->Start();
    }
};

}

BOOST_TEST_GLOBAL_FIXTURE(SchedulerFixture);

namespace {

/**
 * 混合声明：一个无 key 的普通方法 + 一个 ActorMethodAt。
 */
class MixedService final : public fw::CoService<MixedService> {
public:
    static constexpr std::string_view kServiceName = "mixed";
    fw::CoRpcResp Unkeyed(fw::CoRpcReq) {
        return fw::CoRpcResp::From(std::tuple<>{});
    }
    fw::CoRpcResp Keyed(fw::CoRpcReq) {
        return fw::CoRpcResp::From(std::tuple<>{});
    }
    static constexpr auto kRpcMethods = fw::RpcMethods(
        fw::Method<&MixedService::Unkeyed>("unkeyed"),
        fw::ActorMethodAt<&MixedService::Keyed, std::int32_t>("keyed"));
};

/**
 * 全部方法都经 ActorMethodAt 声明。
 */
class AllKeyedService final : public fw::CoService<AllKeyedService> {
public:
    static constexpr std::string_view kServiceName = "keyed";
    fw::CoRpcResp A(fw::CoRpcReq) {
        return fw::CoRpcResp::From(std::tuple<>{});
    }
    fw::CoRpcResp B(fw::CoRpcReq) {
        return fw::CoRpcResp::From(std::tuple<>{});
    }
    static constexpr auto kRpcMethods = fw::RpcMethods(
        fw::ActorMethodAt<&AllKeyedService::A, std::int32_t>("a"),
        fw::ActorMethodAt<&AllKeyedService::B, std::int32_t>("b"));
};

constexpr std::chrono::milliseconds kWait{5000};

/**
 * 单次协程屏障：确认等待已登记后才由测试线程放行，不占住 worker。
 */
class SuspendedTaskGate {
public:
    void Suspend() {
        bbt::co::WaitOptions options;
        options.deadline = std::chrono::steady_clock::now() + 2 * kWait;
        const auto status = m_release->WaitWithCallback(options, [this] {
            m_registered.Open();
            return true;
        });
        if (status != bbt::co::WaitStatus::Completed)
            throw std::runtime_error("queued task was not released");
    }

    bool WaitUntilSuspended() { return m_registered.WaitFor(kWait); }
    bool Release() { return m_release->Notify() == 0; }

private:
    TestGate m_registered;
    bbt::co::sync::CoWaiter::SPtr m_release = bbt::co::sync::CoWaiter::Create();
};

BOOST_AUTO_TEST_SUITE(framework_f2a)

BOOST_AUTO_TEST_SUITE(legacy_service_configuration)

/**
 * ServiceOptions::Validate 校验执行方式和额度；错误信息指明违规字段。
 * 5.3 随整服务执行模式退役专属限制；有序协议自身的额度继续由接收侧测试验证。
 */
BOOST_AUTO_TEST_CASE(validate_service_options_rules) {
    const auto actor_base = fw::ServiceOptions{}
                                .SetExecution(fw::ExecutionPolicy::ActorSerial)
                                .SetMaxInflight(64)
                                .SetMaxSerialKeys(16)
                                .SetSerialQueueCapacity(64);
    /**
     * BOOST_CHECK 只记录表达式文本，不要求操作数可流式输出（result<T>）。
     */
    BOOST_CHECK(actor_base.Validate());

    auto concurrent = fw::ServiceOptions{}
                          .SetExecution(fw::ExecutionPolicy::Concurrent)
                          .SetMaxInflight(64);
    BOOST_CHECK(concurrent.Validate());

    auto ordered = fw::ServiceOptions{}
                       .SetExecution(fw::ExecutionPolicy::ActorSerial)
                       .SetMaxInflight(64)
                       .SetMaxSerialKeys(16)
                       .SetSerialQueueCapacity(64)
                       .SetOrderedIngress(fw::OrderedIngressOptions{true, 4, 32, 4096});
    BOOST_CHECK(ordered.Validate());

    auto expect_invalid = [](auto r, const char* field) {
        BOOST_REQUIRE(!r);
        BOOST_CHECK(r.error().code == fw::ErrorCode::InvalidArgument);
        BOOST_TEST(r.error().message.find(field) != std::string::npos);
    };

    {
        auto o = actor_base;
        o.SetMaxInflight(0);
        BOOST_CHECK(o.Validate());
        BOOST_CHECK(fw::ServiceOptions{}.SetMaxInflight(0).Validate());
    }
    {
        auto o = actor_base;
        o.SetMaxSerialKeys(0);
        expect_invalid(o.Validate(), "max_serial_keys");
    }
    {
        auto o = actor_base;
        o.SetSerialQueueCapacity(0);
        expect_invalid(o.Validate(), "serial_queue_capacity");
    }
    /**
     * Concurrent 不得创建串行队列
     */
    {
        auto o = concurrent;
        o.SetMaxSerialKeys(1);
        expect_invalid(o.Validate(), "serial");
    }
    {
        auto o = concurrent;
        o.SetSerialQueueCapacity(1);
        expect_invalid(o.Validate(), "serial");
    }
    /**
     * ordered_ingress 用在 Concurrent 上必须被拒。
     */
    {
        auto o = concurrent;
        o.SetOrderedIngress(fw::OrderedIngressOptions{true, 1, 1, 1});
        expect_invalid(o.Validate(), "ordered_ingress");
    }
    {
        auto o = ordered;
        o.SetOrderedIngress(fw::OrderedIngressOptions{true, 0, 32, 4096});
        expect_invalid(o.Validate(), "ordered_ingress");
    }
    {
        auto o = ordered;
        o.SetOrderedIngress(fw::OrderedIngressOptions{true, 4, 0, 4096});
        expect_invalid(o.Validate(), "ordered_ingress");
    }
    {
        auto o = ordered;
        o.SetOrderedIngress(fw::OrderedIngressOptions{true, 4, 32, 0});
        expect_invalid(o.Validate(), "ordered_ingress");
    }
    /**
     * 禁用 ordered_ingress 时三项上限必须为 0。
     */
    {
        auto o = actor_base;
        o.SetOrderedIngress(fw::OrderedIngressOptions{false, 1, 0, 0});
        expect_invalid(o.Validate(), "ordered_ingress");
    }
    {
        auto o = actor_base;
        o.SetOrderedIngress(fw::OrderedIngressOptions{false, 0, 1, 0});
        expect_invalid(o.Validate(), "ordered_ingress");
    }
    {
        auto o = actor_base;
        o.SetOrderedIngress(fw::OrderedIngressOptions{false, 0, 0, 1});
        expect_invalid(o.Validate(), "ordered_ingress");
    }
}

/**
 * 整服务 ActorSerial 的所有方法须有 key 提取器；5.3 随旧模式退役。
 */
BOOST_AUTO_TEST_CASE(actor_serial_requires_key_extractor) {
    const auto mixed = fw::BuildMethodTable<MixedService>();
    auto bad = fw::ValidateActorKeying(mixed, fw::ExecutionPolicy::ActorSerial);
    BOOST_REQUIRE(!bad);
    BOOST_CHECK(bad.error().code == fw::ErrorCode::InvalidArgument);
    BOOST_TEST(bad.error().message.find("unkeyed") != std::string::npos);

    BOOST_CHECK(
        fw::ValidateActorKeying(mixed, fw::ExecutionPolicy::Concurrent));
    BOOST_CHECK(fw::ValidateActorKeying(
        fw::BuildMethodTable<AllKeyedService>(),
        fw::ExecutionPolicy::ActorSerial));
}

BOOST_AUTO_TEST_SUITE_END()

/**
 * 消费者重入投递时，两个更早接纳的任务已排队；新项不可直接执行或插队。
 */
BOOST_AUTO_TEST_CASE(serial_queue_reentrant_submission_preserves_fifo) {
    auto queue = fw::ActorMailbox::Create(4);
    auto gate = std::make_shared<SuspendedTaskGate>();
    auto order = std::make_shared<OrderRecorder>();
    const std::weak_ptr<fw::ActorMailbox> weak_queue = queue;

    BOOST_REQUIRE(queue->TryEnqueue([gate, order, weak_queue] {
        order->Push(0);
        gate->Suspend();
        auto same_queue = weak_queue.lock();
        if (!same_queue || !same_queue->TryEnqueue([order] { order->Push(4); }))
            throw std::runtime_error("consumer submission was rejected");
        order->Push(1);
    }));
    BOOST_REQUIRE(gate->WaitUntilSuspended());
    for (int i : {2, 3})
        BOOST_REQUIRE(queue->TryEnqueue([order, i] { order->Push(i); }));

    BOOST_CHECK(gate->Release());
    BOOST_REQUIRE(WaitUntil([&] { return !queue->IsDraining(); }, kWait));
    BOOST_TEST(order->Snapshot() == std::vector<int>({0, 1, 2, 3, 4}));
    BOOST_TEST(queue->Stats().completed_total == 4u);
}

/**
 * 非重入：handler1 被屏障拦在执行中时再接纳 handler2；
 * 重入实现会让 handler2 在 handler1 阻塞期间进入（leaked=true 即失败）。
 */
BOOST_AUTO_TEST_CASE(mailbox_non_reentrant) {
    auto mb = fw::ActorMailbox::Create(4);
    std::atomic<int> in_exec{0}, max_exec{0};
    TestGate entered1, entered2, release1;
    TestLatch done(2);
    OrderRecorder rec;
    auto note_entry = [&] {
        const int n = in_exec.fetch_add(1) + 1;
        int prev = max_exec.load();
        while (n > prev && !max_exec.compare_exchange_weak(prev, n)) {
        }
    };

    BOOST_REQUIRE(mb->TryEnqueue([&] {
        note_entry();
        entered1.Open();
        /**
         * 执行中阻塞：给 handler2 完整重叠窗口
         */
        release1.Wait();
        rec.Push(1);
        in_exec.fetch_sub(1);
        done.CountDown();
    }));
    /**
     * handler1 确认在执行中
     */
    BOOST_REQUIRE(entered1.WaitFor(kWait));

    BOOST_REQUIRE(mb->TryEnqueue([&] {
        note_entry();
        entered2.Open();
        rec.Push(2);
        in_exec.fetch_sub(1);
        done.CountDown();
    }));
    /**
     * 正确实现下 handler2 此刻只能排队，entered2 不可能提前打开；
     * 若实现重入（每条任务一个协程），200ms 内必然进入并打开 entered2。
     */
    const bool leaked = entered2.WaitFor(std::chrono::milliseconds(200));
    release1.Open();
    BOOST_REQUIRE(done.WaitFor(kWait));

    BOOST_TEST(!leaked);
    BOOST_TEST(max_exec.load() == 1);
    BOOST_TEST(rec.Snapshot() == std::vector<int>({1, 2}));
    /**
     * done 归零（handler 内 CountDown）早于 drain 协程回环清 m_draining；
     * 立即断言 IsDraining() 会撞上窗口，改为带超时等收敛。
     */
    BOOST_TEST(WaitUntil([&] { return !mb->IsDraining(); }, kWait));
}

/**
 * 容量：等待队列满后再接纳返回 Overloaded，被拒任务不得执行。
 */
BOOST_AUTO_TEST_CASE(mailbox_full_returns_overloaded) {
    auto mb = fw::ActorMailbox::Create(2);
    TestGate entered, release;
    TestLatch done(3);
    OrderRecorder rec;
    std::atomic<bool> rejected_ran{false};

    const auto invalid = mb->TryEnqueue({});
    BOOST_REQUIRE(!invalid);
    BOOST_CHECK(invalid.error().code == fw::ErrorCode::InvalidArgument);

    BOOST_REQUIRE(mb->TryEnqueue([&] {
        entered.Open();
        release.Wait();
        rec.Push(0);
        done.CountDown();
    }));
    /**
     * 执行中项不占容量
     */
    BOOST_REQUIRE(entered.WaitFor(kWait));
    BOOST_REQUIRE(mb->TryEnqueue([&] { rec.Push(1); done.CountDown(); }));
    BOOST_REQUIRE(mb->TryEnqueue([&] { rec.Push(2); done.CountDown(); }));
    BOOST_TEST(mb->Pending() == std::size_t{2});

    auto r = mb->TryEnqueue([&] { rejected_ran = true; done.CountDown(); });
    BOOST_REQUIRE(!r);
    BOOST_CHECK(r.error().code == fw::ErrorCode::Overloaded);

    const auto full = mb->Stats();
    BOOST_TEST(full.capacity == 2u);
    BOOST_TEST(full.queued == 2u);
    BOOST_TEST(full.peak_queued == 2u);
    BOOST_TEST(full.executing);
    BOOST_TEST(!full.closed);
    BOOST_TEST(full.enqueued_total == 3u);
    BOOST_TEST(full.completed_total == 0u);
    BOOST_TEST(full.rejected_overloaded_total == 1u);
    BOOST_TEST(full.rejected_invalid_total == 1u);

    release.Open();
    BOOST_REQUIRE(done.WaitFor(kWait));
    BOOST_TEST(rec.Snapshot() == std::vector<int>({0, 1, 2}));
    BOOST_TEST(!rejected_ran.load());
}

/**
 * 异常路径：handler 抛异常后下一条仍被处理，且异常经 hook 可观测。
 */
BOOST_AUTO_TEST_CASE(mailbox_exception_continues_queue) {
    std::atomic<int> abnormal{0};
    auto mb = fw::ActorMailbox::Create(4,
                                       [&abnormal](std::exception_ptr) { abnormal.fetch_add(1); });
    TestLatch done12(2), done3(1);
    OrderRecorder rec;

    BOOST_REQUIRE(mb->TryEnqueue([&] {
        rec.Push(0);
        done12.CountDown();
        throw std::runtime_error("handler boom");
    }));
    BOOST_REQUIRE(mb->TryEnqueue([&] { rec.Push(1); done12.CountDown(); }));
    BOOST_REQUIRE(done12.WaitFor(kWait));
    BOOST_TEST(abnormal.load() == 1);
    BOOST_TEST(rec.Snapshot() == std::vector<int>({0, 1}));

    /**
     * 异常后邮箱仍可继续接纳。
     */
    BOOST_REQUIRE(mb->TryEnqueue([&] { rec.Push(2); done3.CountDown(); }));
    BOOST_REQUIRE(done3.WaitFor(kWait));
    BOOST_TEST(rec.Snapshot() == std::vector<int>({0, 1, 2}));

    /**
     * 任务内的 latch 先于邮箱记录任务终态。
     */
    BOOST_REQUIRE(WaitUntil([&] { return !mb->Stats().draining; }, kWait));
    const auto settled = mb->Stats();
    BOOST_TEST(settled.enqueued_total == 3u);
    BOOST_TEST(settled.completed_total == 2u);
    BOOST_TEST(settled.failed_total == 1u);
    BOOST_TEST(!settled.executing);
}

/**
 * 首项挂起时，同队列后项不得观察未提交状态；独立队列在放行前完成。
 */
BOOST_AUTO_TEST_CASE(serial_queue_holds_state_while_independent_queue_progresses) {
    auto queue = fw::ActorMailbox::Create(4);
    auto independent = fw::ActorMailbox::Create(4);
    auto gate = std::make_shared<SuspendedTaskGate>();
    auto state = std::make_shared<std::atomic<int>>(0);
    auto observed = std::make_shared<OrderRecorder>();

    BOOST_REQUIRE(queue->TryEnqueue([gate, state] {
        state->store(1);
        gate->Suspend();
        state->store(2);
    }));
    BOOST_REQUIRE(gate->WaitUntilSuspended());
    BOOST_REQUIRE(queue->TryEnqueue([state, observed] {
        observed->Push(state->load());
    }));
    BOOST_REQUIRE(independent->TryEnqueue([] {}));
    BOOST_TEST(WaitUntil([&] { return independent->Stats().completed_total == 1u; }, kWait));
    const auto held = queue->Stats();
    BOOST_TEST(held.executing);
    BOOST_TEST(held.queued == 1u);
    BOOST_TEST(held.completed_total == 0u);
    BOOST_TEST(state->load() == 1);
    BOOST_TEST(observed->Snapshot().empty());

    BOOST_CHECK(gate->Release());
    BOOST_REQUIRE(WaitUntil([&] { return !queue->IsDraining(); }, kWait));
    BOOST_TEST(observed->Snapshot() == std::vector<int>({2}));
    BOOST_TEST(queue->Stats().completed_total == 2u);
}

/**
 * 带积压关闭后拒新，已接纳项按序各执行一次，最后停止 drain。
 */
BOOST_AUTO_TEST_CASE(serial_queue_close_drains_backlog_once) {
    auto mb = fw::ActorMailbox::Create(4);
    auto gate = std::make_shared<SuspendedTaskGate>();
    auto order = std::make_shared<OrderRecorder>();

    BOOST_REQUIRE(mb->TryEnqueue([gate, order] {
        gate->Suspend();
        order->Push(0);
    }));
    BOOST_REQUIRE(gate->WaitUntilSuspended());
    for (int i : {1, 2})
        BOOST_REQUIRE(mb->TryEnqueue([order, i] { order->Push(i); }));
    const auto before = mb->Stats();
    BOOST_TEST(before.executing);
    BOOST_TEST(before.queued == 2u);
    BOOST_TEST(before.completed_total == 0u);
    mb->Close();
    BOOST_TEST(mb->IsClosed());

    auto r = mb->TryEnqueue([order] { order->Push(3); });
    BOOST_CHECK(!r);
    if (!r)
        BOOST_CHECK(r.error().code == fw::ErrorCode::Closed);

    const auto closed = mb->Stats();
    BOOST_TEST(closed.closed);
    BOOST_TEST(closed.rejected_closed_total == 1u);
    BOOST_TEST(closed.enqueued_total == 3u);

    BOOST_CHECK(gate->Release());
    BOOST_REQUIRE(WaitUntil([&] { return !mb->IsDraining(); }, kWait));
    const auto idle = mb->Stats();
    BOOST_TEST(order->Snapshot() == std::vector<int>({0, 1, 2}));
    BOOST_TEST(idle.closed);
    BOOST_TEST(!idle.executing);
    BOOST_TEST(idle.queued == 0u);
    BOOST_TEST(idle.completed_total == 3u);
    BOOST_TEST(idle.failed_total == 0u);
}

BOOST_AUTO_TEST_SUITE_END()

}
