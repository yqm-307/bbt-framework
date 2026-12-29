/**
 * 入站适配器（机器面，internal/）：把 infra 的入站调用事实
 * （rpc::Request + Request::Context()）落成受管请求上下文并分发到
 * 已托管的服务实例。
 *
 * 字段来源纪律（不得伪造）：
 * - deadline/peer_principal 只取 infra 已换算/已验证的
 * Request::Context()；request_id 与受限系统字段（fw.*）只取
 * rpc::Request；业务 custom 只允许出现在 route.* 键下。
 * - metadata 中 route.* 与受限 fw.* 白名单之外的键一律拒绝
 * （err(InvalidArgument)），不静默忽略、不转写进上下文。
 * - 白名单 fw.*：fw.trace_id 落入上下文 trace_id；有序流四元组
 * （fw.producer_id/producer_epoch/sequence/receiver_epoch）此处
 * 只做存在性与格式校验（非空、sequence 为无符号十进制）——有序
 * 入口的执行语义在 OrderedIngress，不提前消费。
 *
 * 绑定语义：RequestContext 随逻辑请求/协程绑定（RequestScope），
 * 不用 thread_local 跨挂起缓存；Service 并发处理多请求互不串扰——
 * Concurrent 在派发协程内联执行；ActorSerial 把任务交由该
 * (service,actor-key) 的 ActorMailbox 串行执行（服务对象是 Registry
 * 受管的同一个实例，串行性由邮箱保证），派发协程以每请求
 * 一个 CoWaiter 等待业务结果（登记成功后再入队；等待期间让出 worker，
 * 执行资格仍由邮箱持有，不重入）。
 */
#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>

#include <bbt/infra/common/NetworkTypes.hpp>
#include <bbt/infra/rpc/Request.hpp>
#include <bbt/infra/rpc/Response.hpp>

#include <bbt/coroutine/object/CoRuntimeOnly.hpp>

#include <bbt/framework/ExecutionPolicy.hpp>
#include <bbt/framework/Result.hpp>
#include <bbt/framework/Stats.hpp>
#include <bbt/framework/internal/ActorMailbox.hpp>
#include <bbt/framework/internal/MethodTable.hpp>
#include <bbt/framework/internal/ServiceBase.hpp>

namespace bbt::framework {

class OrderedIngress;

class InboundDispatcher : public bbt::co::CoRuntimeOnly {
    struct RequestCounters {
        std::atomic_size_t executing{0};
        std::atomic_size_t peak_executing{0};
        std::atomic_uint64_t admitted_total{0};
        std::atomic_uint64_t started_total{0};
        std::atomic_uint64_t completed_total{0};
        std::atomic_uint64_t error_total{0};
        std::atomic_uint64_t cancelled_total{0};
        std::atomic_uint64_t timed_out_total{0};
        std::atomic_uint64_t rejected_overloaded_total{0};
        std::atomic_uint64_t rejected_closed_total{0};
        std::atomic_uint64_t rejected_invalid_total{0};
        std::atomic_uint64_t ordered_replayed_total{0};

        void StartExecution() noexcept;

        template <class StatsType>
        void ReadInto(StatsType& stats) const noexcept;
    };

public:
    /**
     * @brief App 各次发布共享的计数；旧分发仍可写入，不需要摘表时合并。
     *
     * `Stats()` 不依赖当前发布读取 App 级计数（不含发布状态及服务明细）。
     */
    struct Totals {
        DispatcherStats Stats() const noexcept;

    private:
        friend class InboundDispatcher;

        RequestCounters requests;
        std::atomic_uint64_t invalid_envelope_total{0};
        std::atomic_uint64_t unknown_service_total{0};
    };

    /**
     * @brief 安装簿与各次发布共享；有序入口随安装存活，保留流授权与序号状态。
     *
     * options 安装后只读。table 由安装簿持有并在发布锁下替换；分发只读自己的快照。
     * ordered_ingress 在本实例首次发布时设置，此后只读。
     */
    struct ServiceDescription : public bbt::co::CoRuntimeOnly {
        ServiceDescription() = default;
        ServiceDescription(ServiceOptions opts, std::shared_ptr<const RpcMethodTable> methods,
                           std::shared_ptr<OrderedIngress> ingress = {})
            : options(std::move(opts)), table(std::move(methods)), ordered_ingress(std::move(ingress)) {}

        ServiceOptions options;
        std::shared_ptr<const RpcMethodTable> table;
        std::shared_ptr<OrderedIngress> ordered_ingress;
    };

    /**
     * @brief 租约保护非拥有的 Registry 实例。测试直接构造时可省略租约。
     */
    struct ServiceTarget : public bbt::co::CoRuntimeOnly {
        ServiceTarget() = default;
        ServiceTarget(CoServiceBase* service_instance,
                      std::function<bool()> acquire = {},
                      std::function<void()> release = {},
                      std::function<bool()> can_accept = {})
            : instance(service_instance),
              lease_acquire(std::move(acquire)),
              lease_release(std::move(release)),
              accepting(std::move(can_accept)) {}

        CoServiceBase* instance = nullptr;
        std::function<bool()> lease_acquire;
        std::function<void()> lease_release;
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
        std::uint64_t service_generation{0};
#endif
        std::function<bool()> accepting{};
    };

    struct ServiceBinding : public bbt::co::CoRuntimeOnly {
        ServiceBinding() = default;
        ServiceBinding(std::shared_ptr<const ServiceDescription> desc, ServiceTarget tgt)
            : description(std::move(desc)), target(std::move(tgt)) {}

        std::shared_ptr<const ServiceDescription> description;
        ServiceTarget target;
    };

    /**
     * @brief 创建新发布的分发表与运行状态。
     *
     * @param services 本次发布的服务绑定。
     * @param totals 与 App 其他发布共享的累计值；为空时使用本实例专有计数。
     */
    explicit InboundDispatcher(
        std::map<std::string, ServiceBinding> services,
        std::shared_ptr<Totals> totals = {});

    /**
     * @brief 读取 App 累计值及本发布仍在表内的服务统计。
     *
     * @return 分配明细失败时，服务列表为空。
     */
    DispatcherStats Stats() const noexcept;

    /**
     * 移除服务后，新查找返回 NotFound。关闭邮箱不丢弃已入队任务；
     * 已经进入处理函数的请求由服务卸载流程等待，此处不等待。
     */
    void RemoveService(const std::string& service);
    bool AddService(const std::string& service, ServiceBinding binding);
    void UpdateServiceMethods(const std::string& service_addr, std::shared_ptr<const RpcMethodTable> table);

    /**
     * 在受管协程内调用（infra 派发的 handler 上下文）。完成 envelope
     * 校验 → 上下文落地 → 执行策略分发 → 回复封包。ActorSerial 路径
     * 的 CoWaiter::WaitWithCallback 要求协程上下文；非协程调用在 actor
     * 路径返回 InvalidContext 错误而不是未定义行为。
     *
     * 执行租约：handler 执行前对服务对象取 Registry 分发租约
     *（与 hook 收口共用计数），gate 已封（对象收口中）→ Closed 拒绝，
     * 不在收口窗口内进入业务。
     */
    bbt_co_async result<bbt::infra::rpc::Response> Dispatch(
        const bbt::infra::rpc::Request& request,
        const std::function<void()>& on_dispatched = {},
        std::uint64_t local_attempt_id = 0, bool local = false);

private:
    /**
     * 在途运行记录。请求在表锁内取得 shared_ptr，跨锁持有本次发布的
     * 绑定与运行状态，因此重新发布或摘表都不会提前销毁它们。
     */
    struct PerService : public bbt::co::CoRuntimeOnly {
        explicit PerService(ServiceBinding service)
            : binding(std::move(service)), methods(binding.description->table) {}

        /**
         * 只为成功占到接纳位的请求更新在途峰值。
         */
        bool TryAdmit(std::size_t limit) noexcept;

        const ServiceBinding binding;

        /* m_services_mtx 保护当前快照的替换和读取。 */
        std::shared_ptr<const RpcMethodTable> methods;
        std::atomic_size_t inflight{0};
        std::atomic_size_t peak_inflight{0};
        RequestCounters counts;

        /*
         * 摘除后拒绝新建邮箱（mb_mtx 保护）：保证摘除后不存在「新建
         * 可接纳任务的邮箱」的窗口。已建邮箱由 RemoveService 统一 Close。
         */
        bool closed{false};
        std::mutex mb_mtx;
        std::unordered_map<std::string, ActorMailbox::SPtr> mailboxes;
    };

    /**
     * 服务级 max_inflight 接纳计数（RAII 递减；支持将释放权移交子协程）。
     */
    struct InflightGuard {
        explicit InflightGuard(std::atomic_size_t& c) : c_(&c) {}
        InflightGuard(InflightGuard&& other) noexcept : c_(std::exchange(other.c_, nullptr)) {}
        InflightGuard& operator=(InflightGuard&& other) noexcept {
            if (this != &other) {
                Reset();
                c_ = std::exchange(other.c_, nullptr);
            }
            return *this;
        }
        InflightGuard(const InflightGuard&) = delete;
        InflightGuard& operator=(const InflightGuard&) = delete;
        void Release() noexcept { c_ = nullptr; }
        void Reset() noexcept {
            if (auto* counter = std::exchange(c_, nullptr))
                counter->fetch_sub(1, std::memory_order_acq_rel);
        }
        ~InflightGuard() { Reset(); }
        std::atomic_size_t* c_;
    };

    /**
     * 只覆盖 method.invoke；调用方须持有 App 与服务计数直至退出。
     */
    struct ExecGuard : public bbt::co::CoRuntimeOnly {
        ExecGuard(Totals& totals, PerService& service) noexcept;
        ~ExecGuard() noexcept;
        ExecGuard(const ExecGuard&) = delete;
        ExecGuard& operator=(const ExecGuard&) = delete;

        RequestCounters& app_counts;
        RequestCounters& service_counts;
    };

    result<ActorMailbox::SPtr> _MailboxFor(PerService& svc, std::string_view service_name,
                                           const std::string& actor_key);

    static void _CountRequest(Totals& totals, PerService* svc,
                              std::atomic_uint64_t RequestCounters::* counter) noexcept;

    const std::shared_ptr<Totals> m_totals;

    /*
     * 分发表在构建后主要只读；RemoveService 运行期抽表项。shared_mutex：
     * Dispatch 取共享锁（锁内复制在途记录 shared_ptr，锁外持记录使用），
     * RemoveService 取独占锁抽出记录（分发与邮箱操作在锁外）。
     */
    mutable std::shared_mutex m_services_mtx;
    std::map<std::string, std::shared_ptr<PerService>> m_services;
};

}
