#include <bbt/framework/internal/InboundDispatcher.hpp>

#include <chrono>
#include <boost/scope/scope_exit.hpp>
#include <cstdint>
#include <shared_mutex>
#include <limits>
#include <new>
#include <optional>
#include <string_view>
#include <utility>
#include <unordered_set>
#include <vector>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/coroutine/sync/CoWaiter.hpp>

#include <bbt/framework/internal/OrderedIngress.hpp>
#include <bbt/framework/internal/CallOptionsAdapter.hpp>

#include <bbt/framework/internal/ErrorDomainRule.hpp>
#include <bbt/framework/internal/Registry.hpp>
#include <bbt/framework/internal/RequestScope.hpp>
#include <bbt/framework/Route.hpp>

#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
#include <bbt/framework/internal/DiagHooks.hpp>
#endif

namespace bbt::framework {

namespace {

#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
namespace diag = diagnostics::detail;
using diagnostics::RelationKind;
using diagnostics::RelationPhase;
#endif

/* 限制每个请求可携带的路由字段数量及每个字段的大小。 */
constexpr std::size_t kMaxRouteFieldCount = 16;
constexpr std::size_t kMaxRouteKeyBytes = 64;
constexpr std::size_t kMaxRouteValueBytes = 256;

constexpr std::string_view kRoutePrefix = "route.";
constexpr std::string_view kFwTraceId = "fw.trace_id";

/*
 * Request::Context().deadline 是整个在途交换的硬看门：读、排队、处理
 * 直到回包写出共用同一时刻，infra 到点即取消并切断回复路径。若
 * handler 可见期限与之同点，恰在到期时刻产出的结果必然无法送达——
 * 调用方只能看到无信息的传输断开而非真实的 TimedOut/Cancelled。
 * handler 可用预算预留一小段回包送达窗口，使到期类结果仍可经正常
 * 回复路径交付；对远大于该值的预算此预留不可感知，对不足该值的
 * 紧预算 handler 看到的是已过期 ctx，同样如实走 TimedOut 路径。
 */
constexpr std::chrono::milliseconds kReplyDeliveryReserve{20};

bool IsOrderedFwKey(std::string_view k) {
    return k == "fw.producer_id" || k == "fw.producer_epoch" ||
           k == "fw.sequence" || k == "fw.receiver_epoch";
}

bool IsUnsignedDecimal(std::string_view s) {
    if (s.empty())
        return false;
    for (char c : s)
        if (c < '0' || c > '9')
            return false;
    return true;
}

bool ParseUnsignedDecimal(std::string_view s, std::uint64_t& out) {
    if (!IsUnsignedDecimal(s))
        return false;
    std::uint64_t value = 0;
    for (char c : s) {
        const auto digit = static_cast<std::uint64_t>(c - '0');
        if (value > (std::numeric_limits<std::uint64_t>::max() - digit) / 10)
            return false;
        value = value * 10 + digit;
    }
    out = value;
    return true;
}

/**
 * 长度前缀避免分隔符碰撞；这是协议内一致性标识，不宣称密码学哈希。
 */
std::string OrderedRequestDigest(std::string_view method,
                                 std::string_view actor_key,
                                 const std::vector<std::uint8_t>& payload) {
    std::string digest;
    digest.reserve(method.size() + actor_key.size() + payload.size() + 32);
    const auto append = [&digest](const void* data, std::size_t size) {
        digest += std::to_string(size);
        digest.push_back(':');
        digest.append(static_cast<const char*>(data), size);
        digest.push_back('|');
    };
    append(method.data(), method.size());
    append(actor_key.data(), actor_key.size());
    if (!payload.empty())
        append(payload.data(), payload.size());
    else
        append("", 0);
    return digest;
}

Error ErrInvalid(std::string what) {
    return MakeError(ErrorCode::InvalidArgument, std::move(what));
}

bool LaunchLocalConcurrentTask(std::function<void()> task) noexcept {
    bool submitted = false;
    bbtco_noexcept(&submitted) [task = std::move(task)]() mutable {
        task();
    };
    return submitted;
}

}

template <class StatsType>
void InboundDispatcher::RequestCounters::ReadInto(StatsType& stats) const noexcept {
    stats.executing = executing.load(std::memory_order_relaxed);
    stats.peak_executing = peak_executing.load(std::memory_order_relaxed);
    stats.admitted_total = admitted_total.load(std::memory_order_relaxed);
    stats.started_total = started_total.load(std::memory_order_relaxed);
    stats.completed_total = completed_total.load(std::memory_order_relaxed);
    stats.error_total = error_total.load(std::memory_order_relaxed);
    stats.cancelled_total = cancelled_total.load(std::memory_order_relaxed);
    stats.timed_out_total = timed_out_total.load(std::memory_order_relaxed);
    stats.rejected_overloaded_total = rejected_overloaded_total.load(std::memory_order_relaxed);
    stats.rejected_closed_total = rejected_closed_total.load(std::memory_order_relaxed);
    stats.rejected_invalid_total = rejected_invalid_total.load(std::memory_order_relaxed);
    stats.ordered_replayed_total = ordered_replayed_total.load(std::memory_order_relaxed);
}

void InboundDispatcher::RequestCounters::StartExecution() noexcept {
    const auto current = executing.fetch_add(1, std::memory_order_relaxed) + 1;
    auto peak = peak_executing.load(std::memory_order_relaxed);
    while (peak < current &&
           !peak_executing.compare_exchange_weak(peak, current, std::memory_order_relaxed)) {
    }
    started_total.fetch_add(1, std::memory_order_relaxed);
}

InboundDispatcher::ExecGuard::ExecGuard(Totals& totals, PerService& service) noexcept
    : app_counts(totals.requests), service_counts(service.counts) {
    app_counts.StartExecution();
    service_counts.StartExecution();
}

InboundDispatcher::ExecGuard::~ExecGuard() noexcept {
    service_counts.executing.fetch_sub(1, std::memory_order_relaxed);
    app_counts.executing.fetch_sub(1, std::memory_order_relaxed);
}

DispatcherStats InboundDispatcher::Totals::Stats() const noexcept {
    DispatcherStats stats;
    stats.invalid_envelope_total = invalid_envelope_total.load(std::memory_order_relaxed);
    stats.unknown_service_total = unknown_service_total.load(std::memory_order_relaxed);
    requests.ReadInto(stats);
    return stats;
}

bool InboundDispatcher::PerService::TryAdmit(std::size_t limit) noexcept {
    auto current = inflight.load(std::memory_order_relaxed);
    while (current < limit) {
        const auto admitted = current + 1;
        if (!inflight.compare_exchange_weak(current, admitted, std::memory_order_acq_rel,
                                            std::memory_order_relaxed))
            continue;
        auto peak = peak_inflight.load(std::memory_order_relaxed);
        while (peak < admitted &&
               !peak_inflight.compare_exchange_weak(peak, admitted, std::memory_order_relaxed)) {
        }
        return true;
    }
    return false;
}

void InboundDispatcher::_CountRequest(Totals& totals, PerService* svc,
                                      std::atomic_uint64_t RequestCounters::* counter) noexcept {
    (totals.requests.*counter).fetch_add(1, std::memory_order_relaxed);
    if (svc)
        (svc->counts.*counter).fetch_add(1, std::memory_order_relaxed);
}

InboundDispatcher::InboundDispatcher(
    std::map<std::string, ServiceBinding> services, std::shared_ptr<Totals> totals)
    : m_totals(totals ? std::move(totals) : std::make_shared<Totals>()) {
    for (auto& [name, binding] : services)
        m_services.emplace(name, std::make_shared<PerService>(std::move(binding)));
}

DispatcherStats InboundDispatcher::Stats() const noexcept {
    auto stats = m_totals->Stats();
    stats.active = true;
    try {
        std::shared_lock<std::shared_mutex> services_lock(m_services_mtx);
        stats.services.reserve(m_services.size());
        for (const auto& [name, svc] : m_services) {
            auto& service = stats.services.emplace_back();
            service.service_name = name;
            service.inflight = svc->inflight.load(std::memory_order_relaxed);
            service.peak_inflight = svc->peak_inflight.load(std::memory_order_relaxed);
            svc->counts.ReadInto(service);

            /**
             * 锁序为分发表 → 服务邮箱表 → 单个邮箱；不在锁内执行任务。
             */
            std::lock_guard<std::mutex> mailboxes_lock(svc->mb_mtx);
            service.closed = svc->closed;
            service.active_mailboxes = svc->mailboxes.size();
            for (const auto& [_, mb] : svc->mailboxes) {
                const auto mailbox = mb->Stats();
                service.queued_mailbox_items += mailbox.queued;
                service.mailbox_enqueued_total += mailbox.enqueued_total;
                service.mailbox_completed_total += mailbox.completed_total;
                service.mailbox_failed_total += mailbox.failed_total;
                service.mailbox_rejected_overloaded_total += mailbox.rejected_overloaded_total;
                service.mailbox_rejected_closed_total += mailbox.rejected_closed_total;
            }
        }
    } catch (const std::bad_alloc&) {
        stats.services.clear();
    }
    return stats;
}

bool InboundDispatcher::AddService(const std::string& service, ServiceBinding binding) {
    auto entry = std::make_shared<PerService>(std::move(binding));
    std::unique_lock lock(m_services_mtx);
    return m_services.emplace(service, std::move(entry)).second;
}

void InboundDispatcher::UpdateServiceMethods(const std::string& service_addr, std::shared_ptr<const RpcMethodTable> table) {
    std::unique_lock lock(m_services_mtx);
    const auto entry = m_services.find(service_addr);
    if (entry != m_services.end())
        entry->second->methods = std::move(table);
}

void InboundDispatcher::RemoveService(const std::string& service) {
    std::shared_ptr<PerService> removed;
    {
        std::unique_lock<std::shared_mutex> lk(m_services_mtx);
        auto it = m_services.find(service);
        if (it == m_services.end())
            return;
        removed = std::move(it->second);
        m_services.erase(it);
    }

    /**
     * 移除登记后，新请求找不到该服务。已取得记录的请求仍可能来查邮箱，
     * 所以必须在创建邮箱所用的同一把锁下标记关闭。已入队的任务仍会被取出，执行前再检查服务是否允许进入。
     */
    std::lock_guard<std::mutex> lk(removed->mb_mtx);
    removed->closed = true;
    for (auto& [_, mb] : removed->mailboxes)
        mb->Close();
}

bbt_co_async result<bbt::infra::rpc::Response> InboundDispatcher::Dispatch(
    const bbt::infra::rpc::Request& request, const std::function<void()>& on_dispatched,
    [[maybe_unused]] std::uint64_t local_attempt_id, bool local) {
    using bbt::co::WaitOptions;
    using bbt::co::WaitStatus;
    using bbt::infra::rpc::Response;

    /* 调度门只覆盖同步校验和串行任务入队；业务挂起之前必须放行后续请求。 */
    bool dispatched = false;
    const auto ready = [&] {
        if (!dispatched) {
            dispatched = true;
            if (on_dispatched)
                on_dispatched();
        }
    };
    auto dispatch_guard = boost::scope::make_scope_exit(ready);
    if (IsRpcCoroutineCancelled())
        return result<Response>::err(MakeError(ErrorCode::Cancelled, "inbound request cancelled before dispatch"));
    const auto& incoming = request.Context();
    const auto reject_envelope = [&](std::string message) {
        m_totals->invalid_envelope_total.fetch_add(1, std::memory_order_relaxed);
        _CountRequest(*m_totals, nullptr, &RequestCounters::rejected_invalid_total);
        return result<Response>::err(ErrInvalid(std::move(message)));
    };

    /**
     * 1. envelope 基本字段：service/method/request_id 为分发的最小事实。
     */
    if (request.Service().empty() || request.Method().empty())
        return reject_envelope("inbound envelope missing service/method");
    if (request.RequestId().empty() &&
        (request.Reply() == bbt::infra::rpc::ReplyMode::Required || request.MessageId().empty()))
        return reject_envelope("inbound envelope missing request_id");

    /**
     * 2. metadata：route.* 之外的键一律不接受；fw.* 只收白名单。
     * custom 字段只来自 route.*，系统字段只来自 fw.*——不互相伪造。
     */
    RouteFields custom;
    std::optional<std::string> trace_id;
    std::string ordered_producer_id;
    std::string ordered_producer_epoch;
    std::string ordered_receiver_epoch;
    std::uint64_t ordered_sequence = 0;
    bool has_sequence_field = false;
    std::unordered_set<std::string> metadata_keys;
    if (request.Metadata().size() > 32)
        return reject_envelope("too many metadata entries");
    for (const auto& [k, v] : request.Metadata()) {
        if (k.empty() || k.size() > 64 || v.size() > 256 || !metadata_keys.insert(k).second)
            return reject_envelope("invalid or duplicate metadata entry");
        if (k.compare(0, kRoutePrefix.size(), kRoutePrefix) == 0) {
            const std::string name = k.substr(kRoutePrefix.size());
            if (name.empty() || name.size() > kMaxRouteKeyBytes ||
                v.size() > kMaxRouteValueBytes)
                return reject_envelope("route.* field out of bounds");
            if (custom.values.size() >= kMaxRouteFieldCount)
                return reject_envelope("too many route.* fields");
            custom.values.emplace_back(name, v);
        } else if (k == kFwTraceId) {
            trace_id = v;
        } else if (IsOrderedFwKey(k)) {
            /**
             * 受限系统字段：格式校验（有序流语义由 OrderedIngress 消费）。
             */
            if (v.empty())
                return reject_envelope("malformed " + k);
            if (k == "fw.sequence") {
                if (!IsUnsignedDecimal(v))
                    return reject_envelope("fw.sequence must be unsigned decimal");
                if (!ParseUnsignedDecimal(v, ordered_sequence))
                    return reject_envelope("fw.sequence exceeds uint64 range");
                has_sequence_field = true;
            } else if (k == "fw.producer_id") {
                ordered_producer_id = v;
            } else if (k == "fw.producer_epoch") {
                ordered_producer_epoch = v;
            } else if (k == "fw.receiver_epoch") {
                ordered_receiver_epoch = v;
            }
        } else if (k.compare(0, 6, "trace.") != 0) {
            return reject_envelope("metadata key outside framework namespaces: " + k);
        }
    }

    /**
     * 不驱动路由策略；custom 只验签不收进上下文。
     */
    (void)custom;

    /**
     * 3. 服务与方法查找；schema 不符显式失败，不等 handler 随机失败。
     * 表锁内复制在途记录 shared_ptr：摘表后记录随请求存活，锁外全部
     * 经该记录使用安装描述与邮箱表。
     */
    std::shared_ptr<PerService> svc;
    std::shared_ptr<const RpcMethodTable> methods;
    {
        std::shared_lock<std::shared_mutex> lk(m_services_mtx);
        auto svc_it = m_services.find(request.Service());
        if (svc_it == m_services.end()) {
            m_totals->unknown_service_total.fetch_add(1, std::memory_order_relaxed);
            return result<Response>::err(MakeError(ErrorCode::NotFound,
                                                   "inbound dispatch: unregistered service '" + request.Service() + "'"));
        }
        svc = svc_it->second;
        methods = svc->methods;
    }
    const auto count = [&](std::atomic_uint64_t RequestCounters::* counter) noexcept {
        _CountRequest(*m_totals, svc.get(), counter);
    };
    const auto& description = *svc->binding.description;
    const auto& target = svc->binding.target;
    if (target.accepting && !target.accepting()) {
        count(&RequestCounters::rejected_closed_total);
        return result<Response>::err(MakeError(ErrorCode::Closed, "inbound dispatch: service is not accepting requests"));
    }
    const RpcMethod* method = methods->find(request.Method());
    if (method == nullptr) {
        count(&RequestCounters::rejected_invalid_total);
        return result<Response>::err(MakeError(ErrorCode::NotFound,
                                               "inbound dispatch: unknown method '" + request.Method() +
                                                   "' on service '" + request.Service() + "'"));
    }
    if (request.RequestSchema() != method->request_schema ||
        request.ResponseSchema() != method->response_schema) {
        count(&RequestCounters::rejected_invalid_total);
        return result<Response>::err(MakeError(ErrorCode::TypeMismatch,
                                               "inbound dispatch: request schema mismatch on '" +
                                                   request.Service() + "." + request.Method() + "'"));
    }

    /**
     * 4. 服务级接纳上限：容量耗尽拒绝，不无限排队。
     */
    if (!svc->TryAdmit(description.options.MaxInflight())) {
        count(&RequestCounters::rejected_overloaded_total);
        return result<Response>::err(MakeError(ErrorCode::Overloaded,
                                               "inbound dispatch: service '" + request.Service() +
                                                   "' reached max_inflight"));
    }
    InflightGuard guard(svc->inflight);
    const auto reject_binding_error = [&](const Error& err) {
        const auto code = err.code;
        count(code == ErrorCode::Closed       ? &RequestCounters::rejected_closed_total
              : code == ErrorCode::Overloaded ? &RequestCounters::rejected_overloaded_total
                                              : &RequestCounters::rejected_invalid_total);
        return result<Response>::err(err);
    };
    const bool is_serial = method->extract_key != nullptr;
    struct LeaseGuard {
        std::function<void()> release;
        void Release() noexcept { release = nullptr; }
        ~LeaseGuard() noexcept {
            if (release)
                release();
        }
    };
    static_assert(std::is_nothrow_move_constructible_v<std::function<void()>>);
    static_assert(std::is_nothrow_move_assignable_v<std::function<void()>>);
    LeaseGuard concurrent_lease{};
    CoComponent* concurrent_component = nullptr;
    if (is_serial) {
        if (method->component_type != nullptr) {
            if (!target.instance)
                return result<Response>::err(MakeError(ErrorCode::RuntimeUnavailable, "service instance not bound"));
            std::function<void()> transient_release = target.lease_release;
            if (target.lease_acquire && !target.lease_acquire()) {
                count(&RequestCounters::rejected_closed_total);
                return result<Response>::err(MakeError(
                    ErrorCode::Closed, "inbound dispatch: service '" + request.Service() + "' is closing"));
            }
            LeaseGuard transient_lease{std::move(transient_release)};
            auto comp = target.instance->_GetComponentLookup(*method->component_type, method->role);
            if (!comp)
                return reject_binding_error(comp.error());
        }
    } else {
        if (!target.instance)
            return result<Response>::err(MakeError(ErrorCode::RuntimeUnavailable, "service instance not bound"));
        std::function<void()> release_lease_fn = target.lease_release;
        if (target.lease_acquire && !target.lease_acquire()) {
            count(&RequestCounters::rejected_closed_total);
            return result<Response>::err(MakeError(
                ErrorCode::Closed,
                "inbound dispatch: service '" + request.Service() + "' is closing"));
        }
        concurrent_lease.release = std::move(release_lease_fn);
        if (method->component_type != nullptr) {
            auto comp = target.instance->_GetComponentLookup(*method->component_type, method->role);
            if (!comp)
                return reject_binding_error(comp.error());
            concurrent_component = comp.value();
        }
    }
    count(&RequestCounters::admitted_total);

    /* 未构造出终态就抛异常时仍记一次 error；拒绝计数只在对应的框架拒绝点更新。 */
    std::optional<ErrorCode> terminal_error{ErrorCode::InternalError};
    auto terminal_guard = boost::scope::make_scope_exit([&]() noexcept {
        if (!terminal_error) {
            count(&RequestCounters::completed_total);
        } else {
            count(&RequestCounters::error_total);
            if (*terminal_error == ErrorCode::Cancelled)
                count(&RequestCounters::cancelled_total);
            else if (*terminal_error == ErrorCode::TimedOut)
                count(&RequestCounters::timed_out_total);
        }
    });
    const auto finish_error = [&](Error error) {
        if (auto valid = ValidateErrorAtBoundary(error); !valid)
            error = std::move(valid.error());
        auto response = result<Response>::err(std::move(error));
        terminal_error = response.error().code;
        return response;
    };
    const auto finish_success = [&](std::vector<std::uint8_t> payload) {
        auto reply = Response::FromRequest(request);
        reply.SetPayload(std::move(payload));
        auto response = result<Response>::ok(std::move(reply));
        terminal_error.reset();
        return response;
    };
    const auto count_mailbox_rejection = [&](ErrorCode code) noexcept {
        if (code == ErrorCode::Overloaded)
            count(&RequestCounters::rejected_overloaded_total);
        else if (code == ErrorCode::Closed)
            count(&RequestCounters::rejected_closed_total);
        else if (code == ErrorCode::InvalidArgument)
            count(&RequestCounters::rejected_invalid_total);
    };

    /**
     * 5. 请求上下文：字段只取已验证来源（infra 换算的 deadline、已验证
     * peer_principal、envelope 顶层 request_id、fw.trace_id）。
     */
    auto ctx = std::make_shared<RequestContext>();
    ctx->request_id = request.RequestId().empty() ? request.MessageId() : request.RequestId();
    ctx->deadline = incoming.deadline;
    if (!local && ctx->deadline > bbt::co::Deadline::min() + kReplyDeliveryReserve)
        ctx->deadline -= kReplyDeliveryReserve;
    ctx->peer_principal = incoming.peer_principal;
    ctx->trace_id = std::move(trace_id);

    /**
     * 入站「已过期不进 handler」在共享入口统一拒绝，串行与
     * Concurrent 两条策略一致——不再进入等待/内联执行，也不扩大 actor
     * 路径职责。此处尚未做有序流接纳（Admit），故过期的请求不产生
     * ordered 终态副作用；0 预算已在 wire 解码期拒绝，本门承载「可解码
     * 但 handler 可见期限已过」。
     */
    if (ctx->deadline <= std::chrono::steady_clock::now())
        return finish_error(MakeError(ErrorCode::TimedOut,
                                      "inbound request budget already expired before handler entry"));

#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
    diag::RelationToken relation;
    std::uint64_t dispatch_co_id{0};
    const auto begin_relation = [&](RelationPhase phase, std::string_view actor_key, std::uint64_t* start_ns = nullptr) noexcept {
        const auto diag_gen = diag::ActiveGeneration();
        if (diag_gen == 0)
            return;
        dispatch_co_id = bbt::co::GetLocalCoroutineId();
        relation = diag::RecordRelationBegin(diag_gen, RelationKind::InboundDispatch, phase,
                                             request.Service(), target.service_generation,
                                             {}, 0, 0, 0, dispatch_co_id, 0, ctx->request_id, actor_key, 0,
                                             start_ns, local_attempt_id);
    };
    const auto end_relation = [&]() noexcept {
        if (relation.valid())
            diag::RecordRelationEnd(relation, RelationPhase::Completed);
        relation = {};
    };
    auto complete_relation = boost::scope::make_scope_exit(end_relation);
#endif

    std::vector<std::uint8_t> reply_payload;

    /**
     * 串行键取自解码后的请求，不信任 metadata 中的值。
     */
    if (method->extract_key != nullptr) {
        auto key = method->extract_key(request.Payload());
        if (!key) {
            count(&RequestCounters::rejected_invalid_total);
            return finish_error(std::move(key.error()));
        }
        ctx->actor_key = key.value();

        std::shared_ptr<OrderedIngress> ordered_ingress;
        std::optional<OrderedIngress::Admission> ordered_admission;
        if (description.options.OrderedIngress().enabled) {
            ordered_ingress = description.ordered_ingress;
            if (!ordered_ingress)
                return finish_error(MakeError(
                    ErrorCode::RuntimeUnavailable,
                    "ordered ingress is not bound for service '" +
                        request.Service() + "'"));

            OrderedIngressRequest ordered_request;
            ordered_request.method = request.Method();
            ordered_request.actor_key = key.value();
            ordered_request.peer_principal = incoming.peer_principal;
            ordered_request.has_ordered_stamp = has_sequence_field;
            ordered_request.producer_id = ordered_producer_id;
            ordered_request.producer_epoch = ordered_producer_epoch;
            ordered_request.receiver_epoch = ordered_receiver_epoch;
            ordered_request.sequence = ordered_sequence;
            ordered_request.request_id = request.RequestId();
            ordered_request.request_digest = OrderedRequestDigest(
                request.Method(), key.value(), request.Payload());

            auto admitted = ordered_ingress->Admit(ordered_request);
            if (!admitted)
                return finish_error(std::move(admitted.error()));
            if (admitted.value().kind == OrderedIngress::DecisionKind::Replay) {
                count(&RequestCounters::ordered_replayed_total);
                const auto& replay = admitted.value().replay;
                if (!replay.is_ok)
                    return finish_error(replay.error);
                return finish_success({replay.payload.begin(), replay.payload.end()});
            }
            ordered_admission = std::move(admitted.value());
        }

        auto finish_ordered_error = [&](Error error)
            -> result<Response> {
            if (!ordered_admission)
                return finish_error(std::move(error));
            OrderedTerminalReply terminal;
            terminal.is_ok = false;
            terminal.error = error;
            auto completed = ordered_ingress->Complete(
                *ordered_admission, std::move(terminal));
            if (!completed)
                return finish_error(std::move(completed.error()));
            return finish_error(std::move(error));
        };

        CoServiceBase* instance = target.instance;
        if (!instance)
            return finish_ordered_error(MakeError(
                ErrorCode::RuntimeUnavailable,
                "service instance not bound"));
        auto mailbox = _MailboxFor(*svc, request.Service(), key.value());
        if (!mailbox) {
            count_mailbox_rejection(mailbox.error().code);
            return finish_ordered_error(std::move(mailbox.error()));
        }
        auto mb = std::move(mailbox.value());

        /**
         * 每请求一个 CoWaiter：登记成功后（on_registered 内）再
         * TryEnqueue——早到/入队失败不丢通知。业务结果或入队失败经 slot
         * 回传；handler 完成即 Notify（登记后同步 Notify 走 PENDING 早到
         * 路径），入队失败则记入 slot 并 Notify 自唤醒。
         */
        struct Slot : public bbt::co::CoRuntimeOnly {
            Slot(std::shared_ptr<PerService> owner, InflightGuard admission)
                : service(std::move(owner)), inflight(std::move(admission)) {}
            std::shared_ptr<PerService> service;
            InflightGuard inflight;
            result<std::vector<std::uint8_t>> r =
                result<std::vector<std::uint8_t>>::err(MakeError(
                    ErrorCode::InternalError, "serial task produced no result"));
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS

            /* 发布前写入，此后只读。 */
            diag::RelationToken diag_token;

            /* 串行化阶段转换与对应的诊断写入。 */
            std::mutex diag_mtx;
            std::uint64_t exec_co_id{0};
            bool diag_executing{false};
            bool diag_dispatch_exited{false};
            bool diag_completed{false};

            void StartDiagnosticExecution(std::uint64_t enqueued_ns) noexcept {
                if (!diag_token.valid())
                    return;
                std::lock_guard<std::mutex> lock(diag_mtx);
                diag_executing = true;
                exec_co_id = bbt::co::GetLocalCoroutineId();
                const auto phase = diag_dispatch_exited ? RelationPhase::DispatchExitedExecuting : RelationPhase::Executing;
                diag::RecordRelationUpdate(diag_token, phase, exec_co_id, enqueued_ns, 0, diag_dispatch_exited);
            }

            void MarkDiagnosticDispatchExit() noexcept {
                if (!diag_token.valid())
                    return;
                std::lock_guard<std::mutex> lock(diag_mtx);
                if (diag_completed)
                    return;
                diag_dispatch_exited = true;
                const auto phase = diag_executing ? RelationPhase::DispatchExitedExecuting : RelationPhase::Queued;
                diag::RecordRelationUpdate(diag_token, phase, exec_co_id, 0, 0, true);
            }

            void CompleteDiagnostic() noexcept {
                if (!diag_token.valid())
                    return;
                std::lock_guard<std::mutex> lock(diag_mtx);
                diag::RecordRelationEnd(diag_token, RelationPhase::Completed);
                diag_completed = true;
            }
#endif
        };

        /* 超时只结束等待；未出队或仍在执行的任务继续占用接纳位。 */
        auto slot = std::make_shared<Slot>(svc, std::move(guard));
        bbt::co::sync::CoWaiter::SPtr waiter;
        try {
            waiter = bbt::co::sync::CoWaiter::Create();
        } catch (...) {
            return finish_ordered_error(MakeError(
                ErrorCode::RuntimeUnavailable,
                "co waiter unavailable"));
        }
        WaitOptions wo;
        wo.deadline = ctx->deadline;

        /**
         * 邮箱任务可能比 Dispatch 活得更久：持有原发布的服务记录与 App 计数，
         * 直到任务被 drain 取出并执行完毕。实例裸指针只在取得 Registry 租约后解引用。
         */
        const WaitStatus st = waiter->WaitWithCallback(wo, [&]() -> bool {
            const auto lease_acquire = target.lease_acquire;
            const auto lease_release = target.lease_release;
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
            std::uint64_t enqueued_ns{0};
            begin_relation(RelationPhase::Queued, key.value(), &enqueued_ns);
            slot->diag_token = relation;
#endif
            auto enq = mb->TryEnqueue(
                [ctx, methods, method, instance, slot, waiter,
                 lease_acquire, lease_release, totals = m_totals,
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
                 service_name = request.Service(), service_gen = target.service_generation,
                 local_attempt_id, enqueued_ns,
#endif
                 payload = request.Payload()]() mutable {
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
                    auto complete = boost::scope::make_scope_exit([&]() noexcept {
                        slot->CompleteDiagnostic();
                    });
#endif
                    const auto& service = slot->service;
                    const auto notify = [&] {
                        slot->inflight.Reset();
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
                        slot->CompleteDiagnostic();
                        complete.set_active(false);
#endif
                        waiter->Notify();
                    };
                    if (lease_acquire && !lease_acquire()) {
                        _CountRequest(*totals, service.get(), &RequestCounters::rejected_closed_total);
                        slot->r = result<std::vector<std::uint8_t>>::err(
                            MakeError(ErrorCode::Closed,
                                      "serial handler refused: service closing"));
                        notify();
                        return;
                    }
                    struct LeaseGuard {
                        const std::function<void()>& release;
                        ~LeaseGuard() {
                            if (release)
                                release();
                        }
                    } lease_guard{lease_release};

                    /* 自等待识别登记在实际执行的邮箱 drain 协程上。 */
                    std::optional<detail::Registry::InboundExecutionGuard> inbound_guard;
                    try {
                        inbound_guard.emplace(
                            detail::Registry::FromObjectHandle(instance->Handle()));
                    } catch (const std::exception& e) {
                        slot->r = result<std::vector<std::uint8_t>>::err(
                            MakeError(ErrorCode::InternalError,
                                      std::string("inbound execution registration failed: ") + e.what()));
                        notify();
                        return;
                    } catch (...) {
                        slot->r = result<std::vector<std::uint8_t>>::err(
                            MakeError(ErrorCode::InternalError,
                                      "inbound execution registration failed"));
                        notify();
                        return;
                    }
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
                    RequestScope scope(ctx, RequestScopeDiagMeta{service_name, service_gen, local_attempt_id});
#else
                    RequestScope scope(ctx);
#endif
                    try {
                        slot->r = [&]() -> result<std::vector<std::uint8_t>> {
                            ExecGuard executing(*totals, *service);
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
                            slot->StartDiagnosticExecution(enqueued_ns);
#endif
                            if (method->component_type != nullptr) {
                                auto comp = instance->_GetComponentLookup(*method->component_type, method->role);
                                if (!comp)
                                    return result<std::vector<std::uint8_t>>::err(std::move(comp.error()));
                                return method->invoke_component(*comp.value(), payload);
                            }
                            return method->invoke(*instance, payload);
                        }();
                    } catch (const std::exception& e) {
                        slot->r = result<std::vector<std::uint8_t>>::err(
                            MakeError(ErrorCode::InternalError,
                                      std::string("serial handler failed: ") + e.what()));
                    } catch (...) {
                        slot->r = result<std::vector<std::uint8_t>>::err(
                            MakeError(ErrorCode::InternalError, "serial handler failed"));
                    }
                    notify();
                });
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS

            /**
             * 入队后由邮箱任务结束关系，即使派发已停止等待。
             */
            if (enq) {
                complete_relation.set_active(false);
            } else {
                end_relation();
                slot->diag_token = {};
            }
#endif
            if (!enq) {
                count_mailbox_rejection(enq.error().code);
                slot->r = result<std::vector<std::uint8_t>>::err(
                    std::move(enq.error()));
                waiter->Notify();
            }
            ready();
            return true;
        });
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
        if (st != WaitStatus::Completed)
            slot->MarkDiagnosticDispatchExit();
#endif
        switch (st) {
        case WaitStatus::Completed:
            break;
        case WaitStatus::TimedOut:
            return finish_ordered_error(MakeError(ErrorCode::TimedOut,
                                                  "serial handler did not finish within request budget"));
        case WaitStatus::Cancelled:
            return finish_ordered_error(MakeError(ErrorCode::Cancelled,
                                                  "inbound request cancelled while queued/running"));
        case WaitStatus::RuntimeUnavailable:
            return finish_ordered_error(MakeError(
                ErrorCode::RuntimeUnavailable,
                "runtime unavailable while waiting for serial result"));
        case WaitStatus::InvalidContext:

            /**
             * 非协程派发调用：不做等待、未入队，如实返回而非未定义行为。
             */
            return finish_ordered_error(MakeError(
                ErrorCode::RuntimeUnavailable,
                "inbound dispatch requires a coroutine context"));
        case WaitStatus::AlreadyWaiting:
        default:

            /**
             * AlreadyWaiting 等在派发约定内不应出现，不静默吞掉。
             */
            return finish_ordered_error(MakeError(
                ErrorCode::InternalError,
                "unexpected wait status " +
                    std::to_string(static_cast<int>(st))));
        }
        if (!slot->r)
            return finish_ordered_error(std::move(slot->r.error()));
        reply_payload = std::move(slot->r.value());
        if (ordered_admission) {
            OrderedTerminalReply terminal;
            terminal.is_ok = true;
            terminal.payload.assign(reply_payload.begin(), reply_payload.end());
            auto completed = ordered_ingress->Complete(
                *ordered_admission, std::move(terminal));
            if (!completed)
                return finish_error(std::move(completed.error()));
        }
    } else {
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
        begin_relation(RelationPhase::Active, {});
#endif
        auto* instance = target.instance;
        auto& lease_guard = concurrent_lease;

        if (IsRpcCoroutineCancelled())
            return finish_error(MakeError(ErrorCode::Cancelled, "inbound request cancelled before handler entry"));
        if (ctx->deadline <= std::chrono::steady_clock::now())
            return finish_error(MakeError(ErrorCode::TimedOut, "inbound request budget expired before handler entry"));

        if (local) {
            struct LocalSlot {
                enum class EntryState : std::uint8_t {
                    Pending = 0,
                    Entered = 1,
                    Aborted = 2,
                };

                std::mutex mtx;
                bool done{false};
                std::atomic<EntryState> entry_state{EntryState::Pending};
                std::atomic_bool owns_resources{false};
                std::function<void()> release_lease;
                std::function<void()> release_inflight;
                result<std::vector<std::uint8_t>> r =
                    result<std::vector<std::uint8_t>>::err(MakeError(
                        ErrorCode::InternalError, "local concurrent handler produced no result"));
                bbt::co::sync::CoWaiter::SPtr waiter;
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
                diag::RelationToken diag_token;
                std::uint64_t exec_co_id{0};
                bool diag_executing{false};
                bool diag_dispatch_exited{false};
                bool diag_completed{false};

                void StartDiagnosticExecution() noexcept {
                    if (!diag_token.valid())
                        return;
                    std::lock_guard<std::mutex> lock(mtx);
                    diag_executing = true;
                    exec_co_id = bbt::co::GetLocalCoroutineId();
                    const auto phase = diag_dispatch_exited ? RelationPhase::DispatchExitedExecuting : RelationPhase::Executing;
                    diag::RecordRelationUpdate(diag_token, phase, exec_co_id, 0, 0, diag_dispatch_exited);
                }

                void MarkDiagnosticDispatchExit() noexcept {
                    if (!diag_token.valid())
                        return;
                    std::lock_guard<std::mutex> lock(mtx);
                    if (diag_completed)
                        return;
                    diag_dispatch_exited = true;
                    const auto phase = diag_executing ? RelationPhase::DispatchExitedExecuting : RelationPhase::Active;
                    diag::RecordRelationUpdate(diag_token, phase, exec_co_id, 0, 0, true);
                }

                void CompleteDiagnostic() noexcept {
                    if (!diag_token.valid())
                        return;
                    std::lock_guard<std::mutex> lock(mtx);
                    if (diag_completed)
                        return;
                    diag::RecordRelationEnd(diag_token, RelationPhase::Completed);
                    diag_completed = true;
                }
#endif
                void Publish(result<std::vector<std::uint8_t>> outcome) noexcept {
                    bbt::co::sync::CoWaiter::SPtr to_notify;
                    {
                        std::lock_guard<std::mutex> lock(mtx);
                        if (done)
                            return;
                        r = std::move(outcome);
                        done = true;
                        to_notify = waiter;
                    }
                    if (to_notify)
                        to_notify->Notify();
                }

                void ReleaseResources() noexcept {
                    if (!owns_resources.exchange(false, std::memory_order_acq_rel))
                        return;
                    auto lease = std::move(release_lease);
                    auto inflight = std::move(release_inflight);
                    if (lease) {
                        lease();
                        lease = nullptr;
                    }
                    if (inflight) {
                        inflight();
                        inflight = nullptr;
                    }
                }

                void AbandonIfUnfinished() noexcept {
                    bool unfinished = false;
                    {
                        std::lock_guard<std::mutex> lock(mtx);
                        unfinished = !done;
                    }
                    if (unfinished) {
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
                        CompleteDiagnostic();
#endif
                        Publish(result<std::vector<std::uint8_t>>::err(MakeError(
                            ErrorCode::RuntimeUnavailable,
                            "inbound dispatch: local handler task dropped before completion")));
                    }
                    ReleaseResources();
                }
            };

            struct LocalTaskOwnership {
                explicit LocalTaskOwnership(std::shared_ptr<LocalSlot> s) noexcept
                    : slot(std::move(s)) {}
                LocalTaskOwnership(const LocalTaskOwnership&) = delete;
                LocalTaskOwnership& operator=(const LocalTaskOwnership&) = delete;
                ~LocalTaskOwnership() noexcept {
                    if (slot)
                        slot->AbandonIfUnfinished();
                }
                std::shared_ptr<LocalSlot> slot;
            };

            auto slot = std::make_shared<LocalSlot>();
            std::shared_ptr<LocalTaskOwnership> ownership;
            std::function<void()> release_inflight;
            std::function<void()> task_fn;
            try {
                slot->waiter = bbt::co::sync::CoWaiter::Create();
                ownership = std::make_shared<LocalTaskOwnership>(slot);
                release_inflight = [service = svc]() noexcept {
                    service->inflight.fetch_sub(1, std::memory_order_acq_rel);
                };
                auto payload = request.Payload();
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
                const auto service_name = request.Service();
                const auto service_gen = target.service_generation;
#endif
                task_fn = [ctx, methods, method, bound_component = concurrent_component, instance, slot,
                           ownership = std::move(ownership), totals = m_totals,
                           service = svc,
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
                           service_name, service_gen, local_attempt_id,
#endif
                           payload = std::move(payload)]() mutable {
                    auto release_resources = boost::scope::make_scope_exit([&]() noexcept {
                        slot->ReleaseResources();
                    });
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
                    auto complete = boost::scope::make_scope_exit([&]() noexcept {
                        slot->CompleteDiagnostic();
                    });
#endif
                    const auto finish_task = [&](result<std::vector<std::uint8_t>> outcome) noexcept {
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
                        slot->CompleteDiagnostic();
                        complete.set_active(false);
#endif
                        slot->Publish(std::move(outcome));
                    };

                    /**
                     * 调度延迟导致子协程启动时已过期或调用方已放弃时，不得再进入业务方法。
                     */
                    if (slot->entry_state.load(std::memory_order_acquire) == LocalSlot::EntryState::Aborted) {
                        finish_task(result<std::vector<std::uint8_t>>::err(MakeError(
                            ErrorCode::Cancelled,
                            "local request abandoned before handler entry")));
                        return;
                    }
                    if (ctx->deadline <= std::chrono::steady_clock::now()) {
                        auto expected = LocalSlot::EntryState::Pending;
                        (void)slot->entry_state.compare_exchange_strong(
                            expected, LocalSlot::EntryState::Aborted, std::memory_order_acq_rel);
                        finish_task(result<std::vector<std::uint8_t>>::err(MakeError(
                            ErrorCode::TimedOut,
                            "inbound request budget expired before handler entry")));
                        return;
                    }

                    std::optional<detail::Registry::InboundExecutionGuard> inbound_guard;
                    try {
                        inbound_guard.emplace(
                            detail::Registry::FromObjectHandle(instance->Handle()));
                    } catch (const std::exception& e) {
                        finish_task(result<std::vector<std::uint8_t>>::err(MakeError(
                            ErrorCode::InternalError,
                            std::string("inbound execution registration failed: ") + e.what())));
                        return;
                    } catch (...) {
                        finish_task(result<std::vector<std::uint8_t>>::err(MakeError(
                            ErrorCode::InternalError,
                            "inbound execution registration failed")));
                        return;
                    }
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
                    RequestScope scope(ctx, RequestScopeDiagMeta{service_name, service_gen, local_attempt_id});
#else
                    RequestScope scope(ctx);
#endif
                    if (ctx->deadline <= std::chrono::steady_clock::now()) {
                        auto expected = LocalSlot::EntryState::Pending;
                        (void)slot->entry_state.compare_exchange_strong(
                            expected, LocalSlot::EntryState::Aborted, std::memory_order_acq_rel);
                        finish_task(result<std::vector<std::uint8_t>>::err(MakeError(
                            ErrorCode::TimedOut,
                            "inbound request budget expired before handler entry")));
                        return;
                    }
                    auto expected = LocalSlot::EntryState::Pending;
                    if (!slot->entry_state.compare_exchange_strong(
                            expected, LocalSlot::EntryState::Entered, std::memory_order_acq_rel)) {
                        finish_task(result<std::vector<std::uint8_t>>::err(MakeError(
                            ErrorCode::Cancelled,
                            "local request abandoned before handler entry")));
                        return;
                    }
                    auto outcome = [&] {
                        ExecGuard executing(*totals, *service);
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
                        slot->StartDiagnosticExecution();
#endif
                        return method->component_type != nullptr
                                   ? method->invoke_component(*bound_component, payload)
                                   : method->invoke(*instance, payload);
                    }();
                    finish_task(std::move(outcome));
                };
            } catch (...) {
                return finish_error(MakeError(
                    ErrorCode::RuntimeUnavailable,
                    "inbound dispatch: local handler task setup failed"));
            }

            /**
             * 所有可能抛出的分配已在上方完成；此处仅做 noexcept 移动转交，
             * 确保无论提交失败、未执行即被调度器销毁还是正常退出都只归还一次。
             */
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
            slot->diag_token = relation;
            complete_relation.set_active(false);
#endif
            slot->release_lease = std::move(lease_guard.release);
            slot->release_inflight = std::move(release_inflight);
            slot->owns_resources.store(true, std::memory_order_release);
            lease_guard.Release();
            guard.Release();

            const bool submitted = LaunchLocalConcurrentTask(std::move(task_fn));
            if (!submitted) {
                slot->ReleaseResources();
                return finish_error(MakeError(
                    ErrorCode::RuntimeUnavailable,
                    "inbound dispatch: coroutine scheduler unavailable for local handler"));
            }

            ready();

            WaitOptions wo;
            wo.deadline = ctx->deadline;
            const WaitStatus st = bbt_co_await slot->waiter->WaitWithCallback(wo, [slot]() -> bool {
                bool done = false;
                {
                    std::lock_guard<std::mutex> lock(slot->mtx);
                    done = slot->done;
                }
                if (done)
                    slot->waiter->Notify();
                return true;
            });
            if (st != WaitStatus::Completed) {
                auto expected = LocalSlot::EntryState::Pending;
                (void)slot->entry_state.compare_exchange_strong(
                    expected, LocalSlot::EntryState::Aborted, std::memory_order_acq_rel);
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
                slot->MarkDiagnosticDispatchExit();
#endif
                switch (st) {
                case WaitStatus::TimedOut:
                    return finish_error(MakeError(
                        ErrorCode::TimedOut,
                        "local handler exceeded request budget"));
                case WaitStatus::Cancelled:
                    return finish_error(MakeError(
                        ErrorCode::Cancelled,
                        "local request cancelled during handler execution"));
                case WaitStatus::RuntimeUnavailable:
                    return finish_error(MakeError(
                        ErrorCode::RuntimeUnavailable,
                        "runtime unavailable while waiting local handler"));
                case WaitStatus::InvalidContext:
                    return finish_error(MakeError(
                        ErrorCode::RuntimeUnavailable,
                        "inbound dispatch requires a coroutine context"));
                case WaitStatus::AlreadyWaiting:
                default:
                    return finish_error(MakeError(
                        ErrorCode::InternalError,
                        "unexpected wait status " +
                            std::to_string(static_cast<int>(st))));
                }
            }
            if (IsRpcCoroutineCancelled())
                return finish_error(MakeError(ErrorCode::Cancelled, "local request cancelled during handler execution"));
            if (ctx->deadline <= std::chrono::steady_clock::now())
                return finish_error(MakeError(ErrorCode::TimedOut, "local handler exceeded request budget"));
            result<std::vector<std::uint8_t>> outcome = result<std::vector<std::uint8_t>>::err(
                MakeError(ErrorCode::InternalError, "local concurrent handler produced no result"));
            {
                std::lock_guard<std::mutex> lock(slot->mtx);
                outcome = std::move(slot->r);
            }
            if (!outcome)
                return finish_error(std::move(outcome.error()));
            reply_payload = std::move(outcome.value());
        } else {
            std::optional<detail::Registry::InboundExecutionGuard> inbound_guard;
            try {
                inbound_guard.emplace(
                    detail::Registry::FromObjectHandle(instance->Handle()));
            } catch (const std::exception& e) {
                return finish_error(MakeError(
                    ErrorCode::InternalError,
                    std::string("inbound execution registration failed: ") + e.what()));
            } catch (...) {
                return finish_error(MakeError(
                    ErrorCode::InternalError,
                    "inbound execution registration failed"));
            }
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
            RequestScope scope(ctx, RequestScopeDiagMeta{request.Service(), target.service_generation, local_attempt_id});
#else
            RequestScope scope(ctx);
#endif
            ready();
            auto r = [&] {
                ExecGuard executing(*m_totals, *svc);
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
                if (relation.valid())
                    diag::RecordRelationUpdate(relation, RelationPhase::Executing, dispatch_co_id, 0, 0, false);
#endif
                return method->component_type != nullptr
                           ? method->invoke_component(*concurrent_component, request.Payload())
                           : method->invoke(*instance, request.Payload());
            }();
            if (!r)
                return finish_error(std::move(r.error()));
            reply_payload = std::move(r.value());
        }
    }

    /**
     * 两个 schema 已与方法表对齐，成功回复复制请求的五个关联字段。
     */
    return finish_success(std::move(reply_payload));
}

result<ActorMailbox::SPtr> InboundDispatcher::_MailboxFor(
    PerService& svc, [[maybe_unused]] std::string_view service_name, const std::string& actor_key) {
    std::lock_guard<std::mutex> lk(svc.mb_mtx);

    /**
     * 摘除后拒绝新建：closed 由 RemoveService 在同一锁内置位，二者互斥，
     * 已闭服务不再产生可接纳任务的邮箱（原请求仍可用已建邮箱收尾）。
     */
    if (svc.closed)
        return result<ActorMailbox::SPtr>::err(MakeError(
            ErrorCode::Closed,
            "inbound dispatch: service removed, serial key refused"));
    auto it = svc.mailboxes.find(actor_key);
    if (it != svc.mailboxes.end())
        return result<ActorMailbox::SPtr>::ok(it->second);

    /**
     * 串行 key 数封顶（ServiceOptions::MaxSerialKeys）：超过即拒绝新 key，
     * 不静默扩容；已建立的 key 继续服务。
     */
    const auto& options = svc.binding.description->options;
    if (options.MaxSerialKeys() != 0 &&
        svc.mailboxes.size() >= options.MaxSerialKeys())
        return result<ActorMailbox::SPtr>::err(MakeError(
            ErrorCode::Overloaded,
            "inbound dispatch: reached max serial keys"));
    auto mb = ActorMailbox::Create(options.SerialQueueCapacity());
#ifdef BBT_FRAMEWORK_ENABLE_DIAGNOSTICS
    mb->SetDiagnosticIdentity(service_name, svc.binding.target.service_generation, actor_key);
#endif
    svc.mailboxes.emplace(actor_key, mb);
    return result<ActorMailbox::SPtr>::ok(std::move(mb));
}

}
