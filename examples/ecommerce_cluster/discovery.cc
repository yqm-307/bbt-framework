/**
 * Consul 发现组件实现（应用侧组装）。
 *
 * 阻塞查询循环的规则（与 docs/architecture §5.2 的 revision/epoch 语义一致）：
 * - 首轮 index=0 取一次完整快照；
 * - 之后带上一轮的 X-Consul-Index 走阻塞查询（wait 由 adapter 附加）；
 * - 返回 index 小于上一轮 → 视为 agent epoch 重置，下一轮退回 index=0 重取
 * 完整权威快照，不跨 epoch 比较；
 * - 返回 index=0 → 下一轮用 1，避免 busy loop；
 * - 相同 index 也可能带回不同视图：始终比较 endpoint 集合，只有真的变了才
 * 记 changed=1；
 * - 每次成功查询都 Replace（刷新新鲜度），查询失败什么都不发布、也不刷新。
 */

#include "discovery.hpp"

#include <algorithm>
#include <cstdio>
#include <deque>
#include <mutex>
#include <optional>
#include <system_error>
#include <utility>

#include <boost/scope/scope_exit.hpp>
#include <bbt/coroutine/coroutine.hpp>
#include <bbt/coroutine/syntax/SyntaxMacro.hpp>
#include <bbt/infra/consul/Client.hpp>
#include <bbt/infra/http/Client.hpp>
#include <bbt/infra/net/TcpClient.hpp>

namespace ecommerce {

namespace {

using bbt::infra::Error;
using bbt::infra::ErrorCode;
using bbt::infra::MakeError;
using bbt::infra::result;

/**
 * 观测行：由 Python 驱动器与人工读同一份文本证据。
 */
void Journal(const std::string& line) {
    std::printf("%s\n", line.c_str());
    std::fflush(stdout);
}

std::string EndpointOf(const bbt::infra::consul::Instance& instance) {
    return instance.address + ":" + std::to_string(instance.port);
}

bbt::infra::http::ClientOptions HttpOptions() {
    bbt::infra::http::ClientOptions options;
    options.limits.max_connections = 8;
    options.limits.max_keepalive_connections = 4;
    options.SetTimeout(std::chrono::milliseconds{5000});
    return options;
}

bbt::infra::consul::Options ConsulOptions(
    const ConsulDiscoveryComponent::Options& options) {
    bbt::infra::consul::Options consul_options;
    consul_options.agent_url = options.agent_url;
    consul_options.request_timeout = options.request_timeout;
    consul_options.query_wait = options.query_wait;
    return consul_options;
}

/**
 * 把协程等待状态翻译成稳定错误码，避免调用方把非 Completed 状态当成空结果。
 */
bbt::infra::Error WaitError(bbt::coroutine::WaitStatus status, const char* what) {
    switch (status) {
    case bbt::coroutine::WaitStatus::TimedOut:
        return MakeError(ErrorCode::TimedOut, std::string(what) + ": wait timed out");
    case bbt::coroutine::WaitStatus::Cancelled:
        return MakeError(ErrorCode::Cancelled, std::string(what) + ": wait cancelled");
    case bbt::coroutine::WaitStatus::InvalidContext:
        return MakeError(ErrorCode::InvalidContext,
                         std::string(what) + ": requires coroutine context");
    case bbt::coroutine::WaitStatus::AlreadyWaiting:
        return MakeError(ErrorCode::Overloaded,
                         std::string(what) + ": wait slot already occupied");
    case bbt::coroutine::WaitStatus::RuntimeUnavailable:
        return MakeError(ErrorCode::RuntimeUnavailable,
                         std::string(what) + ": wait runtime unavailable");
    case bbt::coroutine::WaitStatus::Completed:
        break;
    }
    return MakeError(ErrorCode::InternalError,
                     std::string(what) + ": unknown wait status");
}

} // namespace

ConsulDiscoveryComponent::ConsulDiscoveryComponent(
    Options options, std::shared_ptr<bbt::framework::DynamicRouteTable> table,
    std::shared_ptr<bbt::infra::net::Engine> engine)
    : m_options(std::move(options)),
      m_table(std::move(table)),
      m_engine(std::move(engine)) {
    m_watches.resize(m_options.watch_services.size());
    for (std::size_t i = 0; i < m_options.watch_services.size(); ++i)
        m_watches[i].service = m_options.watch_services[i];
}

ConsulDiscoveryComponent::~ConsulDiscoveryComponent() noexcept {
    m_stop.store(true, std::memory_order_release);
}

result<std::shared_ptr<ConsulDiscoveryComponent>> ConsulDiscoveryComponent::Create(
    Options options, std::shared_ptr<bbt::framework::DynamicRouteTable> table,
    std::shared_ptr<bbt::infra::net::Engine> engine) {
    if (!table)
        return result<std::shared_ptr<ConsulDiscoveryComponent>>::err(MakeError(
            ErrorCode::InvalidArgument,
            "consul discovery: route table must not be null"));
    if (!engine)
        return result<std::shared_ptr<ConsulDiscoveryComponent>>::err(MakeError(
            ErrorCode::InvalidArgument,
            "consul discovery: engine must not be null"));
    if (options.agent_url.empty())
        return result<std::shared_ptr<ConsulDiscoveryComponent>>::err(MakeError(
            ErrorCode::InvalidArgument, "consul discovery: agent_url is empty"));
    for (const auto& service : options.watch_services) {
        if (service.empty())
            return result<std::shared_ptr<ConsulDiscoveryComponent>>::err(
                MakeError(ErrorCode::InvalidArgument,
                          "consul discovery: empty watch service name"));
    }
    /**
     * adapter 的阻塞查询读档要容纳 wait，wait 必须严格小于总期限，否则阻塞
     * 返回会被总 deadline 打断。
     */
    if (options.query_wait >= options.request_timeout)
        return result<std::shared_ptr<ConsulDiscoveryComponent>>::err(MakeError(
            ErrorCode::InvalidArgument,
            "consul discovery: query_wait must be smaller than request_timeout"));

    auto self = std::shared_ptr<ConsulDiscoveryComponent>(
        new ConsulDiscoveryComponent(std::move(options), std::move(table),
                                     std::move(engine)));
    return result<std::shared_ptr<ConsulDiscoveryComponent>>::ok(std::move(self));
}

result<void> ConsulDiscoveryComponent::_EnqueueRequest(
    const std::shared_ptr<Request>& request) {
    {
        std::lock_guard<std::mutex> lk(m_mtx);
        if (m_closed.load(std::memory_order_acquire))
            return result<void>::err(
                MakeError(ErrorCode::Closed, "consul discovery: component closed"));
        if (!m_owner_ready || m_owner_done)
            return result<void>::err(MakeError(
                ErrorCode::RuntimeUnavailable,
                "consul discovery: client owner is not running"));
        m_requests.push_back(request);
    }
    m_owner_wake.Notify();
    return result<void>::ok();
}

bbt_co_async result<void> ConsulDiscoveryComponent::_AwaitVoidRequest(
    const std::shared_ptr<Request>& request) {
    const auto status = bbt_co_await request->waiter->WaitWithCallback({}, [request] {
        bool done = false;
        {
            std::lock_guard<std::mutex> lk(request->mtx);
            done = request->done;
        }
        if (done)
            request->waiter->Notify();
        return true;
    });
    if (status != bbt::coroutine::WaitStatus::Completed)
        return result<void>::err(
            WaitError(status, "consul discovery: request wait failed"));
    std::lock_guard<std::mutex> lk(request->mtx);
    if (!request->void_result)
        return result<void>::err(MakeError(
            ErrorCode::InternalError,
            "consul discovery: request completed without a result"));
    return std::move(*request->void_result);
}

bbt_co_async result<bbt::infra::consul::ServiceSnapshot>
ConsulDiscoveryComponent::_AwaitWatchRequest(
    const std::shared_ptr<Request>& request) {
    const auto status = bbt_co_await request->waiter->WaitWithCallback({}, [request] {
        bool done = false;
        {
            std::lock_guard<std::mutex> lk(request->mtx);
            done = request->done;
        }
        if (done)
            request->waiter->Notify();
        return true;
    });
    if (status != bbt::coroutine::WaitStatus::Completed)
        return result<bbt::infra::consul::ServiceSnapshot>::err(
            WaitError(status, "consul discovery: request wait failed"));
    std::lock_guard<std::mutex> lk(request->mtx);
    if (!request->snapshot_result)
        return result<bbt::infra::consul::ServiceSnapshot>::err(MakeError(
            ErrorCode::InternalError,
            "consul discovery: request completed without a result"));
    return std::move(*request->snapshot_result);
}

bbt_co_async result<bbt::infra::consul::ServiceSnapshot>
ConsulDiscoveryComponent::_WatchOnce(std::string service, std::uint64_t index) {
    auto request = std::make_shared<Request>();
    request->kind = Request::Kind::Watch;
    request->service = std::move(service);
    request->index = index;
    request->waiter = bbt::coroutine::sync::CoWaiter::Create();
    if (auto queued = _EnqueueRequest(request); !queued)
        return result<bbt::infra::consul::ServiceSnapshot>::err(
            std::move(queued.error()));
    return bbt_co_await _AwaitWatchRequest(request);
}

bbt_co_async result<void> ConsulDiscoveryComponent::_RegisterOnce(
    bbt::infra::consul::ServiceRegistration registration) {
    auto request = std::make_shared<Request>();
    request->kind = Request::Kind::Register;
    request->registration = std::move(registration);
    request->waiter = bbt::coroutine::sync::CoWaiter::Create();
    if (auto queued = _EnqueueRequest(request); !queued)
        return result<void>::err(std::move(queued.error()));
    return bbt_co_await _AwaitVoidRequest(request);
}

bbt_co_async result<void> ConsulDiscoveryComponent::_DeregisterOnce(
    std::string instance_id) {
    auto request = std::make_shared<Request>();
    request->kind = Request::Kind::Deregister;
    request->instance_id = std::move(instance_id);
    request->waiter = bbt::coroutine::sync::CoWaiter::Create();
    if (auto queued = _EnqueueRequest(request); !queued)
        return result<void>::err(std::move(queued.error()));
    return bbt_co_await _AwaitVoidRequest(request);
}

bbt_co_async void ConsulDiscoveryComponent::_RunClients() {
    const auto fail_request = [](const std::shared_ptr<Request>& request,
                                 const Error& error) {
        bool notify = false;
        {
            std::lock_guard<std::mutex> lk(request->mtx);
            if (!request->done) {
                if (request->kind == Request::Kind::Watch)
                    request->snapshot_result =
                        result<bbt::infra::consul::ServiceSnapshot>::err(error);
                else
                    request->void_result = result<void>::err(error);
                request->done = true;
                notify = true;
            }
        }
        if (notify)
            request->waiter->Notify();
    };
    const auto finish_owner = [this, &fail_request](result<void> outcome) {
        std::deque<std::shared_ptr<Request>> pending;
        Error pending_error =
            MakeError(ErrorCode::Closed, "consul discovery: client owner stopped");
        if (!outcome)
            pending_error = outcome.error();
        {
            std::lock_guard<std::mutex> lk(m_mtx);
            m_owner_ready = false;
            if (!m_owner_start_done) {
                m_owner_start_done = true;
                m_owner_start_result = result<void>::err(pending_error);
            }
            m_owner_done = true;
            m_owner_result = std::move(outcome);
            pending.swap(m_requests);
        }
        m_owner_start_wake.Notify();
        m_owner_wake.Notify();
        for (const auto& request : pending)
            fail_request(request, pending_error);
        m_owner_done_wake.Notify();
    };

    result<void> final_result = result<void>::ok();
    std::shared_ptr<Request> active_request;
    try {
        auto made_http = bbt::infra::http::Client::Create(
            std::make_shared<bbt::infra::net::TcpClient>(m_engine), HttpOptions());
        if (!made_http) {
            final_result = result<void>::err(made_http.error());
            finish_owner(std::move(final_result));
            return;
        }
        auto http = std::move(made_http).value();
        {
            std::shared_ptr<bbt::infra::consul::Client> consul;
            auto clients = boost::scope::make_scope_exit([&] {
                if (consul)
                    (void)consul->Close();
                consul.reset();
                if (http)
                    (void)http->Close();
                http.reset();
            });
            auto made_consul = bbt::infra::consul::Client::Create(
                http, ConsulOptions(m_options));
            if (!made_consul) {
                final_result = result<void>::err(made_consul.error());
            } else {
                consul = std::move(made_consul).value();
                {
                    std::lock_guard<std::mutex> lk(m_mtx);
                    m_owner_start_done = true;
                    m_owner_start_result = result<void>::ok();
                    m_owner_ready = true;
                }
                m_owner_start_wake.Notify();

                for (;;) {
                    std::shared_ptr<Request> request;
                    bool stop_owner = false;
                    {
                        std::lock_guard<std::mutex> lk(m_mtx);
                        if (!m_requests.empty()) {
                            request = std::move(m_requests.front());
                            m_requests.pop_front();
                        } else if (m_stop.load(std::memory_order_acquire) &&
                                   m_watchers_active == 0) {
                            m_owner_ready = false;
                            stop_owner = true;
                        }
                    }
                    if (stop_owner)
                        break;
                    if (!request) {
                        const auto status = bbt_co_await m_owner_wake.WaitWithCallback({}, [this] {
                            bool ready = false;
                            {
                                std::lock_guard<std::mutex> lk(m_mtx);
                                ready = !m_requests.empty() ||
                                        (m_stop.load(std::memory_order_acquire) &&
                                         m_watchers_active == 0);
                            }
                            if (ready)
                                m_owner_wake.Notify();
                            return true;
                        });
                        if (status != bbt::coroutine::WaitStatus::Completed) {
                            final_result = result<void>::err(WaitError(
                                status, "consul discovery: client owner wait failed"));
                            {
                                std::lock_guard<std::mutex> lk(m_mtx);
                                m_owner_ready = false;
                            }
                            break;
                        }
                        continue;
                    }
                    active_request = request;
                    if (request->kind == Request::Kind::Watch) {
                        auto snapshot = bbt_co_await consul->HealthyInstances(
                            request->service, request->index);
                        {
                            std::lock_guard<std::mutex> lk(request->mtx);
                            request->snapshot_result = std::move(snapshot);
                            request->done = true;
                        }
                        request->waiter->Notify();
                    } else if (request->kind == Request::Kind::Register) {
                        auto registered = bbt_co_await consul->Register(
                            std::move(request->registration));
                        {
                            std::lock_guard<std::mutex> lk(request->mtx);
                            request->void_result = std::move(registered);
                            request->done = true;
                        }
                        request->waiter->Notify();
                    } else {
                        auto deregistered = bbt_co_await consul->Deregister(
                            request->instance_id);
                        {
                            std::lock_guard<std::mutex> lk(request->mtx);
                            request->void_result = std::move(deregistered);
                            request->done = true;
                        }
                        request->waiter->Notify();
                    }
                    active_request.reset();
                }
            }
        }
    } catch (...) {
        const auto failure = MakeError(
            ErrorCode::InternalError, "consul discovery: client owner failed");
        if (active_request)
            fail_request(active_request, failure);
        final_result = result<void>::err(failure);
    }
    finish_owner(std::move(final_result));
}

bbt_co_async result<void> ConsulDiscoveryComponent::Start() {
    if (!bbt::coroutine::IsInCoroutineContext())
        return result<void>::err(MakeError(
            ErrorCode::InvalidContext,
            "consul discovery: Start requires coroutine context"));
    if (m_closed.load())
        return result<void>::err(
            MakeError(ErrorCode::Closed, "consul discovery: component closed"));
    if (m_started.exchange(true))
        return result<void>::err(MakeError(
            ErrorCode::InvalidArgument, "consul discovery: Start called twice"));

    auto running = m_engine->CoWaitRunning(
        {std::chrono::steady_clock::now() + std::chrono::milliseconds{5000}});
    if (!running) {
        std::string message = "consul discovery: engine did not reach Running";
        if (!running.error().message.empty())
            message += ": " + running.error().message;
        return result<void>::err(
            MakeError(ErrorCode::RuntimeUnavailable, std::move(message)));
    }

    {
        std::lock_guard<std::mutex> lk(m_mtx);
        m_owner_started = true;
        m_owner_start_done = false;
        m_owner_start_result.reset();
        m_owner_ready = false;
        m_owner_done = false;
        m_owner_result.reset();
    }
    bool owner_submitted = false;

    /**
     * owner 协程承载协议对象与 JSON 解析，栈显式放大，不用默认 12KB。
     */
    try {
        g_scheduler->RegistCoroutineTask(
            256 * 1024, [this] { bbt_co_await _RunClients(); }, owner_submitted);
    } catch (...) {
        owner_submitted = false;
    }
    if (!owner_submitted) {
        const auto error = MakeError(
            ErrorCode::RuntimeUnavailable,
            "consul discovery: client owner submission failed");
        {
            std::lock_guard<std::mutex> lk(m_mtx);
            m_owner_started = false;
            m_owner_start_done = true;
            m_owner_start_result = result<void>::err(error);
            m_owner_done = true;
            m_owner_result = result<void>::err(error);
        }
        return result<void>::err(std::move(error));
    }

    bbt::coroutine::WaitOptions owner_wait;
    owner_wait.deadline = std::chrono::steady_clock::now() +
                          std::chrono::milliseconds{5000};
    for (;;) {
        {
            std::lock_guard<std::mutex> lk(m_mtx);
            if (m_owner_start_done)
                break;
        }
        const auto status = bbt_co_await m_owner_start_wake.WaitWithCallback(owner_wait, [this] {
            bool ready = false;
            {
                std::lock_guard<std::mutex> lk(m_mtx);
                ready = m_owner_start_done;
            }
            if (ready)
                m_owner_start_wake.Notify();
            return true;
        });
        if (status != bbt::coroutine::WaitStatus::Completed) {
            if (status == bbt::coroutine::WaitStatus::TimedOut)
                return result<void>::err(MakeError(
                    ErrorCode::TimedOut,
                    "consul discovery: client owner startup timed out"));
            return result<void>::err(
                WaitError(status, "consul discovery: client owner startup wait failed"));
        }
    }
    std::optional<Error> owner_error;
    {
        std::lock_guard<std::mutex> lk(m_mtx);
        if (!m_owner_start_result)
            owner_error = MakeError(
                ErrorCode::InternalError,
                "consul discovery: client owner produced no startup result");
        else if (!static_cast<bool>(*m_owner_start_result))
            owner_error = m_owner_start_result->error();
    }
    if (owner_error)
        return result<void>::err(std::move(*owner_error));
    if (m_watches.empty())
        return result<void>::ok();

    for (std::size_t i = 0; i < m_watches.size(); ++i) {
        {
            std::lock_guard<std::mutex> lk(m_mtx);
            ++m_watchers_active;
        }
        bool submitted = false;
        /**
         * 查询路径含 JSON 解析：协程栈显式放大，不用默认 12KB。
         */
        g_scheduler->RegistCoroutineTask(
            256 * 1024, [this, i] { bbt_co_await _WatchLoop(i); }, submitted);
        if (!submitted) {
            std::lock_guard<std::mutex> lk(m_mtx);
            if (m_watchers_active > 0)
                --m_watchers_active;
            return result<void>::err(MakeError(
                ErrorCode::RuntimeUnavailable,
                "consul discovery: watcher coroutine registration failed"));
        }
    }

    /**
     * 首个权威快照决定 App 能否启动：失败即启动失败，不留「静默无视图」。
     */
    const auto deadline = std::chrono::steady_clock::now() +
                          m_options.request_timeout * 2 +
                          std::chrono::milliseconds{1000};
    for (;;) {
        {
            std::lock_guard<std::mutex> lk(m_mtx);
            if (std::all_of(m_watches.begin(), m_watches.end(),
                            [](const Watch& w) { return w.first_done; }))
                break;
        }
        if (std::chrono::steady_clock::now() >= deadline)
            break;
        bbt_co_await bbtco_sleep(5);
    }
    std::unique_lock<std::mutex> lk(m_mtx);
    for (const auto& watch : m_watches) {
        if (!watch.first_done)
            return result<void>::err(MakeError(
                ErrorCode::TimedOut,
                "consul discovery: first snapshot for '" + watch.service +
                    "' did not arrive before deadline"));
        if (!watch.first_ok)
            return result<void>::err(MakeError(
                ErrorCode::RuntimeUnavailable,
                "consul discovery: first snapshot for '" + watch.service +
                    "' failed: " + watch.first_error));
    }
    return result<void>::ok();
}

bbt_co_async void ConsulDiscoveryComponent::_WatchLoop(std::size_t index) {
    auto done = boost::scope::make_scope_exit([this] {
        {
            std::lock_guard<std::mutex> lk(m_mtx);
            if (m_watchers_active > 0)
                --m_watchers_active;
        }
        m_owner_wake.Notify();
        m_owner_done_wake.Notify();
    });

    /**
     * m_watches 在 Start 之后不再增删，引用稳定。
     */
    Watch& watch = m_watches[index];

    std::uint64_t last_index = 0;
    while (!m_stop.load(std::memory_order_acquire)) {
        std::uint64_t request_index = 0;
        {
            std::lock_guard<std::mutex> lk(m_mtx);
            request_index = watch.index;
        }
        auto snapshot = bbt_co_await _WatchOnce(watch.service, request_index);
        if (!snapshot) {
            _SetLastError("query '" + watch.service + "' failed: " +
                          snapshot.error().message);
            Journal("event=query_failed service=" + watch.service +
                    " code=" + std::to_string(static_cast<int>(snapshot.error().code)));
            {
                std::lock_guard<std::mutex> lk(m_mtx);
                if (!watch.first_done) {
                    watch.first_done = true;
                    watch.first_ok = false;
                    watch.first_error = snapshot.error().message;
                }
            }
            if (m_stop.load(std::memory_order_acquire))
                break;
            bbt_co_await _SleepWhileActive(std::chrono::milliseconds{200});
            continue;
        }
        if (m_stop.load(std::memory_order_acquire))
            break;

        std::vector<std::string> endpoints;
        std::vector<std::string> endpoint_names;
        endpoints.reserve(snapshot.value().instances.size());
        endpoint_names.reserve(snapshot.value().instances.size());
        for (const auto& instance : snapshot.value().instances) {
            const std::string endpoint = EndpointOf(instance);
            endpoints.push_back(endpoint);
            endpoint_names.push_back(endpoint);
        }

        auto replaced = m_table->Replace(watch.service, snapshot.value().index,
                                         std::move(endpoints));
        if (!replaced) {
            _SetLastError("publish '" + watch.service + "' failed: " +
                          replaced.error().message);
        } else {
            _SetLastError(std::string{});
        }

        /**
         * 下一轮 index：epoch 回退退回 0 重取完整快照；0 用 1 避免 busy loop。
         */
        std::uint64_t next_index = snapshot.value().index;
        if (snapshot.value().index < last_index)
            next_index = 0;
        else if (snapshot.value().index == 0)
            next_index = 1;
        last_index = snapshot.value().index;

        bool changed = false;
        std::size_t endpoint_count = 0;
        {
            std::lock_guard<std::mutex> lk(m_mtx);
            changed = endpoint_names != watch.endpoints;
            endpoint_count = endpoint_names.size();
            watch.endpoints = std::move(endpoint_names);
            watch.revision = snapshot.value().index;
            watch.index = next_index;
            if (!watch.first_done) {
                watch.first_done = true;
                watch.first_ok = bool(replaced);
                if (!replaced)
                    watch.first_error = replaced.error().message;
            }
        }
        Journal("event=view service=" + watch.service +
                " revision=" + std::to_string(snapshot.value().index) +
                " endpoints=" + std::to_string(endpoint_count) +
                " changed=" + (changed ? "1" : "0") +
                " ok=" + (replaced ? "1" : "0"));
    }
}

bbt_co_async bbt::infra::result<void> ConsulDiscoveryComponent::RegisterSelf(
    std::string service, std::string instance_id, std::string address,
    std::uint16_t port) {
    if (!bbt::coroutine::IsInCoroutineContext())
        return result<void>::err(MakeError(
            ErrorCode::InvalidContext,
            "consul discovery: RegisterSelf requires coroutine context"));
    if (m_closed.load())
        return result<void>::err(
            MakeError(ErrorCode::Closed, "consul discovery: component closed"));
    if (service.empty() || instance_id.empty() || address.empty() || port == 0)
        return result<void>::err(MakeError(
            ErrorCode::InvalidArgument,
            "consul discovery: register requires service/instance/address/port"));

    bbt::infra::consul::ServiceRegistration registration;
    registration.id = std::move(instance_id);
    registration.name = std::move(service);
    registration.address = std::move(address);
    registration.port = port;
    registration.tags = {"ecommerce-cluster", "issue70"};
    const std::string logged_id = registration.id;
    const std::string logged_service = registration.name;

    auto registered = bbt_co_await _RegisterOnce(std::move(registration));
    if (!registered) {
        _SetLastError("register '" + logged_service + "' failed: " +
                      registered.error().message);
        return result<void>::err(std::move(registered.error()));
    }
    {
        std::lock_guard<std::mutex> lk(m_mtx);
        m_registered_id = logged_id;
        m_registered_service = logged_service;
    }
    Journal("event=registered service=" + logged_service + " instance=" +
            logged_id + " port=" + std::to_string(port));
    return result<void>::ok();
}

bbt_co_async bbt::infra::result<void> ConsulDiscoveryComponent::DeregisterSelf() {
    if (!bbt::coroutine::IsInCoroutineContext())
        return result<void>::err(MakeError(
            ErrorCode::InvalidContext,
            "consul discovery: DeregisterSelf requires coroutine context"));
    std::string id;
    {
        std::lock_guard<std::mutex> lk(m_mtx);
        id = m_registered_id;
    }
    if (id.empty())
        return result<void>::ok();
    if (m_closed.load())
        return result<void>::err(
            MakeError(ErrorCode::Closed, "consul discovery: component closed"));

    auto deregistered = bbt_co_await _DeregisterOnce(id);
    if (!deregistered) {
        _SetLastError("deregister '" + id + "' failed: " +
                      deregistered.error().message);
        return result<void>::err(std::move(deregistered.error()));
    }
    {
        std::lock_guard<std::mutex> lk(m_mtx);
        m_registered_id.clear();
    }
    Journal("event=deregistered instance=" + id);
    return result<void>::ok();
}

bbt_co_async result<void> ConsulDiscoveryComponent::Close() {
    if (!bbt::coroutine::IsInCoroutineContext())
        return result<void>::err(MakeError(
            ErrorCode::InvalidContext,
            "consul discovery: Close requires coroutine context"));
    if (m_closed.exchange(true))
        return result<void>::ok();
    m_stop.store(true, std::memory_order_release);

    /**
     * 视图不再由本进程维护：立即标记不可用，残留 gateway 不会继续打到旧地址。
     */
    for (const auto& watch : m_watches)
        m_table->MarkUnavailable(watch.service);
    m_owner_wake.Notify();

    for (;;) {
        {
            std::lock_guard<std::mutex> lk(m_mtx);
            if (m_watchers_active == 0 && (!m_owner_started || m_owner_done))
                break;
        }
        const auto status = bbt_co_await m_owner_done_wake.WaitWithCallback({}, [this] {
            bool ready = false;
            {
                std::lock_guard<std::mutex> lk(m_mtx);
                ready = m_watchers_active == 0 &&
                        (!m_owner_started || m_owner_done);
            }
            if (ready)
                m_owner_done_wake.Notify();
            return true;
        });
        if (status != bbt::coroutine::WaitStatus::Completed)
            return result<void>::err(
                WaitError(status, "consul discovery: close wait failed"));
    }
    for (const auto& watch : m_watches)
        m_table->MarkUnavailable(watch.service);

    result<void> outcome = result<void>::ok();
    {
        std::lock_guard<std::mutex> lk(m_mtx);
        if (m_owner_started && m_owner_result &&
            !static_cast<bool>(*m_owner_result))
            outcome = result<void>::err(m_owner_result->error());
    }
    return outcome;
}

bool ConsulDiscoveryComponent::IsClosed() const noexcept {
    return m_closed.load();
}

std::uint64_t ConsulDiscoveryComponent::Revision(
    std::string_view service) const {
    std::lock_guard<std::mutex> lk(m_mtx);
    for (const auto& watch : m_watches) {
        if (watch.service == service)
            return watch.revision;
    }
    return 0;
}

std::string ConsulDiscoveryComponent::LastError() const {
    std::lock_guard<std::mutex> lk(m_mtx);
    return m_last_error;
}

void ConsulDiscoveryComponent::_SetLastError(std::string message) {
    std::lock_guard<std::mutex> lk(m_mtx);
    m_last_error = std::move(message);
}

bbt_co_async void ConsulDiscoveryComponent::_SleepWhileActive(
    std::chrono::milliseconds budget) {
    /**
     * 协程域睡眠：让出 worker，且 stop 后最多再等 budget 就退出循环。
     */
    bbt_co_await bbtco_sleep(static_cast<int>(budget.count()));
}

} // namespace ecommerce
