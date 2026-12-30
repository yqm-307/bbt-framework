#include <bbt/framework/RedisNetResource.hpp>

#include <chrono>
#include <mutex>

#include <boost/scope/scope_exit.hpp>

#include <bbt/coroutine/sync/CoWaiter.hpp>

namespace bbt::framework {

struct RedisNetResource::ReloadGate {
    std::mutex mutex;
    bool open = false;
    bool reloading = false;
    bool stopping = false;
    std::shared_ptr<bbt::co::sync::CoWaiter> stop_waiter;
};

namespace {

constexpr auto kDefaultReloadTimeout = std::chrono::seconds{5};

bbt::co::Deadline EffectiveDeadline(bbt::co::Deadline deadline) {
    if (deadline == bbt::co::Deadline::max())
        return std::chrono::steady_clock::now() + kDefaultReloadTimeout;
    return deadline;
}

}

RedisNetResource::RedisNetResource(detail::ConstructKey key, Options options)
    : CoComponent(std::move(key)),
      m_options(std::move(options)),
      m_reload_gate(std::make_shared<ReloadGate>()) {}

RedisNetResource::~RedisNetResource() noexcept {
    CloseClient();
}

result<std::shared_ptr<bbt::infra::redis::CoRedisCli>> RedisNetResource::Client() const {
    using Result = result<std::shared_ptr<bbt::infra::redis::CoRedisCli>>;
    auto client = LoadClient();
    if (!client)
        return Result::err(MakeError(ErrorCode::Closed, "Redis component is not open"));
    return Result::ok(std::move(client));
}

bool RedisNetResource::IsClosed() const noexcept {
    return !LoadClient();
}

bbt_co_async result<void> RedisNetResource::OnStart() {
    auto source = bbt_co_await BorrowNetworkSource();
    if (!source)
        return result<void>::err(std::move(source.error()));
    auto src = std::move(source).value();
    auto client = bbt::infra::redis::CoRedisCli::Create(
        src, m_options.Address(), m_options.Handshake());
    if (!client)
        return result<void>::err(std::move(client.error()));
    {
        std::lock_guard<std::mutex> lk(m_reload_gate->mutex);
        m_source = std::move(src);
        std::atomic_store(&m_client, std::move(client).value());
        m_reload_gate->open = true;
        m_reload_gate->stopping = false;
    }
    return result<void>::ok();
}

bbt_co_async result<void> RedisNetResource::CoReload(Options options) {
    return bbt_co_await CoReload(std::move(options), ReloadOptions{});
}

bbt_co_async result<void> RedisNetResource::CoReload(Options options, ReloadOptions reload) {
    if (!bbt::co::IsInCoroutineContext())
        return result<void>::err(MakeError(ErrorCode::InvalidContext, "Redis CoReload requires coroutine context"));

    const auto effective_deadline = EffectiveDeadline(reload.Deadline());
    if (std::chrono::steady_clock::now() >= effective_deadline)
        return result<void>::err(MakeError(ErrorCode::TimedOut, "Redis reload deadline expired"));

    std::shared_ptr<bbt::infra::net::ISource> source;
    {
        std::lock_guard<std::mutex> lk(m_reload_gate->mutex);
        if (m_reload_gate->stopping || !m_reload_gate->open)
            return result<void>::err(MakeError(ErrorCode::Closed, "Redis component is not open"));
        if (m_reload_gate->reloading)
            return result<void>::err(MakeError(ErrorCode::Overloaded, "Redis reload already in progress"));
        m_reload_gate->reloading = true;
        source = m_source;
    }

    auto release = boost::scope::make_scope_exit([this]() noexcept {
        std::shared_ptr<bbt::co::sync::CoWaiter> to_notify;
        {
            std::lock_guard<std::mutex> lk(m_reload_gate->mutex);
            m_reload_gate->reloading = false;
            to_notify = m_reload_gate->stop_waiter;
        }
        if (to_notify)
            to_notify->Notify();
    });

    if (!IsAcceptingReload())
        return result<void>::err(MakeError(ErrorCode::Closed, "Redis component is stopping or not running"));

    if (!source)
        return result<void>::err(MakeError(ErrorCode::Closed, "Redis network source is closed"));

    auto created = bbt::infra::redis::CoRedisCli::Create(
        source, options.Address(), options.Handshake());
    if (!created)
        return result<void>::err(std::move(created.error()));
    auto candidate = std::move(created).value();

    if (reload.VerifyConnect()) {
        const bbt::infra::CallOptions connect_opts{effective_deadline};
        if (auto connected = bbt_co_await candidate->Connect(connect_opts); !connected) {
            (void)candidate->Close();
            return connected;
        }
    }

    if (std::chrono::steady_clock::now() >= effective_deadline) {
        (void)candidate->Close();
        return result<void>::err(MakeError(ErrorCode::TimedOut, "Redis reload deadline expired before commit"));
    }

    {
        std::unique_lock<std::mutex> lk(m_reload_gate->mutex);
        if (m_reload_gate->stopping || !m_reload_gate->open) {
            lk.unlock();
            (void)candidate->Close();
            return result<void>::err(MakeError(ErrorCode::Closed, "Redis component stopped during reload"));
        }
    }

    std::shared_ptr<bbt::infra::redis::CoRedisCli> old_client;
    const bool committed = bbt_co_await CoCommitReload(
        [&] {
            old_client = std::atomic_exchange(&m_client, candidate);
        },
        [&] {
            if (old_client)
                (void)old_client->Close();
        },
        reload.Deadline());
    if (!committed) {
        (void)candidate->Close();
        return result<void>::err(MakeError(ErrorCode::Closed, "Redis component stopped during reload"));
    }
    return result<void>::ok();
}

bbt_co_async result<void> RedisNetResource::OnStop(bbt::co::Deadline deadline) {
    std::shared_ptr<bbt::co::sync::CoWaiter> waiter;
    std::shared_ptr<bbt::infra::redis::CoRedisCli> to_close;
    {
        std::lock_guard<std::mutex> lk(m_reload_gate->mutex);
        m_reload_gate->stopping = true;
        m_reload_gate->open = false;
        to_close = std::atomic_exchange(&m_client, decltype(m_client){});
        if (m_reload_gate->reloading) {
            waiter = bbt::co::sync::CoWaiter::Create();
            m_reload_gate->stop_waiter = waiter;
        }
    }
    if (to_close)
        (void)to_close->Close();
    if (waiter) {
        bbt::co::WaitOptions wait;
        wait.deadline = deadline;
        const auto status = bbt_co_await waiter->WaitWithCallback(wait, [this, waiter] {
            std::lock_guard<std::mutex> lk(m_reload_gate->mutex);
            if (!m_reload_gate->reloading)
                waiter->Notify();
            return true;
        });
        std::lock_guard<std::mutex> lk(m_reload_gate->mutex);
        if (m_reload_gate->stop_waiter == waiter)
            m_reload_gate->stop_waiter.reset();
        if (m_reload_gate->reloading) {
            const auto code = status == bbt::co::WaitStatus::TimedOut
                                  ? ErrorCode::TimedOut
                              : status == bbt::co::WaitStatus::Cancelled
                                  ? ErrorCode::Cancelled
                                  : ErrorCode::RuntimeUnavailable;
            return result<void>::err(MakeError(code, "Redis stop waiting for in-flight reload"));
        }
    }
    CloseClient();
    {
        std::lock_guard<std::mutex> lk(m_reload_gate->mutex);
        m_source.reset();
    }
    return result<void>::ok();
}

std::shared_ptr<bbt::infra::redis::CoRedisCli> RedisNetResource::LoadClient() const noexcept {
    return std::atomic_load(&m_client);
}

void RedisNetResource::CloseClient() noexcept {
    if (auto client = std::atomic_exchange(&m_client, decltype(m_client){}))
        (void)client->Close();
}

}
