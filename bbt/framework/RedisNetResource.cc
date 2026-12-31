#include <bbt/framework/RedisNetResource.hpp>

#include <bbt/framework/internal/ResourceReloadGate.hpp>
#include <boost/scope/scope_exit.hpp>

namespace bbt::framework {

struct RedisNetResource::ReloadGate : detail::ResourceReloadGate {};

RedisNetResource::RedisNetResource(detail::ConstructKey key, Options options)
    : CoComponent(std::move(key)),
      m_options(std::move(options)),
      m_reload_gate(std::make_shared<ReloadGate>()) {}

RedisNetResource::~RedisNetResource() noexcept {
    if (auto client = std::atomic_exchange(&m_client, decltype(m_client){}))
        (void)client->Close();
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
    }
    return result<void>::ok();
}

bbt_co_async result<void> RedisNetResource::CoReload(Options options) {
    return bbt_co_await CoReload(std::move(options), ReloadOptions{});
}

bbt_co_async result<void> RedisNetResource::CoReload(Options options, ReloadOptions reload) {
    if (!bbt::co::IsInCoroutineContext())
        return result<void>::err(MakeError(ErrorCode::InvalidContext, "Redis CoReload requires coroutine context"));

    const auto effective_deadline = detail::EffectiveResourceDeadline(reload.Deadline());
    if (std::chrono::steady_clock::now() >= effective_deadline)
        return result<void>::err(MakeError(ErrorCode::TimedOut, "Redis reload deadline expired"));

    std::shared_ptr<bbt::infra::net::ISource> source;
    {
        std::lock_guard<std::mutex> lk(m_reload_gate->mutex);
        if (auto started = m_reload_gate->TryBeginReloadLocked(
                "Redis component is not open", "Redis reload already in progress");
            !started)
            return started;
        source = m_source;
    }
    detail::ResourceReloadGate::ReloadScope release{m_reload_gate};

    if (!IsAcceptingReload())
        return result<void>::err(MakeError(ErrorCode::Closed, "Redis component is stopping or not running"));

    auto created = bbt::infra::redis::CoRedisCli::Create(
        source, options.Address(), options.Handshake());
    if (!created)
        return result<void>::err(std::move(created.error()));
    auto candidate = std::move(created).value();
    bool candidate_committed = false;
    auto cleanup_candidate = boost::scope::make_scope_exit([&]() noexcept {
        if (!candidate_committed && candidate)
            (void)candidate->Close();
    });

    if (reload.VerifyConnect()) {
        const bbt::infra::CallOptions connect_opts{effective_deadline};
        if (auto connected = bbt_co_await candidate->Connect(connect_opts); !connected)
            return connected;
    }

    if (std::chrono::steady_clock::now() >= effective_deadline)
        return result<void>::err(MakeError(ErrorCode::TimedOut, "Redis reload deadline expired before commit"));

    std::shared_ptr<bbt::infra::redis::CoRedisCli> old_client;
    auto committed = bbt_co_await CoCommitReload(
        [&] {
            old_client = std::atomic_exchange(&m_client, candidate);
            candidate_committed = true;
        },
        [&] {
            if (old_client)
                (void)old_client->Close();
        },
        effective_deadline);
    if (!committed)
        return committed;
    return result<void>::ok();
}

bbt_co_async result<void> RedisNetResource::OnStop(bbt::co::Deadline deadline) {
    std::shared_ptr<bbt::co::sync::CoWaiter> waiter;
    std::shared_ptr<bbt::infra::redis::CoRedisCli> to_close;
    {
        std::lock_guard<std::mutex> lk(m_reload_gate->mutex);
        m_reload_gate->open = false;
        to_close = std::atomic_exchange(&m_client, decltype(m_client){});
        if (m_reload_gate->reloading) {
            waiter = bbt::co::sync::CoWaiter::Create();
            m_reload_gate->stop_waiter = waiter;
        }
    }
    if (to_close)
        (void)to_close->Close();
    if (auto settled = bbt_co_await m_reload_gate->CoWaitReloadSettled(
            waiter, deadline, "Redis stop waiting for in-flight reload");
        !settled)
        return settled;
    {
        std::lock_guard<std::mutex> lk(m_reload_gate->mutex);
        m_source.reset();
    }
    return result<void>::ok();
}

std::shared_ptr<bbt::infra::redis::CoRedisCli> RedisNetResource::LoadClient() const noexcept {
    return std::atomic_load(&m_client);
}

}
