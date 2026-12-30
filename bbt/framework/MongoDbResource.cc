#include <bbt/framework/MongoDbResource.hpp>

#include <chrono>
#include <mutex>
#include <vector>

#include <boost/scope/scope_exit.hpp>

#include <bbt/coroutine/sync/CoWaiter.hpp>

namespace bbt::framework {
namespace mongo = bbt::infra::mongo;

struct MongoDbResource::Handles {
    std::shared_ptr<mongo::MongoClient> client;
    std::shared_ptr<mongo::Database> db;
    std::shared_ptr<mongo::Collection> coll;
};

struct MongoDbResource::ReloadGate {
    std::mutex mutex;
    bool open = false;
    bool reloading = false;
    bool stopping = false;
    std::shared_ptr<bbt::co::sync::CoWaiter> stop_waiter;
    std::vector<std::shared_ptr<mongo::MongoClient>> retired_clients;
};

namespace {

constexpr auto kDefaultReloadTimeout = std::chrono::seconds{5};

Error NotOpen() {
    return MakeError(ErrorCode::Closed, "Mongo component is not open");
}

bbt::co::Deadline EffectiveDeadline(bbt::co::Deadline deadline) {
    if (deadline == bbt::co::Deadline::max())
        return std::chrono::steady_clock::now() + kDefaultReloadTimeout;
    return deadline;
}

template <class HandlesPtr>
result<HandlesPtr> BuildMongoHandles(const MongoDbResource::Options& options,
                                     std::shared_ptr<mongo::MongoClient>* out_failed_client) {
    using Result = result<HandlesPtr>;
    if (options.Database().empty() && !options.Collection().empty())
        return Result::err(MakeError(ErrorCode::InvalidArgument, "default Mongo collection requires a database"));
    auto created = mongo::MongoClient::Create(options.Config());
    if (!created)
        return Result::err(std::move(created.error()));
    auto client = std::move(created).value();
    auto keep_on_failure = boost::scope::make_scope_exit([&] {
        if (out_failed_client)
            *out_failed_client = client;
        (void)client->Close();
    });
    if (auto started = client->Start(); !started)
        return Result::err(std::move(started.error()));
    auto handles = std::make_shared<typename HandlesPtr::element_type>();
    handles->client = client;
    if (!options.Database().empty()) {
        auto db = client->GetDatabase(options.Database());
        if (!db)
            return Result::err(std::move(db.error()));
        handles->db = std::move(db).value();
        if (!options.Collection().empty()) {
            auto coll = handles->db->GetCollection(options.Collection());
            if (!coll)
                return Result::err(std::move(coll.error()));
            handles->coll = std::move(coll).value();
        }
    }
    keep_on_failure.set_active(false);
    return Result::ok(std::move(handles));
}

}

MongoDbResource::MongoDbResource(detail::ConstructKey key, Options options)
    : CoComponent(std::move(key)),
      m_options(std::move(options)),
      m_reload_gate(std::make_shared<ReloadGate>()) {}

MongoDbResource::~MongoDbResource() noexcept {
    if (auto handles = std::atomic_exchange(&m_handles, decltype(m_handles){})) {
        if (handles->coll)
            handles->coll->Close();
        (void)handles->client->Close();
    }
    if (m_closing_client)
        (void)m_closing_client->Close();
    std::vector<std::shared_ptr<mongo::MongoClient>> retired;
    {
        std::lock_guard<std::mutex> lk(m_reload_gate->mutex);
        retired.swap(m_reload_gate->retired_clients);
    }
    for (auto& client : retired)
        if (client)
            (void)client->Close();
}

result<std::shared_ptr<mongo::Database>> MongoDbResource::Database(std::string name) const {
    auto handles = std::atomic_load(&m_handles);
    if (!handles)
        return result<std::shared_ptr<mongo::Database>>::err(NotOpen());
    return handles->client->GetDatabase(std::move(name));
}

result<std::shared_ptr<mongo::Database>> MongoDbResource::DefaultDatabase() const {
    using Result = result<std::shared_ptr<mongo::Database>>;
    auto handles = std::atomic_load(&m_handles);
    if (!handles)
        return Result::err(NotOpen());
    if (!handles->db)
        return Result::err(MakeError(ErrorCode::NotFound, "no default Mongo database configured"));
    return Result::ok(handles->db);
}

result<std::shared_ptr<mongo::Collection>> MongoDbResource::Collection(std::string database, std::string collection) const {
    auto db = Database(std::move(database));
    if (!db)
        return result<std::shared_ptr<mongo::Collection>>::err(std::move(db.error()));
    return db.value()->GetCollection(std::move(collection));
}

result<std::shared_ptr<mongo::Collection>> MongoDbResource::DefaultCollection() const {
    using Result = result<std::shared_ptr<mongo::Collection>>;
    auto handles = std::atomic_load(&m_handles);
    if (!handles)
        return Result::err(NotOpen());
    if (!handles->coll)
        return Result::err(MakeError(ErrorCode::NotFound, "no default Mongo collection configured"));
    return Result::ok(handles->coll);
}

result<mongo::MongoStats> MongoDbResource::Stats() const {
    auto handles = std::atomic_load(&m_handles);
    if (!handles)
        return result<mongo::MongoStats>::err(NotOpen());
    return result<mongo::MongoStats>::ok(handles->client->Stats());
}

bool MongoDbResource::IsClosed() const noexcept {
    return !std::atomic_load(&m_handles);
}

bool MongoDbResource::IsReclaimed() const noexcept {
    std::lock_guard<std::mutex> lk(m_reload_gate->mutex);
    return m_closure.load() == Closure::Reclaimed && m_reload_gate->retired_clients.empty();
}

bbt_co_async result<void> MongoDbResource::OnStart() {
    {
        std::lock_guard<std::mutex> lk(m_reload_gate->mutex);
        if (m_closure.load() == Closure::Closing || m_closing_client || !m_reload_gate->retired_clients.empty())
            return result<void>::err(MakeError(
                ErrorCode::Overloaded,
                "Mongo component previous client has not been reclaimed"));
    }
    std::shared_ptr<mongo::MongoClient> failed_client;
    auto built = BuildMongoHandles<std::shared_ptr<Handles>>(m_options, &failed_client);
    if (!built) {
        if (failed_client) {
            m_closing_client = std::move(failed_client);
            m_closure.store(Closure::Closing);
        }
        return result<void>::err(std::move(built.error()));
    }
    {
        std::lock_guard<std::mutex> lk(m_reload_gate->mutex);
        m_closure.store(Closure::Open);
        std::atomic_store(&m_handles, std::move(built).value());
        m_reload_gate->open = true;
        m_reload_gate->stopping = false;
    }
    return result<void>::ok();
}

bbt_co_async result<void> MongoDbResource::CoReload(Options options, bbt::co::Deadline deadline) {
    if (!bbt::co::IsInCoroutineContext())
        return result<void>::err(MakeError(ErrorCode::InvalidContext, "Mongo CoReload requires coroutine context"));

    {
        std::lock_guard<std::mutex> lk(m_reload_gate->mutex);
        if (m_reload_gate->stopping || !m_reload_gate->open)
            return result<void>::err(NotOpen());
        if (m_reload_gate->reloading)
            return result<void>::err(MakeError(ErrorCode::Overloaded, "Mongo reload already in progress"));
        m_reload_gate->reloading = true;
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

    const auto effective_deadline = EffectiveDeadline(deadline);
    std::shared_ptr<mongo::MongoClient> failed_client;
    auto built = BuildMongoHandles<std::shared_ptr<Handles>>(options, &failed_client);
    if (!built) {
        if (failed_client) {
            if (auto shut = failed_client->Shutdown(effective_deadline); !shut) {
                std::lock_guard<std::mutex> lk(m_reload_gate->mutex);
                m_reload_gate->retired_clients.push_back(std::move(failed_client));
            }
        }
        return result<void>::err(std::move(built.error()));
    }
    auto candidate = std::move(built).value();

    std::shared_ptr<Handles> old_handles;
    {
        std::unique_lock<std::mutex> lk(m_reload_gate->mutex);
        if (m_reload_gate->stopping || !m_reload_gate->open) {
            lk.unlock();
            if (candidate->coll)
                candidate->coll->Close();
            (void)candidate->client->Close();
            if (auto shut = candidate->client->Shutdown(effective_deadline); !shut) {
                std::lock_guard<std::mutex> lk2(m_reload_gate->mutex);
                m_reload_gate->retired_clients.push_back(std::move(candidate->client));
            }
            return result<void>::err(MakeError(ErrorCode::Closed, "Mongo component stopped during reload"));
        }
        old_handles = std::atomic_exchange(&m_handles, std::move(candidate));
    }

    if (old_handles) {
        if (old_handles->coll)
            old_handles->coll->Close();
        (void)old_handles->client->Close();
    }

    bbt_co_await NotifyReloaded(deadline);

    std::optional<Error> first_error;
    std::vector<std::shared_ptr<mongo::MongoClient>> remaining;
    std::vector<std::shared_ptr<mongo::MongoClient>> to_drain;
    {
        std::lock_guard<std::mutex> lk(m_reload_gate->mutex);
        to_drain.swap(m_reload_gate->retired_clients);
    }
    if (old_handles && old_handles->client) {
        if (auto shut = old_handles->client->Shutdown(effective_deadline); !shut) {
            first_error = MakeError(shut.error().code,
                                    "Mongo CoReload: new snapshot active, old client shutdown failed: " + shut.error().message);
            remaining.push_back(std::move(old_handles->client));
        }
    }
    for (auto& retired : to_drain) {
        if (!retired)
            continue;
        if (auto shut = retired->Shutdown(effective_deadline); !shut) {
            if (!first_error)
                first_error = shut.error();
            remaining.push_back(std::move(retired));
        }
    }
    if (!remaining.empty()) {
        std::lock_guard<std::mutex> lk(m_reload_gate->mutex);
        for (auto& client : remaining)
            m_reload_gate->retired_clients.push_back(std::move(client));
    }
    if (first_error)
        return result<void>::err(std::move(*first_error));
    return result<void>::ok();
}

bbt_co_async result<void> MongoDbResource::OnStop(bbt::co::Deadline deadline) {
    std::shared_ptr<bbt::co::sync::CoWaiter> waiter;
    {
        std::lock_guard<std::mutex> lk(m_reload_gate->mutex);
        m_reload_gate->stopping = true;
        m_reload_gate->open = false;
        if (m_reload_gate->reloading) {
            waiter = bbt::co::sync::CoWaiter::Create();
            m_reload_gate->stop_waiter = waiter;
        }
    }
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
            return result<void>::err(MakeError(code, "Mongo stop waiting for in-flight reload"));
        }
    }

    if (m_closure.load() == Closure::Open) {
        auto handles = std::atomic_exchange(&m_handles, decltype(m_handles){});
        if (handles) {
            m_closing_client = handles->client;
            m_closure.store(Closure::Closing);
            if (handles->coll)
                handles->coll->Close();

            /**
             * 即使 Shutdown 拒绝非法期限，已借出的数据库和集合也不能再接纳新操作。
             */
            (void)m_closing_client->Close();
        }
    }

    std::optional<Error> first_error;
    if (m_closing_client) {
        auto stopped = m_closing_client->Shutdown(deadline);
        if (!stopped)
            first_error = std::move(stopped.error());
        else
            m_closing_client.reset();
    }

    std::vector<std::shared_ptr<mongo::MongoClient>> to_drain;
    {
        std::lock_guard<std::mutex> lk(m_reload_gate->mutex);
        to_drain.swap(m_reload_gate->retired_clients);
    }
    std::vector<std::shared_ptr<mongo::MongoClient>> remaining;
    for (auto& retired : to_drain) {
        if (!retired)
            continue;
        if (auto stopped = retired->Shutdown(deadline); !stopped) {
            if (!first_error)
                first_error = std::move(stopped.error());
            remaining.push_back(std::move(retired));
        }
    }
    if (!remaining.empty()) {
        std::lock_guard<std::mutex> lk(m_reload_gate->mutex);
        for (auto& client : remaining)
            m_reload_gate->retired_clients.push_back(std::move(client));
    }

    if (first_error) {
        m_closure.store(Closure::Closing);
        return result<void>::err(std::move(*first_error));
    }
    m_closure.store(Closure::Reclaimed);
    return result<void>::ok();
}

}
