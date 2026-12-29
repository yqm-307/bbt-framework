#include <bbt/framework/MongoDbResource.hpp>

#include <boost/scope/scope_exit.hpp>

namespace bbt::framework {
namespace mongo = bbt::infra::mongo;
namespace {
Error NotOpen() {
    return MakeError(ErrorCode::Closed, "Mongo component is not open");
}
}

struct MongoDbResource::Handles {
    std::shared_ptr<mongo::MongoClient> client;
    std::shared_ptr<mongo::Database> db;
    std::shared_ptr<mongo::Collection> coll;
};

MongoDbResource::MongoDbResource(detail::ConstructKey key, Options options)
    : CoComponent(std::move(key)), m_options(std::move(options)) {}

MongoDbResource::~MongoDbResource() noexcept {
    if (auto handles = std::atomic_exchange(&m_handles, decltype(m_handles){})) {
        if (handles->coll)
            handles->coll->Close();
        (void)handles->client->Close();
    }
    if (m_closing_client)
        (void)m_closing_client->Close();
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
    return m_closure.load() == Closure::Reclaimed;
}

bbt_co_async result<void> MongoDbResource::OnStart() {
    if (m_closure.load() == Closure::Closing || m_closing_client)
        return result<void>::err(MakeError(
            ErrorCode::Overloaded,
            "Mongo component previous client has not been reclaimed"));
    if (m_options.Database().empty() && !m_options.Collection().empty())
        return result<void>::err(MakeError(ErrorCode::InvalidArgument, "default Mongo collection requires a database"));
    auto created = mongo::MongoClient::Create(m_options.Config());
    if (!created)
        return result<void>::err(std::move(created.error()));
    auto client = std::move(created).value();

    /**
     * 未能发布的客户端也要保留到停止钩子确认回收，不能把启动失败当成已收口。
     */
    auto seal_on_failure = boost::scope::make_scope_exit([&] {
        m_closing_client = std::move(client);
        m_closure.store(Closure::Closing);
        (void)m_closing_client->Close();
    });
    if (auto started = client->Start(); !started)
        return started;
    auto handles = std::make_shared<Handles>();
    handles->client = client;
    if (!m_options.Database().empty()) {
        auto db = client->GetDatabase(m_options.Database());
        if (!db)
            return result<void>::err(std::move(db.error()));
        handles->db = std::move(db).value();
        if (!m_options.Collection().empty()) {
            auto coll = handles->db->GetCollection(m_options.Collection());
            if (!coll)
                return result<void>::err(std::move(coll.error()));
            handles->coll = std::move(coll).value();
        }
    }
    m_closure.store(Closure::Open);
    std::atomic_store(&m_handles, std::move(handles));
    seal_on_failure.set_active(false);
    return result<void>::ok();
}

bbt_co_async result<void> MongoDbResource::OnStop(bbt::co::Deadline deadline) {
    if (m_closure.load() == Closure::Open) {
        auto handles = std::atomic_exchange(&m_handles, decltype(m_handles){});
        if (!handles)
            return result<void>::ok();
        m_closing_client = handles->client;
        m_closure.store(Closure::Closing);
        if (handles->coll)
            handles->coll->Close();

        /**
         * 即使 Shutdown 拒绝非法期限，已借出的数据库和集合也不能再接纳新操作。
         */
        (void)m_closing_client->Close();
    }
    if (!m_closing_client)
        return result<void>::ok();
    auto stopped = m_closing_client->Shutdown(deadline);
    if (!stopped)
        return stopped;
    m_closing_client.reset();
    m_closure.store(Closure::Reclaimed);
    return result<void>::ok();
}
}
