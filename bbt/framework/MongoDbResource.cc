#include <bbt/framework/MongoDbResource.hpp>
#include <bbt/framework/internal/PublishedResource.hpp>

#include <chrono>

namespace bbt::framework {

namespace {
namespace mongo = bbt::infra::mongo;

result<std::shared_ptr<mongo::Collection>> GetCollection(
    mongo::MongoClient& client, std::string database, std::string collection) {
    auto db = client.GetDatabase(std::move(database));
    if (!db)
        return result<std::shared_ptr<mongo::Collection>>::err(std::move(db).error());
    return db.value()->GetCollection(std::move(collection));
}

result<std::uint64_t> DeletedCount(result<mongo::WriteResult> write) {
    if (!write)
        return result<std::uint64_t>::err(std::move(write).error());
    if (const auto& count = write.value().deleted_count; count)
        return result<std::uint64_t>::ok(*count);
    return result<std::uint64_t>::err(
        MakeError(ErrorCode::OutcomeUnknown, "mongo delete count unavailable"));
}

result<void> CloseClient(mongo::MongoClient& client, const mongo::MongoClientOptions& config) {
    bbt::infra::CloseOptions options;
    options.wait_release = true;
    options.deadline = std::chrono::steady_clock::now() + config.server_selection_timeout +
                       config.connect_timeout + config.socket_timeout + config.wait_queue_timeout;
    auto closed = client.Close(options);
    if (!closed && closed.error().code == ErrorCode::InvalidContext)
        (void)client.Close();
    return closed;
}
}

MongoDbResource::MongoDbResource(detail::ConstructKey key, Options options)
    : CoComponent(std::move(key)), m_options(std::move(options)) {}

bbt_co_async(bbt::infra::result<void>) MongoDbResource::InsertOne(
    const bbt::infra::mongo::Document& doc,
    const bbt::infra::CallOptions& options) {
    bbt_co_return detail::WithPublishedResource(m_handles, [&](auto& h) {
        auto write = bbt_co_await h.coll->InsertOne(doc, options);
        if (!write)
            return result<void>::err(std::move(write).error());
        return result<void>::ok();
    });
}

bbt_co_async(
    bbt::infra::result<std::optional<bbt::infra::mongo::Document>>)
    MongoDbResource::FindOne(const bbt::infra::mongo::Document& filter,
                             const bbt::infra::CallOptions& options) {
    bbt_co_return detail::WithPublishedResource(m_handles, [&](auto& h) { return bbt_co_await h.coll->FindOne(filter, options); });
}

bbt_co_async(bbt::infra::result<bbt::infra::mongo::WriteResult>)
    MongoDbResource::UpdateOne(const bbt::infra::mongo::Document& filter,
                               const bbt::infra::mongo::Document& update,
                               const bbt::infra::CallOptions& options) {
    bbt_co_return detail::WithPublishedResource(m_handles, [&](auto& h) { return bbt_co_await h.coll->UpdateOne(filter, update, options); });
}

bbt_co_async(bbt::infra::result<std::uint64_t>) MongoDbResource::DeleteOne(
    const bbt::infra::mongo::Document& filter,
    const bbt::infra::CallOptions& options) {
    bbt_co_return detail::WithPublishedResource(m_handles, [&](auto& h) {
        return DeletedCount(bbt_co_await h.coll->DeleteOne(filter, options));
    });
}

bbt_co_async(bbt::infra::result<bbt::infra::mongo::WriteResult>)
    MongoDbResource::InsertMany(const std::vector<bbt::infra::mongo::Document>& docs,
                                const bbt::infra::CallOptions& options) {
    bbt_co_return detail::WithPublishedResource(m_handles, [&](auto& h) { return bbt_co_await h.coll->InsertMany(docs, options); });
}

bbt_co_async(
    bbt::infra::result<std::vector<bbt::infra::mongo::Document>>)
    MongoDbResource::Find(const bbt::infra::mongo::Document& filter,
                          const bbt::infra::mongo::FindOptions& find_options,
                          const bbt::infra::CallOptions& options) {
    bbt_co_return detail::WithPublishedResource(m_handles, [&](auto& h) {
        return bbt_co_await h.coll->FindAll(filter, find_options, options);
    });
}

bbt_co_async(bbt::infra::result<bbt::infra::mongo::WriteResult>)
    MongoDbResource::UpdateMany(const bbt::infra::mongo::Document& filter,
                                const bbt::infra::mongo::Document& update,
                                const bbt::infra::CallOptions& options) {
    bbt_co_return detail::WithPublishedResource(m_handles, [&](auto& h) { return bbt_co_await h.coll->UpdateMany(filter, update, options); });
}

bbt_co_async(bbt::infra::result<std::uint64_t>) MongoDbResource::DeleteMany(
    const bbt::infra::mongo::Document& filter,
    const bbt::infra::CallOptions& options) {
    bbt_co_return detail::WithPublishedResource(m_handles, [&](auto& h) {
        return DeletedCount(bbt_co_await h.coll->DeleteMany(filter, options));
    });
}

bbt_co_async(bbt::infra::result<std::uint64_t>) MongoDbResource::CountDocuments(
    const bbt::infra::mongo::Document& filter,
    const bbt::infra::CallOptions& options) {
    bbt_co_return detail::WithPublishedResource(m_handles, [&](auto& h) { return bbt_co_await h.coll->CountDocuments(filter, options); });
}

bool MongoDbResource::IsClosed() const noexcept {
    return m_closure.load() != Closure::Open;
}

bool MongoDbResource::coll_closed() const noexcept {
    return m_closure.load() == Closure::CollectionClosed;
}

bbt::infra::result<std::shared_ptr<bbt::infra::mongo::Collection>>
MongoDbResource::SiblingCollection(std::string database, std::string collection) {
    return detail::WithPublishedResource(m_handles, [&](auto& h) {
        return GetCollection(*h.client, std::move(database), std::move(collection));
    });
}

MongoDbResource::~MongoDbResource() noexcept {
    (void)Close();
}

result<void> MongoDbResource::OnStart() {
    auto created = mongo::MongoClient::Create(m_options.Config());
    if (!created)
        return result<void>::err(std::move(created.error()));
    auto client = std::move(created).value();
    if (auto started = client->Start(); !started)
        return started;
    auto coll = GetCollection(*client, m_options.DatabaseName(), m_options.CollectionName());
    if (!coll) {
        (void)CloseClient(*client, m_options.Config());
        return result<void>::err(std::move(coll.error()));
    }
    std::atomic_store(&m_handles, std::make_shared<Handles>(Handles{std::move(client), std::move(coll).value()}));
    return result<void>::ok();
}

result<void> MongoDbResource::OnStop() {
    return Close();
}

result<void> MongoDbResource::Close() {
    if (m_closure.load() == Closure::Open) {
        auto handles = std::atomic_exchange(&m_handles, decltype(m_handles){});
        if (!handles) {
            m_closure.store(Closure::NoCollection);
            return result<void>::ok();
        }
        m_closing_client = handles->client;
        m_closure.store(Closure::Closing);
        handles->coll->Close();
    }
    if (!m_closing_client)
        return result<void>::ok();
    auto closed = CloseClient(*m_closing_client, m_options.Config());
    if (!closed)
        return closed;
    m_closing_client.reset();
    m_closure.store(Closure::CollectionClosed);
    return closed;
}

} // namespace bbt::framework
