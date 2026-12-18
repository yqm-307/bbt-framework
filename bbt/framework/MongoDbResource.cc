#include <bbt/framework/MongoDbResource.hpp>
#include <bbt/framework/internal/MongoWriteResult.hpp>
#include <bbt/framework/internal/PublishedResource.hpp>

#include <chrono>

#include <bbt/infra/mongo/Database.hpp>

namespace bbt::framework {
namespace {
constexpr auto kMongoShutdownBudget = std::chrono::seconds{5};
}

MongoDbResource::MongoDbResource(detail::ConstructKey key, Options options)
    : CoComponent(std::move(key)), m_options(std::move(options)) {}

bbt_co_async result<void> MongoDbResource::InsertOne(
    const bbt::infra::mongo::Document& doc,
    const bbt::infra::CallOptions& options) {
    auto write = detail::WithPublishedResource(m_handles, [&](auto& h) { return bbt_co_await h.coll->InsertOne(doc, options); });
    if (!write)
        return result<void>::err(std::move(write.error()));
    if (!write.value().acknowledged)
        return result<void>::err(MakeError(ErrorCode::OutcomeUnknown, "mongo insert_one unacknowledged"));
    return result<void>::ok();
}

bbt_co_async bbt::infra::result<std::optional<bbt::infra::mongo::Document>> MongoDbResource::FindOne(const bbt::infra::mongo::Document& filter,
                                                                                                     const bbt::infra::CallOptions& options) {
    return detail::WithPublishedResource(m_handles, [&](auto& h) { return bbt_co_await h.coll->FindOne(filter, options); });
}

bbt_co_async bbt::infra::result<bbt::infra::mongo::WriteResult> MongoDbResource::UpdateOne(const bbt::infra::mongo::Document& filter,
                                                                                           const bbt::infra::mongo::Document& update,
                                                                                           const bbt::infra::CallOptions& options) {
    return detail::WithPublishedResource(m_handles, [&](auto& h) { return bbt_co_await h.coll->UpdateOne(filter, update, options); });
}

bbt_co_async result<std::uint64_t> MongoDbResource::DeleteOne(
    const bbt::infra::mongo::Document& filter,
    const bbt::infra::CallOptions& options) {
    auto write = detail::WithPublishedResource(m_handles, [&](auto& h) { return bbt_co_await h.coll->DeleteOne(filter, options); });
    return detail::DeletedCount(std::move(write));
}

bbt_co_async bbt::infra::result<bbt::infra::mongo::WriteResult> MongoDbResource::InsertMany(const std::vector<bbt::infra::mongo::Document>& docs,
                                                                                            const bbt::infra::CallOptions& options) {
    return detail::WithPublishedResource(m_handles, [&](auto& h) { return bbt_co_await h.coll->InsertMany(docs, options); });
}

bbt_co_async bbt::infra::result<std::vector<bbt::infra::mongo::Document>> MongoDbResource::Find(const bbt::infra::mongo::Document& filter,
                                                                                                const bbt::infra::mongo::FindOptions& find_options,
                                                                                                const bbt::infra::CallOptions& options) {
    return detail::WithPublishedResource(m_handles, [&](auto& h) { return bbt_co_await h.coll->FindAll(filter, find_options, options); });
}

bbt_co_async bbt::infra::result<bbt::infra::mongo::WriteResult> MongoDbResource::UpdateMany(const bbt::infra::mongo::Document& filter,
                                                                                            const bbt::infra::mongo::Document& update,
                                                                                            const bbt::infra::CallOptions& options) {
    return detail::WithPublishedResource(m_handles, [&](auto& h) { return bbt_co_await h.coll->UpdateMany(filter, update, options); });
}

bbt_co_async result<std::uint64_t> MongoDbResource::DeleteMany(
    const bbt::infra::mongo::Document& filter,
    const bbt::infra::CallOptions& options) {
    auto write = detail::WithPublishedResource(m_handles, [&](auto& h) { return bbt_co_await h.coll->DeleteMany(filter, options); });
    return detail::DeletedCount(std::move(write));
}

bbt_co_async bbt::infra::result<std::uint64_t> MongoDbResource::CountDocuments(
    const bbt::infra::mongo::Document& filter,
    const bbt::infra::CallOptions& options) {
    return detail::WithPublishedResource(m_handles, [&](auto& h) { return bbt_co_await h.coll->CountDocuments(filter, options); });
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
        auto db = h.client->GetDatabase(std::move(database));
        if (!db)
            return result<std::shared_ptr<bbt::infra::mongo::Collection>>::err(std::move(db.error()));
        return db.value()->GetCollection(std::move(collection));
    });
}

MongoDbResource::~MongoDbResource() noexcept {
    Close();
}

result<void> MongoDbResource::OnStart() {
    auto created = bbt::infra::mongo::MongoClient::Create(m_options.Config());
    if (!created)
        return result<void>::err(std::move(created.error()));
    auto client = std::move(created).value();
    if (auto started = client->Start(); !started)
        return started;
    auto db = client->GetDatabase(m_options.Database());
    if (!db)
        return result<void>::err(std::move(db.error()));
    auto coll = db.value()->GetCollection(m_options.Collection());
    if (!coll)
        return result<void>::err(std::move(coll.error()));
    std::atomic_store(&m_handles, std::make_shared<Handles>(Handles{std::move(client), std::move(coll).value()}));
    return result<void>::ok();
}

result<void> MongoDbResource::OnStop() {
    Close();
    return result<void>::ok();
}

void MongoDbResource::Close() noexcept {
    if (IsClosed())
        return;
    auto handles = std::atomic_exchange(&m_handles, decltype(m_handles){});
    if (!handles) {
        m_closure.store(Closure::NoCollection);
        return;
    }
    handles->coll->Close();
    m_closure.store(Closure::CollectionClosed);
    const auto deadline = std::chrono::steady_clock::now() + kMongoShutdownBudget;
    if (auto stopped = handles->client->Shutdown(deadline); !stopped && stopped.error().code == ErrorCode::InvalidContext)
        (void)handles->client->Close();
}

} // namespace bbt::framework
