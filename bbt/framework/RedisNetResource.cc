#include <bbt/framework/RedisNetResource.hpp>

namespace bbt::framework {

RedisNetResource::RedisNetResource(detail::ConstructKey key, Options options)
    : CoComponent(std::move(key)), m_options(std::move(options)) {}

RedisNetResource::~RedisNetResource() noexcept {
    CloseClient();
}

bool RedisNetResource::IsClosed() const noexcept {
    return !LoadClient();
}

bbt_co_async result<void> RedisNetResource::OnStart() {
    auto source = bbt_co_await BorrowNetworkSource();
    if (!source)
        return result<void>::err(std::move(source.error()));
    auto client = bbt::infra::redis::CoRedisCli::Create(
        std::move(source).value(), m_options.Address(), m_options.Handshake());
    if (!client)
        return result<void>::err(std::move(client.error()));
    std::atomic_store(&m_client, std::move(client).value());
    return result<void>::ok();
}

bbt_co_async result<void> RedisNetResource::OnStop(bbt::co::Deadline) {
    CloseClient();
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
