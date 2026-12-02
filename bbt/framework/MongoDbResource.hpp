#pragma once
/**
 * @brief 在多个服务间共享一个 MongoDB 集合，组件所有者负责关闭数据库。
 * 协程持有组件强引用即可读写。组件关闭后，新调用返回 Closed。
 * 组件管理数据库工作线程；关闭单个集合句柄只影响该句柄，不会停止同一数据库的其他集合。
 */

#include <atomic>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include <bbt/coroutine/coroutine.hpp>

#include <bbt/infra/NetworkTypes.hpp>
#include <bbt/infra/Result.hpp>
#include <bbt/infra/mongo/Bson.hpp>
#include <bbt/infra/mongo/Collection.hpp>
#include <bbt/infra/mongo/MongoClient.hpp>
#include <bbt/infra/mongo/MongoTypes.hpp>

#include <bbt/framework/Component.hpp>
#include <bbt/framework/Object.hpp>
#include <bbt/framework/Result.hpp>

namespace bbt::framework {

class MongoDbResource final : public CoComponent {
public:
    /**
     * @brief 组件装配选项：Mongo runtime 配置与目标集合。
     */
    class Options {
    public:
        /**
         * @brief 设置 runtime 配置（worker/队列等；MongoClient::Create 消费）。
         */
        Options& SetConfig(bbt::infra::mongo::MongoClientOptions config) {
            m_config = std::move(config);
            return *this;
        }
        /**
         * @brief 设置目标集合（database + collection）。
         */
        Options& SetTarget(std::string database, std::string collection) {
            m_database = std::move(database);
            m_collection = std::move(collection);
            return *this;
        }
        /**
         * @brief runtime 配置。
         */
        const bbt::infra::mongo::MongoClientOptions& Config() const noexcept {
            return m_config;
        }
        /**
         * @brief 目标集合。
         */
        const std::string& DatabaseName() const noexcept { return m_database; }
        const std::string& CollectionName() const noexcept { return m_collection; }

    private:
        bbt::infra::mongo::MongoClientOptions m_config{};
        std::string m_database;
        std::string m_collection;
    };

    /**
     * @brief 受控构造：仅 Registry 安装路径可达（ConstructKey passkey）。
     */
    MongoDbResource(detail::ConstructKey key, Options options);

    /**
     * @brief 在协程中用 bbt_co_await 调用已启动的集合。
     * UpdateMany 和 DeleteMany 不接受空过滤条件；Find 必须指定 limit。超过允许范围返回 InvalidArgument。
     * DeleteOne 和 DeleteMany 缺少确认计数时返回 OutcomeUnknown，不将缺失视为零。
     */
    bbt_co_async(bbt::infra::result<void>) InsertOne(
        const bbt::infra::mongo::Document& doc,
        const bbt::infra::CallOptions& options);
    bbt_co_async(
        bbt::infra::result<std::optional<bbt::infra::mongo::Document>>)
        FindOne(const bbt::infra::mongo::Document& filter,
                const bbt::infra::CallOptions& options);
    bbt_co_async(bbt::infra::result<bbt::infra::mongo::WriteResult>)
        UpdateOne(const bbt::infra::mongo::Document& filter,
                  const bbt::infra::mongo::Document& update,
                  const bbt::infra::CallOptions& options);
    bbt_co_async(bbt::infra::result<std::uint64_t>) DeleteOne(
        const bbt::infra::mongo::Document& filter,
        const bbt::infra::CallOptions& options);

    bbt_co_async(bbt::infra::result<bbt::infra::mongo::WriteResult>)
        InsertMany(const std::vector<bbt::infra::mongo::Document>& docs,
                   const bbt::infra::CallOptions& options);
    bbt_co_async(
        bbt::infra::result<std::vector<bbt::infra::mongo::Document>>)
        Find(const bbt::infra::mongo::Document& filter,
             const bbt::infra::mongo::FindOptions& find_options,
             const bbt::infra::CallOptions& options);
    bbt_co_async(bbt::infra::result<bbt::infra::mongo::WriteResult>)
        UpdateMany(const bbt::infra::mongo::Document& filter,
                   const bbt::infra::mongo::Document& update,
                   const bbt::infra::CallOptions& options);
    bbt_co_async(bbt::infra::result<std::uint64_t>) DeleteMany(
        const bbt::infra::mongo::Document& filter,
        const bbt::infra::CallOptions& options);
    bbt_co_async(bbt::infra::result<std::uint64_t>) CountDocuments(
        const bbt::infra::mongo::Document& filter,
        const bbt::infra::CallOptions& options);

    /**
     * @brief 是否已开始关闭组件。此标志变为 true 时，工作线程未必已经退出。
     */
    bool IsClosed() const noexcept;

    /**
     * @brief 主集合已关闭且客户端物理回收已确认。
     */
    bool coll_closed() const noexcept;

    /**
     * @brief 从已启动的数据库取得另一个集合句柄；这些句柄共用工作线程，关闭一个不影响其他句柄。
     */
    bbt::infra::result<std::shared_ptr<bbt::infra::mongo::Collection>>
    SiblingCollection(std::string database, std::string collection);

protected:
    /**
     * 析构时也会尝试关闭尚未收口的资源。
     */
    ~MongoDbResource() noexcept override;
    MongoDbResource(const MongoDbResource&) = delete;
    MongoDbResource& operator=(const MongoDbResource&) = delete;

    /**
     * @brief 校验配置，启动数据库并获取目标集合；任一步失败都返回相应错误。
     */
    result<void> OnStart() override;

    /**
     * @brief 先关闭集合句柄，再关闭客户端并等待工作线程退出。
     * 等待超期返回错误并保留客户端供重试；停止成功不代表在途写入在服务端已有确定结果。
     */
    result<void> OnStop() override;

private:
    result<void> Close();

    const Options m_options;
    struct Handles {
        std::shared_ptr<bbt::infra::mongo::MongoClient> client;
        std::shared_ptr<bbt::infra::mongo::Collection> coll;
    };
    std::shared_ptr<Handles> m_handles;

    /* Lifecycle hooks are serialized; keep the close owner separate from published handles. */
    std::shared_ptr<bbt::infra::mongo::MongoClient> m_closing_client;
    enum class Closure {
        Open,
        Closing,
        NoCollection,
        CollectionClosed
    };
    std::atomic<Closure> m_closure{Closure::Open};

    friend class detail::Registry;
};

} // namespace bbt::framework
