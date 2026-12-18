#pragma once

/**
 * @file MongoDbResource.hpp
 * @brief 在多个服务间共享一个 MongoDB 集合，组件拥有并负责关闭 MongoClient。
 * 协程持有组件强引用即可读写。组件关闭后，新调用返回 Closed。
 * 客户端管理工作线程；关闭单个集合句柄不影响其兄弟句柄。
 */
#include <atomic>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include <bbt/coroutine/syntax/Async.hpp>

#include <bbt/infra/common/NetworkTypes.hpp>
#include <bbt/infra/common/Result.hpp>
#include <bbt/infra/mongo/Bson.hpp>
#include <bbt/infra/mongo/Collection.hpp>
#include <bbt/infra/mongo/Client.hpp>
#include <bbt/infra/mongo/Types.hpp>

#include <bbt/framework/Component.hpp>
#include <bbt/framework/Object.hpp>
#include <bbt/framework/Result.hpp>

namespace bbt::framework {

class MongoDbResource final : public CoComponent {
public:
    /**
     * @brief 组件装配选项：Mongo 客户端配置与目标数据库、集合。
     */
    class Options {
    public:
        /**
         * @brief 设置客户端配置（连接、worker 和队列预算）。
         */
        Options& SetConfig(bbt::infra::mongo::MongoClientOptions config) {
            m_config = std::move(config);
            return *this;
        }
        Options& SetDatabase(std::string database) {
            m_database = std::move(database);
            return *this;
        }
        Options& SetCollection(std::string collection) {
            m_collection = std::move(collection);
            return *this;
        }

        /**
         * @brief 客户端配置。
         */
        const bbt::infra::mongo::MongoClientOptions& Config() const noexcept {
            return m_config;
        }
        const std::string& Database() const noexcept { return m_database; }
        const std::string& Collection() const noexcept { return m_collection; }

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
     * InsertOne 只在写入已确认时成功；DeleteOne 和 DeleteMany 只返回已确认的删除数，否则返回 OutcomeUnknown。
     * UpdateOne、UpdateMany 和 InsertMany 保留原始 WriteResult，由调用方判断确认状态与所需计数。
     */
    bbt_co_async result<void> InsertOne(
        const bbt::infra::mongo::Document& doc,
        const bbt::infra::CallOptions& options);
    bbt_co_async bbt::infra::result<std::optional<bbt::infra::mongo::Document>> FindOne(const bbt::infra::mongo::Document& filter,
                                                                                        const bbt::infra::CallOptions& options);
    bbt_co_async bbt::infra::result<bbt::infra::mongo::WriteResult> UpdateOne(const bbt::infra::mongo::Document& filter,
                                                                              const bbt::infra::mongo::Document& update,
                                                                              const bbt::infra::CallOptions& options);
    bbt_co_async result<std::uint64_t> DeleteOne(
        const bbt::infra::mongo::Document& filter,
        const bbt::infra::CallOptions& options);

    bbt_co_async bbt::infra::result<bbt::infra::mongo::WriteResult> InsertMany(const std::vector<bbt::infra::mongo::Document>& docs,
                                                                               const bbt::infra::CallOptions& options);
    bbt_co_async bbt::infra::result<std::vector<bbt::infra::mongo::Document>> Find(const bbt::infra::mongo::Document& filter,
                                                                                   const bbt::infra::mongo::FindOptions& find_options,
                                                                                   const bbt::infra::CallOptions& options);
    bbt_co_async bbt::infra::result<bbt::infra::mongo::WriteResult> UpdateMany(const bbt::infra::mongo::Document& filter,
                                                                               const bbt::infra::mongo::Document& update,
                                                                               const bbt::infra::CallOptions& options);
    bbt_co_async result<std::uint64_t> DeleteMany(
        const bbt::infra::mongo::Document& filter,
        const bbt::infra::CallOptions& options);
    bbt_co_async bbt::infra::result<std::uint64_t> CountDocuments(
        const bbt::infra::mongo::Document& filter,
        const bbt::infra::CallOptions& options);

    /**
     * @brief 是否已开始关闭组件。此标志变为 true 时，工作线程未必已经退出。
     */
    bool IsClosed() const noexcept;
    /**
     * @brief 主集合句柄是否已关闭；这不表示数据库工作线程已经退出。
     */
    bool coll_closed() const noexcept;

    /**
     * @brief 从同一客户端的指定数据库取得另一个集合句柄；这些句柄共用工作线程，关闭一个不影响其他句柄。
     */
    bbt::infra::result<std::shared_ptr<bbt::infra::mongo::Collection>>
    SiblingCollection(std::string database, std::string collection);

protected:
    /**
     * 析构时也会关闭资源；重复关闭无效。
     */
    ~MongoDbResource() noexcept override;
    MongoDbResource(const MongoDbResource&) = delete;
    MongoDbResource& operator=(const MongoDbResource&) = delete;

    /**
     * @brief 校验配置，启动数据库并获取目标集合；任一步失败都返回相应错误。
     */
    result<void> OnStart() override;

    /**
     * @brief 先关闭集合句柄，再封口客户端并限时等待工作线程退出。
     * 无法等待或超过回收期限时，由客户端继续收尾。停止完成不证明已提交写操作的结果。
     */
    result<void> OnStop() override;

private:
    void Close() noexcept;

    const Options m_options;
    struct Handles {
        std::shared_ptr<bbt::infra::mongo::MongoClient> client;
        std::shared_ptr<bbt::infra::mongo::Collection> coll;
    };
    std::shared_ptr<Handles> m_handles;
    enum class Closure {
        Open,
        NoCollection,
        CollectionClosed
    };
    std::atomic<Closure> m_closure{Closure::Open};

    friend class detail::Registry;
};

} // namespace bbt::framework
