#pragma once

#include <atomic>
#include <memory>
#include <string>
#include <utility>
#include <bbt/framework/Component.hpp>
#include <bbt/infra/mongo/Client.hpp>
#include <bbt/infra/mongo/Database.hpp>

namespace bbt::framework {

/**
 * @brief 共享 Mongo 数据库和集合能力；组件独占客户端关闭权，驱动收口由 infra 执行。
 * 取得的句柄不拥有独立执行域；组件关闭客户端后，旧句柄也不能接纳新操作。
 */
class MongoDbResource final : public CoComponent {
public:
    /**
     * @brief 客户端配置与可选的默认数据库、集合。
     */
    class Options {
    public:
        /**
         * @brief 设置连接、worker 和队列配置。
         */
        Options& SetConfig(bbt::infra::mongo::MongoClientOptions config) {
            m_config = std::move(config);
            return *this;
        }

        /**
         * @brief 设置默认数据库，空字符串表示不配置。
         */
        Options& SetDatabase(std::string database) {
            m_database = std::move(database);
            return *this;
        }

        /**
         * @brief 设置默认集合；非空时必须同时配置默认数据库。
         */
        Options& SetCollection(std::string collection) {
            m_collection = std::move(collection);
            return *this;
        }

        const bbt::infra::mongo::MongoClientOptions& Config() const noexcept { return m_config; }
        const std::string& Database() const noexcept { return m_database; }
        const std::string& Collection() const noexcept { return m_collection; }

    private:
        bbt::infra::mongo::MongoClientOptions m_config{};
        std::string m_database;
        std::string m_collection;
    };

    /**
     * @brief 仅 Registry 经 ConstructKey 安装组件。
     */
    MongoDbResource(detail::ConstructKey key, Options options);

    /**
     * @brief 获取命名数据库句柄，不发起 I/O。组件未开启或已封口时返回 Closed。
     */
    result<std::shared_ptr<bbt::infra::mongo::Database>> Database(std::string name) const;

    /**
     * @brief 获取默认数据库。组件已开启但未配置默认数据库时返回 NotFound。
     */
    result<std::shared_ptr<bbt::infra::mongo::Database>> DefaultDatabase() const;

    /**
     * @brief 获取命名集合句柄，不发起 I/O。组件未开启或已封口时返回 Closed。
     */
    result<std::shared_ptr<bbt::infra::mongo::Collection>> Collection(std::string database, std::string collection) const;

    /**
     * @brief 获取默认集合。组件已开启但未配置默认集合时返回 NotFound。
     */
    result<std::shared_ptr<bbt::infra::mongo::Collection>> DefaultCollection() const;

    /**
     * @brief 读取已发布客户端的统计快照；未开启或已封口时返回 Closed。
     */
    result<bbt::infra::mongo::MongoStats> Stats() const;

    /**
     * @brief 在受管协程中热重载 Mongo 客户端配置与默认库集合。
     *
     * 执行顺序：参数与 deadline 预检 → 预建并启动候选客户端 → 复查期限与框架生命周期
     * 门禁并原子切换生效快照 → 锁外关闭旧句柄 → 派发 Reloaded 观察事件 → Shutdown 旧
     * 客户端与历史退役客户端。并发重载返回 Overloaded，非协程返回 InvalidContext，
     * 未开启或停止中返回 Closed；若旧客户端回收超时，新快照已生效且未回收客户端留在
     * 退役列表中供后续 CoReload/OnStop 继续推进并如实返回错误。
     */
    bbt_co_async result<void> CoReload(Options options, bbt::co::Deadline deadline = bbt::co::Deadline::max());

    /**
     * @brief 尚未开放或已开始拒绝新调用时为 true，不代表物理回收完成。
     */
    bool IsClosed() const noexcept;

    /**
     * @brief 仅在 Shutdown 确认当前与全部退役客户端物理回收后为 true。
     */
    bool IsReclaimed() const noexcept;

protected:
    ~MongoDbResource() noexcept override;
    bbt_co_async result<void> OnStart() override;
    bbt_co_async result<void> OnStop(bbt::co::Deadline deadline) override;

private:
    struct Handles;
    struct ReloadGate;
    enum class Closure {
        Open,
        Closing,
        Reclaimed
    };

    const Options m_options;
    std::shared_ptr<ReloadGate> m_reload_gate;
    std::shared_ptr<Handles> m_handles;

    /* hook 不重入；封口时摘除发布快照，超时只保留原客户端供下次 OnStop 续等。 */
    std::shared_ptr<bbt::infra::mongo::MongoClient> m_closing_client;
    std::atomic<Closure> m_closure{Closure::Open};

    friend class detail::Registry;
};

}
