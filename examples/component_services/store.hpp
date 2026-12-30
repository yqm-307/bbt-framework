/**
 * 电商商品/购物车示例的复用业务模块。
 *
 * 业务故事：PriceBook 组件保存价目与购物车行，CatalogService 在启动时写入
 * 目录价，CartService 在启动时读取所绑定的价目实例并写入购物车行；装配方通过
 * 启动前静态绑定决定两个服务共享或各自使用哪个 "pricing" 实例，运行中通过
 * PriceBook::CoReload 原地更新单价并经 CoObserve 派发 Reloaded 通知。
 *
 * 本头只演示公开受管面：CoComponent/CoService、启动前绑定、不获取 Registry 全局锁的
 * GetComponent<C>(role)、生命周期 hook 与 CoCommitReload。同一份头被主例程
 * 与独立 node 进程各自装配——进程内共享的是组件实例，跨进程只共享代码，不共享对象。
 */
#pragma once

#include <atomic>
#include <climits>
#include <cstdint>
#include <functional>
#include <map>
#include <mutex>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/framework/Framework.hpp>

namespace shop {

/**
 * 只在本业务命名空间内收窄框架名字：这些是公开受管面，写全限定名会淹没
 * 业务语义。不做全局 using namespace，消费者不受影响。
 */
namespace fw = bbt::framework;
using bbt::framework::ErrorCode;
using bbt::framework::MakeError;
using bbt::framework::result;
using bbt::framework::detail::ConstructKey;

/**
 * @brief 两个服务共同绑定的组件逻辑名。
 */
inline constexpr std::string_view kPricingSlot = "pricing";

/**
 * @brief 示例 journal 行输出口；由 main 注入（写入 journal 文件并回显）。
 */
using JournalFn = std::function<void(const std::string&)>;

inline std::mutex& JournalMutex() {
    static std::mutex m;
    return m;
}

inline JournalFn& JournalSink() {
    static JournalFn sink;
    return sink;
}

/**
 * @brief 注入 journal 输出口；只在启动阶段调用一次。
 */
inline void SetJournal(JournalFn sink) {
    std::lock_guard<std::mutex> lk(JournalMutex());
    JournalSink() = std::move(sink);
}

/**
 * @brief 输出一行 `event=... k=v`；值不得含空格（驱动器按空格分词）。
 */
inline void Emit(const std::string& line) {
    JournalFn sink;
    {
        std::lock_guard<std::mutex> lk(JournalMutex());
        sink = JournalSink();
    }
    if (sink)
        sink(line);
}

/**
 * @brief 共享的价格/购物车组件。只能经 CoApp::CoInstallComponent 创建。
 */
class PriceBook final : public fw::CoComponent {
public:
    /**
     * @brief 装配参数：版本、目录单价、停止时挂起毫秒、是否让 OnStart 失败。
     */
    struct Options {
        int version = 1;
        int unit_price_cents = 0;
        int halt_ms = 0;
        bool fail_start = false;
    };

    explicit PriceBook(ConstructKey key, Options o)
        : fw::CoComponent(key),
          m_version(o.version),
          m_halt_ms(o.halt_ms),
          m_fail_start(o.fail_start),
          m_instance_seq(++s_instance_seq),
          m_unit_price(o.unit_price_cents) {
        ++s_constructed;
        ++s_live;
    }

    int Version() const noexcept { return m_version; }
    int UnitPriceCents() const noexcept {
        return m_unit_price.load(std::memory_order_acquire);
    }
    int ReloadVersion() const noexcept {
        return m_reload_version.load(std::memory_order_acquire);
    }
    int InstanceSeq() const noexcept { return m_instance_seq; }
    int CatalogSize() const {
        return Locked([this] { return int(m_catalog.size()); });
    }

    /**
     * @brief 写入一条目录价；由 CatalogService 在启动时调用。
     */
    void AddCatalogItem(const std::string& sku, int price_cents) {
        LockedVoid([&] { m_catalog[sku] = price_cents; });
    }

    /**
     * @brief 追加购物车行（同 sku 数量累加）；由 CartService 在启动时调用。
     */
    void AddCartLine(const std::string& sku, int qty, int unit_price_cents) {
        LockedVoid([&] {
            m_cart_qty[sku] += qty;
            m_cart_total_cents += qty * unit_price_cents;
        });
    }
    int CartQuantity(const std::string& sku) const {
        return Locked([&] {
            auto it = m_cart_qty.find(sku);
            return it == m_cart_qty.end() ? 0 : it->second;
        });
    }
    int CartTotalCents() const {
        return Locked([this] { return m_cart_total_cents; });
    }

    /**
     * @brief 在受管协程中原地重载单价并通知 CoObserve 订阅者。
     */
    bbt_co_async result<void> CoReload(int new_unit_price_cents) {
        if (!bbt::co::IsInCoroutineContext())
            return result<void>::err(MakeError(
                ErrorCode::InvalidContext,
                "PriceBook::CoReload requires coroutine context"));
        if (new_unit_price_cents < 0 || new_unit_price_cents > INT_MAX / 2)
            return result<void>::err(MakeError(
                ErrorCode::InvalidArgument,
                "PriceBook::CoReload: invalid unit price"));
        int reload_version = 0;
        return bbt_co_await CoCommitReload(
            [&] {
                m_unit_price.store(new_unit_price_cents, std::memory_order_release);
                reload_version = m_reload_version.fetch_add(1, std::memory_order_acq_rel) + 1;
            },
            [&] {
                Emit("event=price_reload instance_seq=" + std::to_string(m_instance_seq) +
                     " unit_price=" + std::to_string(new_unit_price_cents) +
                     " reload_version=" + std::to_string(reload_version));
            });
    }

    /**
     * 跨实例的阶段计数：用于断言"只创建一次/只存活一个"，不参与业务。
     */
    inline static std::atomic<int> s_constructed{0};
    inline static std::atomic<int> s_live{0};
    inline static std::atomic<int> s_install{0};
    inline static std::atomic<int> s_start{0};
    inline static std::atomic<int> s_stop{0};
    inline static std::atomic<int> s_uninstall{0};

protected:
    ~PriceBook() noexcept override {
        --s_live;
        /**
         * noexcept 析构里不外传 journal 的分配失败。
         */
        try {
            Emit("event=component_destroy name=" + std::string(kPricingSlot) +
                 " version=" + std::to_string(m_version) +
                 " instance_seq=" + std::to_string(m_instance_seq));
        } catch (...) {
        }
    }

    result<void> OnInstall() override {
        ++s_install;
        Emit("event=component_hook name=" + std::string(kPricingSlot) +
             " phase=install version=" + std::to_string(m_version) +
             " instance_seq=" + std::to_string(m_instance_seq));
        return result<void>::ok();
    }

    bbt_co_async result<void> OnStart() override {
        ++s_start;
        Emit("event=component_hook name=" + std::string(kPricingSlot) +
             " phase=start version=" + std::to_string(m_version) +
             " instance_seq=" + std::to_string(m_instance_seq));
        if (m_fail_start)
            return result<void>::err(MakeError(
                ErrorCode::InternalError,
                "PriceBook: start refused (demo)"));
        return result<void>::ok();
    }

    bbt_co_async result<void> OnStop(bbt::co::Deadline) override {
        ++s_stop;
        /**
         * 真实挂起：证明 hook 在受管协程中执行，有限 deadline 覆盖它。
         */
        if (m_halt_ms > 0)
            bbtco_sleep(m_halt_ms);
        Emit("event=component_hook name=" + std::string(kPricingSlot) +
             " phase=stop version=" + std::to_string(m_version) +
             " instance_seq=" + std::to_string(m_instance_seq));
        return result<void>::ok();
    }

    void OnUninstall() override {
        ++s_uninstall;
        Emit("event=component_hook name=" + std::string(kPricingSlot) +
             " phase=uninstall version=" + std::to_string(m_version) +
             " instance_seq=" + std::to_string(m_instance_seq));
    }

private:
    template <class F>
    int Locked(F&& f) const {
        std::lock_guard<std::mutex> lk(m_mtx);
        return f();
    }
    template <class F>
    void LockedVoid(F&& f) {
        std::lock_guard<std::mutex> lk(m_mtx);
        f();
    }

    const int m_version;
    const int m_halt_ms;
    const bool m_fail_start;
    const int m_instance_seq;

    mutable std::mutex m_mtx;
    std::atomic<int> m_unit_price{0};
    std::atomic<int> m_reload_version{1};
    std::map<std::string, int> m_catalog;
    std::map<std::string, int> m_cart_qty;
    int m_cart_total_cents = 0;

    inline static std::atomic<int> s_instance_seq{0};
    friend class bbt::framework::detail::Registry;
};

/**
 * @brief 目录服务：安装时声明式绑定 "pricing"，启动时写入目录价。
 */
class CatalogService final
    : public fw::CoService<PriceBook> {
public:
    static constexpr std::string_view kServiceName = "catalog";

    explicit CatalogService(ConstructKey key)
        : fw::CoService<PriceBook>(key) {}

protected:
    ~CatalogService() noexcept override = default;

    result<void> OnInstall() override {
        Emit("event=service_hook service=catalog phase=install");
        return result<void>::ok();
    }

    bbt_co_async result<void> OnStart() override {
        Emit("event=service_hook service=catalog phase=start");

        /* 启动期拓扑已冻结，GetComponent 直接从本服务只读绑定表不获取 Registry 全局锁返回 PriceBook*。 */
        auto book_r = GetComponent<PriceBook>(kPricingSlot);
        if (!book_r)
            return result<void>::err(std::move(book_r.error()));
        PriceBook* book = book_r.value();
        book->AddCatalogItem("sku-widget", book->UnitPriceCents());
        Emit("event=catalog_start instance_seq=" +
             std::to_string(book->InstanceSeq()) + " unit_price=" +
             std::to_string(book->UnitPriceCents()) + " catalog_items=" +
             std::to_string(book->CatalogSize()));
        return result<void>::ok();
    }

    bbt_co_async result<void> OnStop(bbt::co::Deadline) override {
        Emit("event=service_hook service=catalog phase=stop");
        return result<void>::ok();
    }

    void OnUninstall() override {
        Emit("event=service_hook service=catalog phase=uninstall");
    }

    friend class bbt::framework::detail::Registry;
};

/**
 * @brief 购物车服务：启动时从冻结绑定读取价目实例并写入购物车行。
 */
class CartService final : public fw::CoService<PriceBook> {
public:
    static constexpr std::string_view kServiceName = "cart";

    /* 启动时写入的行数。 */
    static constexpr int kQtyPerBinding = 2;

    explicit CartService(ConstructKey key)
        : fw::CoService<PriceBook>(key) {}

protected:
    ~CartService() noexcept override = default;

    result<void> OnInstall() override {
        Emit("event=service_hook service=cart phase=install");
        return result<void>::ok();
    }

    bbt_co_async result<void> OnStart() override {
        Emit("event=service_hook service=cart phase=start");
        auto book_r = GetComponent<PriceBook>(kPricingSlot);
        if (!book_r)
            return result<void>::err(std::move(book_r.error()));
        PriceBook* book = book_r.value();
        book->AddCartLine("sku-widget", kQtyPerBinding, book->UnitPriceCents());
        Emit("event=cart_start instance_seq=" +
             std::to_string(book->InstanceSeq()) + " unit_price=" +
             std::to_string(book->UnitPriceCents()) + " cart_total=" +
             std::to_string(book->CartTotalCents()));
        return result<void>::ok();
    }

    bbt_co_async result<void> OnStop(bbt::co::Deadline) override {
        Emit("event=service_hook service=cart phase=stop");
        return result<void>::ok();
    }

    void OnUninstall() override {
        Emit("event=service_hook service=cart phase=uninstall");
    }

    friend class bbt::framework::detail::Registry;
};

} // namespace shop
