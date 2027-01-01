/**
 * 用相同业务类型分别为各服务装配私有组件（Share-Nothing 隔离）。
 * 命令行选择 cart 服务的初始单价配置，验证服务之间互不共享运行期实例。
 */

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <climits>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <mutex>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include <unistd.h>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/framework/Framework.hpp>
#include <bbt/framework/HostRuntime.hpp>

#include "store.hpp"

namespace fw = bbt::framework;
using namespace std::chrono_literals;

namespace {

struct Args {
    std::string mode;
    std::string journal;
    std::string cart_target = "cart-private";
    int price = 0;
};

std::mutex g_journal_mtx;
std::ofstream g_journal;
int g_checks = 0;

void Journal(const std::string& line) {
    std::lock_guard lock(g_journal_mtx);
    g_journal << line << '\n';
    g_journal.flush();
}

void Check(bool ok, const std::string& name) {
    ++g_checks;
    Journal("event=check name=" + name + " ok=" + (ok ? "1" : "0"));
    std::printf("%s %s\n", ok ? "PASS" : "FAIL", name.c_str());
    if (!ok)
        throw std::runtime_error(name);
}

template <class T>
T Require(fw::result<T> result) {
    if (!result)
        throw std::runtime_error(result.error().message);
    return std::move(result.value());
}

void Require(fw::result<void> result) {
    if (!result)
        throw std::runtime_error(result.error().message);
}

fw::LifecycleOptions Deadline() {
    return fw::LifecycleOptions{}.SetDeadline(std::chrono::steady_clock::now() + 2s);
}

fw::ObjectState StateOf(const fw::ObjectHandle& object) {
    return Require(object.Info()).state;
}

fw::TypeId RegisterShop(fw::CoApp& app) {
    fw::ServiceTypeSpec spec;
    spec.RequireRole<shop::PriceBook>(std::string(shop::kPricingSlot));
    Require(app.RegisterServiceType<shop::CatalogService>("shop.catalog", spec));
    Require(app.RegisterServiceType<shop::CartService>("shop.cart", spec));
    return Require(app.RegisterComponentType<shop::PriceBook>("shop.price_book"));
}

bbt_co_async void RunShared(const std::string& cart_target) {
    auto app = fw::CoApp::Create(fw::AppOptions{});
    const auto prices = RegisterShop(*app);
    Require(bbt_co_await app->CoStart());

    const int cart_price = cart_target == "cart-private" ? 1500 : 1800;
    const int cart_version = cart_target == "cart-private" ? 2 : 3;

    fw::DynamicServiceSpec catalog_spec("shop.catalog", "catalog-east");
    catalog_spec.AddComponent(std::string(shop::kPricingSlot), prices, shop::PriceBook::Options{1, 1000, 20});
    auto catalog = Require(bbt_co_await app->CoCreateService(std::move(catalog_spec)));
    auto catalog_price = Require(app->FindServiceComponent<shop::PriceBook>(catalog, shop::kPricingSlot));

    fw::DynamicServiceSpec cart_spec("shop.cart", "cart-east");
    cart_spec.AddComponent(std::string(shop::kPricingSlot), prices, shop::PriceBook::Options{cart_version, cart_price});
    auto cart = Require(bbt_co_await app->CoCreateService(std::move(cart_spec)));
    auto cart_private = Require(app->FindServiceComponent<shop::PriceBook>(cart, shop::kPricingSlot));
    Check(StateOf(catalog_price) == fw::ObjectState::Installed && StateOf(cart) == fw::ObjectState::Installed, "hot_install_not_started");
    Check(catalog_price.Id() != cart_private.Id(), "services_own_distinct_price_books");

    struct ObservedState {
        std::mutex mtx;
        std::vector<fw::ObjectStateEvent> events;
    };
    auto obs = std::make_shared<ObservedState>();
    auto WaitObserved = [obs](auto pred, fw::ObjectStateEvent* out = nullptr) {
        const auto until = std::chrono::steady_clock::now() + 2s;
        while (std::chrono::steady_clock::now() < until) {
            {
                std::lock_guard lock(obs->mtx);
                for (auto it = obs->events.rbegin(); it != obs->events.rend(); ++it) {
                    if (pred(*it)) {
                        if (out)
                            *out = *it;
                        return true;
                    }
                }
            }
            bbtco_sleep(1);
        }
        return false;
    };
    auto observer = Require(app->CoObserve(app->Handle(), catalog_price,
                                           [obs](const fw::ObjectStateEvent& event) {
                                               std::lock_guard lock(obs->mtx);
                                               obs->events.push_back(event);
                                           }));

    /* R5：直接启停或卸载组件句柄会被拒绝，必须通过所属服务驱动。 */
    const auto direct_start = bbt_co_await app->CoStartObject(catalog_price, Deadline());
    const auto direct_stop = bbt_co_await app->CoStopObject(cart_private, Deadline());
    Check(!direct_start && direct_start.error().code == fw::ErrorCode::InvalidArgument &&
              !direct_stop && direct_stop.error().code == fw::ErrorCode::InvalidArgument,
          "direct_component_lifecycle_rejected");

    Require(bbt_co_await app->CoStartObject(catalog, Deadline()));
    Require(bbt_co_await app->CoStartObject(cart, Deadline()));
    Check(StateOf(cart) == fw::ObjectState::Running && StateOf(catalog) == fw::ObjectState::Running, "both_services_running");

    auto catalog_book = Require(app->GetServiceComponent<shop::PriceBook>(catalog, shop::kPricingSlot));
    auto cart_book = Require(app->GetServiceComponent<shop::PriceBook>(cart, shop::kPricingSlot));
    Check(catalog_book.get() != cart_book.get(), "component_instances_isolated");

    fw::ObjectStateEvent running_ev{};
    const bool saw_running = WaitObserved([](const fw::ObjectStateEvent& ev) { return ev.state == fw::ObjectState::Running; }, &running_ev);
    Check(saw_running, "observer_saw_running");
    const auto rev_before = running_ev.revision;
    const auto bad_reload = bbt_co_await catalog_book->CoReload(-1);
    bbtco_sleep(5);
    std::uint64_t rev_after_bad = 0;
    {
        std::lock_guard lock(obs->mtx);
        rev_after_bad = obs->events.back().revision;
    }
    const bool bad_ok = !bad_reload && catalog_book->UnitPriceCents() == 1000 && rev_after_bad == rev_before;
    Require(bbt_co_await catalog_book->CoReload(1200));
    fw::ObjectStateEvent reload_ev{};
    const bool saw_reload = WaitObserved([rev_before](const fw::ObjectStateEvent& ev) {
        return ev.kind == fw::ObjectEventKind::Reloaded && ev.revision > rev_before;
    },
                                         &reload_ev);
    Check(bad_ok && catalog_book->UnitPriceCents() == 1200 &&
              cart_book->UnitPriceCents() == cart_price && saw_reload &&
              reload_ev.state == fw::ObjectState::Running,
          "price_reload_observed");

    /**
     * 停止与卸载 cart 不影响 catalog 与其私有组件。
     */
    Require(bbt_co_await app->CoStopObject(cart, Deadline()));
    Check(StateOf(cart_private) == fw::ObjectState::Stopped &&
              StateOf(catalog_price) == fw::ObjectState::Running &&
              StateOf(catalog) == fw::ObjectState::Running,
          "stop_cascades_only_to_private");
    Require(bbt_co_await app->CoUninstall(cart, Deadline()));
    Check(!cart.IsValid() && !cart_private.IsValid(), "uninstall_releases_private");
    cart_book.reset();

    /**
     * 另一服务启动失败时回滚隔离，不影响已运行的 catalog。
     */
    fw::DynamicServiceSpec bad_spec("shop.catalog", "catalog-bad");
    bad_spec.AddComponent(std::string(shop::kPricingSlot), prices, shop::PriceBook::Options{4, 0, 0, true});
    auto bad = Require(bbt_co_await app->CoCreateService(std::move(bad_spec)));
    auto bad_price = Require(app->FindServiceComponent<shop::PriceBook>(bad, shop::kPricingSlot));
    const auto started = bbt_co_await app->CoStartObject(bad, Deadline());
    const auto failures = app->LifecycleFailures();
    Check(!started && StateOf(bad_price) == fw::ObjectState::Failed && StateOf(catalog) == fw::ObjectState::Running &&
              std::any_of(failures.begin(), failures.end(), [&](const fw::LifecycleFailure& failure) {
                  return failure.object_id == bad_price.Id() && failure.generation == bad_price.Generation() && failure.phase == "start";
              }),
          "start_failure_isolated_and_recorded");
    Require(bbt_co_await app->CoUninstall(bad, Deadline()));

    Require(bbt_co_await app->CoStop(Deadline()));
    const bool saw_destroyed = WaitObserved([](const fw::ObjectStateEvent& ev) {
        return ev.state == fw::ObjectState::Destroyed;
    });
    Check(saw_running && saw_destroyed, "observer_saw_running_and_destroyed");
    Require(bbt_co_await observer.CoRevoke(std::chrono::steady_clock::now() + 2s));
    const auto stopped_reload = bbt_co_await catalog_book->CoReload(1500);
    const bool stopped_reload_rejected = !stopped_reload &&
                                         stopped_reload.error().code == fw::ErrorCode::Closed &&
                                         catalog_book->UnitPriceCents() == 1200;
    catalog_book.reset();
    Check(stopped_reload_rejected && app->State() == fw::AppState::Stopped &&
              app->PendingCleanup().empty() && shop::PriceBook::s_live == 0,
          "clean_stop");
}

bbt_co_async void RunNode(int price) {
    auto app = fw::CoApp::Create(fw::AppOptions{});
    const auto prices = RegisterShop(*app);
    fw::DynamicServiceSpec catalog_spec("shop.catalog", "catalog-node");
    catalog_spec.AddComponent(std::string(shop::kPricingSlot), prices, shop::PriceBook::Options{1, price});
    fw::DynamicServiceSpec cart_spec("shop.cart", "cart-node");
    cart_spec.AddComponent(std::string(shop::kPricingSlot), prices, shop::PriceBook::Options{2, price});
    Require(bbt_co_await app->CoCreateService(std::move(catalog_spec)));
    Require(bbt_co_await app->CoCreateService(std::move(cart_spec)));
    Require(bbt_co_await app->CoStart());
    Require(bbt_co_await app->CoStop(Deadline()));
    Check(app->State() == fw::AppState::Stopped && shop::PriceBook::s_live == 0, "node_clean_stop");
    Journal("event=node pid=" + std::to_string(::getpid()));
}

void setup_runtime() {
    g_bbt_coroutine_config->m_cfg_static_thread_num = 2;
    g_bbt_coroutine_config->m_cfg_stack_size = 256 * 1024;
}

bool ParseArgs(int argc, char* argv[], Args& args) {
    if (argc < 2)
        return false;
    args.mode = argv[1];
    for (int i = 2; i + 1 < argc; i += 2) {
        const std::string_view opt = argv[i];
        const char* value = argv[i + 1];
        if (opt == "--journal") {
            args.journal = value;
        } else if (opt == "--cart-target" && args.mode == "shared") {
            args.cart_target = value;
            if (args.cart_target != "cart-private" && args.cart_target != "warehouse-alternate")
                return false;
        } else if (opt == "--price" && args.mode == "node") {
            char* end = nullptr;
            errno = 0;
            const long price = std::strtol(value, &end, 10);
            if (end == value || *end != '\0' || errno == ERANGE || price < 0 || price > INT_MAX / shop::CartService::kQtyPerBinding)
                return false;
            args.price = static_cast<int>(price);
        } else {
            return false;
        }
    }
    return argc % 2 == 0 && !args.journal.empty() && (args.mode == "shared" || args.mode == "node");
}

}

int bbtco_main(int argc, char* argv[]) {
    Args args;
    if (!ParseArgs(argc, argv, args)) {
        std::fprintf(stderr, "usage: %s shared|node --journal <path> [--cart-target <instance> | --price <cents>]\n", argv[0]);
        return 90;
    }
    g_journal.open(args.journal, std::ios::out | std::ios::trunc);
    if (!g_journal)
        return 6;
    shop::SetJournal(&Journal);
    try {
        if (args.mode == "shared")
            bbt_co_await RunShared(args.cart_target);
        else
            bbt_co_await RunNode(args.price);
        Journal("event=run_end rc=0 checks=" + std::to_string(g_checks));
        return 0;
    } catch (const std::exception& e) {
        std::fprintf(stderr, "component_services: %s\n", e.what());
        Journal("event=run_end rc=1");
        return 1;
    }
}

BBT_FRAMEWORK_MAIN_WITH_SETUP_AND_ARGS()
