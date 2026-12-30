/**
 * 用相同业务类型装配共享与私有组件。命令行只选择启动前静态绑定目标，不改变服务代码。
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
    auto catalog = Require(bbt_co_await app->CoCreateService("shop.catalog", "catalog-east"));
    auto cart = Require(bbt_co_await app->CoCreateService("shop.cart", "cart-east"));
    auto shared = Require(bbt_co_await app->CoCreateComponent(prices, "warehouse-primary", shop::PriceBook::Options{1, 1000, 20}));
    Check(StateOf(shared) == fw::ObjectState::Installed && StateOf(cart) == fw::ObjectState::Installed, "hot_install_not_started");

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
    auto observer = Require(bbt_co_await app->CoObserve(app->Handle(), shared,
        [obs](const fw::ObjectStateEvent& event) {
            std::lock_guard lock(obs->mtx);
            obs->events.push_back(event);
        }));
    const auto placement = fw::ComponentOptions{}.SetScope(fw::ComponentScope::Service).SetOwner(cart).SetCascadeLifecycle(true);
    auto cart_private = Require(bbt_co_await app->CoCreateComponent(prices, "cart-private", shop::PriceBook::Options{2, 1500}, placement));
    auto alternate = Require(bbt_co_await app->CoCreateComponent("shop.price_book", "warehouse-alternate", shop::PriceBook::Options{3, 1800}));

    Require(bbt_co_await app->CoStartObject(shared, Deadline()));
    Require(bbt_co_await app->CoStartObject(cart_private, Deadline()));
    Require(bbt_co_await app->CoStartObject(alternate, Deadline()));

    const auto forbidden = bbt_co_await app->CoBindRole(catalog, shop::kPricingSlot, cart_private);
    Check(!forbidden, "catalog_cannot_use_cart_private");

    const auto target = Require(app->FindComponent(cart_target, cart_target == "cart-private" ? placement : fw::ComponentOptions{}));
    Require(bbt_co_await app->CoBindRole(catalog, shop::kPricingSlot, shared));
    Require(bbt_co_await app->CoBindRole(cart, shop::kPricingSlot, target));
    Require(bbt_co_await app->CoStartObject(catalog, Deadline()));
    Require(bbt_co_await app->CoStartObject(cart, Deadline()));
    Check(StateOf(cart) == fw::ObjectState::Running && StateOf(catalog) == fw::ObjectState::Running, "both_services_running");

    const auto late_bind = bbt_co_await app->CoBindRole(cart, shop::kPricingSlot, alternate);
    const auto late_unbind = bbt_co_await app->CoUnbindRole(cart, shop::kPricingSlot);
    const auto busy_stop = bbt_co_await app->CoStopObject(shared, Deadline());
    Check(!late_bind && late_bind.error().code == fw::ErrorCode::InvalidArgument &&
              !late_unbind && late_unbind.error().code == fw::ErrorCode::InvalidArgument &&
              !busy_stop && busy_stop.error().code == fw::ErrorCode::Overloaded,
          "running_topology_frozen");

    auto shared_book = Require(app->GetComponent<shop::PriceBook>(shared));
    fw::ObjectStateEvent running_ev{};
    Check(WaitObserved([](const fw::ObjectStateEvent& ev) { return ev.state == fw::ObjectState::Running; }, &running_ev),
          "observer_saw_running");
    const auto rev_before = running_ev.revision;
    const auto bad_reload = bbt_co_await shared_book->CoReload(-1);
    bbtco_sleep(5);
    std::uint64_t rev_after_bad = 0;
    {
        std::lock_guard lock(obs->mtx);
        rev_after_bad = obs->events.back().revision;
    }
    const bool bad_ok = !bad_reload && shared_book->UnitPriceCents() == 1000 && rev_after_bad == rev_before;
    Require(bbt_co_await shared_book->CoReload(1200));
    fw::ObjectStateEvent reload_ev{};
    const bool saw_reload = WaitObserved([rev_before](const fw::ObjectStateEvent& ev) {
        return ev.kind == fw::ObjectEventKind::Reloaded && ev.revision > rev_before;
    },
                                         &reload_ev);
    Check(bad_ok && shared_book->UnitPriceCents() == 1200 && saw_reload &&
              reload_ev.kind == fw::ObjectEventKind::Reloaded &&
              reload_ev.state == fw::ObjectState::Running &&
              reload_ev.revision > rev_before,
          "price_reload_observed");

    Require(bbt_co_await app->CoStopObject(cart, Deadline()));
    Check(StateOf(cart_private) == fw::ObjectState::Stopped && StateOf(shared) == fw::ObjectState::Running &&
              StateOf(alternate) == fw::ObjectState::Running && StateOf(catalog) == fw::ObjectState::Running,
          "stop_cascades_only_to_private");
    Require(bbt_co_await app->CoUninstall(cart, Deadline()));
    Check(!cart.IsValid() && !cart_private.IsValid(), "uninstall_releases_private");

    auto bad = Require(bbt_co_await app->CoCreateComponent(prices, "rejected-price-book", shop::PriceBook::Options{4, 0, 0, true}));
    const auto started = bbt_co_await app->CoStartObject(bad, Deadline());
    const auto failures = app->LifecycleFailures();
    Check(!started && StateOf(bad) == fw::ObjectState::Failed && StateOf(catalog) == fw::ObjectState::Running &&
              std::any_of(failures.begin(), failures.end(), [&](const fw::LifecycleFailure& failure) {
                  return failure.object_id == bad.Id() && failure.generation == bad.Generation() && failure.phase == "start";
              }),
          "start_failure_isolated_and_recorded");
    Require(bbt_co_await app->CoUninstall(bad, Deadline()));
    Require(bbt_co_await app->CoStop(Deadline()));
    const bool saw_running = WaitObserved([](const fw::ObjectStateEvent& ev) {
        return ev.state == fw::ObjectState::Running;
    });
    const bool saw_destroyed = WaitObserved([](const fw::ObjectStateEvent& ev) {
        return ev.state == fw::ObjectState::Destroyed;
    });
    Check(saw_running && saw_destroyed, "observer_saw_running_and_destroyed");
    Require(bbt_co_await observer.CoRevoke(std::chrono::steady_clock::now() + 2s));
    const auto stopped_reload = bbt_co_await shared_book->CoReload(1500);
    const bool stopped_reload_rejected = !stopped_reload &&
                                         stopped_reload.error().code == fw::ErrorCode::Closed &&
                                         shared_book->UnitPriceCents() == 1200;
    shared_book.reset();
    Check(stopped_reload_rejected && app->State() == fw::AppState::Stopped &&
              app->PendingCleanup().empty() && shop::PriceBook::s_live == 0,
          "clean_stop");
}

bbt_co_async void RunNode(int price) {
    auto app = fw::CoApp::Create(fw::AppOptions{});
    const auto prices = RegisterShop(*app);
    auto book = Require(bbt_co_await app->CoCreateComponent(prices, "warehouse-local", shop::PriceBook::Options{1, price}));
    auto catalog = Require(bbt_co_await app->CoCreateService("shop.catalog", "catalog-node"));
    auto cart = Require(bbt_co_await app->CoCreateService("shop.cart", "cart-node"));
    Require(bbt_co_await app->CoBindRole(catalog, shop::kPricingSlot, book));
    Require(bbt_co_await app->CoBindRole(cart, shop::kPricingSlot, book));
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
