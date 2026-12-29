/**
 * CoRpc 公共面、声明式方法表、错误边界、actor key、路由与组件绑定缝。
 * 不联网、不起真实 I/O；受管对象断言运行在真实受管协程
 * （业务受管类只能经 CoApp/Registry 创建，构造期即要求协程上下文）。
 */
#define BOOST_TEST_MAIN
#include <boost/test/included/unit_test.hpp>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <exception>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

#include <bbt/coroutine/coroutine.hpp>

#include <bbt/framework/CoApp.hpp>
#include <bbt/framework/Framework.hpp>
#include <bbt/framework/internal/CoAppSeam.hpp>
#include <bbt/framework/internal/InboundDispatcher.hpp>
#include <bbt/framework/internal/MethodTable.hpp>
#include "TestNetworkHostStub.hpp"
#include <bbt/framework/internal/RequestScope.hpp>

namespace fw = bbt::framework;

namespace {

struct PlayerRouteArg {
    std::string player_id;
};

/**
 * Only the descriptor and a one-byte test payload are needed to distinguish the typed dispatch path.
 */
struct UserInfoMessage {
    std::uint8_t marker;

    static const UserInfoMessage* descriptor() {
        static const UserInfoMessage meta{0};
        return &meta;
    }

    std::string_view full_name() const { return "qa.UserInfoMessage"; }
};

} // namespace

template <>
struct bbt::framework::RouteTraits<PlayerRouteArg> {
    static bbt::framework::result<bbt::framework::RouteFields>
    Encode(const PlayerRouteArg& arg) {
        bbt::framework::RouteFields fields;
        fields.values.emplace_back("player", arg.player_id);
        return bbt::framework::result<bbt::framework::RouteFields>::ok(
            std::move(fields));
    }
};

template <> struct bbt::framework::rpc_detail::ProtoCodec<UserInfoMessage> {
    static constexpr bool kDefined = true;

    static fw::result<std::vector<std::uint8_t>> Encode(const UserInfoMessage& message) {
        return fw::result<std::vector<std::uint8_t>>::ok({message.marker});
    }

    static fw::result<UserInfoMessage> Decode(const std::vector<std::uint8_t>& payload) {
        if (payload.size() != 1)
            return fw::result<UserInfoMessage>::err(fw::MakeError(fw::ErrorCode::InvalidArgument, "expected one marker byte"));
        return fw::result<UserInfoMessage>::ok({payload.front()});
    }
};

namespace {

template <class... Ts>
fw::CoRpcReq Request(Ts&&... values) {
    auto req = fw::CoRpcReq::From(
        std::tuple<std::decay_t<Ts>...>{std::forward<Ts>(values)...});
    if (!req)
        throw std::logic_error("test request encoding failed");
    return std::move(req).value();
}

/**
 * 旧「命名资源」的对应物：App scope 受管组件，按逻辑名安装/绑定。
 */
class DummyComponent final : public fw::CoComponent {
public:
    struct Options {
        int n = 0;
    };
    explicit DummyComponent(fw::detail::ConstructKey k, Options o)
        : fw::CoComponent(k), n_(o.n) {}
    int Value() const noexcept { return n_; }

    fw::CoRpcResp Query(fw::CoRpcReq) { return fw::CoRpcResp::From(n_); }

protected:
    ~DummyComponent() noexcept override = default;

private:
    int n_;
    friend class fw::detail::Registry;
};

/**
 * A handler waits only for an explicitly held request and returns its own instance marker.
 */
class UserInfoComp final : public fw::CoComponent {
public:
    struct Gate {
        std::atomic<bool> entered{false};
        std::atomic<bool> release{false};
        std::atomic<bool> destroyed{false};
    };

    struct Options {
        int marker;
        std::shared_ptr<Gate> gate;
    };

    UserInfoComp(fw::detail::ConstructKey key, Options opts)
        : fw::CoComponent(key), m_options(std::move(opts)) {}

    bbt_co_async fw::CoRpcResp QueryUserInfo(fw::CoRpcReq req) {
        auto hold = req.Parse<bool>();
        if (!hold)
            return fw::CoRpcResp::Error(hold.error());
        if (hold.value()) {
            auto gate = m_options.gate;
            gate->entered.store(true);
            const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(2);
            while (!gate->release.load() && std::chrono::steady_clock::now() < until)
                bbtco_sleep(1);
            if (!gate->release.load())
                return fw::CoRpcResp::Error(fw::MakeError(fw::ErrorCode::TimedOut, "publication test gate not released"));
        }
        return fw::CoRpcResp::From(m_options.marker);
    }

    fw::CoRpcResp Other(fw::CoRpcReq) { return fw::CoRpcResp::From(-1); }

    fw::CoRpcResp QueryProto(fw::CoRpcReq req) {
        auto query = req.ParseProto<UserInfoMessage>();
        if (!query)
            return fw::CoRpcResp::Error(query.error());
        return fw::CoRpcResp::FromProto(UserInfoMessage{static_cast<std::uint8_t>(m_options.marker + query.value().marker)});
    }

protected:
    ~UserInfoComp() noexcept override { m_options.gate->destroyed.store(true); }

private:
    Options m_options;
    friend class fw::detail::Registry;
};

/**
 * The service declares capabilities without forwarding requests to the component.
 */
class UserInfoService final : public fw::CoService<UserInfoComp, DummyComponent> {
public:
    static constexpr std::string_view kServiceName = "user-info";

    explicit UserInfoService(fw::detail::ConstructKey key) : CoService(key) {}

protected:
    ~UserInfoService() noexcept override = default;
    friend class fw::detail::Registry;
};

class DeclaredUserInfoService final : public fw::CoService<UserInfoComp> {
public:
    static constexpr std::string_view kServiceName = "declared-user-info";
    static constexpr auto kRpcMethods = fw::RpcMethods(
        fw::RoleMethod<&UserInfoComp::QueryUserInfo>("user_info", "query-user-info"));

    explicit DeclaredUserInfoService(fw::detail::ConstructKey key) : CoService(key) {}

protected:
    ~DeclaredUserInfoService() noexcept override = default;
    friend class fw::detail::Registry;
};

class EchoService final : public fw::CoService<DummyComponent> {
public:
    static constexpr std::string_view kServiceName = "echo";

    explicit EchoService(fw::detail::ConstructKey k)
        : fw::CoService<DummyComponent>(k) {}

    fw::CoRpcResp Echo(fw::CoRpcReq req) {
        auto args = req.Parse<std::string>();
        if (!args)
            return fw::CoRpcResp::Error(args.error());
        return fw::CoRpcResp::From("echo:" + args.value());
    }
    /**
     * const 引用请求签名与按值 Echo 走同一 invoke 闭包，返回值区分两路。
     */
    fw::CoRpcResp EchoConstRef(const fw::CoRpcReq& req) {
        auto args = req.Parse<std::string>();
        if (!args)
            return fw::CoRpcResp::Error(args.error());
        return fw::CoRpcResp::From("const-echo:" + args.value());
    }
    fw::CoRpcResp Reset(fw::CoRpcReq req) {
        auto args = req.Parse<std::string>();
        if (!args)
            return fw::CoRpcResp::Error(args.error());
        return fw::CoRpcResp::From(std::tuple<>{});
    }
    fw::CoRpcResp Notify(fw::CoRpcReq req) {
        auto args = req.Parse<std::string>();
        if (!args)
            return fw::CoRpcResp::Error(args.error());
        m_last_notify = args.value();
        return fw::CoRpcResp::From(std::tuple<>{});
    }
    fw::CoRpcResp Fail(fw::CoRpcReq) {
        return fw::CoRpcResp::Error(
            fw::MakeError(fw::ErrorCode::InvalidArgument, "rejected"));
    }
    fw::CoRpcResp Boom(fw::CoRpcReq) {
        throw std::runtime_error("boom");
    }
    fw::CoRpcResp WhoAmI(fw::CoRpcReq req) {
        auto args = req.Parse<std::string>();
        if (!args)
            return fw::CoRpcResp::Error(args.error());
        return fw::CoRpcResp::From("player:" + args.value());
    }

    fw::result<fw::CoRpcResp> CallOut(fw::CoRpcReq req) {
        fw::CallOptions opts;
        opts.deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(30);
        return bbt_co_await call("other-service", "get", req, {}, opts);
    }

    const std::string& last_notify() const { return m_last_notify; }

    fw::ServiceCaller Caller() const { return CreateServiceCaller(); }

    /**
     * 旧 context().resource<R>(name) 的对应物：声明式组件绑定 + Borrow。
     * 调用方必须在受管协程内（GetComponent/Borrow 的协程上下文要求）。
     */
    template <class R>
    fw::result<fw::ComponentBorrow<R>> Bound(std::string_view name) {
        auto h = GetComponent<R>(name);
        if (!h)
            return fw::result<fw::ComponentBorrow<R>>::err(
                std::move(h.error()));
        return h.value().Borrow();
    }

    static constexpr auto kRpcMethods = fw::RpcMethods(
        fw::Method<&EchoService::Echo>("echo"),
        fw::Method<&EchoService::EchoConstRef>("echo-const"),
        fw::Method<&EchoService::Reset>("reset"),
        fw::Method<&EchoService::Notify>("notify"),
        fw::Method<&EchoService::Fail>("fail"),
        fw::Method<&EchoService::Boom>("boom"),
        fw::KeyedMethodAt<&EchoService::WhoAmI, std::string>("who-am-i"));

protected:
    ~EchoService() noexcept override = default;

private:
    std::string m_last_notify;
    friend class fw::detail::Registry;
};

class DupService final : public fw::CoService<> {
public:
    static constexpr std::string_view kServiceName = "dup";
    explicit DupService(fw::detail::ConstructKey k) : fw::CoService<>(k) {}
    fw::CoRpcResp A(fw::CoRpcReq) {
        return fw::CoRpcResp::From(std::tuple<>{});
    }
    fw::CoRpcResp B(fw::CoRpcReq) {
        return fw::CoRpcResp::From(std::tuple<>{});
    }
    static constexpr auto kRpcMethods = fw::RpcMethods(
        fw::Method<&DupService::A>("same"),
        fw::Method<&DupService::B>("same"));

protected:
    ~DupService() noexcept override = default;
    friend class fw::detail::Registry;
};

class EmptyNameService final : public fw::CoService<> {
public:
    static constexpr std::string_view kServiceName = "e";
    explicit EmptyNameService(fw::detail::ConstructKey k)
        : fw::CoService<>(k) {}
    fw::CoRpcResp A(fw::CoRpcReq) {
        return fw::CoRpcResp::From(std::tuple<>{});
    }
    static constexpr auto kRpcMethods = fw::RpcMethods(
        fw::Method<&EmptyNameService::A>(""));

protected:
    ~EmptyNameService() noexcept override = default;
    friend class fw::detail::Registry;
};

using EchoTraits = fw::rpc_traits<decltype(&EchoService::Echo)>;
static_assert(std::is_same_v<EchoTraits::service_type, EchoService>);
static_assert(std::is_same_v<EchoTraits::request_type, fw::CoRpcReq>);
static_assert(std::is_same_v<EchoTraits::reply_type, fw::CoRpcResp>);
static_assert(EchoTraits::kCoRpc);
static_assert(fw::has_rpc_methods_v<EchoService>);
static_assert(!fw::has_rpc_methods_v<DummyComponent>);

/**
 * 不接纳请求也不启动的宿主桩：受管对象断言不需要真实 I/O。
 */
using StubNetHost = framework_test::NetworkHostStub;

fw::AppOptions AppOpts() {
    return fw::AppOptions{}
        .SetAppLimits({64, 64, 64})
        .SetShutdownBudget(std::chrono::milliseconds{2000})
        .SetLifecycleBudget(std::chrono::milliseconds{2000})
        .SetNetworkLimits(bbt::infra::NetworkLimits{
            64, 64, 16384, 65536, std::chrono::milliseconds{30000}})
        .SetLocalIdentity(std::string{"rpc-surface-test"});
}

/**
 * 装配根：测试缝注入桩宿主、不给出站发送（seam_send 为空 → 已解析
 * 路由的出站如实 RuntimeUnavailable）。
 */
std::shared_ptr<fw::CoApp> MakeApp(fw::AppOptions options = AppOpts()) {
    return fw::MakeCoAppForTest(
        std::move(options),
        fw::CoAppSeam{std::make_shared<StubNetHost>(), {}});
}

std::shared_ptr<fw::CoApp> MakeLocalApp() {
    return fw::CoApp::Create(
        fw::AppOptions{}
            .SetAppLimits({64, 64, 64})
            .SetShutdownBudget(std::chrono::milliseconds{2000})
            .SetLifecycleBudget(std::chrono::milliseconds{2000}));
}

/**
 * 取已安装服务的受管实例（锁内取 owner+指针，保活纪律与宿主一致；
 * 返回的 owner 由调用方持有，invoke 调用期对象不可销毁）。注册类型按
 * RegisterServiceType 的 type key 查找，不按服务实例名查找。
 */
template <class S>
S* ManagedService(fw::CoApp& app, std::shared_ptr<void>& owner, std::string_view type_name = S::kServiceName) {
    const auto reg = fw::RegistryForTest(app);
    std::lock_guard<std::mutex> lk(reg->Mutex());
    auto* e = reg->FindByTypeNameLocked(
        fw::ObjectKind::Service, type_name);
    if (!e)
        return nullptr;
    owner = e->object;
    return static_cast<S*>(e->object.get());
}

/**
 * 在受管协程内执行 fn：经 g_scheduler 投递协程任务，宿主线程用
 * 限时 std::cv 等其完成（宿主线程的 CV 等待不违反 worker 阻塞禁令）。
 * 返回 false 表示任务未在预算内完成（防挂死测试进程）。
 */
template <class F>
bool RunInManagedCoroutine(F&& fn,
                           std::chrono::milliseconds budget = std::chrono::milliseconds{5000}) {
    if (bbt::co::IsInCoroutineContext()) {
        fn();
        return true;
    }
    /**
     * native 测试宿主负责初始化唯一 runtime，产品 App 不启动 runtime。
     */
    if (!g_scheduler->IsInitialized()) {
        g_bbt_coroutine_config->m_cfg_static_thread_num = 3;
        g_bbt_coroutine_config->m_cfg_stack_size = 64 * 1024;
        g_scheduler->Start();
    }
    struct Slot {
        std::mutex mtx;
        std::condition_variable cv;
        bool done = false;
        std::exception_ptr error;
    };
    auto slot = std::make_shared<Slot>();
    auto f = std::forward<F>(fn);
    bool submitted = false;
    g_scheduler->RegistCoroutineTask(
        [slot, f = std::move(f)]() mutable {
            try {
                f();
            } catch (...) { slot->error = std::current_exception(); }
            std::lock_guard<std::mutex> lk(slot->mtx);
            slot->done = true;
            slot->cv.notify_all();
        },
        submitted);
    if (!submitted)
        throw std::runtime_error("test coroutine submission rejected");
    std::unique_lock<std::mutex> lk(slot->mtx);
    const bool done = slot->cv.wait_for(lk, budget, [&] { return slot->done; });
    /**
     * 不让仍在途任务使用已退出的测试栈。
     */
    if (!done)
        std::terminate();
    if (slot->error)
        std::rethrow_exception(slot->error);
    return done;
}

#define CO_TEST_CASE(name)                                 \
    static void name##_body();                             \
    BOOST_AUTO_TEST_CASE(name) {                           \
        BOOST_REQUIRE(RunInManagedCoroutine(name##_body)); \
    }                                                      \
    static void name##_body()

BOOST_AUTO_TEST_SUITE(framework_f0)

/**
 * Exercise the real local dispatcher before, during and after changing a role publication.
 */
CO_TEST_CASE(component_role_publication_and_inflight_borrow) {
    using Clock = std::chrono::steady_clock;
    using Code = fw::ErrorCode;
    auto app = MakeLocalApp();
    BOOST_REQUIRE(bbt_co_await app->CoInstallService<EchoService>(fw::ServiceOptions{}.SetMaxInflight(4)));
    auto source = app->FindService(EchoService::kServiceName);
    BOOST_REQUIRE(source);
    auto old_gate = std::make_shared<UserInfoComp::Gate>();
    auto next_gate = std::make_shared<UserInfoComp::Gate>();
    BOOST_REQUIRE(bbt_co_await app->CoInstallComponent<UserInfoComp>("user.old", UserInfoComp::Options{17, old_gate}));
    BOOST_REQUIRE(bbt_co_await app->CoInstallComponent<UserInfoComp>("user.next", UserInfoComp::Options{29, next_gate}));
    auto old = app->FindComponent("user.old");
    auto next = app->FindComponent("user.next");
    BOOST_REQUIRE(old && next);
    fw::ServiceTypeSpec spec;
    spec.RequireRole<UserInfoComp>("user_info");
    auto type = app->RegisterServiceType<UserInfoService>("qa.user-info", spec);
    auto declared_type = app->RegisterServiceType<DeclaredUserInfoService>("qa.declared-user-info", spec);
    BOOST_REQUIRE(type && declared_type);
    const auto opts = fw::ServiceOptions{}.SetMaxInflight(4);
    auto target = bbt_co_await app->CoCreateService(type.value(), "user-info", opts);
    auto zero = bbt_co_await app->CoCreateService(type.value(), "zero", fw::ServiceOptions{}.SetMaxInflight(0));
    auto declared = bbt_co_await app->CoCreateService(declared_type.value(), "declared-user-info", opts);
    BOOST_REQUIRE(target && zero && declared);
    BOOST_REQUIRE(bbt_co_await app->CoBindRole(target.value(), "user_info", old.value()));
    BOOST_REQUIRE(bbt_co_await app->CoBindRole(declared.value(), "user_info", next.value()));
    BOOST_REQUIRE(bbt_co_await app->CoBindRole(zero.value(), "user_info", next.value()));
    BOOST_REQUIRE(bbt_co_await app->CoStart());
    BOOST_CHECK(app->BoundEndpoint().empty());

    std::shared_ptr<void> owner;
    auto* service = ManagedService<EchoService>(*app, owner);
    BOOST_REQUIRE(service);
    const auto caller = service->Caller();
    const auto call = [caller](std::string_view target_name, bool hold = false) {
        fw::CallOptions options;
        options.target = fw::CallTarget::Local();
        options.deadline = Clock::now() + std::chrono::seconds(3);
        return bbt_co_await caller.Call(target_name, "query-user-info", Request(hold), {}, options);
    };
    const auto reject = [](const auto& result, Code code) {
        BOOST_REQUIRE(!result);
        BOOST_CHECK_MESSAGE(result.error().code == code, result.error().message);
    };
    const auto check_value = [](const auto& result, int expected) {
        BOOST_REQUIRE_MESSAGE(static_cast<bool>(result), (result ? std::string{} : result.error().message));
        auto value = fw::CoRpcReq(result.value().payload()).Parse<int>();
        BOOST_REQUIRE(value);
        BOOST_CHECK_EQUAL(value.value(), expected);
    };

    reject(call("user-info"), Code::NotFound);
    check_value(call("declared-user-info"), 29);
    reject(call("user.old"), Code::NotFound);
    reject(app->PublishComponentMethod<&UserInfoComp::QueryUserInfo>(target.value(), "unknown", "unlisted"), Code::InvalidArgument);
    reject(app->PublishComponentMethod<&DummyComponent::Query>(target.value(), "user_info", "wrong-type"), Code::InvalidArgument);
    reject(app->PublishComponentMethod<&UserInfoComp::QueryUserInfo>(source.value(), "user_info", "not-allowed"), Code::InvalidArgument);
    reject(app->PublishComponentMethod<&UserInfoComp::QueryUserInfo>(zero.value(), "user_info", "no-inflight"), Code::InvalidArgument);

    const auto publish = [&] {
        return app->PublishComponentMethod<&UserInfoComp::QueryUserInfo>(target.value(), "user_info", "query-user-info");
    };
    BOOST_REQUIRE(publish());
    const auto published = app->PublishedMethods(target.value());
    BOOST_REQUIRE(published && published.value().size() == 1);
    BOOST_CHECK_EQUAL(published.value().front().role, "user_info");
    BOOST_CHECK_EQUAL(published.value().front().method_name, "query-user-info");
    reject(app->PublishComponentMethod<&UserInfoComp::Other>(target.value(), "user_info", "query-user-info"), Code::InvalidArgument);
    check_value(call("user-info"), 17);
    BOOST_REQUIRE((app->PublishComponentProtoMethod<&UserInfoComp::QueryProto, UserInfoMessage, UserInfoMessage>(target.value(), "user_info", "query-proto")));
    fw::CallOptions proto_options;
    proto_options.target = fw::CallTarget::Local();
    proto_options.deadline = Clock::now() + std::chrono::seconds(2);
    const auto proto = bbt_co_await (caller.Call<UserInfoMessage, UserInfoMessage>("user-info", "query-proto", UserInfoMessage{3}, {}, proto_options));
    BOOST_REQUIRE(proto);
    BOOST_CHECK_EQUAL(static_cast<int>(proto.value().marker), 20);
    BOOST_REQUIRE(app->UnpublishMethod(target.value(), "query-proto"));

    for (const bool rebind : {false, true}) {
        struct HeldCall {
            std::optional<fw::result<fw::CoRpcResp>> reply;
            std::atomic<bool> done{false};
        };
        auto held = std::make_shared<HeldCall>();
        old_gate->release.store(false);
        old_gate->entered.store(false);
        bool submitted = false;
        g_scheduler->RegistCoroutineTask([held, call] {
            held->reply = call("user-info", true);
            held->done.store(true);
        },
                                         submitted);
        BOOST_REQUIRE(submitted);
        const auto until = Clock::now() + std::chrono::seconds(1);
        while (!old_gate->entered.load() && !held->done.load() && Clock::now() < until)
            bbtco_sleep(1);
        BOOST_REQUIRE(old_gate->entered.load());
        BOOST_CHECK(!held->done.load());

        if (rebind) {
            BOOST_REQUIRE(bbt_co_await app->CoRebindRole(target.value(), "user_info", next.value()));
            check_value(call("user-info"), 29);
            const auto close = fw::LifecycleOptions{}.SetDeadline(Clock::now() + std::chrono::milliseconds(40));
            reject(bbt_co_await app->CoUninstall(old.value(), close), Code::TimedOut);
            BOOST_CHECK(!old_gate->destroyed.load());
        } else {
            BOOST_REQUIRE(app->UnpublishMethod(target.value(), "query-user-info"));
            reject(call("user-info"), Code::NotFound);
            const auto after = app->PublishedMethods(target.value());
            BOOST_REQUIRE(after);
            BOOST_CHECK(after.value().empty());
            BOOST_CHECK_EQUAL(published.value().front().role, "user_info");
        }
        old_gate->release.store(true);
        const auto done_by = Clock::now() + std::chrono::seconds(1);
        while (!held->done.load() && Clock::now() < done_by)
            bbtco_sleep(1);
        BOOST_REQUIRE(held->done.load());
        check_value(*held->reply, 17);
        if (!rebind)
            BOOST_REQUIRE(publish());
    }
    BOOST_REQUIRE(bbt_co_await app->CoUninstall(old.value()));
    BOOST_CHECK(old_gate->destroyed.load());
    BOOST_REQUIRE(bbt_co_await app->CoStop());
}

CO_TEST_CASE(unregistered_service_rejects_role_type_conflicts) {
    using Code = fw::ErrorCode;
    static constexpr auto role = "user_info";
    static constexpr auto method = "query-user-info";
    auto app = MakeLocalApp();
    const auto opts = fw::ServiceOptions{}.SetMaxInflight(4);
    BOOST_REQUIRE(bbt_co_await app->CoInstallService<EchoService>(opts));

    /**
     * 不注册服务类型，两种组件都由 CoService 的类型参数许可。
     */
    BOOST_REQUIRE(bbt_co_await app->CoInstallService<UserInfoService>(opts));

    BOOST_REQUIRE(bbt_co_await app->CoInstallComponent<UserInfoComp>(
        "user.a", UserInfoComp::Options{17, std::make_shared<UserInfoComp::Gate>()}));
    BOOST_REQUIRE(bbt_co_await app->CoInstallComponent<DummyComponent>("user.b", DummyComponent::Options{29}));
    const auto service = app->FindService(UserInfoService::kServiceName);
    const auto a = app->FindComponent("user.a");
    const auto b = app->FindComponent("user.b");
    BOOST_REQUIRE(service && a && b);
    BOOST_REQUIRE(bbt_co_await app->CoBindRole(service.value(), role, a.value()));
    BOOST_REQUIRE(bbt_co_await app->CoStart());
    BOOST_REQUIRE(app->PublishComponentMethod<&UserInfoComp::QueryUserInfo>(service.value(), role, method));

    const auto before = app->InspectObject(service.value().Id());
    BOOST_REQUIRE(before && before.value().bindings.size() == 1);
    const auto check_preserved = [&] {
        const auto after = app->InspectObject(service.value().Id());
        BOOST_REQUIRE(after && after.value().bindings.size() == 1);
        const auto& binding = after.value().bindings.front();
        BOOST_CHECK(!binding.retiring);
        BOOST_CHECK_EQUAL(binding.target_id, a.value().Id());
        BOOST_CHECK_EQUAL(binding.binding_generation, before.value().bindings.front().binding_generation);
        const auto published = app->PublishedMethods(service.value());
        BOOST_REQUIRE(published && published.value().size() == 1);
        BOOST_CHECK_EQUAL(published.value().front().method_name, method);
    };

    const auto rebind = bbt_co_await app->CoRebindRole(service.value(), role, b.value());
    BOOST_REQUIRE(!rebind);
    BOOST_CHECK(rebind.error().code == Code::InvalidArgument);
    check_preserved();

    /* 反向校验：角色已绑定 A 时，也不得发布 B 的方法。 */
    const auto publish = app->PublishComponentMethod<&DummyComponent::Query>(service.value(), role, "query-b");
    BOOST_REQUIRE(!publish);
    BOOST_CHECK(publish.error().code == Code::InvalidArgument);
    check_preserved();

    std::shared_ptr<void> owner;
    const auto* source = ManagedService<EchoService>(*app, owner);
    BOOST_REQUIRE(source);
    fw::CallOptions call_options;
    call_options.target = fw::CallTarget::Local();
    call_options.deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    const auto reply = bbt_co_await source->Caller().Call(UserInfoService::kServiceName, method, Request(false), {}, call_options);
    BOOST_REQUIRE(reply);
    const auto value = fw::CoRpcReq(reply.value().payload()).Parse<int>();
    BOOST_REQUIRE(value);
    BOOST_CHECK_EQUAL(value.value(), 17);
    BOOST_REQUIRE(bbt_co_await app->CoStop());
}

CO_TEST_CASE(component_role_is_frozen_before_handler_entry) {
    namespace rpc = bbt::infra::rpc;
    using Clock = std::chrono::steady_clock;
    auto app = MakeLocalApp();
    auto old_gate = std::make_shared<UserInfoComp::Gate>();
    auto next_gate = std::make_shared<UserInfoComp::Gate>();
    BOOST_REQUIRE(bbt_co_await app->CoInstallComponent<UserInfoComp>("user.old", UserInfoComp::Options{17, old_gate}));
    BOOST_REQUIRE(bbt_co_await app->CoInstallComponent<UserInfoComp>("user.next", UserInfoComp::Options{29, next_gate}));
    const std::string name(DeclaredUserInfoService::kServiceName);
    const auto opts = fw::ServiceOptions{}.SetMaxInflight(4);
    fw::ServiceTypeSpec spec;
    spec.RequireRole<UserInfoComp>("user_info");
    const std::string type_name = "qa.declared-user-info";
    const auto type = app->RegisterServiceType<DeclaredUserInfoService>(type_name, spec);
    BOOST_REQUIRE(type);
    const auto service = bbt_co_await app->CoCreateService(type.value(), name, opts);
    const auto old = app->FindComponent("user.old");
    const auto next = app->FindComponent("user.next");
    BOOST_REQUIRE(service && old && next);
    BOOST_REQUIRE(bbt_co_await app->CoBindRole(service.value(), "user_info", old.value()));
    BOOST_REQUIRE(bbt_co_await app->CoStart());

    std::shared_ptr<void> owner;
    auto* instance = ManagedService<DeclaredUserInfoService>(*app, owner, type_name);
    BOOST_REQUIRE(instance);
    auto table = std::make_shared<fw::RpcMethodTable>(fw::BuildMethodTable<DeclaredUserInfoService>());
    auto description = std::make_shared<fw::InboundDispatcher::ServiceDescription>(opts, std::move(table));
    auto target = fw::InboundDispatcher::ServiceTarget{instance};
    target.handle = service.value();
    fw::InboundDispatcher dispatcher(std::map<std::string, fw::InboundDispatcher::ServiceBinding>{
        {name, {std::move(description), std::move(target)}}});

    const auto request = [&](const char* id) {
        rpc::Request env(name, "query-user-info");
        env.SetRequestId(id)
            .SetRequestSchema(std::string(fw::kCoRpcPositionalSchema))
            .SetResponseSchema(std::string(fw::kCoRpcPositionalSchema))
            .SetReply(rpc::ReplyMode::Required)
            .SetTraffic(rpc::TrafficClass::Service)
            .SetPayload(Request(false).payload());
        rpc::detail::RequestContextAccess::Set(env, {Clock::now() + std::chrono::seconds(2), "qa-peer", {}});
        return env;
    };
    const auto check_value = [](const auto& reply, int expected) {
        BOOST_REQUIRE_MESSAGE(static_cast<bool>(reply), (reply ? std::string{} : reply.error().message));
        const auto decoded = fw::CoRpcReq(reply.value().Payload()).Parse<int>();
        BOOST_REQUIRE(decoded);
        BOOST_CHECK_EQUAL(decoded.value(), expected);
    };

    std::optional<fw::result<void>> rebound;

    /**
     * 非本地 Concurrent 路径在进入 handler 前同步触发回调；
     * 拒绝也会触发，所以先确认请求已接纳、未执行。
     */
    const auto first = bbt_co_await dispatcher.Dispatch(request("before-rebind"), [&] {
        const auto stats = dispatcher.Stats();
        if (stats.admitted_total == 1 && stats.started_total == 0 && stats.executing == 0)
            rebound = bbt_co_await app->CoRebindRole(service.value(), "user_info", next.value());
    });

    BOOST_REQUIRE_MESSAGE(rebound.has_value(), (first ? std::string{"admission callback did not precede handler entry"}
                                                      : first.error().message));
    BOOST_REQUIRE_MESSAGE(static_cast<bool>(*rebound), (*rebound ? std::string{} : rebound->error().message));
    check_value(first, 17);
    check_value(bbt_co_await dispatcher.Dispatch(request("after-rebind")), 29);
    BOOST_REQUIRE(bbt_co_await app->CoStop());
}

BOOST_AUTO_TEST_CASE(method_table_binding) {
    const auto table = fw::BuildMethodTable<EchoService>();
    BOOST_TEST(table.size() == 7);

    const fw::RpcMethod* echo = table.find("echo");
    BOOST_REQUIRE(echo != nullptr);
    BOOST_TEST(echo->request_schema == std::string(fw::kCoRpcPositionalSchema));
    BOOST_TEST(echo->response_schema == std::string(fw::kCoRpcPositionalSchema));
    BOOST_CHECK(echo->extract_key == nullptr);

    const fw::RpcMethod* who = table.find("who-am-i");
    BOOST_REQUIRE(who != nullptr);
    BOOST_CHECK(who->extract_key != nullptr);
    BOOST_TEST(who->request_schema == std::string(fw::kCoRpcPositionalSchema));

    const fw::RpcMethod* echo_ref = table.find("echo-const");
    BOOST_REQUIRE(echo_ref != nullptr);
    BOOST_CHECK(echo_ref->extract_key == nullptr);
    BOOST_TEST(table.find("no-such-method") == nullptr);
}

CO_TEST_CASE(dispatch_roundtrip) {
    auto app = MakeApp();
    BOOST_REQUIRE(bbt_co_await app->CoInstallService<EchoService>(
        fw::ServiceOptions{}.SetMaxInflight(8)));
    std::shared_ptr<void> owner;
    auto* svc = ManagedService<EchoService>(*app, owner);
    BOOST_REQUIRE(svc != nullptr);

    const auto table = fw::BuildMethodTable<EchoService>();
    auto out = table.find("echo")->invoke(
        *svc, Request(std::string{"hi"}).payload());
    BOOST_REQUIRE(out);
    auto reply = fw::CoRpcReq(std::move(out.value())).Parse<std::string>();
    BOOST_REQUIRE(reply);
    BOOST_TEST(reply.value() == "echo:hi");

    /**
     * const 引用签名经同一 invoke 闭包在真实受管实例上调用并返回。
     */
    auto ref_out =
        table.find("echo-const")->invoke(*svc, Request(std::string{"hi"}).payload());
    BOOST_REQUIRE(ref_out);
    auto ref_reply =
        fw::CoRpcReq(std::move(ref_out.value())).Parse<std::string>();
    BOOST_REQUIRE(ref_reply);
    BOOST_TEST(ref_reply.value() == "const-echo:hi");
}

CO_TEST_CASE(empty_success_and_side_effect) {
    auto app = MakeApp();
    BOOST_REQUIRE(bbt_co_await app->CoInstallService<EchoService>(
        fw::ServiceOptions{}.SetMaxInflight(8)));
    std::shared_ptr<void> owner;
    auto* svc = ManagedService<EchoService>(*app, owner);
    BOOST_REQUIRE(svc != nullptr);

    const auto table = fw::BuildMethodTable<EchoService>();
    auto notify = table.find("notify")->invoke(
        *svc, Request(std::string{"ping"}).payload());
    BOOST_REQUIRE(notify);
    BOOST_TEST(notify.value() == std::vector<std::uint8_t>({0, 0, 0, 0}));
    BOOST_TEST(svc->last_notify() == "ping");

    auto reset = table.find("reset")->invoke(
        *svc, Request(std::string{"x"}).payload());
    BOOST_REQUIRE(reset);
    BOOST_TEST(reset.value() == std::vector<std::uint8_t>({0, 0, 0, 0}));
}

CO_TEST_CASE(error_boundaries) {
    auto app = MakeApp();
    BOOST_REQUIRE(bbt_co_await app->CoInstallService<EchoService>(
        fw::ServiceOptions{}.SetMaxInflight(8)));
    std::shared_ptr<void> owner;
    auto* svc = ManagedService<EchoService>(*app, owner);
    BOOST_REQUIRE(svc != nullptr);

    const auto table = fw::BuildMethodTable<EchoService>();
    auto business = table.find("fail")->invoke(
        *svc, Request(std::string{"x"}).payload());
    BOOST_REQUIRE(!business);
    BOOST_CHECK(business.error().code == fw::ErrorCode::InvalidArgument);
    BOOST_TEST(business.error().message == "rejected");

    auto thrown = table.find("boom")->invoke(
        *svc, Request(std::string{"x"}).payload());
    BOOST_REQUIRE(!thrown);
    BOOST_CHECK(thrown.error().code == fw::ErrorCode::InternalError);

    /**
     * 第二个独立实例：malformed 路径不得污染前一实例的可变状态。
     */
    auto app2 = MakeApp();
    BOOST_REQUIRE(bbt_co_await app2->CoInstallService<EchoService>(
        fw::ServiceOptions{}.SetMaxInflight(8)));
    std::shared_ptr<void> owner2;
    auto* untouched = ManagedService<EchoService>(*app2, owner2);
    BOOST_REQUIRE(untouched != nullptr);
    auto malformed = table.find("notify")->invoke(*untouched, {});
    BOOST_REQUIRE(!malformed);
    BOOST_CHECK(malformed.error().code == fw::ErrorCode::ProtocolError);
    BOOST_TEST(untouched->last_notify().empty());
}

BOOST_AUTO_TEST_CASE(actor_key_extraction) {
    const auto table = fw::BuildMethodTable<EchoService>();
    const fw::RpcMethod* who = table.find("who-am-i");
    BOOST_REQUIRE(who != nullptr);

    auto good = who->extract_key(Request(std::string{"p-42"}).payload());
    BOOST_REQUIRE(good);
    BOOST_TEST(good.value() == "p-42");

    auto bad = who->extract_key(Request(std::string{}).payload());
    BOOST_REQUIRE(!bad);
    BOOST_CHECK(bad.error().code == fw::ErrorCode::InvalidArgument);
}

BOOST_AUTO_TEST_CASE(duplicate_method_rejected) {
    BOOST_CHECK_THROW(fw::BuildMethodTable<DupService>(), std::invalid_argument);
    BOOST_CHECK_THROW(fw::BuildMethodTable<EmptyNameService>(),
                      std::invalid_argument);
}

CO_TEST_CASE(service_identity_and_egress_gate) {
    /**
     * 旧 unhosted_identity_and_call 的对应物：受管安装的服务持有
     * Registry 发放的稳定身份；出站调用在受管请求上下文内经路由门
     * 解析后由 seam_send 缺位如实拒绝（RuntimeUnavailable）。
     */
    auto app = MakeApp(
        AppOpts().AddRoute("other-service", "127.0.0.1:9"));
    BOOST_REQUIRE(bbt_co_await app->CoInstallService<EchoService>(
        fw::ServiceOptions{}.SetMaxInflight(8)));
    std::shared_ptr<void> owner;
    auto* svc = ManagedService<EchoService>(*app, owner);
    BOOST_REQUIRE(svc != nullptr);

    const auto info = svc->Info();
    BOOST_TEST(!info.id.empty());
    BOOST_TEST(info.name == "echo");
    BOOST_CHECK(info.kind == fw::ObjectKind::Service);
    BOOST_CHECK(info.state == fw::ObjectState::Installed);

    /**
     * 无受管请求上下文 → InvalidContext（启动代码由宿主显式建立
     * RequestScope，业务侧不伪造）。
     */
    auto no_ctx = svc->CallOut(Request(std::string{"q"}));
    BOOST_REQUIRE(!no_ctx);
    BOOST_CHECK(no_ctx.error().code == fw::ErrorCode::InvalidContext);

    fw::RequestContext ctx;
    ctx.request_id = "rpc-surface-call";
    {
        fw::RequestScope scope(
            std::make_shared<const fw::RequestContext>(ctx));
        auto result = svc->CallOut(Request(std::string{"q"}));
        BOOST_REQUIRE(!result);
        BOOST_CHECK(result.error().code == fw::ErrorCode::RuntimeUnavailable);
    }
}

/**
 * call 在入口检查协程上下文；原生线程调用抛 std::logic_error，
 * 不触达路由门或发送链。
 */
BOOST_AUTO_TEST_CASE(native_thread_call_await_throws_logic_error) {
    std::shared_ptr<fw::CoApp> app;
    std::shared_ptr<void> owner;
    EchoService* svc = nullptr;
    BOOST_REQUIRE(RunInManagedCoroutine([&] {
        app = MakeApp(AppOpts().AddRoute("other-service", "127.0.0.1:9"));
        BOOST_REQUIRE(bbt_co_await app->CoInstallService<EchoService>(
            fw::ServiceOptions{}.SetMaxInflight(8)));
        svc = ManagedService<EchoService>(*app, owner);
    }));
    BOOST_REQUIRE(svc != nullptr);
    BOOST_CHECK_THROW(svc->CallOut(Request(std::string{"q"})),
                      std::logic_error);
}

BOOST_AUTO_TEST_CASE(route_fields_and_traits) {
    auto fields = fw::RouteTraits<PlayerRouteArg>::Encode(PlayerRouteArg{"p7"});
    BOOST_REQUIRE(fields);
    BOOST_REQUIRE(fields.value().values.size() == 1);
    BOOST_TEST(fields.value().values[0].first == "player");
    BOOST_TEST(fields.value().values[0].second == "p7");

    fw::RpcRoute route{"echo", "echo", fields.value()};
    BOOST_TEST(route.service_name == "echo");
    BOOST_TEST(route.method_name == "echo");
    BOOST_TEST(route.custom.values.size() == 1);
}

BOOST_AUTO_TEST_CASE(call_options_defaults) {
    fw::CallOptions options;
    BOOST_TEST(!options.deadline.has_value());
    BOOST_TEST(!options.ordered.has_value());
}

BOOST_AUTO_TEST_CASE(positional_roundtrip_all_scalar_types) {
    const std::vector<std::uint8_t> bytes{0, 1, 2, 250, 255};
    auto request = fw::CoRpcReq::From(std::tuple{
        true, std::int8_t{-7}, std::int32_t{-123456},
        std::uint64_t{0xFEDCBA9876543210ULL}, 3.25,
        std::string{"位置参数"}, bytes});
    BOOST_REQUIRE(request);

    auto decoded = request.value().Parse<bool, std::int8_t, std::int32_t, std::uint64_t, double, std::string, std::vector<std::uint8_t>>();
    BOOST_REQUIRE(decoded);
    const auto& [flag, tiny, n, big, ratio, name, blob] = decoded.value();
    BOOST_TEST(flag);
    BOOST_TEST(tiny == -7);
    BOOST_TEST(n == -123456);
    BOOST_TEST(big == 0xFEDCBA9876543210ULL);
    BOOST_TEST(ratio == 3.25);
    BOOST_TEST(name == "位置参数");
    BOOST_TEST(blob == bytes);
}

BOOST_AUTO_TEST_CASE(positional_decode_rejects_malformed) {
    auto request = fw::CoRpcReq::From(std::int32_t{7});
    BOOST_REQUIRE(request);

    auto trailing = request.value().payload();
    trailing.push_back(0xA5);
    auto trailing_result = fw::CoRpcReq(std::move(trailing)).Parse<std::int32_t>();
    BOOST_REQUIRE(!trailing_result);
    BOOST_CHECK(trailing_result.error().code == fw::ErrorCode::ProtocolError);

    auto truncated = request.value().payload();
    truncated.pop_back();
    auto truncated_result = fw::CoRpcReq(std::move(truncated)).Parse<std::int32_t>();
    BOOST_REQUIRE(!truncated_result);
    BOOST_CHECK(truncated_result.error().code == fw::ErrorCode::ProtocolError);

    auto mismatch = request.value().Parse<std::string>();
    BOOST_REQUIRE(!mismatch);
    BOOST_CHECK(mismatch.error().code == fw::ErrorCode::TypeMismatch);

    auto count = request.value().Parse<std::int32_t, std::int32_t>();
    BOOST_REQUIRE(!count);
    BOOST_CHECK(count.error().code == fw::ErrorCode::InvalidArgument);
}

CO_TEST_CASE(component_binding_unbound_and_registration) {
    auto app = MakeApp();
    BOOST_REQUIRE(bbt_co_await app->CoInstallService<EchoService>(
        fw::ServiceOptions{}.SetMaxInflight(8)));
    std::shared_ptr<void> owner;
    auto* svc = ManagedService<EchoService>(*app, owner);
    BOOST_REQUIRE(svc != nullptr);

    /**
     * 未绑定名 → NotFound（声明集合外的类型由编译期/InvalidArgument
     * 拒绝，另由 actor_mailbox 覆盖）。
     */
    auto unbound = svc->Bound<DummyComponent>("missing");
    BOOST_REQUIRE(!unbound);
    BOOST_CHECK(unbound.error().code == fw::ErrorCode::NotFound);

    /**
     * 旧 add_resource 登记校验的对应物：受管组件同名重复登记 →
     * InvalidArgument；空名 → InvalidArgument。
     */
    BOOST_REQUIRE(bbt_co_await app->CoInstallComponent<DummyComponent>(
        "res", DummyComponent::Options{7}));
    auto duplicate = bbt_co_await app->CoInstallComponent<DummyComponent>(
        "res", DummyComponent::Options{9});
    BOOST_REQUIRE(!duplicate);
    BOOST_CHECK(duplicate.error().code == fw::ErrorCode::InvalidArgument);
    auto empty_name = bbt_co_await app->CoInstallComponent<DummyComponent>(
        "", DummyComponent::Options{1});
    BOOST_REQUIRE(!empty_name);
    BOOST_CHECK(empty_name.error().code == fw::ErrorCode::InvalidArgument);
}

CO_TEST_CASE(named_component_registration_and_lookup) {
    auto app = MakeApp();
    BOOST_REQUIRE(bbt_co_await app->CoInstallService<EchoService>(
        fw::ServiceOptions{}.SetMaxInflight(8)));
    std::shared_ptr<void> owner;
    auto* svc = ManagedService<EchoService>(*app, owner);
    BOOST_REQUIRE(svc != nullptr);

    auto missing = svc->Bound<DummyComponent>("missing");
    BOOST_REQUIRE(!missing);
    BOOST_CHECK(missing.error().code == fw::ErrorCode::NotFound);

    BOOST_REQUIRE(bbt_co_await app->CoInstallComponent<DummyComponent>(
        "primary", DummyComponent::Options{11}));
    BOOST_REQUIRE(bbt_co_await app->CoInstallComponent<DummyComponent>(
        "replica", DummyComponent::Options{22}));

    /**
     * 同名（类型+名）重复登记失败。
     */
    auto duplicate = bbt_co_await app->CoInstallComponent<DummyComponent>(
        "primary", DummyComponent::Options{33});
    BOOST_REQUIRE(!duplicate);
    BOOST_CHECK(duplicate.error().code == fw::ErrorCode::InvalidArgument);

    /**
     * 启动后按名借到对应实例（同名共享、不同名隔离）；
     * Borrow 要求组件 Running，故先 CoStart。
     */
    BOOST_REQUIRE(bbt_co_await app->CoStart());
    auto svc_h = app->FindService("echo");
    BOOST_REQUIRE(svc_h);
    auto primary = bbt_co_await app->CoBindComponent<DummyComponent>(
        svc_h.value(), "primary");
    auto replica = bbt_co_await app->CoBindComponent<DummyComponent>(
        svc_h.value(), "replica");
    BOOST_REQUIRE(primary && replica);
    auto b1 = primary.value().Borrow();
    auto b2 = replica.value().Borrow();
    BOOST_REQUIRE(b1 && b2);
    BOOST_TEST(b1.value().Get().Value() == 11);
    BOOST_TEST(b2.value().Get().Value() == 22);
    BOOST_CHECK(&b1.value().Get() != &b2.value().Get());
}

BOOST_AUTO_TEST_SUITE_END()

} // namespace
