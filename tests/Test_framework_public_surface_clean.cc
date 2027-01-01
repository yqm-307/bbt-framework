/**
 * 框架公开面编译对照与已移除入口检查。
 *
 * 判据分两层，均不依赖「跑起来能连上」：
 * 1) 编译层对照：编译公开聚合头 Framework.hpp 和宿主入口，验证保留的接线可用，
 *    已移除的占位及测试入口不可调用，公开头不直接包含原生等待头；
 * 2) 文本层缺席：扫描 bbt/framework/ 的产品源码与 CMake，断言旧面零命中：
 *    旧 RPC 面（LegacyHeaders/x-bbt 信封头族/RpcEnvelope/RpcAddress/
 *    RpcInboundBridge/RpcEgressProfile/HttpEgress/双桥安装入口/旧能力宏）
 *    与旧 App/Service 对象模型（ICoService/CoAppOptions/add_service/
 *    add_resource/ServiceContext/ShutdownState/HostLifecycle/v2 命名空间/
 *    co_service_name/V2.hpp）。
 *
 * 扫描范围刻意排除除 CMake 注册清单外的 tests/：判据字符串本身必须
 * 出现，否则无法表达「什么不该存在」。裸 RpcHandler 不是残留证据
 * （CoRpcServer::RpcHandler 是保留的 V2 路由别名，见 ADR 0022 §5）。
 */

#define BOOST_TEST_MAIN
#include <boost/test/included/unit_test.hpp>

#include <algorithm>
#include <cctype>
#include <filesystem>
#include <fstream>
#include <map>
#include <memory>
#include <regex>
#include <sstream>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include <bbt/framework/Framework.hpp>
#include <bbt/framework/HostRuntime.hpp>
#include <bbt/framework/internal/AppRuntimeState.hpp>
#include <bbt/framework/internal/InboundDispatcher.hpp>
#include <bbt/infra/rpc/Request.hpp>
#include <bbt/infra/rpc/Response.hpp>

#define FRAMEWORK_HEADER(name) <bbt/framework/name.hpp>
#if __has_include(FRAMEWORK_HEADER(Actor)) || __has_include(FRAMEWORK_HEADER(__TActor))
#error Removed object model headers must not be includable
#endif
#if __has_include(FRAMEWORK_HEADER(OrderedTypes)) || __has_include(FRAMEWORK_HEADER(OrderedSession))
#error Removed ordered headers must not be includable
#endif
#if __has_include(<bbt/framework/internal/OrderedIngress.hpp>)
#error Removed OrderedIngress header must not be includable
#endif
#if __has_include(<bbt/framework/internal/ErrorDomainRule.hpp>)
#error Removed ErrorDomainRule header must not be includable
#endif
#undef FRAMEWORK_HEADER

namespace fw = bbt::framework;
namespace inf = bbt::infra;
namespace fs = std::filesystem;

namespace {

template <typename T, typename = void> struct HasCoBindObject : std::false_type {};
template <typename T> struct HasCoBindObject<T, std::void_t<decltype(std::declval<T&>().CoBindObject(
                                                    std::declval<const fw::ObjectHandle&>(), std::declval<const fw::ObjectHandle&>()))>> : std::true_type {};
template <typename T, typename = void> struct HasCoUnbindObject : std::false_type {};
template <typename T> struct HasCoUnbindObject<T, std::void_t<decltype(std::declval<T&>().CoUnbindObject(
                                                      std::declval<const fw::ObjectHandle&>(), std::declval<const fw::ObjectHandle&>()))>> : std::true_type {};
static_assert(!HasCoBindObject<fw::CoApp>::value);
static_assert(!HasCoUnbindObject<fw::CoApp>::value);

#define REMOVED_NAME(prefix, suffix) prefix##suffix
#define CHECK_REMOVED_MEMBER(Type, Label, Member)                            \
    template <class T, class = void>                                         \
    struct Has##Label : std::false_type {};                                  \
    template <class T>                                                       \
    struct Has##Label<T, std::void_t<decltype(Member)>> : std::true_type {}; \
    static_assert(!Has##Label<Type>::value)

CHECK_REMOVED_MEMBER(fw::ObjectHandle, HandleAddress, &T::REMOVED_NAME(GetMail, Box));
CHECK_REMOVED_MEMBER(fw::CoApp, EntityLookup, &T::REMOVED_NAME(Find, Actor));
CHECK_REMOVED_MEMBER(fw::CoApp, EntityInstall, &T::template REMOVED_NAME(CoInstall, Actor) < int >);
CHECK_REMOVED_MEMBER(fw::CoApp, EntityRegister, &T::template REMOVED_NAME(CoRegister, ActorType) < int >);
CHECK_REMOVED_MEMBER(fw::CoApp, EntityUninstall, &T::template REMOVED_NAME(CoUninstall, Actor) < int >);
CHECK_REMOVED_MEMBER(fw::CoApp, LegacyRegistry, std::declval<const T&>().RegistryForTest());
CHECK_REMOVED_MEMBER(fw::CoApp, MutableLegacyRegistry, std::declval<T&>().RegistryForTest());
CHECK_REMOVED_MEMBER(fw::CoApp, RemovedCoPause, &T::CoPause);
CHECK_REMOVED_MEMBER(fw::CoApp, RemovedCoResume, &T::CoResume);
CHECK_REMOVED_MEMBER(fw::CoApp, RemovedCoPauseObject, &T::CoPauseObject);
CHECK_REMOVED_MEMBER(fw::CoApp, RemovedCoResumeObject, &T::CoResumeObject);
CHECK_REMOVED_MEMBER(fw::CoApp, RemovedPublishComponentMethod, &T::template PublishComponentMethod<nullptr>);
template <class T, class = void>
struct HasRemovedPublishComponentProtoMethod : std::false_type {};
template <class T>
struct HasRemovedPublishComponentProtoMethod<
    T, std::void_t<decltype(&T::template PublishComponentProtoMethod<nullptr, int, int>)>>
    : std::true_type {};
static_assert(!HasRemovedPublishComponentProtoMethod<fw::CoApp>::value);
CHECK_REMOVED_MEMBER(fw::CoApp, RemovedUnpublishMethod, &T::UnpublishMethod);
CHECK_REMOVED_MEMBER(fw::CoApp, RemovedGrantOrderedStream, &T::grant_ordered_stream);
CHECK_REMOVED_MEMBER(fw::RpcMethodTable, RemovedMethodTableRemove, &T::Remove);
CHECK_REMOVED_MEMBER(fw::ObjectState, RemovedObjectStatePausing, T::Pausing);
CHECK_REMOVED_MEMBER(fw::ObjectState, RemovedObjectStatePaused, T::Paused);
CHECK_REMOVED_MEMBER(fw::AppState, RemovedAppStatePaused, T::Paused);
CHECK_REMOVED_MEMBER(fw::InboundDispatcher, LegacyServiceEntry, typename T::ServiceEntry{});
CHECK_REMOVED_MEMBER(fw::InboundDispatcher, LegacyDispatch, T(std::declval<std::map<std::string, typename T::ServiceEntry>>()));
CHECK_REMOVED_MEMBER(fw::ExecutionPolicy, LegacySerialPolicy, T::REMOVED_NAME(Actor, Serial));
CHECK_REMOVED_MEMBER(fw::CoApp, LegacyRebindRole, &T::CoRebindRole);
CHECK_REMOVED_MEMBER(fw::CoApp, LegacyRebindComponent, &T::template CoRebindComponent<fw::CoComponent>);
CHECK_REMOVED_MEMBER(fw::CoApp, RemovedCoInstallComponent, &T::template CoInstallComponent<fw::CoComponent>);
CHECK_REMOVED_MEMBER(fw::CoApp, RemovedCoCreateComponent, &T::CoCreateComponent);
CHECK_REMOVED_MEMBER(fw::CoApp, RemovedCoBindRole, &T::CoBindRole);
CHECK_REMOVED_MEMBER(fw::CoApp, RemovedCoUnbindRole, &T::CoUnbindRole);
CHECK_REMOVED_MEMBER(fw::CoApp, RemovedFindComponent, &T::FindComponent);
CHECK_REMOVED_MEMBER(fw::CoApp, RemovedGetComponentByName, &T::template GetComponent<fw::CoComponent>);
CHECK_REMOVED_MEMBER(fw::AppOptions, RemovedListenHttp, &T::ListenHttp);
CHECK_REMOVED_MEMBER(fw::AppOptions, RemovedListenHttpUri, &T::ListenHttpUri);
CHECK_REMOVED_MEMBER(fw::AppOptions, RemovedListenHttpAddr, &T::ListenHttpAddr);
CHECK_REMOVED_MEMBER(fw::ServiceOptions, RemovedSetHttpPrefix, &T::SetHttpPrefix);
CHECK_REMOVED_MEMBER(fw::ServiceOptions, RemovedHttpPrefix, &T::HttpPrefix);
CHECK_REMOVED_MEMBER(fw::ServiceOptions, RemovedSetProtocolOption, &T::template SetProtocolOption<int>);
CHECK_REMOVED_MEMBER(fw::ServiceOptions, RemovedGetProtocolOption, &T::template GetProtocolOption<int>);
CHECK_REMOVED_MEMBER(fw::CoServiceBase, RemovedOnConfigureHttp, &T::OnConfigureHttp);
#undef CHECK_REMOVED_MEMBER
#undef REMOVED_NAME

static_assert(fw::ExecutionPolicy::SerialByKey != fw::ExecutionPolicy::Concurrent);

static_assert(std::string_view(BBT_FRAMEWORK_NATIVE_WAIT_HEADERS).empty(),
              "public headers directly including native wait primitives:" BBT_FRAMEWORK_NATIVE_WAIT_HEADERS);

template <class... T>
constexpr bool AllCoOnly = ((!bbt::co::IsCrossDomainSafe_v<T>) && ...);

static_assert(AllCoOnly<fw::ObserverToken, fw::ServiceCaller, fw::CallOptions>);
static_assert(bbt::co::IsCrossDomainSafe_v<fw::ObjectHandle, fw::ObjectInfo, fw::ObjectEventKind, fw::ObjectStateEvent,
                                           fw::TypeId, fw::TypeInfo,
                                           fw::PublishedMethodInfo, fw::CleanupInfo, fw::LifecycleFailure,
                                           fw::RegistryStats, fw::DispatcherStats, fw::RequestScopeStats,
                                           fw::DynamicRouteSnapshot, fw::BindingSnapshot,
                                           fw::ObjectRuntimeSnapshot, fw::AppSnapshot, fw::CallTarget>);
static_assert(std::is_constructible_v<fw::InboundDispatcher, std::map<std::string, fw::InboundDispatcher::ServiceBinding>>);

template <class T, class = void> struct HasSetLimits4 : std::false_type {};
template <class T>
struct HasSetLimits4<T, std::void_t<decltype(std::declval<T&>().SetLimits(
                            std::size_t{}, std::size_t{}, std::size_t{}, std::size_t{}))>> : std::true_type {};

template <class T, class = void> struct HasObserverQueueCapacity : std::false_type {};
template <class T>
struct HasObserverQueueCapacity<T, std::void_t<decltype(std::declval<const T&>().ObserverQueueCapacity())>> : std::true_type {};

template <class T, class = void> struct HasObserverQueueCapacityField : std::false_type {};
template <class T>
struct HasObserverQueueCapacityField<T, std::void_t<decltype(std::declval<T&>().observer_queue_capacity)>> : std::true_type {};

static_assert(!HasSetLimits4<fw::AppOptions>::value);
static_assert(!HasObserverQueueCapacity<fw::AppOptions>::value);
static_assert(!HasObserverQueueCapacityField<fw::AppLimits>::value);
static_assert(std::is_same_v<decltype(std::declval<fw::AppOptions&>().SetAppLimits(fw::AppLimits{})), fw::AppOptions&>);

/*
 * 产品源码根：由 tests/CMakeLists.txt 以编译定义注入（绝对路径）。
 */
constexpr const char* kSourceRoot = BBT_FRAMEWORK_SOURCE_DIR;
constexpr const char* kRemovedHostSymbols[] = {
    "NativeNetworkControl",
    "NativeEngineReaper",
    "RunEngine",
    "CoBindObject",
    "CoUnbindObject",
    "Actor"
    ".hpp",
    "Mail"
    "Box",
    "CoInstall"
    "Actor",
    "CoRegister"
    "ActorType",
    "CoUninstall"
    "Actor",
    "Find"
    "Actor",
    "Actor"
    "Id",
    "Actor"
    "Info",
    "Actor"
    "Options",
    "OnActor"
    "Created",
    "OnActor"
    "Destroyed",
    "ComponentScope::"
    "Actor",
    "ObjectKind::"
    "Actor",
    "AppTrafficClass::"
    "Actor",
    "CoRebindRole",
    "CoRebindComponent",
    "OnBindingChanged",
    "ComponentBorrow",
    "ComponentHandle",
    "BorrowComponent",
    "BindingEvent",
    "BindingLease",
    "CoLeaseBase",
    "ComponentBindingSnapshot",
    "WaitBindingDrained",
    "WithClient",
    "retiring_bindings",
    "active_borrows",
    "retiring_borrows",
    "borrows_acquired_total",
    "borrows_released_total",
    "borrows_rejected_total",
    "pending_borrows",
    "component_borrows",
    "OrderedIngress",
    "OrderedSession",
    "OrderedGrant",
    "OrderedStamp",
    "OrderedTicket",
    "OrderedTypes.hpp",
    "ErrorDomainRule.hpp",
    "grant_ordered_stream",
    "CoPause",
    "CoResume",
    "CoPauseObject",
    "CoResumeObject",
    "OnPause",
    "OnResume",
    "PublishComponentMethod",
    "PublishComponentProtoMethod",
    "UnpublishMethod",
    "UpdateServiceMethods",
    "ObjectState::Pausing",
    "ObjectState::Paused",
    "AppState::Paused",
    "ordered_replayed_total",
    "CoInstallComponent",
    "CoCreateComponent",
    "CoBindRole",
    "CoUnbindRole",
    "FindComponent",
    "ComponentScope",
    "ComponentOptions",
};

struct Forbidden {
    const char* label;
    const char* needle;
};

/**
 * 旧面文本指纹。只列「出现即证明旧面仍在」的精确 token：
 * - x-bbt 信封头族（x-bbt-err-* 是 HTTP 错误映射，保留，故不列）；
 * - 旧值类型/旧桥/旧 profile 枚举/旧能力宏；
 * - 旧 App/Service 对象模型符号与 v2 命名空间壳（用户裁决：唯一
 *   bbt::framework 公开命名空间，不保留 v2 别名/聚合壳）。
 */
constexpr Forbidden kForbidden[] = {
    {"x-bbt-service", "x-bbt-service"},
    {"x-bbt-method", "x-bbt-method"},
    {"x-bbt-request-id", "x-bbt-request-id"},
    {"x-bbt-request-schema", "x-bbt-request-schema"},
    {"x-bbt-response-schema", "x-bbt-response-schema"},
    {"x-bbt-meta-", "x-bbt-meta-"},
    {"RpcEnvelope", "RpcEnvelope"},
    {"RpcAddress", "RpcAddress"},
    {"RpcWireEnvelope", "RpcWireEnvelope"},
    {"IRpcTransport", "IRpcTransport"},
    {"IRpcInboundTransport", "IRpcInboundTransport"},
    {"RpcInboundBridge", "RpcInboundBridge"},
    {"RpcEgressProfile", "RpcEgressProfile"},
    {"HttpEgress", "HttpEgress"},
    {"InstallRpcHttpBridge", "InstallRpcHttpBridge"},
    {"InstallRpcWireBridge", "InstallRpcWireBridge"},
    {"RpcHttpBridge.hpp", "RpcHttpBridge.hpp"},
    {"RpcWireBridge.hpp", "RpcWireBridge.hpp"},
    {"RpcWire.hpp", "rpc/RpcWire.hpp"},
    {"HttpTransport.hpp", "rpc/HttpTransport.hpp"},
    {"BBT_FRAMEWORK_HAS_RPC_WIRE", "BBT_FRAMEWORK_HAS_RPC_WIRE"},
    {"BBT_FRAMEWORK_HAS_RPC_TCP", "BBT_FRAMEWORK_HAS_RPC_TCP"},
    {"ICoService", "ICoService"},
    {"CoAppOptions", "CoAppOptions"},
    {"add_service", "add_service"},
    {"add_resource", "add_resource"},
    {"ServiceContext", "ServiceContext"},
    {"ShutdownState", "ShutdownState"},
    {"HostLifecycle", "HostLifecycle"},
    {"namespace v2", "namespace v2"},
    {"v2::", "v2::"},
    {"co_service_name", "co_service_name"},
    {"V2.hpp", "V2.hpp"},
};

bool IsScannedFile(const fs::path& p) {
    const auto ext = p.extension().string();
    if (ext == ".hpp" || ext == ".h" || ext == ".cc" || ext == ".cpp")
        return true;
    return p.filename() == "CMakeLists.txt";
}

std::vector<fs::path> CollectFiles() {
    std::vector<fs::path> files;
    const fs::path root = fs::path(kSourceRoot) / "bbt" / "framework";
    if (fs::exists(root)) {
        for (const auto& entry : fs::recursive_directory_iterator(root)) {
            if (entry.is_regular_file() && IsScannedFile(entry.path()))
                files.push_back(entry.path());
        }
    }
    return files;
}

std::string ReadAll(const fs::path& p) {
    std::ifstream in(p, std::ios::binary);
    BOOST_REQUIRE_MESSAGE(in.is_open(), "cannot open " << p);
    std::ostringstream ss;
    ss << in.rdbuf();
    BOOST_REQUIRE_MESSAGE(!in.bad() && !ss.fail(), "cannot read " << p);
    return ss.str();
}

}

BOOST_AUTO_TEST_SUITE(framework_public_surface_clean)

BOOST_AUTO_TEST_CASE(legacy_keyed_method_is_absent_from_public_headers) {
    const auto root = fs::path(kSourceRoot) / "bbt/framework";
    const std::regex old_name(R"(\bActorMethodAt\b)");
    for (const auto& file : fs::directory_iterator(root)) {
        if (file.is_regular_file() && file.path().extension() == ".hpp")
            BOOST_CHECK_MESSAGE(!std::regex_search(ReadAll(file.path()), old_name), file.path());
    }
}

BOOST_AUTO_TEST_CASE(public_headers_do_not_name_native_sync_types) {
    const auto root = fs::path(kSourceRoot) / "bbt/framework";
    const std::regex native(R"(\bstd\s*::\s*(mutex|shared_mutex|condition_variable|thread|future)\b)");
    std::size_t scanned = 0;
    for (const auto& dir : {root, root / "ext"}) {
        for (const auto& file : fs::directory_iterator(dir)) {
            if (!file.is_regular_file() || file.path().extension() != ".hpp")
                continue;
            ++scanned;
            BOOST_CHECK_MESSAGE(!std::regex_search(ReadAll(file.path()), native), file.path());
        }
    }
    BOOST_REQUIRE_GT(scanned, 0u);
}

/**
 * 正向对照：唯一 bbt::framework 公开面可编译、可用（本 TU 已 include
 * Framework.hpp 并实例化）。
 */
BOOST_AUTO_TEST_CASE(single_api_surface_compiles_and_is_usable) {
    inf::rpc::Request request("svc.echo", "Echo");
    request.SetRequestId("rid-1")
        .SetReply(inf::rpc::ReplyMode::Required)
        .SetTraffic(inf::rpc::TrafficClass::Service)
        .SetRequestSchema("bbt.echo.EchoReq/v1")
        .SetResponseSchema("bbt.echo.EchoResp/v1")
        .SetPayload({0x08, 0x01});
    auto response = inf::rpc::Response::FromRequest(request);
    BOOST_CHECK_EQUAL(response.RequestId(), "rid-1");
    BOOST_CHECK_EQUAL(response.Service(), "svc.echo");
    BOOST_CHECK(response.Payload().empty());
}

/**
 * 旧桥/旧宿主/旧对象模型文件必须已删除（存在即失败）；唯一聚合头与新
 * 接线在场。
 */
BOOST_AUTO_TEST_CASE(legacy_bridge_headers_are_gone) {
    const fs::path root(kSourceRoot);
    BOOST_CHECK(!fs::exists(root / "bbt/framework/internal/RpcHttpBridge.hpp"));
    BOOST_CHECK(!fs::exists(root / "bbt/framework/internal/RpcWireBridge.hpp"));
    BOOST_CHECK(!fs::exists(root / "bbt/framework/host/RpcHttpBridge.cc"));
    BOOST_CHECK(!fs::exists(root / "bbt/framework/host/RpcWireBridge.cc"));

    /**
     * 旧 App/Service 对象模型面已删（聚合壳 V2.hpp 与旧生命周期宿主同）。
     */
    BOOST_CHECK(!fs::exists(root / "bbt/framework/App.hpp"));
    BOOST_CHECK(!fs::exists(root / "bbt/framework/Service.hpp"));
    BOOST_CHECK(!fs::exists(root / "bbt/framework/V2.hpp"));
    BOOST_CHECK(!fs::exists(root / "bbt/framework/ICoService.hpp"));
    BOOST_CHECK(!fs::exists(root / "bbt/framework/ServiceContext.hpp"));
    BOOST_CHECK(!fs::exists(root / "bbt/framework/ShutdownState.hpp"));
    BOOST_CHECK(!fs::exists(root / "bbt/framework/host/HostLifecycle.cc"));
    BOOST_CHECK(!fs::exists(root / "bbt/framework/host/App.cc"));
    BOOST_CHECK(!fs::exists(root / "bbt/framework/Address.hpp"));
    BOOST_CHECK(!fs::exists(root / "bbt/framework/__TObject.hpp"));
    BOOST_CHECK(!fs::exists(root / "bbt/framework/host/HttpProtocolOwner.cc"));
    BOOST_CHECK(!fs::exists(root / "bbt/framework/internal/RpcBridge.hpp"));
    BOOST_CHECK(!fs::exists(root / "bbt/framework/host/RpcBridge.cc"));
    BOOST_CHECK(!fs::exists(root / "bbt/framework/OrderedTypes.hpp"));
    BOOST_CHECK(!fs::exists(root / "bbt/framework/OrderedSession.hpp"));
    BOOST_CHECK(!fs::exists(root / "bbt/framework/internal/OrderedIngress.hpp"));
    BOOST_CHECK(!fs::exists(root / "bbt/framework/internal/ErrorDomainRule.hpp"));
    BOOST_CHECK(!fs::exists(root / "bbt/framework/actor/OrderedIngress.cc"));
    BOOST_CHECK(!fs::exists(root / "bbt/framework/actor/OrderedSession.cc"));
    BOOST_CHECK(!fs::exists(root / "bbt/framework/host/HttpIngressOwner.cc"));

    /**
     * 唯一聚合头与新接线在场。
     */
    BOOST_CHECK(fs::exists(root / "bbt/framework/Framework.hpp"));
    BOOST_CHECK(fs::exists(root / "bbt/framework/ProtocolIngress.hpp"));
    BOOST_CHECK(fs::exists(root / "bbt/framework/internal/NetworkHost.hpp"));
}

BOOST_AUTO_TEST_CASE(core_is_protocol_agnostic_for_http) {
    const fs::path core_root = fs::path(kSourceRoot) / "bbt/framework";
    std::size_t scanned_core = 0;
    for (const auto& entry : fs::recursive_directory_iterator(core_root)) {
        if (!entry.is_regular_file())
            continue;
        const auto rel = fs::relative(entry.path(), core_root).generic_string();
        if (rel.rfind("ext/", 0) == 0 || !IsScannedFile(entry.path()) || rel == "CMakeLists.txt")
            continue;
        ++scanned_core;
        const std::string text = ReadAll(entry.path());
        BOOST_CHECK_MESSAGE(text.find("bbt/infra/http/") == std::string::npos,
                            entry.path() << " core file must not include bbt/infra/http/");
        BOOST_CHECK_MESSAGE(text.find("ListenHttp") == std::string::npos,
                            entry.path() << " core file must not reference ListenHttp");
        BOOST_CHECK_MESSAGE(text.find("SetHttpPrefix") == std::string::npos,
                            entry.path() << " core file must not reference SetHttpPrefix");
        BOOST_CHECK_MESSAGE(text.find("OnConfigureHttp") == std::string::npos,
                            entry.path() << " core file must not reference OnConfigureHttp");
    }
    BOOST_REQUIRE_GT(scanned_core, 0u);

    for (const auto* ext_file : {"bbt/framework/ext/HttpIngress.hpp", "bbt/framework/ext/HttpIngress.cc"}) {
        const fs::path path = fs::path(kSourceRoot) / ext_file;
        BOOST_REQUIRE(fs::exists(path));
        const std::string text = ReadAll(path);
        BOOST_CHECK_MESSAGE(text.find("bbt/framework/internal/") == std::string::npos,
                            path << " HTTP extension must not include bbt/framework/internal/");
    }
}

/**
 * 产品源码/CMake 里不得再出现旧 RPC 面 token。
 */
BOOST_AUTO_TEST_CASE(legacy_tokens_absent_from_product_sources) {
    auto files = CollectFiles();
    BOOST_REQUIRE_MESSAGE(!files.empty(),
                          "no framework sources collected under " << kSourceRoot);
    files.push_back(fs::path(kSourceRoot) / "CMakeLists.txt");
    files.push_back(fs::path(kSourceRoot) / "tests/CMakeLists.txt");
    for (const auto& file : files) {
        const std::string text = ReadAll(file);
        for (const auto* symbol : kRemovedHostSymbols)
            BOOST_CHECK_MESSAGE(text.find(symbol) == std::string::npos, file << " still contains " << symbol);
        for (const auto& f : kForbidden) {
            const auto hit = text.find(f.needle);
            BOOST_CHECK_MESSAGE(hit == std::string::npos,
                                file.string() << " still contains " << f.label);
        }
    }
}

BOOST_AUTO_TEST_SUITE_END()
