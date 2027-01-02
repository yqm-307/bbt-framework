# 框架引入编译产物：bbt_framework 由 INTERFACE 改为 STATIC，
# 对外暴露仓根为 include root（<bbt/framework/…>）。链接 bbt::infra_common
# 获得 result/Codec 与 coroutine 运行时（含 include 路径传播）。
add_library(bbt_framework STATIC
    internal/MethodTable.cc
    actor/ActorMailbox.cc
    host/AppOptions.cc
    host/AppRuntimeState.cc
    host/CallOptionsAdapter.cc
    host/CoApp.cc
    host/CoAppNetwork.cc
    host/CoServiceCall.cc
    host/DynamicRouteTable.cc
    host/HostRuntime.cc
    host/ProtocolIngress.cc
    host/RpcProtocolOwner.cc
    host/InboundDispatcher.cc
    host/InfraHttpHost.cc
    host/Object.cc
    host/Registry.cc
    host/ObjectTasks.cc
    host/RequestScope.cc
    host/Service.cc)
add_library(bbt::framework ALIAS bbt_framework)
target_include_directories(bbt_framework PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/../..>
    $<INSTALL_INTERFACE:include>)
target_link_libraries(bbt_framework PUBLIC bbt::infra_common)
target_compile_features(bbt_framework PUBLIC cxx_std_17)
target_compile_options(bbt_framework PRIVATE -Wall -Wextra)

if(BBT_FRAMEWORK_ENABLE_DIAGNOSTICS)
    target_compile_definitions(bbt_framework PUBLIC BBT_FRAMEWORK_ENABLE_DIAGNOSTICS)
    target_sources(bbt_framework PRIVATE diagnostic/Diagnostics.cc)
endif()

# RPC 仍为核心内置入站能力：只用公开 target，无旧传输降级。
if(NOT TARGET bbt::infra_rpc_net)
    message(FATAL_ERROR "bbt-framework requires bbt::infra_rpc_net (BBT_INFRA_RPC_NET=ON and pinned protobuf prefix)")
endif()
target_link_libraries(bbt_framework PUBLIC bbt::infra_rpc_net)

# 可选 HTTP/1.1 协议入站扩展：仅消费公开框架契约与 bbt::infra_http_net，核心不依赖本目标。
if(TARGET bbt::infra_http_net)
    add_library(bbt_framework_http STATIC
        ext/HttpIngress.cc)
    add_library(bbt::framework_http ALIAS bbt_framework_http)
    target_link_libraries(bbt_framework_http PUBLIC bbt::framework bbt::infra_http_net)
    target_compile_features(bbt_framework_http PUBLIC cxx_std_17)
    target_compile_options(bbt_framework_http PRIVATE -Wall -Wextra)
endif()

# 可选跨层诊断关联扩展：仅消费三层公开 Diagnostics 头文件，核心 bbt_framework 不依赖本目标。
add_library(bbt_framework_diag_ext STATIC EXCLUDE_FROM_ALL
    ext/DiagnosticCorrelator.cc)
add_library(bbt::framework_diag_ext ALIAS bbt_framework_diag_ext)
target_link_libraries(bbt_framework_diag_ext PUBLIC bbt::framework)
target_compile_features(bbt_framework_diag_ext PUBLIC cxx_std_17)
target_compile_options(bbt_framework_diag_ext PRIVATE -Wall -Wextra)
