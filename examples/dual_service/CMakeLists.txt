# examples/dual_service — 双服务 / 跨进程示例（真实 Redis+Mongo 后端）。
#
# 三个独立进程（统一使用 BBT_FRAMEWORK_MAIN* / BBTCO_MAIN* 标准入口，无自建网络线程）：
#   svc_a  storage（put/get/del/sleep_ms；经 CoApp::CoInstallComponent 装配真实
#          RedisNetResource "cache"（经 BorrowNetworkSource 共享宿主网络引擎，
#          服务 OnStart 显式 Connect，OnStop 只关闭自身客户端）+ MongoDbResource "docs"
#          （OnStop 接收截止期限并保留超时未收口原实例供续等），服务经
#          ServiceOptions::BindComponent 声明绑定、handler 经 GetComponent+Client/DefaultCollection 取用）
#   svc_b  gateway（handler 内 CoServiceBase::call 跨进程到 svc_a；
#          static_routes 显式白名单唯一出口）
#   driver 演示客户端（HostHook 在原生主线程运行共享 net::Engine + infra 公开
#          CoRpcClient，不手写后台 Engine 线程，不引用 framework internal 头）
#
# 本目录只在 BBT_ENABLE_DUAL_SERVICE_EXAMPLE=ON 且根 CMakeLists 的 fail-closed
# 门禁通过时被加入：NEED_TEST、bbt_infra_rpc_net、bbt::infra_redis_net、
# bbt::infra_mongo 四项齐备，缺任一条件在 configure 阶段即 FATAL。因此这里的
# 三个 target 不需要再做条件判定，也不会出现「缺依赖时静默少编译一个二进制」。

add_executable(svc_a storage_main.cc)
target_link_libraries(svc_a PRIVATE
    bbt::framework bbt::infra_redis_net bbt::infra_mongo)
target_compile_options(svc_a PRIVATE -Wall -Wextra)

add_executable(svc_b gateway_main.cc)
target_link_libraries(svc_b PRIVATE bbt::framework)
target_compile_options(svc_b PRIVATE -Wall -Wextra)

add_executable(driver driver_main.cc)
target_link_libraries(driver PRIVATE bbt::framework)
target_compile_options(driver PRIVATE -Wall -Wextra)

# 不在此注册 ctest：三个二进制需要真实 Redis/Mongo 与多进程编排，验收入口是
# examples/dual_service/run_demo.sh（资源验收 job 调用），避免把 live 依赖
# 混进默认测试集造成 skip 冒充通过。
