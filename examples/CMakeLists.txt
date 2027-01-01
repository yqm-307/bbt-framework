# 极简 HTTP/1.1 服务端示例（仅在构建 bbt::framework_http 扩展时编译，不注册 ctest）。
if(TARGET bbt::framework_http)
    add_executable(http_test http_test.cc)
    target_link_libraries(http_test PRIVATE bbt::framework_http)
    target_compile_options(http_test PRIVATE -Wall -Wextra)
endif()

# 业务切片示例（唯一业务 .proto + C++ server + Python client）。
# 仅当 bbt::infra_rpc_net 可用时被父级加入（见根 CMakeLists）。
add_subdirectory(getvalue)

# 单进程双 Service fixture。与 getvalue 同一前置（本目录被
# 加入即代表 NEED_TEST=ON 且 bbt::infra_rpc_net 已注册），复用 getvalue_proto，无
# Redis/Mongo/Compose 依赖。
add_subdirectory(two_service)

# 公开出站策略 fixture。与 getvalue/two_service 同一前置；复用
# getvalue 业务，不引入 internal seam，无额外依赖。
add_subdirectory(rpc_policy)

# 容量 / 并发上下文 / 关闭生命周期验收 fixture + driver。
# 与 getvalue/two_service 同一前置（NEED_TEST=ON 且 bbt::infra_rpc_net 已注册）。
add_subdirectory(lifecycle_matrix)

# 组件例程本身不使用 RPC，但当前示例构建仍共用强制 wire 验收的前置条件。
add_subdirectory(component_services)

# 真实注册中心 + 多进程动态发现的电商集群：需要 infra 的 Consul adapter
# （BBT_INFRA_CONSUL=ON 才注册 bbt::infra_consul）。开关显式为 ON 却拿不到
# target 时 configure 失败，不静默跳过。
if(TARGET bbt::infra_consul)
    add_subdirectory(ecommerce_cluster)
elseif(BBT_INFRA_CONSUL)
    message(FATAL_ERROR
        "BBT_INFRA_CONSUL=ON 但 bbt::infra_consul 未注册："
        "examples/ecommerce_cluster 需要 infra 的 Consul adapter 目标。")
endif()

# 双服务资源示例（svc_a/svc_b/driver）。只在显式
# BBT_ENABLE_DUAL_SERVICE_EXAMPLE=ON 时加入——默认 OFF 时本仓不引入
# hiredis/mongo-cxx-driver。四项前置条件（NEED_TEST、bbt::infra_rpc_net、
# bbt::infra_redis_net、bbt::infra_mongo）与 fail-closed 门禁都在根 CMakeLists
# 判定（那里能看到全部条件），此处不重复判定、不做降级跳过。
if(BBT_ENABLE_DUAL_SERVICE_EXAMPLE)
    add_subdirectory(dual_service)
endif()
