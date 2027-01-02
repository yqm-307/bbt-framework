# 网络宿主与 HTTP/RPC 协议消费

> 状态：**现行宿主契约（单共享 Engine + 标准 Co Runtime 宿主入口 + 五模式网络矩阵）**。框架不再在内部维护过渡原生控制线程、后台 `RunEngine` 线程或脱管 `NativeEngineReaper` 线程；共享 `bbt::infra::net::Engine` 由主线程 `HostHook` 单次运行并负责物理收口，HTTP 与 RPC 协议对象及其启动/排空均在受管协程 owner 中完成。

## 职责卡

| 项 | 内容 |
|---|---|
| @brief | `HostRuntime.hpp` 将主协程发布的共享 `Engine` 交接给原生主线程 `HostHook` 单次运行；`InfraHttpHost` 在受管协程内装配传输接缝、驱动 HTTP/RPC 协议 owner 与业务门。 |
| @par 职责 | 原生侧仅负责主任务结束通知、`Engine::Run` 单次运行与物理收口（含未竟时的 `FinalizePendingEngine` 重试）；逻辑宿主负责发布 Engine、等待 `CoWaitRunning`、驱动 HTTP 与 RPC 协议 owner、控制入站业务门、经非拥有句柄转发协程内 RPC 出站、暴露受限出站源借用（`BorrowNetworkSource()`）与等待协议 owner 释放。 |
| @par 不负责 | 不私建原生网络控制线程或回收线程，不在同一 `Engine` 上同时监听 RPC 与 HTTP，不持有/跨线程传递 `http::Server` / `rpc::CoRpcServer` / `rpc::CoRpcClient` 所有权句柄，也不执行业务 Service 路由策略。 |
| @par 约束 | `HostRuntime.hpp` 公共头不引入原生锁/条件变量/线程/future；HTTP 与 RPC 协议对象均留在受管协程 owner 中。`Engine::Run` 未到达 `Stopped` 时保留责任方，不宣称物理已停止。 |
| @par 真源 | `bbt/framework/HostRuntime.hpp`、`bbt/framework/ProtocolIngress.hpp`、`bbt/framework/host/HostRuntime.cc`、`bbt/framework/host/ProtocolIngress.cc`、`bbt/framework/internal/HostGate.hpp`、`bbt/framework/internal/NetworkHost.hpp`、`bbt/framework/internal/InfraHttpHost.hpp`、`bbt/framework/host/InfraHttpHost.cc`、`bbt/framework/host/RpcProtocolOwner.cc`、`bbt/framework/ext/HttpIngress.{hpp,cc}`。 |

## 五种合法网络模式

`bbt/framework/CMakeLists.txt` 中核心 `bbt_framework` 仅链接 `bbt::infra_common` 与 `bbt::infra_rpc_net`，不硬依赖 `bbt::infra_http_net`。HTTP/1.1 作为独立扩展目标 `bbt_framework_http`（别名 `bbt::framework_http`）在 `TARGET bbt::infra_http_net` 时提供，核心通过 `IProtocolIngress` 契约驱动。单个 `CoApp` 的唯一 `Engine` 支持以下五种合法模式，**多监听（如同时配置 `Listen` 与 `HttpIngress` 监听）在启动网络宿主前返回 `InvalidArgument`**：

| 模式 | HTTP Server | RPC Server | RPC Client | 身份要求 |
|---|---|---|---|---|
| 无网络 | 否 | 否 | 否 | 不要求 |
| HTTP-only（`AddIngress(HttpIngress)`） | 是 | 否 | 否 | 免身份 |
| HTTP Gateway（`HttpIngress` + `AddRoute`/`SetDynamicRoutes`/`SetLocalIdentity`） | 是 | 否 | 是（先于 HTTP 接纳就绪） | 必填 `SetLocalIdentity` |
| RPC 监听（`Listen`） | 否 | 是 | 是 | 必填 `SetLocalIdentity` |
| 纯 RPC 出站（仅 `AddRoute`/`SetDynamicRoutes`/`SetLocalIdentity`） | 否 | 否 | 是 | 必填 `SetLocalIdentity` |

## 标准宿主入口与装配

应用使用 `bbt/framework/HostRuntime.hpp` 提供的标准入口宏（内部直接转发到 `bbt::co::RuntimeMain::RunWithSetup*HostHook`）：

- `BBT_FRAMEWORK_MAIN()` / `BBT_FRAMEWORK_MAIN_WITH_ARGS()`
- `BBT_FRAMEWORK_MAIN_WITH_SETUP()` / `BBT_FRAMEWORK_MAIN_WITH_SETUP_AND_ARGS()`

需要自编排 `RuntimeMain::RunWithSetup*HostHook` 时，在 setup 阶段调用 `bbt::framework::PrepareHostRuntime()`，并将 `&bbt::framework::HostHook` 作为宿主钩子传入：

1. **发布前退出**：若 `bbtco_main` 在发布 `Engine` 前因配置错误或业务判断直接退出，`HostHook` 收到 `OnMainTaskDone` 后不运行网络，立即返回 `0`，保留主任务原始退出码。
2. **启动与运行**：`InfraHttpHost::Create()` 在受管协程内校验 `NetworkLimits` / `ClientOptions` / `ServerOptions` / `http::ServerOptions`（`max_target_bytes` 钳制至 `limits.max_header_bytes`），在 `Idle` 期装配唯一共享 `Engine`、`TcpClient`、`TcpServer`（入站监听预先 `EnableAcceptHandoff`）。`InfraHttpHost::Start(deadline)` 将 `{engine, config}` 发布给 `HostGate`，原生主线程上的 `HostHook` 随即执行一次 `Engine::Run(config)`；主协程以有限期限 `bbt_co_await engine->CoWaitRunning({deadline})` 等待就绪并传播监听端口冲突等真实错误。
3. **协议 owner 启动**：`Engine` 进入 `Running` 后，在受管协程中按需先提交 RPC owner（Gateway 模式下确保出站 RPC 先就绪），再按序通过 `IProtocolIngress::Start(transport, deadline)` 启动已注册扩展（如 `HttpIngress` 在 `_ServeHttp` 协程局部持有 `http::Server`）。仅配置监听地址时在协议就绪后发布 `BoundEndpoint()`；纯出站宿主无实际监听端点。
4. **提前退出通知**：若 `Engine::Run` 在主任务结束前因异常退出，`HostGate` 立即触发失败回调，唤醒 `CoApp::CoWaitShutdownRequest()` 并透出真实 `Engine` 错误，不挂死等待。

### HTTP/1.1 扩展与服务路由

- 应用通过 `AppOptions::AddIngress(ext::http::HttpIngress::Create(IngressOptions{}.Listen(...)))` 注册 HTTP 扩展（同一实例禁止跨 `CoApp` 复用）。核心不感知服务级 HTTP 路由。
- 业务服务按需持有 `std::shared_ptr<ext::http::HttpIngress>`，在 `OnStart()` 中主动调用 `Publish(Handle(), prefix, std::move(router), max_inflight)` 挂载冻结路由（前缀默认 `""` 根挂载，非法前缀或路由冲突返回错误并触发 `CoApp` 启动回滚），在 `OnStop()` 中调用 `Unpublish(Handle())` 摘除。
- 即使服务遗漏 `Unpublish`，停服封门后核心执行租约护卫仍会立即拒新返回 `503`，且后续重合成会经 `IngressRuntime::IsServiceActive` 自动修剪失效路由，不阻断新服务复用同一前缀。
- 每个服务路由组外层 gate 中间件不捕获裸 `CoApp*` / `CoServiceBase*`，仅捕获 `(IngressRuntime, ObjectId, generation, dispatch_epoch)` 与持久化的每服务在途计数（`max_inflight > 0` 时超额返回 `429`），经 `IngressRuntime::AcquireServiceExecution` 原子核验代次并取得执行租约与 `RequestScope`；旧 `ServerHandler` 快照跨卸载同名重装后返回 `503`。
- 请求经 `RequestScope` 继承 `req.context.deadline` 与 `req.context.peer_principal`（不伪造认证主体），handler 抛出的异常隔离为 `500`。

### RPC 入站与出站源借用

- RPC 入站仍直接走 `AdmissionHandler`：`AdmissionItem` 有界转移到框架队列，由受管 worker 协程执行 `InboundDispatcher::Dispatch(const rpc::Request&)`，经 `ReplyCompletion::Complete/Fail` 写终态并归还 `AdmissionLease`。`Request::Context()`（deadline local-min / peer_identity / peer_principal）是唯一入站字段来源；编入 `BBT_FRAMEWORK_ENABLE_DIAGNOSTICS` 后记录 `RelationKind::InboundHandoff` 并透传 `local_attempt_id`。
- 进程级基础设施（如服务发现同步器）可通过 `CoApp::BorrowNetworkSource()` 借用已就绪的宿主出站拨号源（`SealedOutboundSource` 包装，不含关闭权，宿主封口后 `Connect` 返回 `NetErrc::Closed`）：非协程返回 `InvalidContext`，`Created`/`Starting`/未启用网络返回 `RuntimeUnavailable`，`Running` 且宿主就绪返回可用 `ISource`，`Stopping`/`StopIncomplete`/`Stopped` 返回 `Closed`。

## 执行与关闭

1. **单服务热停（`CoStopObject(service)`）与整 App 停止（`CoStop()`）分离**：
   - `CoStopObject(service)` 仅封锁该服务 gate 并从冻结路由重合成全局路由表（新请求对该服务返回 `404`/`503`），排空其租约/任务/回调后逆拓扑停止服务与私有组件；其他服务、HTTP Server 与 `App`（`Running`）继续运行。
   - `CoStop()` 关闭全局业务门与通知任务退出，然后**先调用 `WaitIngressHandlersDone(deadline)`（对各扩展执行 `StopAccepting` + 有限 deadline `CoDrain`，期间保持 RPC Client 出站可用以便 Gateway 在途 HTTP handler 完成 RPC 调用）**，再调用 `WaitHandlersDone(deadline)` 排空 RPC 入站并封口。
2. 外部线程调用 `CoApp::RequestShutdown()` 仅置位并唤醒受管等待者；受管主协程收到通知（或提前退出错误）后执行 `CoApp::CoStop()`。
3. `INetworkHost::Close(bbt::infra::Error reason)` 统一要求显式原因，不提供丢弃原因的默认重载。调用仅锁存首因、关闭 `RpcEgressSlot` 并唤醒 HTTP/RPC owner，不在协程内直接关闭共享 `Engine` 或阻塞等待。
4. `CoWaitOwnersReleased(deadline)` 在受管协程内以 `CoWaiter` 等待 HTTP/RPC owner 释放协议对象且 `inflight == 0`，随后释放逻辑宿主对 `Engine`/`TcpServer`/`TcpClient` 的引用。超时则返回错误使 `CoApp` 进入 `StopIncomplete`，保留现场供新期限重试，绝不报告已停止。
5. 主任务结束后，`HostHook` 的 `OnMainTaskDone` 回调幂等调用 `engine->Close()`，主线程上的 `Engine::Run()` 完成物理回收并返回。若 `Run()` 返回后 `Engine::Phase()` 仍非 `Stopped`，`HostGate` 保留该代 `Engine` 责任（`HasPendingEngine() == true`）且 `HostHook` 返回非零；原生调用方可经 `FinalizePendingEngine()` 续收口直到确认 `Stopped`。

- 业务对象与方法表保存在 `AppRuntimeState` 中，入站接纳与 HTTP 快照不借用 `CoApp` 裸指针；关闭序列通过 `Release()` 收回引用，在途请求靠本地强引用完成收尾。

## 能力与约束边界

`Close` 与 `Shutdown` 的执行域及等待契约以锁定的 `bbtools-infra` 文档 `docs/architecture/native-lifecycle-seam-contract.md` 与 `docs/architecture/close-options-contract.md` 为准。

- `target` 只接受 `tcp://<numeric-ip>:<port>`：无 DNS/TLS/代理/重定向/自动重试；不支持形态返回 `InvalidArgument`。
- 入站限额：`max_frame_bytes`/`max_handler_bytes` 取 `NetworkLimits.max_body_bytes`，`max_inflight`/`max_connections`/`incoming_timeout` 逐字段映射；RPC 队列满返回 `Overloaded`，单 HTTP 服务超 `MaxInflight` 返回 `429`。
- `peer_principal` 在 trusted-network 明文模式下恒空；`peer_identity` 仅作自报标识，不作为认证凭据。
- `tests/TestEngineFixture.hpp` 仅作为同进程多用例 Boost.Test 的测试驱动夹具存在于 `tests/` 目录，生产库 `bbt/framework/` 不包含任何测试夹具入口或后台网络线程。
