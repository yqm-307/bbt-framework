# 网络宿主与 RPC 会话消费

> 状态：**现行宿主契约（单共享 Engine + 标准 Co Runtime 宿主入口）**。框架不再在内部维护过渡原生控制线程、后台 `RunEngine` 线程或脱管 `NativeEngineReaper` 线程；共享 `bbt::infra::net::Engine` 由主线程 `HostHook` 单次运行并负责物理收口，HTTP 与 RPC 协议对象及其启动/排空均在受管协程中完成。

## 职责卡

| 项 | 内容 |
|---|---|
| @brief | `HostRuntime.hpp` 将主协程发布的共享 `Engine` 交接给原生主线程 `HostHook` 单次运行；`InfraHttpHost` 在受管协程内装配传输接缝、驱动 HTTP/RPC 协议 owner 与业务门。 |
| @par 职责 | 原生侧仅负责主任务结束通知、`Engine::Run` 单次运行与物理收口（含未竟时的 `FinalizePendingEngine` 重试）；逻辑宿主负责发布 Engine、等待 `CoWaitRunning`、驱动协议 owner、控制入站业务门、经非拥有句柄转发协程内 RPC 出站与等待协议 owner 释放。 |
| @par 不负责 | 不私建原生网络控制线程或回收线程，不持有/跨线程传递 `http::Server` / `rpc::CoRpcServer` / `rpc::CoRpcClient` 所有权句柄，也不执行业务 Service 路由策略。 |
| @par 约束 | `HostRuntime.hpp` 公共头不引入原生锁/条件变量/线程/future；HTTP 与 RPC 协议对象均留在受管协程 owner 中。`Engine::Run` 未到达 `Stopped` 时保留责任方，不宣称物理已停止。 |
| @par 真源 | `bbt/framework/HostRuntime.hpp`、`bbt/framework/host/HostRuntime.cc`、`bbt/framework/internal/HostGate.hpp`、`bbt/framework/internal/NetworkHost.hpp`、`bbt/framework/internal/InfraHttpHost.hpp`、`bbt/framework/host/InfraHttpHost.cc`、`bbt/framework/host/RpcProtocolOwner.cc`；RPC 装配见 `bbt/framework/host/RpcBridge.cc`。 |

## 标准宿主入口与装配

`bbt/framework/CMakeLists.txt` 直接链接公开 `bbt::infra_rpc_net`（缺失即 configure `FATAL_ERROR`）；框架不再强制链接 `bbt::infra_http_net`，需要出站 HTTP 的业务组件可自行链接并经 `BorrowNetworkSource()` 复用宿主拨号源。应用使用 `bbt/framework/HostRuntime.hpp` 提供的标准入口宏（内部直接转发到 `bbt::co::RuntimeMain::RunWithSetup*HostHook`）：

- `BBT_FRAMEWORK_MAIN()` / `BBT_FRAMEWORK_MAIN_WITH_ARGS()`
- `BBT_FRAMEWORK_MAIN_WITH_SETUP()` / `BBT_FRAMEWORK_MAIN_WITH_SETUP_AND_ARGS()`

需要自编排 `RuntimeMain::RunWithSetup*HostHook` 时，在 setup 阶段调用 `bbt::framework::PrepareHostRuntime()`，并将 `&bbt::framework::HostHook` 作为宿主钩子传入：

1. **发布前退出**：若 `bbtco_main` 在发布 `Engine` 前因配置错误或业务判断直接退出，`HostHook` 收到 `OnMainTaskDone` 后不运行网络，立即返回 `0`，保留主任务原始退出码。
2. **启动与运行**：`InfraHttpHost::Create()` 在受管协程内校验 `NetworkLimits` / `ClientOptions` / `ServerOptions`，在 `Idle` 期装配唯一共享 `Engine`、`TcpClient`、`TcpServer`（入站监听预先 `EnableAcceptHandoff`）。`InfraHttpHost::Start(deadline)` 将 `{engine, config}` 发布给 `HostGate`，原生主线程上的 `HostHook` 随即执行一次 `Engine::Run(config)`；主协程以有限期限 `bbt_co_await engine->CoWaitRunning({deadline})` 等待就绪并传播监听端口冲突等真实错误。
3. **协议 owner 启动**：`Engine` 进入 `Running` 后，在受管协程中提交 HTTP owner（创建并启动 `http::Server`）或 RPC owner（创建 `CoRpcClient` 并向 `RpcEgressSlot` 发布非拥有 `RpcInvoker`；若开启入站，创建并启动 `CoRpcServer` 与接纳派发协程）。协议就绪后发布 `bound_endpoint()`；同一监听端口只装配一种协议。
4. **提前退出通知**：若 `Engine::Run` 在主任务结束前因异常退出，`HostGate` 立即触发失败回调，唤醒 `CoApp::CoWaitShutdownRequest()` 并透出真实 `Engine` 错误，不挂死等待。

入站仍直接走 `AdmissionHandler`：`AdmissionItem` 有界转移到框架队列，由受管 worker 协程执行 `InboundDispatcher::Dispatch(const rpc::Request&)`，经 `ReplyCompletion::Complete/Fail` 写终态并归还 `AdmissionLease`。`Request::Context()`（deadline local-min / peer_identity / peer_principal）是唯一入站字段来源；编入 `BBT_FRAMEWORK_ENABLE_DIAGNOSTICS` 后记录 `RelationKind::InboundHandoff` 并透传 `local_attempt_id`。

HTTP 侧不承载 RPC 协议。需要发 HTTP 请求的消费者在受管协程内通过拨号接缝创建、使用并释放 `http::Client`。

## 执行与关闭

1. 外部线程调用 `CoApp::RequestShutdown()` 仅置位并唤醒受管等待者；受管主协程收到通知（或提前退出错误）后执行 `CoApp::CoStop()`。`StopAccepting()` 关闭业务门并唤醒协议 owner，迟到入站由 admission 同步拒绝，已过门请求继续记账。
2. `WaitHandlersDone(deadline)` 在受管协程内通过 `CoWaiter` 等待排空：HTTP 分支通知 HTTP owner 按绝对期限切片执行 `Server::Shutdown()`；RPC 分支等宿主在途计数归零后，通知 RPC owner 在协程内执行 `CoRpcServer::Close()` 逻辑封口并等待封口确认。
3. `INetworkHost::Close(bbt::infra::Error reason)` 统一要求显式原因，不提供丢弃原因的默认重载。调用仅锁存首因、关闭 `RpcEgressSlot` 并唤醒 HTTP/RPC owner，不在协程内直接关闭共享 `Engine` 或阻塞等待。
4. `CoWaitOwnersReleased(deadline)` 在受管协程内以 `CoWaiter` 等待 HTTP/RPC owner 释放协议对象且 `inflight == 0`，随后释放逻辑宿主对 `Engine`/`TcpServer`/`TcpClient` 的引用。超时则返回错误使 `CoApp` 进入 `StopIncomplete`，保留现场供新期限重试，绝不报告已停止。
5. 主任务结束后，`HostHook` 的 `OnMainTaskDone` 回调幂等调用 `engine->Close()`，主线程上的 `Engine::Run()` 完成物理回收并返回。若 `Run()` 返回后 `Engine::Phase()` 仍非 `Stopped`（例如物理回收未竟），`HostGate` 保留该代 `Engine` 责任（`HasPendingEngine() == true`）且 `HostHook` 返回非零；原生调用方可经 `FinalizePendingEngine()` 续收口直到确认 `Stopped`。

- 业务对象与方法表保存在 `AppRuntimeState` 中，入站接纳与出站回调复制其 `shared_ptr`，不借用 `CoApp` 裸指针；关闭序列通过 `Release()` 收回引用，在途请求靠本地强引用完成收尾。

## 能力与约束边界

`Close` 与 `Shutdown` 的执行域及等待契约以锁定的 `bbtools-infra` 文档 `docs/architecture/native-lifecycle-seam-contract.md` 与 `docs/architecture/close-options-contract.md` 为准。

- `target` 只接受 `tcp://<numeric-ip>:<port>`：无 DNS/TLS/代理/重定向/自动重试；不支持形态返回 `InvalidArgument`。
- 入站限额：`max_frame_bytes`/`max_handler_bytes` 取 `NetworkLimits.max_body_bytes`，`max_inflight`/`max_connections`/`incoming_timeout` 逐字段映射；队列满返回 `Overloaded`。
- `peer_principal` 在 trusted-network 明文模式下恒空；`peer_identity` 仅作自报标识，不作为认证凭据。
- `tests/TestEngineFixture.hpp` 仅作为同进程多用例 Boost.Test 的测试驱动夹具存在于 `tests/` 目录，生产库 `bbt/framework/` 不包含任何测试夹具入口或后台网络线程。
