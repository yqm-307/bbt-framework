# 网络宿主与 RPC V2 消费

> 状态：**ADR 0022 的现行装配（已落地）**。`LegacyHeaders`/`ProtoWireV1`/`TcpV1` 模式选择与 `x-bbt-*` 编解码已按 ADR 0022 删除，RPC 只走 V2 会话；`RpcWireBridge`/`RpcHttpBridge` 已由 `RpcBridge.{hpp,cc}`（`InstallRpcAdmission` + `RpcEgress`）取代。映射与理由见 `bbtools-infra/docs/decisions/0022-rpc-single-protocol.md`。

## 职责卡

| 项 | 内容 |
|---|---|
| @brief | `InfraHttpHost` 是原生网络控制面，拥有 Engine、监听/拨号接缝和 Run 线程。HTTP 与 RPC 协议对象分别由独立的受管协程 owner 持有。 |
| @par 职责 | 装配 Engine、发布绑定地址、控制入站业务门、经非拥有句柄转发协程内 RPC 出站、收集排空结果并确认 Engine 回收。 |
| @par 不负责 | 不持有或暴露 `http::Server` / `http::Client` / `rpc::CoRpcServer` / `rpc::CoRpcClient`，也不执行业务 Service/Actor 路由与调度。 |
| @par 约束 | 宿主本身不是 `CoRuntimeOnly`。HTTP 与 RPC 协议对象均是 `CoRuntimeOnly`；控制面与协程 owner 只经原生传输接缝、非拥有 `rpc::RpcInvoker`、请求值和完成状态协作，不跨域传协议所有权句柄。 |
| @par 真源 | `bbt/framework/internal/InfraHttpHost.hpp`、`bbt/framework/host/InfraHttpHost.cc`、`bbt/framework/host/HttpProtocolOwner.cc`、`bbt/framework/host/RpcProtocolOwner.cc`；RPC 装配见 `bbt/framework/host/RpcBridge.cc`。 |

## 装配与消费入口

`bbt/framework/CMakeLists.txt` 直接链接 `bbt::infra_http_net` 与公开 `bbt::infra_rpc_net`；后者缺失即 configure `FATAL_ERROR`，没有 header 桥或能力宏降级。所有构建必须传 `BBT_INFRA_HTTP_NET=ON`、`BBT_INFRA_RPC_NET=ON` 与固定 `BBT_PROTOBUF_PREFIX`。

```cpp
/*
 * 形状示意：RPC 的 Create 返回 result，Engine::Create 返回 shared_ptr。
 * 一个 Engine 同时承担 accept 与 dial，入站和出站复用同一双向 link。
 */
auto engine = net::Engine::Create(std::shared_ptr<net::RawHandler>{});
auto dialer = std::make_shared<net::TcpClient>(engine);
auto acceptor = std::make_shared<net::TcpServer>(engine);
if (auto ec = acceptor->EnableAcceptHandoff(std::min<std::size_t>(limits.max_connections, 64)))
    return result<void>::err(MakeError(ErrorCode::RuntimeUnavailable, ec.message()));

auto made_client = rpc::CoRpcClient::Create(dialer, rpc::ClientOptions{}
                    .SetLocalIdentity(options.local_identity)
                    .SetTrustedNetworkPlaintext(true));
if (!made_client) return result<void>::err(std::move(made_client.error()));
auto client = std::move(made_client).value();

auto made_server = rpc::CoRpcServer::Create(acceptor, client, admission,
                    rpc::ServerOptions{}
                        .SetListenAddress(net::Address::Ip(host, port, ec))
                        .SetMaxFrameBytes(limits.max_body_bytes)
                        .SetMaxConnections(limits.max_connections)
                        .SetMaxInflight(limits.max_inflight)
                        .SetMaxHandlerBytes(limits.max_body_bytes)
                        .SetIncomingTimeout(limits.incoming_timeout));
if (!made_server) return result<void>::err(std::move(made_server.error()));
auto server = std::move(made_server).value();
```

`NetworkLimits` → `ServerOptions` 的映射是逐字段的（见上）。原生 `Create` 在 Engine `Idle` 时完成限额与配置校验并装配 `Engine`/`TcpClient`/`TcpServer`；`Start` 要求调度器已经启动，启动自有 Engine Run 线程并等待 `Running`，取得原生绑定地址后提交受管协程 owner：HTTP owner 在协程内创建并启动 `http::Server`，RPC owner 在协程内创建 `CoRpcClient`（发布非拥有 `RpcInvoker` 给协程内 `RpcCall`/`RpcSend` 转发），并在安装 RPC handler 时创建、启动 `CoRpcServer` 与接纳派发协程。协议启动成功后才发布 `bound_endpoint()`；同一个监听端口只装配一种协议。

入站没有 envelope/handler 桥：`AdmissionHandler` 把 owning `AdmissionItem` 有界转移到框架自有队列，由 worker 协程执行 `InboundDispatcher::Dispatch(const rpc::Request&)`，再经 `ReplyCompletion::Complete/Fail` 写终态、`AdmissionLease::Release()` 结清。`Request::Context()`（deadline local-min / peer_identity / peer_principal）是唯一入站字段来源；测试侧的同步派发入口是 `DispatchInboundForTest(app, const rpc::Request&)`，不再接收 `IncomingCallContext`。编入 `BBT_FRAMEWORK_ENABLE_DIAGNOSTICS` 后，宿主在入队到 `_RunRpc` 移交之间记录 `RelationKind::InboundHandoff`，并将 `AdmissionItem::local_attempt_id`（`BBT_INFRA_ENABLE_DIAGNOSTICS` 未编入时为 `0`）透传给 `InboundDispatcher` 与 `RequestScope`，不改线协议，也不把接纳协程归属为业务 handler。

HTTP 侧不承载 RPC envelope。需要发 HTTP 请求的消费者在各自的受管协程内创建、使用并释放 `http::Client`；宿主只提供原生拨号接缝，不提供 HTTP 客户端。

## 执行与关闭

1. 外部线程调用 `CoApp::RequestShutdown()` 只发请求；受管 App 任务收到请求后调用 `CoStop()`。`StopAccepting()` 关闭宿主业务门并唤醒 HTTP/RPC owner；RPC 迟到请求由 admission 同步拒绝，已过门的 handler 继续记账。
2. 原生 `WaitHandlersDone(deadline)` 为 HTTP 发布有限的排空期限并等待结果。HTTP owner 在协程内执行 `Server::StopAccepting()`，以不超过该绝对期限的切片调用 `Server::Shutdown()`；服务任务与 handler 结算、释放 `Server` 后才报告成功。RPC 分支等待宿主在途计数归零，随后请求 RPC owner 在协程内执行 `CoRpcServer::Close()` 逻辑封口并等待封口确认。
3. `Close(reason)` **只封口**：锁存首因、立即关闭出站 `RpcEgressSlot` 并唤醒等待方，不等业务、不回收 Engine，也不追加等待预算。HTTP/RPC owner 收到首因后分别在协程中封口、等待已接纳的出站 RPC 调用退出并释放协议对象；这不等于业务已排空。
4. `FinalizeNative(deadline)` 用调用方原有的绝对期限，独立验证 HTTP owner 与 RPC owner 均已释放（或本代未提交）且宿主 `inflight == 0`。任一条件未满足即超时，不关闭 Engine。满足后才关闭 Engine、等待 `Run()` 返回并 join，且仅在已启动的 Engine 到达 `Stopped` 后确认回收。若 `Run()` 返回后仍为 `Closing`，infra 的无时限原生重试由进程级回收线程承担，控制方仍只等到原期限。
5. 当前过渡实现由进程内独立原生控制线程串行执行宿主 `Create` / `Start`、等待排空及 `Close` + `FinalizeNative`，不执行业务 hook 或 HTTP 协议操作。受管调用方只用 `CoWaiter` 等到本轮绝对期限，不 join；超时不取消已开始的原生操作，也不覆盖前一代责任。排空失败路径可直接封口，不必排队等原生线程。
6. 未证明排空或回收时，App 进入 `StopIncomplete`，可用新的期限重试；若已封口，则先重新核验原生回收，再清理业务对象。最后一个宿主引用若在收口未竟时释放（包括在受管协程中），析构只封口并将本代原生所有权移交给进程级原生回收线程重试；它不在协程中 join，也不代替应用的业务 hook 或 `Stopped` 确认。若业务从不退出，回收线程保留该代，不强行回收仍有在途业务的 Engine。

- 业务对象与方法表放进 `AppRuntimeState`（shared_ptr 运行时状态）：入站接纳闭包与出站回调复制该指针，不借用 CoApp 成员、不捕获 CoApp this，CoApp 先析构也不影响在途请求。关闭序列经 `Release` 收回对业务对象的引用；在途分发靠本地强引用与自持分发表项收尾。

## 能力与待补齐边界

`Close` 与 `Shutdown` 的执行域及等待契约以 infra 的 `docs/architecture/close-options-contract.md` 为准。宿主自身的 `StopAccepting`/`WaitHandlersDone` 是业务门编排，不是 RPC 生命周期接口。

- `target` 只接受 `tcp://<numeric-ip>:<port>`：无 DNS/TLS/代理/重定向/自动重试；不支持形态返回 `InvalidArgument`，不隐式解析域名。路由表只校验 endpoint 非空，地址语法归 infra（单一真源）。
- 入站限额：`max_frame_bytes`/`max_handler_bytes` 取 `NetworkLimits.max_body_bytes`，`max_inflight`/`max_connections`/`incoming_timeout` 逐字段映射；admission 队列满返回 `Overloaded`，不无界排队。
- `peer_principal` 在 trusted-network 明文模式下恒空；`peer_identity` 是自报事实，不是认证凭据，不用于授权。
- 逐 peer/epoch 观测仍缺（`ClientStats`/`ServerStats` 只是 owner 汇总）；`HttpComponent` 的 HTTP 边界（body/header 上限、仅 `http://` 数值 IP）保持原状。
- 本地显式 `BBT_INFRA_SOURCE_DIR` 候选集成不证明远端 exact-SHA 构建通过；远端完整门禁不由本地测试替代。
