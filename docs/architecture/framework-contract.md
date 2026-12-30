# framework：对象、发布、调用与生命周期契约

本文描述 `bbt::framework` 的现行契约。依赖版本以 `deps.lock` 为准；上游协议字段与物理关闭语义以锁定的 `bbtools-infra` 公开头及契约为准。架构取舍见[分布式框架基线](distributed-framework-baseline.md)，运行入口见[网络宿主指南](../guides/http-host.md)。

## 1. 对象与装配

- `CoApp` 是每个应用的装配根。一个 Registry 记录 App、`CoService<...>` 和 `CoComponent` 的身份、状态、依赖和生命周期。业务使用 `CoApp::Create` 得到 App owner；框架通过 `detail::ConstructKey` 受控构造服务与组件，通过类型化删除器释放。服务与组件不复制、不移动；不公开服务实例指针。
- 强类型装配使用 `CoInstallService<S>` / `CoInstallComponent<C>`；动态装配使用 `RegisterServiceType` / `RegisterComponentType` 与 `CoCreateService` / `CoCreateComponent`。两路共用同一身份、容量及生命周期规则，不凭配置字符串推断 C++ 类型。`AppLimits` 的 `max_objects`、`max_bindings`、`max_observers`、`max_tasks` 分别限制登记、绑定、观察及任务。
- **类型**定义可构造的对象与依赖，**实例名**用于本 App 查找，**实例 ID 与 generation**用于验证句柄。`FindService`、`FindComponent`、`FindObject` 查既有实例，不创建或激活实例。卸载后名称可复用，旧句柄不会指向新实例。
- `ComponentScope::App` 组件可以显式共享，不指定 owner；`ComponentScope::Service` 必须指定本 App 中匹配代次的服务 owner，仅对该服务和符合范围的组件依赖可见。组件名查找受类型、作用域和 owner 约束；没有匹配项不自动跨作用域查找。可见性不是 C++ 所有权，受管实例最终仍由 Registry 管理。
- 组件挂载与服务发布相互独立。`CoBindRole`、`CoUnbindRole` 在绑定发起方进入激活态之前把已登记组件接到使用者声明的角色；绑定验证角色、类型、作用域、额度和依赖环。对象进入 `Starting` / `Running` / `Pausing` / `Paused` 后绑定关系冻结，不支持运行期热换绑。未声明的能力不能仅靠安装组件变成外部调用入口。

## 2. 协程生命周期与按实例热装

- 装配、启动、暂停、恢复、停止和卸载在受管协程中执行。生命周期回调与观察者通知不在持 Registry 锁时调用。框架捕获 hook 的错误和异常并关联到实例、阶段和错误码。安装失败不发布服务；已登记的失败实例可查询及卸载。
- 组件按依赖拓扑启动，关闭按依赖逆序。运行中安装的对象停在 `Installed`，先满足依赖再用 `CoStartObject` 激活。启动成功时仅向当前分发表加入该服务实例，并在状态提交为 `Running` 后开放接纳；启动失败保留该实例的诊断，不替换其他服务的分发记录、串行队列或有序状态。整 App 首启组合相同的实例转换，不将 App 状态当作每个实例就绪的证明。
- 未启动、仍在启动、失败或已关门的源服务不能通过 `ServiceCaller` 发出新请求。源实例的状态和出站接线在同一 Registry 临界区核对，失败在绑定有序票据之前返回；就绪后的远程调用仍需要实际可用的网络出站通道。单实例暂停或关闭限制自己的接纳，卸载仅撤除该实例的发布。
- 服务和组件可以在自己的 `OnStart` 中调用 `SpawnTask`，无需 RPC 或外部触发。提交即占配额，任务只在本次启动进入 `Running` 后执行；启动失败则撤销，旧 hook 或任务未退出时重试返回 `Overloaded`。不要在 `OnStart` 中等待这些任务。运行期间也可继续提交。
- 整 App 启动回滚与正常停止都先关闭任务接纳、通知任务退出，再等待网络收口。`ObjectStopToken` 表示协作退出请求，不等于任务结束。暂停关新业务接纳并等待安全点；停止须等入站执行、任务和回调真实归还，再执行关闭 hook。未竟的停止或卸载保留 owner、待清理项及错误，后续以新期限续等，不伪报完成。
- `RequestShutdown()` 从任意线程仅发送幂等通知，不执行业务 hook、不等待。受管端用 `CoWaitShutdownRequest` 接收通知，再显式调用 `CoStop` 并检查 `State()`；`StopIncomplete` 不等于 `Stopped`。不能从会等待自身退出的本 App 入站处理或生命周期 hook 内执行 App 停机。`LifecycleOptions` 提供本轮绝对截止期限；同一轮各步骤共享预算。

## 3. 身份、观察与资源使用

`ObjectHandle` 持非拥有的 Registry 引用以及实例 ID 与 generation。`IsValid()` 是瞬时观察，不授予解引用权；`Info()` 返回不携带实例引用的 `ObjectInfo` 值快照，含类型、实例名、scope、owner、状态、错误摘要和观察时间。实例失败不等于 owner 已释放；服务寻址值也不是实例句柄。

`CoObserve` 发布 `ObjectStateEvent` 值事件，带 ID、generation、revision、状态、错误摘要和 `kind`（`ObjectEventKind::StateChanged` 或 `ObjectEventKind::Reloaded`）。`Reloaded` 事件在目标处于 `Running` 且未封门时原子生成，与 `StateChanged` 共用相同的锁外异步派发模型。回调在锁外执行，由框架记账和捕获异常；`ObserverToken::Revoke` 阻止新派发，不强杀已进入的回调。观察者收口等待其在途回调，判断实例失效仍以真实句柄与状态为准。

### 3.1 必须实现的实际寿命规则

1. 组件绑定关系在绑定发起方进入激活态（`Starting` / `Running` / `Pausing` / `Paused`）或存在在途 hook/任务时冻结，并通过 COW 不可变快照同步发布。服务/组件在受管协程内调用 `GetComponent<C>(role)` 在成功命中路径上不获取 Registry 全局锁、零堆分配返回 `result<C*>`（`CoService<Components...>` 在编译期校验 `C` 属于声明列表，运行期未绑定返回 `NotFound`，原生线程返回 `InvalidContext`）；返回的非拥有指针仅在受保护的生命周期 hook、RPC 或受管任务执行期间有效。
2. 控制面需要直接触发组件 `CoReload` 或观测终态时，通过 `CoApp::GetComponent<C>` 取得 `result<std::shared_ptr<C>>`；持有该强引用不阻塞 `CoStop`，对象关闭后调用其资源方法诚实返回 `Closed`。
3. 只要存在处于激活态（`Starting` / `Running` / `Pausing` / `Paused`）的绑定使用者，拒绝单独 `CoPauseObject` 或 `CoStopObject` 目标组件（返回 `Overloaded`）；只要仍有未摘除的绑定边（除随宿主联动收口且宿主已完成 `stop_hook_done` 的私有组件外），拒绝 `CoUninstall`（返回 `Overloaded`）。
4. 停服与服务联动卸载按逆拓扑保证组件寿命：先关闭新入站并等待在途 RPC 与受管任务退出、执行服务 `OnStop()`，再停止和销毁所绑定的组件。
5. 配置或连接切换通过目标组件自身的强类型 `CoReload(...)` 完成；重载提交后组件经受保护的 `NotifyReloaded()` 在 `Running` 状态下递增 `revision` 并向 `CoObserve` 派发 `ObjectEventKind::Reloaded` 事件（锁外执行，失败不派发）。

## 4. 通用服务地址与调用目标

`ServiceOptions::SetServiceAddress` 指定 RPC 服务逻辑名，缺省使用服务实例名（单实例 `CoInstallService<S>(options)` 的默认实例名为 `S::kServiceName`）。一个 App 内已登记服务的逻辑地址不得重复；实例名、逻辑地址、远程 TCP 端点分别用于实例查找、方法分发、物理路由。`AppObjectAddress::Service(name, app)` 是可复制的逻辑地址值，`app` 可省略；`Validate()` 只拒绝空服务名，成功不代表该服务存在、可达或已接纳请求。RPC 调用传服务逻辑名和方法名；不使用 App 内部对象 ID 充当远端地址或授权凭据。

用 `CallOptions::target` 选择目标：

| 目标 | 语义 |
|---|---|
| `CallTarget::Local()` | 只走本 App 已发布分发，不拨号。不存在、未发布或已摘除的服务不回退到远端。 |
| `CallTarget::Remote(endpoint)` | 只发往给出的 TCP 端点，`endpoint` 为 `numeric-ip:port`，不带 `tcp://`；空值按服务路由解析为远端。失败不回落到本地同名服务。 |
| `CallTarget::Route()` | 默认；按服务名解析远端路由。动态表已接管该服务时，以动态结果为准；无可用目标、过期等错误不回落到静态或本地。只有动态表未接管才读取 `AppOptions::AddRoute` 配置。 |

`CoService` 的受保护 `call` 与 `ServiceCaller::Call` 共享请求构建、目的地选择、出站策略、预算与回复关联校验。服务可用 `CreateServiceCaller()` 显式把出站能力交给组件；该值不会保活源服务或 App，组件不必反查宿主。`call` 用于已有请求上下文的协程；持 `ServiceCaller` 的顶层受管调用没有父预算时须给 `CallOptions::deadline`。子请求只取更早期限，`RpcPolicy::Preflight` 只能拒绝或收紧预算；代码不会把逻辑 App 名、发信身份或业务路由字段当认证凭据。

本地分发从同一个已发布的方法表进入，与网络入站共用 schema 校验、服务的接纳门、执行额度与错误边界，不走裸实例调用。本地与明文远端路径同样不伪造认证主体（`peer_principal` 均为空，`peer_identity` 仅作非认证自报标识）；本地并发调用在独立受管协程执行，调用方按绝对预算与取消及时退出，迟到处理仍持有执行租约与并发容量。关闭、取消、超时与已知/未知结果按实际边界返回；无挂起取消状态查询当前集中在 `host/CallOptionsAdapter.cc` 隔离锁定版本耦合，待上游 `bbtools-coroutine` 提供公开接口后替换。远端发送后无确切结果（如 `OutcomeUnknown`）不能推断业务未执行，框架不自动重发或换目标。

## 5. 服务方法与组件能力发布

### 5.1 显式发布与撤销

- 服务在 `kRpcMethods` 用 `RpcMethods(Method<...>, ...)` 或 `ProtoMethod` 显式列出自己的线上方法。组件可以仅通过绑定供内部使用；没有独立 RPC 地址。
- 服务可在方法表用 `RoleMethod` / `RoleProtoMethod` 显式选取组件成员，或在受管协程中以服务句柄调用 `PublishComponentMethod` / `PublishComponentProtoMethod` 增量发布。描述包含**方法名、签名/schema、绑定角色与组件类型**。空名、角色/类型不符、执行额度不足及方法名冲突会拒绝；冲突不覆盖已有方法。同一角色发布的方法必须要求相同的组件类型；绑定时也受此约束，不依赖类型目录注册。`PublishedMethods` 返回值快照，不提供对象或表的所有权。
- `UnpublishMethod` 仅撤除该实例的方法。撤销后新的方法查找返回 `NotFound`；已取得的方法快照不被就地改写，已持有的执行租约继续保护在途处理，撤销不等待或强杀旧请求。本地与远端请求在冻结绑定表上直接解析目标组件并校验运行态与封门状态；服务停服先排空全部执行租约再停止组件，因此不依赖按次组件借用租约。
- 服务可以按请求键串行处理；键用于本地执行，不构成地址，也不创建额外受管实例。同键 handler 挂起时不让位；队列和在途处理有上限。不用同键后继处理来解除当前 handler 的等待。`OrderedSession` 的授权票据和接收端的有序校验属于可选 RPC 协议能力；不承诺跨进程重启的恰好一次。

### 5.2 内置资源的直接快照与热重载

- `RedisNetResource` 借用宿主的共享网络拨号源。调用方通过 `Client() const` 直接取得当前生效 `std::shared_ptr<bbt::infra::redis::CoRedisCli>` 快照（未开启或已停止返回 `Closed`；共享指针仅保活对象避免 UAF，不阻止切换/停止时对旧客户端执行逻辑 `Close`），与 `MongoDbResource::DefaultCollection()` 对称；组件只关闭自己的客户端，不关闭共享 Engine。`CoReload(Options, ReloadOptions)` 预检期限并预建候选客户端（默认执行 `Connect` 探活），经生命周期门禁原子切换后锁外关闭旧客户端并派发 `Reloaded` 事件；失败或超时保留旧连接，并发重载返回 `Overloaded`，与 `OnStop` 经内部门禁互斥（停止超时前即刻撤除已发布快照拒新）。
- `MongoDbResource` 提供 `Database` / `DefaultDatabase` / `Collection` / `DefaultCollection` / `Stats`，不转移底层客户端关闭权。`CoReload(Options, deadline)` 预检期限并预建新客户端，经生命周期门禁原子切换后锁外关闭旧句柄、派发 `Reloaded`、再 `Shutdown` 旧客户端与历史退役客户端；若旧客户端 `Shutdown` 超时，新快照已生效且未回收客户端暂存退役列表供后续 `CoReload` 或 `OnStop` 续等并如实返回错误。停止先撤发布并封口拒新，再用本轮 `deadline` 等重载退出与底层/退役客户端关闭；逻辑 `IsClosed()` 不等于 `IsReclaimed()`。

### 5.3 核心头文件、模板与注释组织

公共头使用 `<bbt/framework/...>`，链接 `bbt::framework`。`CoApp.hpp`、`CoService.hpp`、`Component.hpp` 分别声明装配根、服务和组件；`Framework.hpp` 聚合供业务按需使用。公开头包含真实依赖，模板的定义放在由所属公共头末尾包含的 `__T*.hpp`。`internal/` 不属于业务接口。公共说明以声明处 Doxygen 注释为准；编译 `bbt_framework_header_selfcheck` 验证逐头独立包含，不把编译成功等同于 Doxygen 导出验证。

## 6. 常开基础统计与可选诊断

| 接口 | 口径 |
|---|---|
| `GetEntityLifecycleStats(ObjectKind)` | 进程级 App、Service、Component 的累计构造、实际析构、存量和峰值。成功登记才计构造；停用或摘除不等于实际析构。 |
| `CoApp::GetRegistryStats()` | 每 App 的互斥状态存量、活动绑定、执行租约、回调、观察者及累计失败。`hooks_in_flight` 已含 `active_exec_leases`，不能相加。 |
| `CoApp::GetDispatcherStats()` | 每 App 的累计接纳与终态、每个当前发布服务的在途、执行及队列状态。排队、拒绝执行以及有序重放不计为进入 handler；调用方结束等待不代表 handler 已退出。撤下的服务晚到统计不会计到同名新实例。 |
| `GetRequestScopeStats()` | 请求上下文的活动协程、作用域、峰值与进入、退出计数。`CurrentRequestContext()` 读取当前受管请求，不在原生线程回落，也不替子协程隐式继承上下文。 |

`PendingCleanup()` 与 `LifecycleFailures()` 提供有界诊断快照。可选 `BBT_FRAMEWORK_ENABLE_DIAGNOSTICS` 编译更细的短窗口关系采集，关闭时不编入采集点；非采样层不能推断缺失事实。`bbt::framework_diag_ext` 可对三层公开值快照做受限相关分析；核心不反向依赖它。只有确有来源的进程内 attempt 与代次才建立关联，不拿 wire 请求 ID、敏感正文或凭据补全观测。

## 7. 网络宿主与协议职责

业务分发与网络能否启动分离；无监听也可显式做本地调用。远程使用 `bbtools-infra` 的 RPC 会话。入站通过 `AdmissionHandler` 转移有界 `AdmissionItem`，不在网络 reader 执行业务；框架负责服务/方法/schema 校验、分发与业务执行记账，infra 负责会话、帧、写回复和传输错误。普通服务请求出站使用 infra 的 `TrafficClass::Service`；协议控制帧及线级流量字段由 infra 定义，不映射为不同种类的受管对象。

`HostRuntime.hpp` 提供标准 Co 宿主入口。原生主线程在 `HostHook` 中运行共享 Engine 并负责物理回收；HTTP/RPC 协议对象由受管协程 owner 创建、停接纳、排空和释放。`CoStop` 先关业务门并等待真实责任完成；Engine 的 `Run()` 返回且处于 `Stopped` 才确认物理收口，详见[宿主执行与关闭](../guides/http-host.md#执行与关闭)。
