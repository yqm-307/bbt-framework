# component_services — 组件式服务：动态装配、共享与私有组件、启动期冻结与热重载

一条最小电商业务故事：`PriceBook` 组件保存目录价与购物车行，`CatalogService`
在启动时写入目录价，`CartService` 在启动时读取所绑定的价目实例并写入购物车行。
业务服务通过角色名 `"pricing"` 声明依赖，由装配方在启动前决定绑定哪一个具体组件实例——
服务代码本身不写死目标实例名，也不依赖 RPC、网络或外部数据库。运行中的单价调整通过
`PriceBook::CoReload` 原地完成并经 `CoObserve` 派发 `ObjectEventKind::Reloaded` 通知。

全部代码只用公开 `bbt::framework` 面，不启网络、不依赖 RPC/protobuf、不需要 Redis/Mongo：

| 文件 | 作用 |
|---|---|
| `store.hpp` | 业务复用模块：`PriceBook` 组件（含 `CoReload`）、`CatalogService`、`CartService` |
| `component_services_main.cc` | `BBT_FRAMEWORK_MAIN_WITH_SETUP_AND_ARGS()` 标准宿主入口（无网络路径）；`shared` / `node` 两种模式 |
| `component_services_run.py` | Python 标准库驱动器：两次不同装配参数的 `shared`、参数校验、并发 `node` 进程与 journal 断言 |
| `CMakeLists.txt` | `component_services` 可执行目标 + `examples.component_services` CTest |

## 演示内容

`shared` 模式在一个运行中的 App 内按真实时序跑完：

1. **类型注册与动态装配**：用 `RegisterServiceType` / `RegisterComponentType`
   注册 `"shop.catalog"`、`"shop.cart"` 和 `"shop.price_book"`，在服务规格中声明
   必需角色 `"pricing"`；通过类型字符串与 `TypeId` 创建 `catalog-east`、`cart-east`
   与 `warehouse-primary`（实例名与角色名解耦）。
2. **运行中创建不自动激活**：App 已处于 `Running` 后创建的组件和服务保持
   `Installed`，按拓扑显式 `CoStartObject` 激活。
3. **共享、私有与作用域边界**：创建 `cart` 的私有级联组件 `cart-private`
   （`ComponentScope::Service` + `SetOwner(cart)` + `SetCascadeLifecycle(true)`）
   与另一个共享实例 `warehouse-alternate`。跨主体将 `catalog-east` 绑定到
   `cart-private` 被拒绝。
4. **仅改输入即可切换组合**：通过命令行 `--cart-target cart-private|warehouse-alternate`
   决定 `cart-east` 在启动前绑定的目标实例，不修改、不重编译任何服务代码；驱动器两次运行
   同一二进制分别验证购物车总额为 `3000`（`cart-private`）和 `3600`（`warehouse-alternate`）。
5. **运行期拓扑冻结与原地重载**：服务进入 `Running` 后再次 `CoBindRole`/`CoUnbindRole`
   返回 `InvalidArgument`，单独 `CoStopObject(shared)` 返回 `Overloaded`；经
   `CoApp::GetComponent<shop::PriceBook>(shared)` 调用 `CoReload(1200)` 成功切换单价并向
   `CoObserve` 订阅者派发 `ObjectEventKind::Reloaded`（非法单价 `CoReload(-1)` 保留旧值且不派发事件）。
6. **级联停机与卸载**：`CoStopObject(cart)` 只级联停止其私有组件 `cart-private`，
   共享组件 `warehouse-primary`/`warehouse-alternate` 与 `catalog-east` 保持 `Running`；
   `CoUninstall(cart)` 连带释放私有组件。
7. **单实例失败隔离与收口**：创建并启动一个 `OnStart` 失败的组件，验证失败仅落在
   该实例（`Failed` 且写入 `LifecycleFailures()`），`catalog-east` 不受影响；卸载失败
   实例后 `CoStop` 干净收口，`observer` 完整收到 `Running` 与 `Destroyed` 事件。

`node` 模式在**独立进程**里用同一个 `store.hpp` 装配本地实例；驱动器并发启动
两个进程（单价 700 / 1300），断言 PID 不同、各自 `instance_seq=1` 且总额只由
本进程配置决定（1400 / 2600）。

## 运行

唯一配置、构建与聚焦测试命令见[示例总览的运行入口](../README.md#运行-component_services)。
`NEED_TEST=ON` 会触发仓库强制 wire 验收，因此需要 protobuf 3.21.12 前缀、infra
HTTP/RPC 开关，以及与 `deps.lock` 一致的 coroutine Git checkout（当前锁定
`65da45e885c77ad9445d3d45abd8b0cdc89f59a1`）；无 `.git` 的 archive 树不满足前置条件。

手动运行示例：

```bash
./build/examples/component_services/component_services shared \
    --journal /tmp/cs-shared.journal --cart-target warehouse-alternate
```

退出码 `0` = 全部检查通过，`1` = 有失败检查，`90` = 用法错误，
`6` = journal 打不开（驱动器以 `CASE_TIMEOUT_S = 90`、CTest 以 `TIMEOUT 180`
控制进程超时）。journal 每行是 `event=<名> k=v ...`（值不含空格），
`event=check ... ok=1|0` 是机器判定入口。

`node --price` 接受完整十进制整数，范围为 `0..INT_MAX/2`（含端点）；固定每行
购物车数量为 2，保证总额不溢出 `int`。空值、非数值、尾随字符、负值、越界值及
未知 `--cart-target` 均在入口校验并返回 `90`，不打开 journal。

## 边界（不宣称）

- 服务激活后拓扑冻结，不支持运行期热换绑或 `dlopen/dlclose` 代码热更新；配置切换通过
  组件自身的强类型 `CoReload` 完成。
- 组件实例共享仅限同一 App/Registry；跨进程只复用同一份业务头。
- 没有注册中心、动态发现、RPC 或分布式一致性；`node` 两进程之间不通信。
- 本示例不替代 `tests/` 中的框架契约测试；它只演示使用者视角的公开用法。
