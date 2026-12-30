# 分布式服务端框架：架构基调验收矩阵

这是 [`distributed-framework-baseline.md`](./distributed-framework-baseline.md) 的测试设计与分项证据台账。**单层通过不能代替其余层；未具备外部后端、跨进程或上游 U1 条件的项目仍标记为未覆盖/阻塞，不以设计条目或单层单测冒充全层通过。**

分层：M = 有界模型/纯状态机属性测试；I = 真实 coroutine/infra 集成；D = 真实跨进程、网络和持久存储故障。

| ID | 阶段/层 | 故障或事件序列 | 必须成立的 oracle | 当前对应验证范围（区分层级与缺口） |
|---|---|---|---|---|
| V01 | P0 M/I | 父预算 100ms，子显式预算 500ms，先排队 60ms | 子本地 deadline 不晚于父；发出前过期不做 I/O | I：`framework.request_context`、`framework.egress_request_phase`、`framework.rpc_matrix`；M 未单列 |
| V02 | P0 I/D | A→B→C，每跳排队/处理，机器单调时钟原点不同 | wire 传剩余预算而非 time_point；原调用总等待不被每跳重置；不宣称远端副作用硬截止 | I/D：`examples.two_service`、`examples.rpc_policy`、`examples.dual_service`（含跨进程 600ms 子预算继承）；多机异构时钟未覆盖 |
| V03 | P0 M/I | completion/deadline 同步到达，穷举所有交错 | 观察到至多一个调用终态；回调解绑与资源释放只发生一次，无悬挂访问 | I：`framework.egress_request_phase`、`framework.inbound_http`、`framework.close_gate`；穷举模型 M 未覆盖 |
| V04 | P0 I | 请求挂起后换 worker，另一个请求在原 worker 执行 | CurrentRequestContext 始终对应逻辑协程，不泄漏身份/预算 | I：`framework.request_context`、`framework.domain_competition_multiple` |
| V05 | P0 I/D | 服务端提交写入，客户端未收到回复就断连/超时 | 客户端记录未知结果，不把超时等同于未执行；无幂等协议时不自动重试 | I/D：`framework.egress_request_phase`、`framework.rpc_matrix`、`examples.rpc_policy` |
| V06 | P0 M/I | 同 operation key 相同 payload 重发；再换 payload | 同请求依协议重放或 InProgress；冲突 payload 被拒绝，不能复用旧成功结果 | I：`framework.ordered_egress`、`framework.ordered_ingress` 独立验证有序协议状态机；`framework.ordered_ingress_rpc` 验证端到端重放、冲突拒绝及同地址卸载重装不继承旧授权（当前入站接纳仍位于 `extract_key` 分支，完整解耦受上游 U1 阻塞）；M 未单列 |
| V07 | P0 M/I | 有序请求已完成，结果缓存超字节/条数淘汰，再重发 | next_sequence 不回退；ResultExpired，不再执行；旧代际请求拒绝 | I：`framework.ordered_ingress`、`framework.ordered_ingress_rpc`（含淘汰与错代拒绝）；空闲队列回收后换代完整切入仍受上游 U1 阻塞 |
| V08 | P0 I | 共享同一串行队列的调用链出现重入等待（A 等待 B，B 回调回同一串行队列） | 不偷偷重入、不递归消费；有限 deadline 和调用链可诊断等待环；非重入语义写入文档 | I：`framework.actor_mailbox` 已覆盖重入投递不递归执行与 FIFO 顺序；跨服务共享有界 FIFO 正式切入受上游 U1 阻塞 |
| V09 | P0 I/D | 校验失败、远程业务错误、伪造 error code、超长 details | 错误映射/线上序列化保真；不因 std::stoi/非法 enum 产生未控异常；不把未知码当成功 | I/D：`framework.rpc_codec`、`framework.rpc_xlang`、`framework.ordered_egress`、`examples.getvalue.xlang` |
| V10 | P0 I/D | 伪造 peer_principal/fw.*、越权 method 或执行键 | 身份只来自认证通道；接收端独立授权；未发布组件方法不可达；私有 C++ 构造不被当线上安全边界 | I/D：`framework.rpc_surface`、`framework.rpc_matrix`（含非空 `LocalIdentity` 下 Local/Remote `peer_principal` 一致为空对照）、`framework.rpc_xlang`、`framework.ordered_ingress_rpc`（当前 loopback 明文路径无 mTLS 认证，仅验协议/策略边界） |
| V11 | P0 I | 请求先超时，底层 handler/driver 仍运行 | inflight/借用/资源计数继续覆盖存活工作；容量不能因为返回错误被提前释放 | I：`framework.egress_request_phase`、`framework.inbound_http`（`serial_timeout_keeps_inflight_until_handler_exits` 验证串行请求超时后另一键仍被拒绝，原处理退出后恢复接纳）、`framework.rpc_matrix`（Local/Remote Concurrent 均验证超时后 handler 仍占 `executing`/`inflight`）、`framework.observability_blockers`、`examples.lifecycle_matrix` |
| V12 | P0 I | 等待队列/串行队列/受管任务/出站并发/字节耗尽 | 固定上限始终成立，拒绝可观测，不产生无界补偿队列，慢观察者丢弃可计数 | I：`framework.managed_tasks`、`framework.actor_mailbox`、`framework.observability_blockers`、`framework.observability_slow_observer`（U1 新 FIFO 替换待上游） |
| V13 | P0 I | 关闭时有未完成 I/O、晚到回调、受管任务或借用不结束 | StopAccepting→drain→close→release；超预算标 StopIncomplete 并保留责任方与阻塞者快照，不 UAF；共享宿主 Engine 单次运行并在原生侧确认 Stopped | I/D：`framework.coapp_lifecycle`、`framework.close_gate`、`framework.shutdown`、`framework.host_runtime`、`framework.domain_drain_stop`、`framework.domain_drain_uninstall`、`framework.mongo_resource` |
| V14 | P0 D | supervisor 在硬停机时限到达后终止进程 | 记录非优雅终止和未完成请求；重启后不能宣称所有请求已完成 | 未覆盖（D 层需外部 supervisor 硬杀实验） |
| V15 | P1 M/I | 取 snapshot R 后、watch 建立前发生 R+1 更新 | 要么从 R 后无缝补齐，要么显式重建视图；不能静默永久漏更新 | I：`framework.dynamic_routes`；Consul D 层 `examples.ecommerce_cluster` 因缺 `consul` 二进制阻塞 |
| V16 | P1 M/I/D | watch 断线、重复事件、压缩历史、provider reset | 版本与 provider epoch 校验；旧视图不覆盖新视图；压缩后重新取快照 | I：`framework.dynamic_routes`；Consul D 层阻塞 |
| V17 | P1 M/D | 注册后端失联，现有数据面仍可达 | 无状态 stale 策略明确且有上限；鉴权撤销/owner 不复用宽松 stale 规则 | I：`framework.dynamic_routes`；Consul D 层阻塞 |
| V18 | P1 D | 两个实例滚动退出，调用方仍持旧 endpoint | 旧实例 readiness 先关闭并明确拒新；调用总预算不刷新；无循环重定向 | 未覆盖（D 层多实例滚动退出需 Consul 集群运行） |
| V19 | P1 M/I | 方法可重试，底层/代理也开启 retry，持续过载 | 责任层/透明尝试记录清晰，retry budget 和 attempts 总量有界，有 jitter，不乘法放大 | I：`examples.rpc_policy`（重试上限与策略收紧）；多跳代理放大未覆盖 |
| V20 | P1 I/D | 资源 `CoReload` 传入坏配置/不可达目标，再切到有效配置 | 预检或探活失败保留旧快照且不派发 `Reloaded`；成功原子切换并向 `CoObserve` 派发 `Reloaded`；旧客户端超期回收留存退役列表待后续续等 | I：`framework.component_resource`、`framework.mongo_resource`、`examples.component_services` |
| V21 | P1 D | 同地址端口进程重启，旧缓存/旧连接仍在 | instance incarnation 被区分，旧流/旧结果不自动继承到新实例 | 未覆盖（D 层同端口重启实验） |
| V22 | P1 I/D | 滚动运行协议 N/N-1，新增可选字段与错误码 | 兼容矩阵满足声明；不认识的语义显式拒绝或按规则处理，不能静默误解 | I/D：`framework.rpc_xlang`、`framework.rpc_codec`（当前协议严格拒错，N/N-1 滚动未覆盖） |
| V23 | P2 M/D | owner A 分区/长暂停，B 接管，A 再写 | 最终资源原子验证 token；B 的屏障成立后 A 写入被拒绝，单靠路由刷新不算通过 | NOT RUN（超出本轮 P0 范围） |
| V24 | P2 M/D | 旧 owner 请求已排队，新 owner 建立屏障后旧请求继续 | 校验与实际写入不能分离；旧队列越过入口校验也不能提交 | NOT RUN（超出本轮 P0 范围） |
| V25 | P2 M/D | 持久状态提交后、幂等记录/响应保存前崩溃 | 明确单事务原子边界或恢复协议；否则不能承诺 exactly-once effect | NOT RUN（超出本轮 P0 范围） |
| V26 | P2 D | owner 切换与序号/缓存重建并发，旧 response 晚到 | 代际隔离；旧 completion 不污染新会话；缺失去重事实不自动重放不可逆操作 | NOT RUN（超出本轮 P0 范围） |
| V27 | P3 D | 业务事务提交后进程死，outbox 尚未发送；发送后 ack 丢失 | 消息最终可重发，inbox/业务幂等覆盖重复；不要求不可实现的 transport exactly-once | NOT RUN（超出本轮 P0 范围） |
| V28 | P3 M/I/D | workflow 回放、新版本部署、外部副作用成功但记录失败 | replay 不重复未保护副作用；版本历史兼容；补偿失败是可持久跟进状态 | NOT RUN（超出本轮 P0 范围） |
| V29 | P4 I/D | hot key、慢下游、连接抖动、资源压力逐级增加 | 输出吞吐、排队和执行 latency 分布、失败率/重试率及资源水位，不仅平均耗时 | NOT RUN（超出本轮 P0 范围） |
| V30 | 全阶段 M/I/D | 重放一个已发现失败的 seed/history | 模型有确定性反例；真实测试记录环境/版本/故障时间线，不把真实运行标为严格确定性 | NOT RUN（待故障历史回放接入） |

## 记录格式建议（非公共 API）

每次操作至少记录：逻辑 operation_id、attempt_id、client、目标服务/实例/代际、invoke/completion、返回结果与已知事实、route/config version、持久提交证据（若可获得）、故障注入事件及随机 seed。

线性一致性检查只用于承诺线性一致的对象与操作模型。多客户端原始墙钟时间不能直接构造可靠实时序；优先统一测试控制器的因果事件/请求响应记录，必要时显式纳入时钟不确定性。失败/超时操作不能一律删除：可能已生效的操作需要按模型处理 pending/unknown completion。

`checker timeout/unknown` 不是通过；模型边界外副作用不因为 KV history 通过就得到验证。仿真覆盖受控时钟/网络/随机数；内核、第三方 driver、真实线程竞争及性能必须用对应测试补齐。

## 分阶段退出标准

- P0：V01–V14 中与实际承诺相关的路径可运行，未覆盖明确列为阻塞/范围排除。
- P1：P0 不退化，V15–V22 有真实两实例调用证据与故障历史。
- P2：在具体存储/协调机制确定后先审协议，再通过 V23–V26；未通过不得宣传“唯一 owner/故障自动切换下恰好一次”。
- P3：只验证所选扩展与真实业务，不宣布框架普遍 exactly-once。
- P4：性能报告限定硬件、版本、数据量、故障/负载分布；保持安全性检查。


关联设计：[`distributed-framework-baseline.md`](./distributed-framework-baseline.md)。
