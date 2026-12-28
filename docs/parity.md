# rs_sst ↔ sm_sst 语义对齐

基线：

- `sm_sst`（C）：`5e597e6`（`c/common/sm_sst`，README 2026-12 版本）
- `rs_sst`（Rust）：当前工作树

目标是**行为等价**，不是把 C API 逐字翻译成 Rust。表现层差异（RAII、类型化事件、
const generics、panic vs DBC）保留，并在下表注明。以下为**有意保留的 Rust-only 设计**：

- 任务引用统一为 trait 对象 `&'static dyn SST_TaskImpl<Event = E>`；具体存储/主队列由 `SST_Task<H, P, Q>` 提供。
- 事件池是原始固定块池 `SST_MPool<P, BLOCK, N>`，配合类型化句柄 `EvtRef<E>`；多级按尺寸路由由 `SST_MPoolBroker<P, M>` 实现（按 `BLOCK` 严格递增注册，选最小可容纳池），仍不需要 `poolId`（`EvtRef` 持有来源池指针）。
- 时间事件使用全局异构 ticker `SST_Ticker<P>`，一个 ticker 可服务多种事件类型。
- 示例只保留单个 Blinky AO（`AO_Blinky`），用于验证单 AO + HSM + 全局 ticker 的最小闭环，不再移植双 AO/ping-pool 展示。

## 语义矩阵

| 模块 | C `sm_sst` | Rust `rs_sst` | 状态 / 说明 |
|---|---|---|---|
| 事件与引用计数 | `SST_Evt.poolId/refCtr` + `SST_GC` / `_inc_` / `_dec_` | `EvtRef<E>` 的 `Clone`/`Drop` 管理池槽 `refCtr`；静态事件用 `fromStatic` 不回收 | 已对齐；Rust 用 RAII + 类型化句柄替代显式 GC |
| 事件池 | 多级 `SST_MPool`（按 `evtSize` 递增），`SST_EvtPool_select_` 选最小合适池，`poolId` 选池，池水位查询 | `SST_MPool<P, BLOCK, N>`：`N` 个 16 字节对齐原始块；`alloc<E>(E) -> EvtRef<E>` 要求尺寸 `<= BLOCK`、对齐 `<= 16`；同池可混放不同满足约束的事件类型，同类型也可来自不同池；`SST_MPoolBroker<P, M>` 注册 `M` 个按 `BLOCK` 严格递增的池，`alloc<E>` 按尺寸/对齐选最小可容纳池，无合适池 panic `"no event pool fits"`，选中池耗尽 panic `"event pool empty"` 且不溢出到更大池；`getUse/getFree/getMin/getBlockSize/getMaxBlockSize`（后两者返回 `BLOCK`） | 路由语义已对齐（C 多级池选择由 `SST_MPoolBroker` 实现）；Rust 以 `EvtRef` 持有来源池指针替代 `poolId`，保留原始池直接 `alloc`；引用计数用 `u8` |
| 任务 trait/实现 | `SST_Task` 结构体持有队列与处理器，`SST_TaskHandler` 回调 | `SST_TaskImpl` 是公开对象安全 trait（`prio`、`post`、`postLIFO`、队列查询）；具体 `SST_Task<H, P, Q>` 拥有处理器与主队列并实现 `SST_TaskImpl` + `SST_SchedSlot`；defer 队列不在 Task 内，由需要它的实例通过 `SST_EvtQueue<E,P,N>` 提供 | **有意差异**：trait 化任务引用，调度器/时间/发布订阅以 `&'static dyn SST_TaskImpl<Event = E>` 引用 |
| 任务队列 | `SST_EQueue`：`frontEvt` + ring，容量 `qLen + 1`，FIFO/LIFO，水位查询 | 私有 `SST_EvtQueueCore<E, N>` 同构实现主队列，内嵌于 `SST_Task<H,P,Q>`，容量 `Q + 1`；`post`/`postLIFO` 是任务方法，调度器不再提供 post；`getQueueUse/Free/Min` 查询主队列；需要延迟/独立队列的实例使用公开的 `SST_EvtQueue<E,P,N>` | 已对齐；无公开独立 `SST_EQueue`，延迟队列按需由实例持有 |
| 延迟事件 | `sst_defer.c`：`SST_Task_defer/recall/flushDeferred` | `SST_Task::defer(&SST_EvtQueue, &EvtRef) -> bool` 入实例按需持有的延迟队列（克隆句柄，满时 `false`）；`recall(&SST_EvtQueue) -> bool` 取回并 LIFO 投递到主队列；`flushDeferred(&SST_EvtQueue, u16) -> u16` 丢弃并释放 | 已对齐；队列不归属每个 Task，实例仅在需要时声明并传入 |
| 任务启动/注册 | `SST_Task_start`：setPrio → register → queue init → init 回调；`register_/unregister_` | `Scheduler::start(&task, prio, ie)`：占槽 → 写 prio → `initRtc` → `Kernel::setPrio`；`unregister`；重复优先级 panic | 语义对齐；`unregister` 额外把 prio 清 0，防止旧任务误 post |
| 任务查询 | `SST_Task_getQueueUse/Free/Min(prio)`、任务注册表 | `SST_TaskImpl::getQueueUse/Free/Min`（任务主队列）、`SST_Scheduler::getQueueUse/Free/Min(prio)` | 已补齐 |
| 时间事件与 ticker | `SST_TimeEvt`：主链 + freshly-armed 链；`arm` 检查 `ctr != 0` 且未 armed；`disarm`；tick 摘链/重装 | 全局 `SST_Ticker<P>`（`head`/`freshHead`）通过 `SST_TimeNode<P>` trait 与 `SST_TimeTick` 枚举驱动节点，可跨事件类型共享；`SST_TimeEvt<E, P>` 的 `ctor(&'static E, &'static dyn SST_TaskImpl<Event = E>)` 不接收 ticker，`arm(&'static SST_Ticker<P>, ctr, interval)` 才指定；`disarm` 返回此前是否 armed | **有意差异**：全局异构 ticker + trait-object 目标；对齐 arm 检查、双链、单次摘链、周期重装、disarm 延迟摘链 |
| 发布订阅 | `SST_PubSub`：`sig < maxPubSig`（**0 是普通有效信号**），最高优先级先投递，零订阅回收，多播引用保护 | `SST_PubSub<E, P, SIGS>`：内部直接存 `Option<&'static dyn SST_TaskImpl<Event = E>>` 与优先级位图，无独立 `SST_Inbox`；`sig < SIGS`（0 有效），高优先级先投递，零订阅立即回收，`EvtRef` clone 保护 | 已对齐；实现机制为 trait-object 引用 + Rust RAII |
| 内核/BSP 生命周期 | `Kernel_init → Bsp_init → task start → Kernel_run → start → onStart → idle` | `Bsp_init（应用调用）→ task start（init→setPrio）→ Kernel::run（start→onStart→idle）` | 已对齐（Rust 无独立 `Kernel_init`，见 P2 决策） |
| 错误模型 | `DBC_REQUIRE/ENSURE/ALLEGE` + `DBC_fault_handler` | `assert!`/`panic!`，消息带语义 | **有意差异**：Rust 默认 panic，不提供 fault hook |
| 配置面 | `sst_config.h`：`SST_MAX_TASK` 1..32、计数器宽度、`SST_EVT_POOL_NUM` | `SST_TASK_MAX = 8` 固定；`Prio = u16`，框架调度只取低 8 位、高 8 位保留；主队列容量用 `SST_Task` 的 `Q`；按需延迟队列用 `SST_EvtQueue` 的 `N`；池容量/块距用 `SST_MPool` 的 `BLOCK`/`N`；池数量用 `SST_MPoolBroker` 的 `M`；信号数用 `SIGS`；计数器 `u16`/池引用 `u8` | **有意差异**：Rust 用类型/const generic 固定配置 |
| ISR API | `USE_ISR_API`：`*FromISR`、`SST_Woken`、ISR 临界区 | 无；所有操作走单一 `enterCritical` | **暂缓/有意差异**：等 Rust MCU/RTOS 端口需求决定 |
| SRP 调度锁 | `SST_Kernel_lock/unlock`、`SST_LockKey`、`SST_SCHED_LOCK` | 无 | **暂缓**：C 的 POSIX/Win32 端口本身也是空实现；FreeRTOS 端口才需要 |
| 端口 | POSIX / Win32 / FreeRTOS / arm-cm（预留） | host `StdPort` + `StdBsp`（`examples/blinky`，单 AO 示例）；无 MCU 端口 | 未对齐；随 P2 嵌入式目标推进 |

## 当前实现要点

- 事件池：原始块 16 字节对齐，`alloc` 检查尺寸/对齐；最后句柄释放在临界区外原地 `drop_in_place`；池满、尺寸/对齐超限、引用计数溢出均 panic。`SST_MPoolBroker<P, M>` 按 `BLOCK` 严格递增注册多个池，`alloc<E>` 选最小可容纳池，无合适池 panic `"no event pool fits"`，选中池耗尽 panic `"event pool empty"` 且不溢出到更大池；返回的 `EvtRef<E>` 记录来源池；直接 `SST_MPool::alloc<E>` 仍保留。补充了同池跨类型共享、同类型跨池独立、超尺寸/超对齐拒绝、原地析构及新增的路由测试。
- 任务：公开 `SST_TaskImpl` trait 与 `SST_Task<H, P, Q>`；主队列归任务所有，容量 `Q + 1`；`post`/`postLIFO` 挂在任务上；`unregister` 清空槽位/ready 位并把 prio 清 0。延迟队列是按需实例设施：`SST_EvtQueue<E,P,N>` 由需要的实例持有，`defer/recall/flushDeferred` 接收该队列引用。
- 时间：单一全局 `SST_Ticker<P>` 服务不同事件类型；`ctor` 绑定静态事件与任务，`arm` 指定 ticker 并做前置检查；全局 ticker 通过 `SST_TimeNode<P>`/`SST_TimeTick` 操作节点。
- 发布订阅：直接保存 `&'static dyn SST_TaskImpl<Event = E>`，无 `SST_Inbox`；信号 0 有效；保持最高优先级先投递、零订阅回收；补充订阅幂等/取消、池槽生命周期测试。
- 生命周期与调度：宿主测试验证 `Bsp::init → taskInit → setPrio → kernelStart → Bsp::onStart → idle`，以及 QXK `take`/wait、QV ready-set/activate/idle、嵌套 activate、dispatch panic 后处理器放回与队列保留。
- 契约检查：补齐 arm/disarm/ctor 前置条件、池满/尺寸/对齐/回收契约等 panic 消息与测试。

## C 测试 ↔ Rust 测试对照

`sm_sst` 侧基线：`make -C tests`（POSIX host）。Rust 侧：`cargo test --lib`（当前 59 个测试通过）。

| C 测试（`c/common/sm_sst/tests/`） | Rust 测试（`src/lib.rs`） |
|---|---|
| `test_task.c::test_start`, `test_start_no_initial` | `initRtcBeforeKernelSetPrio` |
| `test_task.c::test_post_get`, `test_queue_queries` | `taskQueueCapacityWatermarksAndQueries` |
| `test_task.c::test_post_lifo` | `postLIFODeliversFrontOfQueue` |
| `test_task.c::test_post_full` | `postOverflowPanicsAndLeavesQueueIntact` |
| `test_task.c::test_register`, `test_handlers` | `duplicatePrioRejected`, `postBeforeStartRejected`, `unregisterFreesPriorityAndClearsStarts`, `dispatchPanicPutsHandlerBack` |
| `test_task.c::test_kernel_run` | `kernelLifecycleOrderMatchesC`, `bspInitAndOnStart` |
| `test_equeue.c::test_init/fifo/lifo/ring_order` | 任务主队列测试：`postLIFODeliversFrontOfQueue`、`taskQueueCapacityWatermarksAndQueries`；按需延迟队列测试：`deferredQueueRecallOrderAndWrap` |
| `test_evt.c::test_watermarks/pool_routing` | `evtPoolWatermarksAndStickyMin`；新增的 `SST_MPoolBroker` 路由测试覆盖最小可容纳池选择、无可用池与选中池耗尽 panic、不溢出到更大池；Rust 侧额外覆盖 `rawPoolSharesStorageAcrossEventTypes`、`sameEventTypeFromDifferentPoolsIsIndependent` |
| `test_evt.c::test_ref_ctr`, `test_static_event` | `clonePooledSharesSlotUntilLastDrop`, `staticEventIsNeverRecycled` |
| `test_evt.c::test_pool_exhausted` | `poolEmptyPanics`, `poolEmptyWhileTwoLivePanics`, `poolRejectsOversizedEvent`, `poolRejectsOverAlignedEvent`, `poolRecyclesValueInPlace` |
| `test_services.c::test_time_evt_one_shot` | `timeEvtOneShotPostsAfterCtrTicks` |
| `test_services.c::test_time_evt_periodic` | `timeEvtPeriodicRearms`, `timeEvtPeriodicDisarmTickAndRearm`, `timeEvtDisarmSkipsPost` |
| `test_services.c::test_time_evt_sig_zero` | `timeEvtSignalZeroIsOrdinary` |
| 无直接 C 对照（Rust-only 异构 ticker） | `oneTickerServesDifferentEventTypes` |
| `test_services.c::test_defer_recall` | `deferRecallTransfersReference` |
| `test_services.c::test_flush_deferred` | `deferFullAndFlushDeferredRecycles` |
| `test_services.c::test_pubsub` | `newThenPublishDeliversAndReclaims`, `publishNoSubscribersRecycles`, `unsubscribeStopsDelivery`, `pubsubSignalZeroIsOrdinary`, `pubsubDeliversHighestPriorityFirstAndHoldsPoolSlot`, `pubsubDuplicateSubscribeAndUnsubscribeAreIdempotent`, `pubsubPublishWithNoSubscribersRecycles` |
| `test_isr.c::*` | 未迁移（P2 ISR 决策） |
| `test_port_*.c::*` | 宿主 port 测试：`qxkWaitBlocksUntilPostThenActivate`, `qvActivateHighestFirst`, `postFromDispatchDoesNotTakePeer`, `nestedActivateDuringRtcLeavesQueuedEvt`, `staleReadyBitClearedOnEmptyActivate`, `qvIdleWhenReadySetEmpty`, `qvRunReadsReadySetActivatesThenIdle` 等 |

说明：C 测试中依赖 `DBC_fault_handler` 非致命返回的用例，在 Rust 中用 `catch_unwind` 或 `#[should_panic]` 覆盖；
C 的多级池（`BigEvt`/`HugeEvt`）按尺寸路由用例由 Rust 的 `SST_MPoolBroker` 路由测试对照覆盖（按注册顺序选最小可容纳池、无可用池/选中池耗尽 panic、不溢出）；原始块池的尺寸/对齐/跨类型行为由上表中的其余事件池测试覆盖。
C 的独立 `SST_EQueue` 用例在 Rust 中由任务主队列与按需 `SST_EvtQueue` 延迟队列测试覆盖。

## P2 决策（本次只记录，不实现）

1. **ISR / `SST_Woken`**：`rs_sst` 保持单一 `SST_Kernel::enterCritical` 契约，不提供 `*FromISR` 和 `Woken` 累积切换 API。
   理由：README 已约定由端口/Kernel 决定临界区是否 ISR 安全；桌面临界区是线程 mutex，ISR API 无意义。
   若未来新增 Rust MCU/RTOS 端口，再决定是引入 C 风格 `Woken` 还是显式 `Kernel::pendFromIsr`，届时一并更新本表。
2. **SRP 调度锁**：`rs_sst` 暂不实现 `SST_Kernel_lock/unlock` / `LockKey`，PubSub 也不持 SRP 调度锁。
   理由：C 的 POSIX/Win32 端口也用空实现；只有 FreeRTOS 端口依赖 SRP。没有 Rust MCU/RTOS 目标前不引入嵌套锁状态机。
3. **事件池与多级路由**：`rs_sst` 采用 `SST_MPool<P, BLOCK, N>` 原始块池与 `EvtRef<E>` 类型化句柄；C 的多级池按尺寸路由由 `SST_MPoolBroker<P, M>` 实现——按 `BLOCK` 严格递增注册 `M` 个池，`alloc<E>` 按 `size_of`/`align_of` 选第一个（最小）可容纳池，无合适池 panic `"no event pool fits"`，选中池耗尽 panic `"event pool empty"` 且不溢出到更大池，对应 C `SST_EvtPool_select_` 的选择语义。
   同一池可混放不同事件类型（尺寸/对齐满足），同类型也可来自不同池；直接调用 `SST_MPool::alloc<E>` 的显式选池用法保留；`getBlockSize`/`getMaxBlockSize` 对池都返回 `BLOCK`。
   Rust 仍不需要 `poolId`：`EvtRef<E>` 直接持有来源池指针并负责引用计数/回收，路由结果随句柄传递。
4. **配置与上限**：`SST_TASK_MAX = 8` 固定，不提供 `SST_MAX_TASK` 1..32 的可配置矩阵；`Prio = u16`，框架调度使用低 8 位、高 8 位留作端口/应用扩展；主队列容量由 `SST_Task` 的 `Q` 确定，按需延迟队列由 `SST_EvtQueue` 的 `N` 确定，池块/槽由 `BLOCK`/`N` 确定；计数器宽度用 Rust 类型固定（池引用 u8、队列/时间 u16）。
   需要更大优先级数量时，作为独立 API/const generic 变更处理。
5. **错误模型**：保持 `panic!` 语义，不提供可恢复的 `DBC_fault_handler` 等价物。
6. **Kernel 初始化**：`rs_sst` 没有独立 `SST_Kernel_init`；`SST_Bsp::init` 由应用调用，host port 依赖 const 静态初始化。
   若未来 port 需要平台初始化，在 `SST_Kernel::start` 或端口实现内完成。
7. **任务引用与存储分层**：`SST_TaskImpl` 保持对象安全 trait，供时间事件/发布订阅/调度器以 `&'static dyn SST_TaskImpl<Event = E>` 引用；主队列归具体 `SST_Task<H, P, Q>` 所有；延迟队列是按需实例设施，由需要 defer 的实例通过 `SST_EvtQueue` 提供。若未来需要动态注册不同实现类型的任务，再评估是否新增泛型/枚举调度表。
8. **全局异构 ticker**：一个 `SST_Ticker<P>` 通过 `SST_TimeNode<P>`/`SST_TimeTick` 驱动任意事件类型的 `SST_TimeEvt<E, P>`，不为每种 `E` 建立独立 ticker；BSP 每 tick 只需调用一次全局 ticker。

## 维护规则

- 修改 `sm_sst` 或 `rs_sst` 任一方的核心语义（队列/引用计数/定时器/PubSub/任务生命周期）时，必须同步更新本矩阵和对应测试。
- 新增/修改 Rust 语义时，优先在本文件登记是否为有意差异，并在 `src/lib.rs` 增加或更新对照测试。
