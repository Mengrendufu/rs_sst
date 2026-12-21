# rs_sst ↔ sm_sst 语义对齐

基线：

- `sm_sst`（C）：`5e597e6`（`c/common/sm_sst`，README 2026-12 版本）
- `rs_sst`（Rust）：`005b8e0` 起，本次对齐后的工作树

目标是**行为等价**，不是把 C API 逐字翻译成 Rust。表现层差异（RAII、类型化事件、
const generics、panic vs DBC）保留，并在下表注明。

## 语义矩阵

| 模块 | C `sm_sst` | Rust `rs_sst` | 状态 / 说明 |
|---|---|---|---|
| 事件与引用计数 | `SST_Evt.poolId/refCtr` + `SST_GC` / `_inc_` / `_dec_` | `EvtRef` 的 `Clone`/`Drop` 管理池槽 `refCtr`；静态事件用 `fromStatic` 不回收 | 已对齐；Rust 用 RAII 替代显式 GC |
| 事件池 | 多级 `SST_MPool`（按 `evtSize` 递增），`poolId` 选池，池水位查询 | 单一类型化 `SST_EvtPool<E,P,N>`；`getUse/getFree/getMin`、`getBlockSize/getMaxBlockSize` | 行为对齐到单池；多级池/`poolId` **有意差异**（见 P2 决策） |
| 任务队列 | `SST_EQueue`：`frontEvt` + ring，容量 `qLen + 1`，FIFO/LIFO，水位查询 | `SST_Queue` 内部同构实现：容量 `Q + 1`（front + Q ring），`post`/`postLIFO`，`getQueueUse/Free/Min` | 已对齐 |
| 延迟事件 | `sst_defer.c`：`SST_Task_defer/recall/flushDeferred` | `SST_Task::defer/recall/flushDeferred` + `SST_EQueue` | 已对齐；defer 返回 `bool`（满时 `false`） |
| 任务启动/注册 | `SST_Task_start`：setPrio → register → queue init → init 回调；`register_/unregister_` | `Scheduler::start`：占槽 → 写 prio → initRtc → Kernel::setPrio；`unregister`；重复优先级 panic | 语义对齐；`unregister` 额外把 prio 清 0，防止旧任务误 post |
| 任务查询 | `SST_Task_getQueueUse/Free/Min(prio)`、任务注册表 | `SST_Scheduler::getQueueUse/Free/Min(prio)`、`SST_Task::getQueueUse/Free/Min` | 已补齐 |
| 时间事件 | `SST_TimeEvt`：主链 + freshly-armed 链；`arm` 检查 `ctr != 0` 且未 armed；`disarm`；tick 摘链/重装 | `SST_Ticker` 同构（`head`/`freshHead`）；`arm` 检查、`disarm`、tick 摘链/one-shot 自动 disarm/重 arm | 已对齐；Rust 用 `&'static E` 替代内嵌 `SST_Evt super` |
| 发布订阅 | `SST_PubSub`：`sig < maxPubSig`（**0 是普通有效信号**），最高优先级先投递，零订阅回收，多播引用保护 | `SST_PubSub<E,P,SIGS>`：`sig < SIGS`（0 有效），高优先级先投递，零订阅立即回收，`EvtRef` clone 保护 | 已对齐；实现机制为 Rust RAII |
| 内核/BSP 生命周期 | `Kernel_init → Bsp_init → task start → Kernel_run → start → onStart → idle` | `Bsp_init（应用调用）→ task start（init→setPrio）→ Kernel::run（start→onStart→idle）` | 已对齐（Rust 无独立 `Kernel_init`，见 P2 决策） |
| 错误模型 | `DBC_REQUIRE/ENSURE/ALLEGE` + `DBC_fault_handler` | `assert!`/`panic!`，消息带语义 | **有意差异**：Rust 默认 panic，不提供 fault hook |
| 配置面 | `sst_config.h`：`SST_MAX_TASK` 1..32、计数器宽度、`SST_EVT_POOL_NUM` | `MAX_PRIO = 8` 固定；容量/信号数用 const generics；计数器 u16/u8 | **有意差异**：Rust 用类型/const generic 固定配置 |
| ISR API | `USE_ISR_API`：`*FromISR`、`SST_Woken`、ISR 临界区 | 无；所有操作走单一 `enterCritical` | **暂缓/有意差异**：等 Rust MCU/RTOS 端口需求决定 |
| SRP 调度锁 | `SST_Kernel_lock/unlock`、`SST_LockKey`、`SST_SCHED_LOCK` | 无 | **暂缓**：C 的 POSIX/Win32 端口本身也是空实现；FreeRTOS 端口才需要 |
| 端口 | POSIX / Win32 / FreeRTOS / arm-cm（预留） | std 示例 port（`examples/blinky`）；无 MCU 端口 | 未对齐；随 P2 嵌入式目标推进 |

## 本次补齐的 P0/P1 项

- 事件引用计数/回收：补充池水位（`getUse/getFree/getMin`）、回收契约检查、静态事件不回收测试。
- `SST_TimeEvt`：`arm` 前置检查（`ctr != 0`、未 armed）、fresh/armed 双链、tick 摘链/one-shot 清 linked、disarm 延迟摘链、disarm 后重 arm。
- 任务/队列：容量对齐为 `Q + 1`；新增 `postLIFO`；队列溢出 panic 保持队列完整；`unregister`；按优先级队列查询。
- 延迟事件：新增 `SST_EQueue<E,P,N>` 及 `SST_Task::defer/recall/flushDeferred`。
- 发布订阅：信号范围改为 `0..SIGS`（0 有效）；保持最高优先级先投递、零订阅回收；补充订阅幂等/池槽生命周期测试。
- 生命周期：宿主测试验证 `Bsp::init → taskInit → setPrio → kernelStart → Bsp::onStart → idle`。
- 契约检查：补齐 arm/disarm/ctor 前置条件、池空/溢出/recycle 契约等 panic 消息与测试。

## C 测试 ↔ Rust 测试对照

`sm_sst` 侧基线：`make -C tests`（POSIX host）。Rust 侧：`cargo test --lib`。

| C 测试（`c/common/sm_sst/tests/`） | Rust 测试（`src/lib.rs`） |
|---|---|
| `test_task.c::test_start`, `test_start_no_initial` | `initRtcBeforeKernelSetPrio` |
| `test_task.c::test_post_get`, `test_queue_queries` | `taskQueueCapacityWatermarksAndQueries` |
| `test_task.c::test_post_lifo` | `postLIFODeliversFrontOfQueue` |
| `test_task.c::test_post_full` | `postOverflowPanicsAndLeavesQueueIntact` |
| `test_task.c::test_register`, `test_handlers` | `duplicatePrioRejected`, `unregisterFreesPriorityAndClearsStarts` |
| `test_task.c::test_kernel_run` | `kernelLifecycleOrderMatchesC` |
| `test_equeue.c::test_init/fifo/lifo/ring_order` | `equeueFifoLifoCapacityAndRingOrder` |
| `test_evt.c::test_watermarks/pool_routing` | `evtPoolWatermarksAndStickyMin` |
| `test_evt.c::test_ref_ctr`, `test_static_event` | `clonePooledSharesSlotUntilLastDrop`, `staticEventIsNeverRecycled` |
| `test_evt.c::test_pool_exhausted` | `poolEmptyPanics`, `poolEmptyWhileTwoLivePanics` |
| `test_services.c::test_time_evt_one_shot` | `timeEvtOneShotPostsAfterCtrTicks` |
| `test_services.c::test_time_evt_periodic` | `timeEvtPeriodicRearms`, `timeEvtPeriodicDisarmTickAndRearm` |
| `test_services.c::test_time_evt_sig_zero` | `timeEvtSignalZeroIsOrdinary` |
| `test_services.c::test_defer_recall` | `deferRecallTransfersReference` |
| `test_services.c::test_flush_deferred` | `deferFullAndFlushDeferredRecycles` |
| `test_services.c::test_pubsub` | `newThenPublishDeliversAndReclaims`, `pubsubSignalZeroIsOrdinary`, `pubsubDeliversHighestPriorityFirstAndHoldsPoolSlot`, `pubsubDuplicateSubscribeAndUnsubscribeAreIdempotent`, `pubsubPublishWithNoSubscribersRecycles` |
| `test_isr.c::*` | 未迁移（P2 ISR 决策） |
| `test_port_*.c::*` | 宿主 port 测试：`qxkWaitBlocksUntilPostThenActivate`, `bspInitAndOnStart` 等 |

说明：C 测试中依赖 `DBC_fault_handler` 非致命返回的用例，在 Rust 中用 `catch_unwind` 或 `#[should_panic]` 覆盖；
C 的多级池（`BigEvt`/`HugeEvt`）用例在 Rust 中不适用，因 Rust 为类型化单池（有意差异）。

## P2 决策（本次只记录，不实现）

1. **ISR / `SST_Woken`**：`rs_sst` 保持单一 `SST_Kernel::enterCritical` 契约，不提供 `*FromISR` 和 `Woken` 累积切换 API。
   理由：README 已约定由端口/Kernel 决定临界区是否 ISR 安全；桌面临界区是线程 mutex，ISR API 无意义。
   若未来新增 Rust MCU/RTOS 端口，再决定是引入 C 风格 `Woken` 还是显式 `Kernel::pendFromIsr`，届时一并更新本表。
2. **SRP 调度锁**：`rs_sst` 暂不实现 `SST_Kernel_lock/unlock` / `LockKey`，PubSub 也不持 SRP 调度锁。
   理由：C 的 POSIX/Win32 端口也用空实现；只有 FreeRTOS 端口依赖 SRP。没有 Rust MCU/RTOS 目标前不引入嵌套锁状态机。
3. **多级事件池**：`rs_sst` 保持类型化单池（`SST_EvtPool<E,P,N>`），不提供 `poolId`/按尺寸选池。
   `getBlockSize`/`getMaxBlockSize` 对单池都返回 `size_of::<E>()`。胖载荷/多池待有真实 Rust 事件池需求再做。
4. **配置与上限**：`MAX_PRIO = 8` 固定，不提供 `SST_MAX_TASK` 1..32 的可配置矩阵；计数器宽度用 Rust 类型固定（池引用 u8、队列/时间 u16）。
   需要更大优先级数量时，作为独立 API/const generic 变更处理。
5. **错误模型**：保持 `panic!` 语义，不提供可恢复的 `DBC_fault_handler` 等价物。
6. **Kernel 初始化**：`rs_sst` 没有独立 `SST_Kernel_init`；`SST_Bsp::init` 由应用调用，host port 依赖 const 静态初始化。
   若未来 port 需要平台初始化，在 `SST_Kernel::start` 或端口实现内完成。

## 维护规则

- 修改 `sm_sst` 或 `rs_sst` 任一方的核心语义（队列/引用计数/定时器/PubSub/任务生命周期）时，必须同步更新本矩阵和对应测试。
- 新增/修改 Rust 语义时，优先在本文件登记是否为有意差异，并在 `src/lib.rs` 增加或更新对照测试。
