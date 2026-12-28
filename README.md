# rs_sst

轻量、可移植的 `no_std` 主动对象（AO）调度框架，语义对齐 C `sm_sst`（含 QXK/QV 兼容模型），面向嵌入式 MCU 与宿主侧验证。任务为非阻塞、运行到完成（run-to-completion）的基本任务，按 1-based 优先级调度。

- 核心只依赖 Rust `core`；不使用 `alloc`，没有第三方运行时依赖。
- 核心源码除版权头外不写注释。
- `SST_TASK_MAX` 固定为 8；`Prio = u16`，框架只取低 8 位作为 AO 优先级/调度槽下标，范围 `1..=8`，一个优先级只能注册一个 AO；高 8 位保留给端口或应用使用。
- 无动态内存：任务的主队列与延迟队列、事件池、时间事件、发布订阅表全部由应用通过 `const fn` 静态声明。
- 事件派发由 `SST_Kernel` 驱动：入队后 `pend` 唤醒，AO 上下文通过 `take` / `activate` 取事件；核心不绑定线程模型。
- 契约检查通过 `assert!` / `panic!` 表达，失败即 panic；不提供 `DBC_fault_handler`。

仓库核心文件：

1. `src/lib.rs`：公开导出与 `#[cfg(test)]` 测试
2. `src/sst.rs`：任务 trait/实现、内部队列、调度器、内核、事件池、BSP trait
3. `src/evt.rs`：`EvtRef` 与 `SST_EvtSig`
4. `src/pubsub.rs`：发布订阅
5. `src/time.rs`：全局 `SST_Ticker`、`SST_TimeEvt`、`SST_TimeNode`、`SST_TimeTick`
6. `examples/blinky/`：宿主侧 Blinky 示例（单个 AO + HSM）
7. `docs/parity.md`：C/Rust 语义矩阵、有意差异与 P2 决策

## 任务（活动对象）

`SST_TaskHandler` 是应用处理器接口：

```rust
pub trait SST_TaskHandler: Send + 'static {
    type Event: Send + Sync + 'static;

    fn init(&mut self, ie: Option<&Self::Event>);
    fn dispatch(&mut self, e: &Self::Event);
}
```

`SST_TaskImpl` 是公开的、对象安全的任务 trait，供调度器、时间事件与发布订阅以 `&'static dyn SST_TaskImpl<Event = E>` 引用任务：

```rust
pub trait SST_TaskImpl: Sync {
    type Event: Send + Sync + 'static;

    fn prio(&self) -> Prio;
    fn post(&'static self, e: EvtRef<Self::Event>);
    fn postLIFO(&'static self, e: EvtRef<Self::Event>);
    fn getQueueUse(&self) -> u16;
    fn getQueueFree(&self) -> u16;
    fn getQueueMin(&self) -> u16;
}
```

具体活动对象类型是 `SST_Task<H, P, Q>`：`H: SST_TaskHandler` 是处理器，`P: SST_Kernel` 是内核，`Q` 是主事件队列的 ring 槽数，实际容量为 `Q + 1`（front + ring）。`SST_Task` 拥有主队列和处理器实例，并实现 `SST_TaskImpl` 与 `SST_SchedSlot`。延迟队列不是每个 Task 的固有成员；需要 defer 的实例自行持有 `SST_EvtQueue<E, P, N>`，并在调用 defer 时传入。

```rust
static AO: SST_Task<MyHandler, MyKernel, 4> =
    SST_Task::new(MyHandler::new());

let sched = MyKernel::scheduler();
sched.start(&AO, 1, Some(&EVT_INIT)); // 占槽、写 prio、initRtc、setPrio
AO.post(EvtRef::fromStatic(&EVT_A)); // 主队列入队（FIFO）
AO.postLIFO(EvtRef::fromStatic(&EVT_B)); // 插到主队列 front
```

- `SST_Scheduler::start(&task, prio, ie)` 依次占用优先级槽、写入 `task.prio`、调用 `SST_TaskHandler::init`，最后调用 `SST_Kernel::setPrio`。同一优先级第二次 `start` 会 panic。
- `SST_Scheduler::unregister(&task)` 清空槽位与 ready 位，并把任务的 `prio` 清 0；之后不能再向该任务 `post`。
- 调度器本身不提供 `post` / `postLIFO`；调用方直接调用任务上的 `post` / `postLIFO`。两者要求任务已 `start`（`prio != 0`）。
- 队列满时 `post` / `postLIFO` 会 panic 且保持原队列不变；未 `start` 的任务不能 `post`、订阅或取消订阅。
- `SST_TaskHandler::init` 收到可选初始事件；`dispatch` 收到 `&Event`。框架在执行 `dispatch` 前把处理器从临界区数据中取出，执行后再放回，因此 `dispatch` 在临界区外运行，且可以重入 `post` / `activate`。
- 队列查询：`SST_TaskImpl` / `SST_Task` 提供 `getQueueUse / getQueueFree / getQueueMin`（针对主队列）；`SST_Scheduler` 提供按优先级查询的 `getQueueUse / getQueueFree / getQueueMin`。
- `SST_Scheduler::wait(&task)` / `activate(&task)` 接收具体 `SST_Task<H, P, Q>`；调度器内部以 `&'static dyn SST_SchedSlot` 保存槽位。

## 事件、事件池与队列

事件句柄是 `EvtRef<E>`，不要求事件本体实现 `Copy`；静态事件与池化事件共用同一句柄类型。`SST_EvtSig` 是信号 trait（`sig(&self) -> u16`）。

```rust
pub trait SST_EvtSig: Send + Sync + 'static {
    fn sig(&self) -> u16;
}

impl<E> EvtRef<E>
where
    E: Send + Sync + 'static,
{
    pub fn fromStatic(evt: &'static E) -> Self;
    pub fn asEvt(&self) -> &E;
}
```

- 静态事件：`EvtRef::fromStatic(&'static E)`，不回收。
- 池化事件：`SST_MPoolBroker::alloc(evt)` 或原始池 `SST_MPool::alloc(evt)` 返回 `EvtRef<E>`；`Clone` 只增加池槽引用计数，不复制 `E`；最后一个 `Drop` 在临界区外原地析构 `E` 并回收槽位。
- `SST_MPool<P, BLOCK, N>` 是原始块池：`N` 个容量为 `BLOCK` 字节、16 字节对齐的槽位。`alloc<E>(evt)` 要求 `size_of::<E>() <= BLOCK` 且 `align_of::<E>() <= 16`；不满足或池满时 panic（超尺寸/超对齐在检查时 panic；满池会先释放传入值再 panic）。
- 池与事件类型解耦：同一个池可以存放满足大小与对齐要求的不同事件类型；同一种事件类型也可以从不同池分配，各自独立引用计数与回收。
- 池查询：`getUse / getFree / getMin / getBlockSize / getMaxBlockSize`；`getBlockSize` 与 `getMaxBlockSize` 都返回 `BLOCK`。引用计数为 `u8`，`Clone` 超过 255 会 panic。
- 多级事件池：`SST_MPoolBroker<P, const M: usize>` 用 `SST_MPoolBroker::new()` 静态创建，登记 `M` 个按 `BLOCK` 严格递增的原始池；`alloc<E>(evt)` 内部按 `size_of::<E>()` / `align_of::<E>()` 选择第一个（即最小）可容纳的池。找不到可容纳的池 panic `"no event pool fits"`；选中的池耗尽 panic `"event pool empty"`，不会溢出到更大的池。返回的 `EvtRef<E>` 记录来源池并负责引用计数与回收。该行为对应 C `SST_EvtPool_select_` 的内部选池语义。

```rust
static POOL_S: SST_MPool<MyKernel, 16, 8> = SST_MPool::new();
static POOL_M: SST_MPool<MyKernel, 64, 4> = SST_MPool::new();
static POOLS: SST_MPoolBroker<MyKernel, 2> = SST_MPoolBroker::new();

POOLS.register(&POOL_S); // 按 BLOCK 严格递增注册
POOLS.register(&POOL_M);

let a: EvtRef<EvtA> = POOLS.alloc(EvtA { .. }); // 选第一个可容纳的最小池 POOL_S
let b: EvtRef<EvtB> = POOLS.alloc(EvtB { .. }); // 超出 POOL_S 时选 POOL_M
```

- 直接指定池的原始用法仍然保留：`SST_MPool::alloc<E>(evt)`，适合明确知道事件应放入哪个池的场景。

```rust
static POOL: SST_MPool<MyKernel, 32, 8> = SST_MPool::new();

let a: EvtRef<EvtA> = POOL.alloc(EvtA { .. }); // size_of::<EvtA>() <= 32
let b: EvtRef<EvtB> = POOL.alloc(EvtB { .. }); // 同池可复用剩余槽位
```

主队列直接内嵌在 `SST_Task` 中，内部使用私有的 `SST_EvtQueueCore<E, Q>`（`front` + `Q` 个 ring 槽，容量 `Q + 1`）。延迟队列是按需特性，不属于 Task；需要 defer 的 AO 实例自行声明 `SST_EvtQueue<E, P, N>`，并在调用 task 操作时传入队列引用：

```rust
static DEFER_Q: SST_EvtQueue<AppEvt, MyKernel, 4> = SST_EvtQueue::new();
let accepted = AO.defer(&DEFER_Q, &e);      // 克隆 e 入实例的延迟队列（FIFO）；满时 false
let accepted = AO.recall(&DEFER_Q);         // 从延迟队列取回并 LIFO 投递到主队列；空时 false
let n = AO.flushDeferred(&DEFER_Q, 4);      // 丢弃最多 4 个延迟事件并释放句柄
```

## 时间事件

时间事件由**一个全局 `SST_Ticker<P>`** 驱动，ticker 不绑定事件类型，可同时服务不同事件类型的时间事件。`SST_TimeEvt<E, P>` 绑定固定 `'static E` 与 `&'static dyn SST_TaskImpl<Event = E>`；`ctor` 不接收 ticker，`arm` 时才指定 ticker。

```rust
static TICKER: SST_Ticker<MyKernel> = SST_Ticker::new();

TICKER.tick(); // BSP 或 SysTick 线程调用；可服务多种 Event 类型
```

内部通过 `SST_TimeNode<P>` trait 与 `SST_TimeTick`（`Keep / Remove / Fire / RemoveFire`）操作链节点，使用主 armed 链表加 freshly-armed 链表：`arm` 只把节点挂到 fresh 链，下一次 `tick` 再并入主链，避免遍历时修改主链；到期触发 `fire` 在临界区外执行。

API（`SST_TimeEvt::new()` 为 `const fn`）：

```rust
static TIMEOUT_TE: SST_TimeEvt<AppEvt, MyKernel> = SST_TimeEvt::new();

TIMEOUT_TE.ctor(&TIMEOUT_EVT, &AO); // 绑定静态事件与目标任务；第二次 panic
TIMEOUT_TE.arm(&TICKER, 1, 1);      // 指定 ticker；ctr=1, interval=1
let wasArmed = TIMEOUT_TE.disarm(); // 清零 ctr/interval，返回调用前是否 armed
```

- `ctor(evt, task)` 接受 `&'static E` 和 `&'static dyn SST_TaskImpl<Event = E>`；第二次 `ctor` 会 panic。`arm` / `disarm` 在未 `ctor` 时 panic。
- `arm(ticker, ctr, interval)` 要求 `ctr != 0` 且当前未 armed；`interval == 0` 为单次，`interval > 0` 为周期。
- `disarm` 只清零 `ctr` / `interval`；实际摘链在下一次 `tick` 中完成。
- `tick` 到期时向目标任务 `post` 一个 `EvtRef::fromStatic(evt)`；单次事件到期后自动摘链，周期事件重新装载 `interval`。一个 `SST_Ticker<P>` 可以同时驱动不同 `E` 的 `SST_TimeEvt<E, P>`。
- `SST_TimeEvt` 必须作为独立 `'static` 对象存在（如示例中的静态 `Blinky_timeEvt_`），不能放进 HSM 的 `Ctx`，也不能作为 `SST_TaskHandler` 的字段：任务运行时 handler 会在 RTC 期间被移出再放回，链表节点会悬空。

## 发布订阅

发布订阅使用 `SST_PubSub<E, P, SIGS>`，应用持有静态实例；订阅者是 `&'static dyn SST_TaskImpl<Event = E>`，框架不要求额外的收件箱类型。参与同一条 bus 的任务必须使用同一个事件类型 `E`，且 `E: SST_EvtSig`。

```rust
static PUBSUB: SST_PubSub<AppEvt, MyKernel, 4> = SST_PubSub::new();

PUBSUB.subscribe(&AO, 1);
PUBSUB.unsubscribe(&AO, 1);
PUBSUB.publish(POOL.alloc(AppEvt::SIGNAL));
```

- 信号范围是 `0..SIGS`，要求 `SIGS > 0 && SIGS <= 0x10000`；信号 `0` 也是普通有效信号，对齐 C 的 `sig < maxPubSig`。
- 订阅/取消订阅前任务须已 `start`（`prio != 0`）；发布信号由事件自身的 `sig()` 决定，须小于 `SIGS`。
- 订阅者按优先级从高到低接收；发布时对每个订阅者克隆 `EvtRef` 句柄，并释放发布者持有的句柄；池化事件在最后一个订阅队列释放后回收，零订阅则立即回收。
- 当前实现不实现 C 的 SRP 调度锁（`SST_SCHED_LOCK`）；临界区统一走 `SST_Kernel::enterCritical`。

## 内核与调度锁

应用实现一份 `SST_Kernel`（没有默认方法体），提供临界区、唤醒/阻塞、调度器引用与 CPU 上下文绑定：

```rust
pub trait SST_Kernel: 'static + Sync {
    type CritGuard;

    fn enterCritical() -> Self::CritGuard;
    fn pend(prio: Prio, cs: &Self::CritGuard);
    fn take(prio: Prio, cs: Self::CritGuard) -> Self::CritGuard;
    fn idle();
    fn scheduler() -> &'static SST_Scheduler<Self> where Self: Sized;
    fn setPrio(slot: &'static dyn SST_SchedSlot, prio: Prio) where Self: Sized;
    fn start() where Self: Sized;
    fn run() -> ! where Self: Sized;
}
```

`withCritical::<P, _>(|cs| ...)` 是自由函数，等价于先 `P::enterCritical()` 再执行闭包。

启动顺序（Rust 版没有独立的 `Kernel_init`；`SST_Bsp::init` 由应用调用）：

```mermaid
flowchart LR
    bsp["SST_Bsp::init"] --> start["SST_Scheduler::start 各 AO"]
    start --> init["initRtc：SST_TaskHandler::init"]
    init --> setPrio["SST_Kernel::setPrio"]
    setPrio --> run["SST_Kernel::run"]
    run --> kstart["SST_Kernel::start"]
    kstart --> onStart["SST_Bsp::onStart"]
    onStart --> idle["SST_Kernel::idle / 调度循环"]
```

| 模型 | `pend` | `take` | `setPrio` | `run` |
|---|---|---|---|---|
| QXK | 唤醒目标 AO 上下文 | 释放临界区、阻塞、再取得 | 启动/绑定 AO 线程或上下文 | `start` → `onStart` → idle 循环 |
| QV | 可为空；ready-set 已由调度器打上 | 不使用；QV 不走 `take` | 可为空 | `start` → `onStart` → 循环：有 ready 任务则 CLZ、`slot`、`activate`，空则 `idle` 一次 |

- **临界区就是 `enterCritical`**：任务主队列入队、按需延迟队列入队、事件池 `alloc` / 回收、时间事件与发布订阅状态都通过它保护。能否在 ISR 中 `post` / `alloc`，由所选 Kernel 的实现决定：MCU 可关 IRQ；本仓库 host `StdPort` 使用线程 `Mutex`，不是 ISR 安全的。
- 核心不在持锁期间调用 `dispatch`、`E::drop` 或发布订阅投递；这些操作在释放临界区后执行。
- `SST_Scheduler::wait` 在队列空时循环 `SST_Kernel::take` 以挡住伪唤醒；QV 不使用 `wait`，空 ready-set 时在 `run` 中调用 `idle`。
- `SST_Kernel::run` 由端口实现负责按顺序调用 `SST_Kernel::start`、`SST_Bsp::onStart` 和后续调度/idle 循环；核心库自身不调用 `SST_Bsp`。
- 当前**不提供** SRP 调度锁（`SST_Kernel_lock/unlock`、`SST_LockKey`、`SST_SCHED_LOCK`）。

## 中断侧 API

当前不提供 C 版的 `*FromISR` 接口和 `SST_Woken` 累积切换请求。所有操作统一走 `SST_Kernel::enterCritical`；如果未来需要 Rust MCU/RTOS 端口，再按端口需求决定是否引入 ISR API，相关决策记录在 `docs/parity.md`。

## 端口

端口由两个 trait 组成：

- `SST_Kernel`：临界区、`pend` / `take`、`idle`、`scheduler`、`setPrio`、`start`、`run`。
- `SST_Bsp`：板级 `init` 与 `onStart`；库本身不调用它们，`init` 由应用在 `main` 调用，`onStart` 由 Kernel 的 `run` 在 `Kernel::start` 之后调用。

| 端口 | 状态 | 说明 |
|---|---|---|
| `examples/blinky` 的 `StdPort` | 已实现（示例） | `std::sync::Mutex` 临界区、每 AO 一个线程、`Condvar` 等待、`idle` 为线程 park；`StdBsp::onStart` 启动 SysTick 线程 |
| POSIX / Win32 / FreeRTOS / MCU | 未实现 | 需要按目标平台实现 `SST_Kernel` 与 `SST_Bsp`；Rust 侧尚未提供对应 crate 端口 |

端口核对清单：

- [ ] `SST_Kernel` 的所有方法都已实现，且 `CritGuard` 在 drop 时确实释放临界区
- [ ] `pend` 在临界区内调用，且只在队列由空变非空时触发
- [ ] `take` 先释放临界区，再阻塞，返回时重新持有临界区；QV 可以不使用 `take`
- [ ] `setPrio` 在 `SST_TaskHandler::init` 之后调用，不能早于任务初始化
- [ ] `run` 按 `start` → `SST_Bsp::onStart` → 调度/idle 顺序运行；没有独立的 `Kernel_init`
- [ ] BSP 的周期 tick 调用全局 `SST_Ticker::tick`
- [ ] 不会在持锁期间调用用户 `dispatch`、事件 `drop` 或其它可重入回调
- [ ] 临界区实现是否符合目标平台要求（host Mutex、MCU 关 IRQ、RTOS 临界区等）

## 配置

Rust 版用 const generic 和固定类型代替 C 的 `sst_config.h` 宏配置：

| 配置点 | Rust 形态 | 当前行为 |
|---|---|---|
| 优先级数量 | `SST_TASK_MAX` / `Prio` | `SST_TASK_MAX = 8`；`Prio = u16`，低 8 位是 AO 优先级并映射到调度槽，高 8 位保留；一个优先级只能注册一个 AO |
| AO 主队列容量 | `SST_Task<H, P, Q>` 的 `Q` | 实际容量 `Q + 1`（front + Q ring），要求 `0 < Q < u16::MAX` |
| 按需延迟队列容量 | `SST_EvtQueue<E, P, N>` 的 `N` | 仅实例需要 defer 时声明；实际容量 `N + 1`（front + N ring），要求 `0 < N < u16::MAX` |
| 事件池容量 | `SST_MPool<P, BLOCK, N>` 的 `N` | 固定 `N` 槽，要求 `0 < N <= u16::MAX` |
| 事件池块 | `SST_MPool<P, BLOCK, N>` 的 `BLOCK` | 原始字节块，16 字节对齐；`alloc<E>` 要求 `size_of::<E>() <= BLOCK` 且对齐不超过 16 |
| 事件池数量 | `SST_MPoolBroker<P, M>` 的 `M` | 登记 `M` 个原始池（按 `BLOCK` 严格递增）；`alloc<E>` 选最小可容纳池，无合适池或选中池耗尽 panic |
| 发布订阅信号数 | `SST_PubSub<E, P, SIGS>` | 合法信号 `0..SIGS`，`0 < SIGS <= 0x10000` |
| 计数器宽度 | Rust 字段类型 | 队列/池水位/时间计数为 `u16`，池引用计数为 `u8`；`clone` 超过 255 会 panic |
| 错误处理 | `assert!` / `panic!` | 无 `DBC_fault_handler` 钩子 |
| ISR API | 无 | 统一使用 `SST_Kernel::enterCritical` |
| SRP 调度锁 | 无 | 见 `docs/parity.md` 的 P2 决策 |

## 移植

移植不需要修改核心，只需实现 `SST_Kernel` 和 `SST_Bsp`：

1. 定义 `CritGuard`（Mutex guard、关中断 token 或 RTOS 临界区 token）并实现 `enterCritical`。
2. 实现 `pend` / `take` / `idle` 的任务唤醒与阻塞语义；QV 可把 `take` 留作不用的接口。
3. 实现 `scheduler` 返回应用的静态 `SST_Scheduler<Self>`。
4. 实现 `setPrio` 绑定 AO 执行上下文；确保它在 `SST_Scheduler::start` 调用 `initRtc` 之后执行。
5. 实现 `start` 与 `run`；`run` 必须先 `start`，再调用 `SST_Bsp::onStart`，然后进入 idle / 调度循环。
6. 在 BSP 的周期 tick 中调用 `SST_Ticker::tick`（一个 ticker 即可服务所有事件类型）；`SST_Bsp::init` 在 `main` 中调用一次。

## 示例

`examples/blinky` 是宿主侧最小示例，由 `rs_hsm_`（本地 dev-dependency）提供 HSM：

- 只有一个 AO：`AO_Blinky: SST_Task<Blinky, StdPort, 4>`。
- `Blinky` = `Option<Hsm<BlinkyCtx>>` + `BlinkyCtx`；HSM 为 Off/On 两状态，超时事件驱动切换。
- 超时使用静态事件 `Blinky_timeout_evt` 和 `SST_TimeEvt`，由全局 `SST_Ticker` 驱动；`SST_TimeEvt::new()` 为静态对象，`init` 中 `ctor(&evt, &AO_Blinky)` 再 `arm(&Blinky_ticker_, 1, 1)`。
- `BlinkyCtx` 只放状态图数据；HSM 在 `SST_TaskHandler::init` 中通过 `Hsm::init(&mut self.ctx)` 创建。
- `rs_hsm_` 仅通过本地路径作为 `[dev-dependencies]` 提供示例 HSM；`rs_sst` 库本体不依赖它。
- `StdPort` 提供宿主线程模型，`StdBsp` 启动 SysTick 线程并调用 `blinky::tick()` → `Blinky_ticker_.tick()`。

```sh
cargo run --example blinky
```

示例输出 `Blinky->Off` / `Blinky->On` 交替。

## 测试

```sh
cargo test --lib
cargo check --example blinky
```

当前 59 个库测试覆盖：事件池引用计数与水位、原始块池共享不同事件类型与跨池独立性、尺寸/对齐拒绝、原地析构、事件池路由（最小可容纳池选择、无可用池与选中池耗尽 panic、不溢出到更大池）；任务主队列容量与水位、FIFO/LIFO、溢出保持队列；按需外部延迟队列（`SST_EvtQueue`）的 FIFO 入队 / LIFO recall / flush 与句柄释放；单次/周期时间事件、disarm、跨事件类型共享全局 ticker；发布订阅信号 0、优先级顺序、幂等订阅/取消、零订阅回收；任务注册、复合优先级低字节调度与高字节保留、QXK/QV 唤醒与激活顺序、嵌套 activate、dispatch panic 后处理器恢复、内核生命周期顺序；以及契约 panic 用例。测试模块在 `#[cfg(test)]` 中使用 `std`；库本体保持 `no_std`。C `sm_sst` 测试与 Rust 测试的逐项对照见 `docs/parity.md`。

## 设计与限制

- 核心无动态内存、无 `alloc`、无第三方运行时依赖；所有队列、事件池、时间事件和发布订阅表都由应用提供静态存储。核心源码除版权头外不加注释。
- `SST_TaskImpl` 是公开 trait，框架内部（调度器、时间事件、发布订阅）统一以 `&'static dyn SST_TaskImpl<Event = E>` 引用任务；具体存储仍由应用的静态 `SST_Task<H, P, Q>` 提供。
- `EvtRef` 是句柄语义：`Clone` / 队列投递 / 发布订阅 / 延迟事件都只操作句柄，不复制事件载荷 `E`。池化事件最后一个句柄释放时，`E` 在原地析构，不搬移到栈上。
- 事件池是原始固定块池：同一个池可承载多种满足 `BLOCK` 与对齐约束的事件类型，同一种事件可从不同池独立分配；多级按尺寸选池由 `SST_MPoolBroker<P, M>::alloc` 内部完成（按登记顺序选择最小可容纳池），`EvtRef` 直接持有来源池指针，因此仍不需要 `poolId`。
- 固定 `SST_TASK_MAX = 8`；`Prio = u16`，框架调度只用低 8 位，高 8 位保留给端口/应用；一个优先级只能有一个 AO；没有可配置的 `SST_MAX_TASK` 宏。
- 全局 `SST_Ticker<P>` 不绑定事件类型，通过 `SST_TimeNode<P>` 驱动任意 `SST_TimeEvt<E, P>`；没有按事件类型分开的 ticker。
- 不提供 `DBC_fault_handler`、ISR `*FromISR` / `SST_Woken` 和 SRP 调度锁；这些差异及未来决策见 `docs/parity.md`。
- `SST_TimeEvt` 要求 `'static` 生命周期；不要放进 HSM 的 `Ctx` 或 `SST_TaskHandler` 字段。
- `dispatch` 只接收 `&E`，不持有当前事件的 `EvtRef`；不能对正在派发的那只事件句柄再次 `post` / `publish`，需要广播时使用 `alloc` + `publish`。
- 不要持有 `SST_Kernel::CritGuard` 时对池化 `EvtRef` 执行 `Clone` 或 `Drop`；框架在临界区外完成这些操作。
- `StdPort` 是宿主验证端口：使用线程 `Mutex` 与 `Condvar`，实际调度时机由宿主线程调度器决定，不等同于 MCU/RTOS 优先级抢占语义。

## 许可

WTFPL v2。参见 [LICENSE](./LICENSE)。
