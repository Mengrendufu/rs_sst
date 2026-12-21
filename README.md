# rs_sst

轻量、可移植的 `no_std` 主动对象（AO）调度框架，语义对齐 C `sm_sst`（含 QXK/QV 兼容模型），面向嵌入式 MCU 与宿主侧验证。任务为非阻塞、运行到完成（run-to-completion）的基本任务，按 1-based 优先级调度。

- 核心只依赖 Rust `core`；不使用 `alloc`，没有第三方运行时 crate。
- 单优先级一个 `SST_Task`（活动对象），优先级即调度器槽位下标，范围 `1..=MAX_PRIO`（当前为 8）。
- 无动态内存：事件队列、事件池、延迟队列、时间事件、发布订阅表全部由应用通过 `const fn` 静态声明。
- 事件派发由 `SST_Kernel` 驱动：入队后 `pend` 唤醒，AO 上下文通过 `take` / `activate` 取事件；核心不绑定线程模型。
- 契约检查通过 `assert!` / `panic!` 表达，失败即 panic；不提供 `DBC_fault_handler`。

仓库核心文件：

1. `src/lib.rs`：公开导出与 `#[cfg(test)]` 测试
2. `src/sst.rs`：任务、队列、调度器、内核、事件池、延迟队列
3. `src/evt.rs`：`EvtRef` 与 `SST_Evt`
4. `src/pubsub.rs`：发布订阅
5. `src/time.rs`：`SST_Ticker` 与 `SST_TimeEvt`
6. `examples/blinky/`：宿主侧 Blinky 示例（AO + HSM）
7. `docs/parity.md`：C/Rust 语义矩阵、有意差异与 P2 决策

## 任务（活动对象）

`SST_Task<H, P, Q>` 是活动对象的公共部分，持有优先级、事件队列和 `H: SST_TaskHandler` 实例。`Q` 是 const generic 的队列环大小，实际容量为 `Q + 1`（front + Q 个 ring 槽），对齐 C 的 `qLen + 1`。

```rust
pub trait SST_TaskHandler: Send + 'static {
    type Evt: Send + Sync + 'static;

    fn init(&mut self, ie: Option<&Self::Evt>);
    fn dispatch(&mut self, e: &Self::Evt);
}
```

生命周期：

```rust
static AO: SST_Task<MyHandler, MyKernel, 4> = SST_Task::new(MyHandler::new());

let sched = MyKernel::scheduler();
sched.start(&AO, 1, Some(&EVT_INIT)); // 占槽、写 prio、initRtc、setPrio
sched.post(&AO, EvtRef::fromStatic(&EVT_A));
sched.postLIFO(&AO, EvtRef::fromStatic(&EVT_B));
```

- `SST_Scheduler::start()` 依次占用优先级槽、写入 `prio`、调用 `SST_TaskHandler::init`，最后调用 `SST_Kernel::setPrio`。同一优先级第二次 `start` 会 panic。
- `SST_Scheduler::unregister()` 清空槽位、ready 位，并把任务的 `prio` 清 0；之后不能再向该任务 `post`。
- 队列满时 `post` / `postLIFO` 会 panic 且保持原队列不变；未 `start` 的任务不能 `post`、订阅或取消订阅。
- `SST_TaskHandler::init()` 收到可选初始事件；`dispatch()` 收到 `&E`，由框架在临界区外执行。
- 队列查询：`SST_Task` 提供 `getQueueUse / getQueueFree / getQueueMin`；`SST_Scheduler` 提供按优先级查询的 `getQueueUse / getQueueFree / getQueueMin`。
- `SST_Task` 实现 `SST_Slot`（`wait` / `activate` 及队列查询），供调度器以 `&'static dyn SST_Slot` 保存。

## 事件与队列

事件句柄是 `EvtRef<E>`，不要求事件本体实现 `Copy`；静态事件和池化事件共用同一句柄类型。

```rust
pub trait SST_Evt: Send + Sync + 'static {
    fn sig(&self) -> u16;
}

impl<E> EvtRef<E> {
    pub fn fromStatic(evt: &'static E) -> Self;
    pub fn asEvt(&self) -> &E;
}
```

- 静态事件：`EvtRef::fromStatic(&'static E)`，不回收。
- 池化事件：`SST_EvtPool::alloc(evt)` 取得句柄；`Clone` 只增加引用计数，不复制 `E`；最后一个 `Drop` 在临界区外原地析构 `E` 并回收槽位。
- `SST_EvtPool<E, P, N>` 是类型化单池，固定容量 `N`；满池 `alloc` panic。查询：`getUse / getFree / getMin / getBlockSize / getMaxBlockSize`。
- Rust 版**没有** C 的 `poolId` 和多级按尺寸路由池；每个 `SST_EvtPool` 固定承载一种 `E`，`getBlockSize` 与 `getMaxBlockSize` 都返回 `size_of::<E>()`。这是有意的实现差异，见 `docs/parity.md`。

`SST_EQueue<E, P, N>` 提供独立的静态事件队列，容量同样为 `N + 1`（front + N 个 ring 槽）：

```rust
pub struct SST_EQueue<E, P, const N: usize> { ... }

impl<E, P, const N: usize> SST_EQueue<E, P, N> {
    pub const fn new() -> Self;
    pub fn enFIFO(&'static self, e: &EvtRef<E>) -> bool;
    pub fn enLIFO(&'static self, e: &EvtRef<E>) -> bool;
    pub fn get(&'static self) -> Option<EvtRef<E>>;
    pub fn isEmpty(&'static self) -> bool;
    pub fn getUse(&'static self) -> u16;
    pub fn getFree(&'static self) -> u16;
    pub fn getMin(&'static self) -> u16;
}
```

`enFIFO` / `enLIFO` 会将句柄克隆入队；队列满时返回 `false`，不改变队列。`SST_EQueue` 可直接用于应用自有的延迟队列或缓冲队列。

## 时间事件

`SST_TimeEvt` 是固定绑定 `'static E` 与目标 AO 的静态时间事件，不是池槽。`SST_Ticker<E, P>` 管理某个事件类型的 armed 链表，由 BSP 或端口的周期 tick 调用：

```rust
static TICKER: SST_Ticker<AppEvt, MyKernel> = SST_Ticker::new();

TICKER.tick(); // BSP 或 SysTick 线程调用
```

实现上使用主 armed 链表加 freshly-armed 链表，`arm` 只把节点挂到 fresh 链，下一次 `tick` 再并入主链，避免遍历时修改主链。

API：

```rust
let ticker: &'static SST_Ticker<AppEvt, MyKernel> = ...;
let te: &'static SST_TimeEvt<AppEvt, MyKernel> = ...;

te.ctor(ticker, &TIMEOUT_SIG, &AO); // 在任务 init / ctorArm 中调用一次
te.arm(1, 1);                      // ctr=1, interval=1：周期 1 tick
te.disarm();                       // 返回调用前是否 armed
```

- `ctor` 绑定 ticker、固定事件 `&'static E` 和目标任务；第二次 `ctor` 会 panic。
- `arm(ctr, interval)` 要求 `ctr != 0` 且当前未 armed；`interval == 0` 为单次，`interval > 0` 为周期。
- `disarm` 只清零 `ctr` / `interval` 并返回此前是否 armed；实际摘链在下一次 `tick` 中完成。
- `tick` 在到期时向目标 AO `post` 一个 `EvtRef::fromStatic(evt)`；单次事件到期后自动摘链，周期事件重新装载 `interval`。
- `SST_TimeEvt` 必须作为独立 `'static` 对象存在，不能放进 HSM 的 `Ctx`，也不能作为 `SST_TaskHandler` 的字段：任务运行时 handler 会在 RTC 期间被移出再放回，链表节点会悬空。AO 包装（如 blinky 的 `BlinkyTimeEvt`）只持有对它的 `&'static` 引用。

## 发布订阅与事件延迟

发布订阅使用 `SST_PubSub<E, P, SIGS>`，应用持有静态实例；参与同一条 bus 的 AO 必须使用同一个事件类型 `E`，且 `E: SST_Evt`。

```rust
static PUBSUB: SST_PubSub<AppEvt, MyKernel, 4> = SST_PubSub::new();

PUBSUB.subscribe(&AO, 1);
PUBSUB.unsubscribe(&AO, 1);
PUBSUB.publish(POOL.alloc(AppEvt::PING));
```

- 信号范围是 `0..SIGS`，`SIGS > 0`；信号 `0` 也是普通有效信号，对齐 C 的 `sig < maxPubSig`。
- 订阅/取消订阅前任务须已 `start`（`prio != 0`）；发布信号须小于 `SIGS`。
- 订阅者按优先级从高到低接收；发布时对每个订阅者克隆 `EvtRef` 句柄，并把发布者持有的句柄一起释放；池化事件在最后一个订阅队列释放后回收，零订阅则立即回收。
- 当前实现不实现 C 的 SRP 调度锁（`SST_SCHED_LOCK`）；临界区统一走 `SST_Kernel::enterCritical`。

事件延迟由任务侧接口驱动，底层使用独立的 `SST_EQueue`：

```rust
let accepted = AO.defer(&DEFER_Q, &e); // 入延迟队列；满时 false
let accepted = AO.recall(&DEFER_Q);    // 取回并 LIFO 投递到任务队列；空时 false
let n = AO.flushDeferred(&DEFER_Q, 4); // 丢弃最多 4 个延迟事件并回收
```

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
    fn setPrio(slot: &'static dyn SST_Slot, prio: Prio) where Self: Sized;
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

- **临界区就是 `enterCritical`**：任务队列入队、事件池 `alloc` / 回收、时间事件与发布订阅状态都通过它保护。能否在 ISR 中 `post` / `alloc`，由所选 Kernel 的实现决定：MCU 可关 IRQ；本仓库 host `StdPort` 使用线程 `Mutex`，不是 ISR 安全的。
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
- [ ] BSP 的周期 tick 连接到对应 `SST_Ticker::tick`
- [ ] 不会在持锁期间调用用户 `dispatch`、事件 `drop` 或其它可重入回调
- [ ] 临界区实现是否符合目标平台要求（host Mutex、MCU 关 IRQ、RTOS 临界区等）

## 配置

Rust 版用 const generic 和固定类型代替 C 的 `sst_config.h` 宏配置：

| 配置点 | Rust 形态 | 当前行为 |
|---|---|---|
| 优先级数量 | `MAX_PRIO` | 固定为 8；合法优先级 `1..=MAX_PRIO`，一个优先级只能注册一个 AO |
| AO 队列容量 | `SST_Task<H, P, Q>` | 实际容量 `Q + 1`（front + Q ring） |
| 延迟/独立队列容量 | `SST_EQueue<E, P, N>` | 实际容量 `N + 1`（front + N ring） |
| 事件池容量 | `SST_EvtPool<E, P, N>` | 单池固定 `N` 槽 |
| 事件池类型 | `SST_EvtPool<E, P, N>` | 一个池只承载一种 `E`；无 `poolId` / 多级池 |
| 发布订阅信号数 | `SST_PubSub<E, P, SIGS>` | 合法信号 `0..SIGS`，`SIGS > 0` |
| 计数器宽度 | Rust 字段类型 | 队列/时间计数为 `u16`，池引用计数为 `u8`；`clone` 超过 255 会 panic |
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
6. 在 BSP 的周期 tick 中调用对应 `SST_Ticker::tick`；`SST_Bsp::init` 在 `main` 中调用一次。

## 示例

`examples/blinky` 是宿主侧最小示例，由 `rs_hsm_`（本地 dev-dependency）提供 HSM：

- `Blinky` = `Option<Hsm<BlinkyCtx>>` + `BlinkyCtx` + `BlinkyTimeEvt`；两个 AO `AO_Blinky1` / `AO_Blinky2`。
- 超时使用静态 `SST_TimeEvt`，`BlinkyTimeEvt` 持有 `&'static` 引用；`PING_SIG` 使用 `SST_EvtPool`。
- `BlinkyCtx` 只放状态图数据；HSM 在 `SST_TaskHandler::init` 中通过 `Hsm::init(&mut self.ctx)` 创建。
- `rs_hsm_` 仅通过本地路径作为 `[dev-dependencies]` 提供示例 HSM；`rs_sst` 库本体不依赖它。
- `StdPort` 提供宿主线程模型，`StdBsp` 启动 SysTick 线程并驱动 `Blinky_ticker_.tick()`。

```sh
cargo run --example blinky
```

## 测试

```sh
cargo test
cargo check --example blinky
```

`cargo test` 覆盖事件/池引用计数与水位、队列容量与水位、延迟事件、时间事件、发布订阅、任务注册与内核生命周期顺序、以及契约 panic 用例。测试模块在 `#[cfg(test)]` 中使用 `std`；库本体保持 `no_std`。C `sm_sst` 测试与 Rust 测试的逐项对照见 `docs/parity.md`。

## 设计与限制

- 核心无动态内存、无 `alloc`、无第三方运行时依赖；所有队列、事件池、时间事件和发布订阅表都由应用提供静态存储。
- `EvtRef` 是句柄语义：`Clone` / 队列投递 / 发布订阅 / 延迟事件都只操作句柄，不复制事件载荷 `E`。池化事件最后一个句柄释放时，`E` 在原地析构，不搬移到栈上。
- 固定 `MAX_PRIO = 8`；一个优先级只能有一个 AO；没有可配置的 `SST_MAX_TASK` 宏。
- 事件池是类型化单池，不提供 C 的多级 `poolId` 池；`SST_EvtPool` 满时 panic。
- 不提供 `DBC_fault_handler`、ISR `*FromISR` / `SST_Woken` 和 SRP 调度锁；这些差异及未来决策见 `docs/parity.md`。
- `SST_TimeEvt` 要求 `'static` 生命周期；不要放进 HSM 的 `Ctx` 或 `SST_TaskHandler` 字段。
- `dispatch` 只接收 `&E`，不持有当前事件的 `EvtRef`；不能对正在派发的那只事件句柄再次 `post` / `publish`，需要广播时使用 `alloc` + `publish`。
- 不要持有 `SST_Kernel::CritGuard` 时对池化 `EvtRef` 执行 `Clone` 或 `Drop`；框架在临界区外完成这些操作。
- `StdPort` 是宿主验证端口：使用线程 `Mutex` 与 `Condvar`，实际调度时机由宿主线程调度器决定，不等同于 MCU/RTOS 优先级抢占语义。

## 许可

WTFPL v2。参见 [LICENSE](./LICENSE)。
