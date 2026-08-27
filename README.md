# rs_sst

`no_std` 主动对象调度。先按 **QXK** 风格：`post` → `SST_Kernel::pend`，取事件
派发 → `SST_Kernel::take`。事件循环在 `SST_Kernel::run`，由所选内核实现。
QV 是兼容余量（`run` 里先 `start`，再 CLZ ready-set、`slot`、`activate`）。
不考虑 QK。

HSM 在应用里薄封装。事件池、时间事件不在这一版。

## 怎么接

实现一份 `SST_Kernel`（无默认方法体：临界区、`pend` / `take`、`setPrio`、
`start` / `run` / `idle`、`scheduler` 都要写），再实现 `SST_TaskHandler`，
放进 `SST_Task`。接线顺序与 blinky 一致：

```text
SST_Bsp::init
应用遍历 SST_Scheduler::start
    → 占槽、写下 prio
    → SST_Kernel::setPrio（主机起线程 / MCU 开 IRQ）
    → initRtc
SST_Kernel::run（C SST_Task_run；库不调 SST_Bsp，由 kernel 实现来接）
    → SST_Kernel::start（C SST_start：全局开多任务，host 常空）
    → SST_Bsp::onStart（开节拍；不得早于 Kernel::start）
    → idle（QXK）或 CLZ → slot → activate（QV）
    → post:  SST_Scheduler::post → 入队 → ready-set → SST_Kernel::pend
    → get:   SST_Scheduler::wait → SST_Kernel::take
             SST_Scheduler::activate → 出队 → dispatch
```

| 核 | `pend` | `take` | `setPrio` | `run` |
|---|---|---|---|---|
| QXK | 对任务内核句柄 pend | 在句柄上等到有货 | 起线程 | `start` → `onStart` → idle |
| QV | 可为空；ready-set 已由调度器打上 | 空操作 | 可空 | `start` 后循环：CLZ、`slot`、`activate` |

## 模块

| 模块 | 角色 |
|---|---|
| `evt` | `EvtRef<E>`（静态事件句柄） |
| `sst` | `SST_Kernel`、`SST_Bsp`、`SST_TaskHandler`、`SST_Task`、`SST_Slot`、`SST_Scheduler` |

## 契约

- **SST_Kernel** 全应用一份：临界区、`pend` / `take`、空转、
  `scheduler()` / `setPrio()` / `start()` / `run()`。没有默认方法体。
  `setPrio` 把一个 AO 绑到 CPU（主机线程 / MCU IRQ；QV 可空）。
  `start` 是 C `SST_start`（全局、一次，host 常空）。`run` 先调它，再板级
  `onStart`（测试口无板级时可省），再 idle 或 QV CLZ 循环。
  QV 读 `SST_Scheduler::readySet`，CLZ 后再 `slot` / `activate`。
  `withCritical::<P, _>` 是自由函数。
- **SST_Scheduler::start** 占槽、写下 prio、`SST_Kernel::setPrio`、
  `initRtc`。同一优先级第二次 `start` 会炸。
- **SST_Scheduler::post** 入队后空→非空：打 ready-set 再
  `SST_Kernel::pend`。未 `start` 即用会炸；溢出炸。
- **SST_Scheduler::wait** 队列空则 `SST_Kernel::take`，直到有货。循环以
  挡住伪唤醒。QV 的 `take` 不阻塞，空队列上不要 `wait`。不派发。
- **SST_Scheduler::activate** 假定已可跑：取一事件做 RTC。不等待。
- **SST_Task** 只持 prio、队列、`task`（`SST_TaskHandler`）。不调用
  `pend` / `take` / ready-set。
- **SST_Kernel::pend / take** 看见活着的 `CritGuard`。`take` 原子放下
  crit、阻塞、再拿回来。QV 的 `take` 原样把 guard 还回去。
- **SST_Bsp** `init` / `onStart`，无 `Result` 包装。库不调用；`init` 在
  `main`，`onStart` 在所选 `SST_Kernel::run` 里、紧跟 `Kernel::start`。
- **SST_TaskHandler::Evt** 就是这个 AO 的事件类型；核不擦类型。

## Verification

```sh
cargo test
cargo run --example blinky
```

## License

WTFPL v2. See `LICENSE`.
