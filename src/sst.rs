//============================================================================
// Copyright (C) 2026 Sunny Matato
//============================================================================
use core::cell::UnsafeCell;
use core::marker::PhantomData;
use core::sync::atomic::{AtomicU8, AtomicU32, Ordering};

use crate::evt::EvtRef;

pub type Prio = u8;

/// Task behavior: `init` / `dispatch` for one AO.
/// The instance lives in `SST_TaskCritCtx::task`, not on the trait.
pub trait SST_TaskHandler: Send + 'static {
    type Evt: Sync + 'static;

    fn init(&mut self, ie: Option<&Self::Evt>);
    fn dispatch(&mut self, e: &Self::Evt);
}

/// One AO's shared mutable block. Needs `SST_Kernel::CritGuard`.
///
/// Queue and `task` share this cell because `takeEvt` `borrowMut`s
/// the whole block. Dispatch must hold `&mut H` outside the CS, so
/// `task` is taken out for the RTC window; the queue stays here
/// for posts.
struct SST_TaskCritCtx<E, H, const Q: usize>
where
    E: Sync + 'static,
{
    qBuf: [Option<EvtRef<E>>; Q],
    end: usize,
    head: usize,
    tail: usize,
    nUsed: usize,
    /// `SST_TaskHandler` instance. `None` = RTC still owns it.
    /// Not a queue lock — `takeEvt` may `qPush` while this is `None`.
    task: Option<H>,
}

impl<E, H, const Q: usize> SST_TaskCritCtx<E, H, Q>
where
    E: Sync + 'static,
{
    fn qPush(&mut self, e: EvtRef<E>) -> Result<(), EvtRef<E>> {
        if self.nUsed > self.end {
            return Err(e);
        }
        let head = self.head;
        self.qBuf[head] = Some(e);
        self.head = if head == 0 { self.end } else { head - 1 };
        self.nUsed += 1;
        Ok(())
    }

    fn qPop(&mut self) -> Option<EvtRef<E>> {
        if self.nUsed == 0 {
            return None;
        }
        let tail = self.tail;
        let e = self.qBuf[tail].take();
        self.tail = if tail == 0 { self.end } else { tail - 1 };
        self.nUsed -= 1;
        e
    }
}

/// AO: prio plus queue/`task`. No SIGNAL/WAIT, no ready-set.
pub struct SST_Task<H, P, const Q: usize>
where
    H: SST_TaskHandler,
    P: SST_Kernel,
{
    prio: AtomicU8,
    critCtx: Locked<SST_TaskCritCtx<H::Evt, H, Q>, P>,
}

impl<H, P, const Q: usize> SST_Task<H, P, Q>
where
    H: SST_TaskHandler,
    P: SST_Kernel,
{
    pub const fn new(task: H) -> Self {
        assert!(Q > 0);
        Self {
            prio: AtomicU8::new(0),
            critCtx: Locked::new(SST_TaskCritCtx {
                qBuf: [const { None }; Q],
                end: Q - 1,
                head: 0,
                tail: 0,
                nUsed: 0,
                task: Some(task),
            }),
        }
    }

    pub fn prio(&self) -> Prio {
        self.prio.load(Ordering::Acquire)
    }

    fn setPrio(&self, prio: Prio) {
        self.prio.store(prio, Ordering::Release);
    }

    fn isEmpty(&self, cs: &P::CritGuard) -> bool {
        self.critCtx.borrowMut(cs).nUsed == 0
    }

    /// Take an event into the queue. Caller holds CS. `Ok(true)` =
    /// was empty (SIGNAL is the scheduler's job).
    fn takeEvt(
        &self,
        cs: &P::CritGuard,
        e: EvtRef<H::Evt>,
    ) -> Result<bool, EvtRef<H::Evt>> {
        let ctx = self.critCtx.borrowMut(cs);
        let first = ctx.nUsed == 0;
        ctx.qPush(e)?;
        Ok(first)
    }

    /// Same CS: get the event pointer out of the ring, and take
    /// `task` out so `takeEvt`'s `borrowMut` cannot alias `&mut H`.
    /// Third value is queue-empty after pop (occupancy is scheduler).
    fn getEvt(&self, cs: &P::CritGuard) -> Option<(EvtRef<H::Evt>, H, bool)> {
        let ctx = self.critCtx.borrowMut(cs);
        let e = ctx.qPop()?;
        let emptied = ctx.nUsed == 0;
        let task = ctx.task.take().expect("task");
        Some((e, task, emptied))
    }

    /// Run RTC outside CS. Put `task` back when it ends.
    fn runRtc(&self, e: EvtRef<H::Evt>, mut task: H) {
        task.dispatch(e.asEvt());
        withCritical::<P, _>(|cs| {
            self.critCtx.borrowMut(cs).task = Some(task);
        });
    }

    /// Same take/put as dispatch: `init` also needs `&mut H` outside CS.
    fn initRtc(&self, ie: Option<&H::Evt>) {
        let mut task = withCritical::<P, _>(|cs| {
            self.critCtx.borrowMut(cs).task.take().expect("task")
        });
        task.init(ie);
        withCritical::<P, _>(|cs| {
            self.critCtx.borrowMut(cs).task = Some(task);
        });
    }
}

/// Highest legal priority / slot count.
pub const MAX_PRIO: usize = 8;

/// Type-erased AO in the scheduler table. `SST_Kernel::setPrio`
/// binds one of these to a CPU context.
pub trait SST_Slot: Sync {
    fn wait(&self);
    fn activate(&self);
}

impl<H, P, const Q: usize> SST_Slot for SST_Task<H, P, Q>
where
    H: SST_TaskHandler,
    P: SST_Kernel,
{
    fn wait(&self) {
        P::scheduler().wait(self)
    }

    fn activate(&self) {
        P::scheduler().activate(self)
    }
}

/// AO table and ready-set. Wake/block is `SST_Kernel::pend` / `take`.
pub struct SST_Scheduler<P>
where
    P: SST_Kernel,
{
    pub(crate) slots: Locked<[Option<&'static dyn SST_Slot>; MAX_PRIO], P>,
    pub(crate) readySet: AtomicU32,
}

impl<P> SST_Scheduler<P>
where
    P: SST_Kernel,
{
    pub const fn new() -> Self {
        const {
            assert!(MAX_PRIO > 0 && MAX_PRIO <= 32);
        }
        Self {
            slots: Locked::new([None; MAX_PRIO]),
            readySet: AtomicU32::new(0),
        }
    }

    /// Ready bitmask. QV `run` CLZ this, then `slot`.
    pub fn readySet(&self) -> u32 {
        self.readySet.load(Ordering::Acquire)
    }

    /// AO registered at `prio`, if any. QV looks this up after CLZ.
    pub fn slot(&'static self, prio: Prio) -> Option<&'static dyn SST_Slot> {
        if prio == 0 || (prio as usize) > MAX_PRIO {
            return None;
        }
        withCritical::<P, _>(|cs| {
            self.slots.borrowMut(cs)[(prio as usize) - 1]
        })
    }

    /// Register one AO (C `SST_Task_start`): occupy the slot, store
    /// prio, `SST_Kernel::setPrio`, then `initRtc`.
    pub fn start<H, const Q: usize>(
        &'static self,
        task: &'static SST_Task<H, P, Q>,
        prio: Prio,
        ie: Option<&H::Evt>,
    ) where
        H: SST_TaskHandler,
    {
        assert!(prio > 0 && (prio as usize) <= MAX_PRIO);
        let i = (prio as usize) - 1;
        withCritical::<P, _>(|cs| {
            let slots = self.slots.borrowMut(cs);
            assert!(slots[i].is_none(), "priority already taken");
            slots[i] = Some(task);
        });
        task.setPrio(prio);
        P::setPrio(task, prio);
        task.initRtc(ie);
    }

    /// `takeEvt` then SIGNAL. Occupancy is this scheduler; wake is
    /// `SST_Kernel::pend`.
    pub fn post<H, const Q: usize>(
        &'static self,
        task: &'static SST_Task<H, P, Q>,
        e: EvtRef<H::Evt>,
    ) where
        H: SST_TaskHandler,
    {
        let prio = task.prio();
        assert!(prio != 0, "post before start");
        let rejected = withCritical::<P, _>(|cs| match task.takeEvt(cs, e) {
            Err(e) => Some(e),
            Ok(first) => {
                if first {
                    self.readySet
                        .fetch_or(1u32 << (prio - 1), Ordering::Release);
                    P::pend(prio, cs);
                }
                None
            }
        });
        if let Some(rejected) = rejected {
            drop(rejected);
            panic!("AO queue overflow");
        }
    }

    /// Block until this AO has an event. Does not dispatch.
    /// Loops across `take` so a spurious wakeup cannot return empty.
    /// QV `take` does not block: do not `wait` on an empty QV queue.
    pub fn wait<H, const Q: usize>(&'static self, task: &SST_Task<H, P, Q>)
    where
        H: SST_TaskHandler,
    {
        let prio = task.prio();
        assert!(prio != 0, "wait before start");
        let mut cs = P::enterCritical();
        while task.isEmpty(&cs) {
            cs = P::take(prio, cs);
        }
    }

    /// One RTC on an already-runnable AO. Does not `take`.
    pub fn activate<H, const Q: usize>(
        &'static self,
        task: &SST_Task<H, P, Q>,
    ) where
        H: SST_TaskHandler,
    {
        let prio = task.prio();
        let cs = P::enterCritical();
        let Some((e, h, empty)) = task.getEvt(&cs) else {
            return;
        };
        if empty {
            self.readySet
                .fetch_and(!(1u32 << (prio - 1)), Ordering::Release);
        }
        drop(cs);
        task.runRtc(e, h);
    }
}

pub(crate) struct Locked<T, P>
where
    P: SST_Kernel,
{
    value: UnsafeCell<T>,
    _kernel: PhantomData<P>,
}

// SAFETY: exclusive access is the live `SST_Kernel::CritGuard` from
// `enterCritical`. This is the only `unsafe impl Sync` in the crate.
unsafe impl<T, P> Sync for Locked<T, P>
where
    T: Send,
    P: SST_Kernel,
{
}

impl<T, P> Locked<T, P>
where
    P: SST_Kernel,
{
    pub(crate) const fn new(value: T) -> Self {
        Self {
            value: UnsafeCell::new(value),
            _kernel: PhantomData,
        }
    }

    /// Take `&mut T` out of the critical section. Callers must not
    /// use `unsafe` on the returned value.
    pub(crate) fn borrowMut<'a>(
        &'a self,
        _cs: &'a P::CritGuard,
    ) -> &'a mut T {
        unsafe { &mut *self.value.get() }
    }
}

/// CPU / OS. Wake/block and thread/IRQ bind are this trait.
/// No default bodies.
pub trait SST_Kernel: 'static + Sync {
    /// Dropping the guard leaves the critical section. Must not
    /// be constructible outside `enterCritical`.
    type CritGuard;

    fn enterCritical() -> Self::CritGuard;
    /// SIGNAL: queue still under `cs`.
    fn pend(prio: Prio, cs: &Self::CritGuard);
    /// WAIT: atomically leave `cs`, block, return holding `cs` again.
    /// QV: return `cs` unchanged.
    fn take(prio: Prio, cs: Self::CritGuard) -> Self::CritGuard;
    fn idle();
    fn scheduler() -> &'static SST_Scheduler<Self>
    where
        Self: Sized;
    /// Bind this AO to a CPU context (host thread / MCU IRQ).
    /// QV: empty. Called from `SST_Scheduler::start` after the
    /// priority number is stored.
    fn setPrio(slot: &'static dyn SST_Slot, prio: Prio)
    where
        Self: Sized;
    /// Port start of multitasking (C `SST_start`). Global, once.
    /// Host is often empty. `run` calls this first.
    fn start()
    where
        Self: Sized;
    /// C `SST_Task_run`: `start`, then board `onStart`, then idle.
    /// The crate does not call `SST_Bsp`; the kernel impl does.
    fn run() -> !
    where
        Self: Sized;
}

pub fn withCritical<P, R>(f: impl FnOnce(&P::CritGuard) -> R) -> R
where
    P: SST_Kernel,
{
    let crit = P::enterCritical();
    f(&crit)
}

/// Board / application lifecycle. The crate never calls these.
/// `init` is the app's `main`; `onStart` is wired by the kernel
/// impl inside `SST_Kernel::run`.
pub trait SST_Bsp {
    fn init();
    fn onStart();
}
