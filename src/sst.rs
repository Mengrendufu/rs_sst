//============================================================================
// Copyright (C) 2026 Sunny Matato
//============================================================================
use core::cell::UnsafeCell;
use core::marker::PhantomData;
use core::mem::MaybeUninit;
use core::ptr::NonNull;
use core::sync::atomic::{AtomicU8, AtomicU32, Ordering};

use crate::evt::{EvtRef, SST_EvtRecycle};

pub type Prio = u8;

/// Task behavior: `init` / `dispatch` for one AO.
/// The instance lives in `SST_TaskCritCtx::task`, not on the trait.
pub trait SST_TaskHandler: Send + 'static {
    type Evt: Send + Sync + 'static;

    fn init(&mut self, ie: Option<&Self::Evt>);
    /// RTC: `&E` only. Cannot `post` / `publish` / `Clone` the event
    /// being dispatched — there is no `EvtRef` here. Broadcast is
    /// `alloc` then `publish`.
    fn dispatch(&mut self, e: &Self::Evt);
}

/// One AO's shared mutable block. Needs `SST_Kernel::CritGuard`.
///
/// Queue and `task` share this cell because `takeEvt` `borrowMut`s
/// the whole block. Dispatch must hold `&mut H` outside the Critical
/// Section, so `task` is taken out for the RTC window; the queue
/// stays here for posts.
struct SST_TaskCritCtx<E, H, const Q: usize>
where
    E: Send + Sync + 'static,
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
    E: Send + Sync + 'static,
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

    /// Take an event into the queue. Caller holds the Critical
    /// Section. `Ok(true)` = was empty (SIGNAL is the scheduler's
    /// job).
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

    /// Same Critical Section: get the event pointer out of the ring,
    /// and take `task` out so `takeEvt`'s `borrowMut` cannot alias
    /// `&mut H`.
    /// Third value is queue-empty after pop (occupancy is scheduler).
    fn getEvt(&self, cs: &P::CritGuard) -> Option<(EvtRef<H::Evt>, H, bool)> {
        let ctx = self.critCtx.borrowMut(cs);
        if ctx.task.is_none() {
            return None;
        }
        let e = ctx.qPop()?;
        let emptied = ctx.nUsed == 0;
        let task = ctx.task.take().expect("task");
        Some((e, task, emptied))
    }

    fn putTask(&self, task: H) {
        withCritical::<P, _>(|cs| {
            self.critCtx.borrowMut(cs).task = Some(task);
        });
    }

    /// Run RTC outside the Critical Section. Put `task` back even if
    /// `dispatch` panics, then drop `e` so a pooled recycle can enter
    /// the Critical Section. Never drop `EvtRef` while holding a
    /// `CritGuard`.
    fn runRtc(&self, e: EvtRef<H::Evt>, task: H) {
        struct PutBack<'a, H, P, const Q: usize>
        where
            H: SST_TaskHandler,
            P: SST_Kernel,
        {
            task: Option<H>,
            owner: &'a SST_Task<H, P, Q>,
        }
        impl<H, P, const Q: usize> Drop for PutBack<'_, H, P, Q>
        where
            H: SST_TaskHandler,
            P: SST_Kernel,
        {
            fn drop(&mut self) {
                if let Some(task) = self.task.take() {
                    self.owner.putTask(task);
                }
            }
        }
        {
            let mut put = PutBack {
                task: Some(task),
                owner: self,
            };
            put.task.as_mut().unwrap().dispatch(e.asEvt());
            // EvtRef stays here; see `SST_TaskHandler::dispatch`.
        }
        drop(e);
    }

    /// Same take/put as dispatch: `init` also needs `&mut H` outside
    /// the Critical Section.
    fn initRtc(&self, ie: Option<&H::Evt>) {
        let mut task =
            withCritical::<P, _>(|cs| self.critCtx.borrowMut(cs).task.take())
                .expect("task");
        task.init(ie);
        self.putTask(task);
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
    /// prio, `initRtc`, then `SST_Kernel::setPrio`. Bind after init
    /// so the host thread cannot `activate` while `task` is out.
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
        let occupied = withCritical::<P, _>(|cs| {
            let slots = self.slots.borrowMut(cs);
            if slots[i].is_some() {
                return true;
            }
            slots[i] = Some(task);
            false
        });
        if occupied {
            panic!("priority already taken");
        }
        task.setPrio(prio);
        task.initRtc(ie);
        P::setPrio(task, prio);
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
            // Outside the Critical Section: pooled Drop recycles via
            // enterCritical.
            drop(rejected);
            panic!("AO queue overflow");
        }
    }

    /// Block until this AO has an event. Does not dispatch.
    /// Loops across `take` so a spurious wakeup cannot return empty.
    /// QXK only. QV `run` does not `wait`: empty ready-set → `idle`
    /// once, then CLZ again.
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
            if prio != 0 && task.isEmpty(&cs) {
                self.readySet
                    .fetch_and(!(1u32 << (prio - 1)), Ordering::Release);
            }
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
// `enterCritical`. `EvtRef` has its own `Send`/`Sync` for pooled
// pointers.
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

    /// Take `&mut T` out of the Critical Section. Callers must not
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
    /// Dropping the guard leaves the Critical Section. Must not
    /// be constructible outside `enterCritical`.
    type CritGuard;

    /// The Critical Section for `pend` / `take` / `post` and future pool
    /// `alloc` / `put`. Each kernel implements what it means:
    /// MCU masks IRQs if it posts from ISR; host may use a
    /// thread mutex (not ISR-safe). Callers do not pick a
    /// second ISR API — they always enter here.
    fn enterCritical() -> Self::CritGuard;
    /// SIGNAL: queue still under the Critical Section.
    fn pend(prio: Prio, cs: &Self::CritGuard);
    /// WAIT: atomically leave the Critical Section, block, return
    /// holding it again.
    /// QV: unused (`run` idles on empty ready-set; do not `wait`).
    fn take(prio: Prio, cs: Self::CritGuard) -> Self::CritGuard;
    /// QXK: idle the `run` thread. QV: one pass when ready-set is
    /// empty (typically unmask IRQ / WFI), then `run` looks again.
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
    /// C `SST_Task_run`: `start`, board `onStart`, then the kernel
    /// loop. QXK: `idle` the `run` thread (AOs `wait`/`activate`).
    /// QV: CLZ ready-set → `slot` → `activate`; empty → `idle` once.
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

/// Slot `refCtr` under the Critical Section: 0 = free, else live
/// `EvtRef` count.
/// Event values live in per-slot cells so `alloc` never `&mut`s a
/// live event another handle is reading.
pub struct SST_EvtPool<E, P, const N: usize>
where
    E: Send + Sync + 'static,
    P: SST_Kernel,
{
    refCtr: Locked<[u8; N], P>,
    slots: [UnsafeCell<MaybeUninit<E>>; N],
}

// SAFETY: `refCtr` only mutates under `CritGuard`. Live `EvtRef`s share
// the slot; the count is the handle count. `E` is only written at 0.
unsafe impl<E, P, const N: usize> Sync for SST_EvtPool<E, P, N>
where
    E: Send + Sync + 'static,
    P: SST_Kernel,
{
}

impl<E, P, const N: usize> SST_EvtPool<E, P, N>
where
    E: Send + Sync + 'static,
    P: SST_Kernel,
{
    pub const fn new() -> Self {
        const {
            assert!(N > 0 && N <= u16::MAX as usize);
        }
        Self {
            refCtr: Locked::new([0u8; N]),
            slots: [const { UnsafeCell::new(MaybeUninit::uninit()) }; N],
        }
    }

    pub fn alloc(&'static self, evt: E) -> EvtRef<E> {
        let placed = withCritical::<P, _>(|cs| {
            let refs = self.refCtr.borrowMut(cs);
            for (i, n) in refs.iter_mut().enumerate() {
                if *n == 0 {
                    *n = 1;
                    let cell = self.slots[i].get();
                    unsafe {
                        (*cell).write(evt);
                        return Ok(EvtRef::fromPooled(
                            self,
                            i as u16,
                            NonNull::new_unchecked((*cell).as_mut_ptr()),
                        ));
                    }
                }
            }
            Err(evt)
        });
        match placed {
            Ok(e) => e,
            Err(_) => panic!("event pool empty"),
        }
    }
}

impl<E, P, const N: usize> SST_EvtRecycle for SST_EvtPool<E, P, N>
where
    E: Send + Sync + 'static,
    P: SST_Kernel,
{
    fn share(&self, slot: usize) {
        let r = withCritical::<P, _>(|cs| {
            let refs = self.refCtr.borrowMut(cs);
            if slot >= N || refs[slot] == 0 {
                return 0u8;
            }
            if refs[slot] == 255 {
                return 255;
            }
            refs[slot] += 1;
            1
        });
        match r {
            0 => panic!("share of free slot"),
            255 => panic!("event refCtr overflow"),
            _ => {}
        }
    }

    fn recycle(&self, slot: usize) {
        debug_assert!(slot < N);
        let taken = withCritical::<P, _>(|cs| {
            let refs = self.refCtr.borrowMut(cs);
            if slot >= N || refs[slot] == 0 {
                return None;
            }
            if refs[slot] > 1 {
                refs[slot] -= 1;
                return None;
            }
            refs[slot] = 0;
            Some(unsafe { (*self.slots[slot].get()).assume_init_read() })
        });
        drop(taken);
    }
}

/// Board / application lifecycle. The crate never calls these.
/// `init` is the app's `main`; `onStart` is wired by the kernel
/// impl inside `SST_Kernel::run`.
pub trait SST_Bsp {
    fn init();
    fn onStart();
}
