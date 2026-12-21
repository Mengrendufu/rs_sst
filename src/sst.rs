//============================================================================
// Copyright (C) 2026 Sunny Matato
//============================================================================
use core::cell::UnsafeCell;
use core::marker::PhantomData;
use core::mem::MaybeUninit;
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

/// Shared FIFO/LIFO ring for task queues and deferred queues.
/// Capacity is `N + 1` events: one front cell plus an N-entry ring,
/// matching C `SST_EQueue` (`qLen + 1`).
struct SST_Queue<E, const N: usize>
where
    E: Send + Sync + 'static,
{
    front: Option<EvtRef<E>>,
    ring: [Option<EvtRef<E>>; N],
    head: usize,
    tail: usize,
    nFree: u16,
    nMin: u16,
}

impl<E, const N: usize> SST_Queue<E, N>
where
    E: Send + Sync + 'static,
{
    const fn new() -> Self {
        const {
            assert!(N > 0 && N < u16::MAX as usize);
        }
        Self {
            front: None,
            ring: [const { None }; N],
            head: 0,
            tail: 0,
            nFree: (N + 1) as u16,
            nMin: (N + 1) as u16,
        }
    }

    fn isEmpty(&self) -> bool {
        self.front.is_none()
    }

    fn getUse(&self) -> u16 {
        (N as u16 + 1) - self.nFree
    }

    fn getFree(&self) -> u16 {
        self.nFree
    }

    fn getMin(&self) -> u16 {
        self.nMin
    }

    fn notePush(&mut self) {
        self.nFree -= 1;
        if self.nMin > self.nFree {
            self.nMin = self.nFree;
        }
    }

    fn enFIFO(&mut self, e: EvtRef<E>) -> Result<(), EvtRef<E>> {
        if self.nFree == 0 {
            return Err(e);
        }
        self.notePush();
        if self.front.is_none() {
            self.front = Some(e);
            return Ok(());
        }
        self.ring[self.head] = Some(e);
        self.head = if self.head == 0 { N - 1 } else { self.head - 1 };
        Ok(())
    }

    fn enLIFO(&mut self, e: EvtRef<E>) -> Result<(), EvtRef<E>> {
        if self.nFree == 0 {
            return Err(e);
        }
        self.notePush();
        let Some(old) = self.front.replace(e) else {
            return Ok(());
        };
        self.tail = if self.tail == N - 1 { 0 } else { self.tail + 1 };
        self.ring[self.tail] = Some(old);
        Ok(())
    }

    fn pop(&mut self) -> Option<EvtRef<E>> {
        let e = self.front.take()?;
        self.nFree += 1;
        if self.nFree <= N as u16 {
            let next = self.ring[self.tail].take().expect("ring event");
            self.tail = if self.tail == 0 { N - 1 } else { self.tail - 1 };
            self.front = Some(next);
        }
        Some(e)
    }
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
    queue: SST_Queue<E, Q>,
    /// `SST_TaskHandler` instance. `None` = RTC still owns it.
    /// Not a queue lock — `takeEvt` may `qPush` while this is `None`.
    task: Option<H>,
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
                queue: SST_Queue::new(),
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
        self.critCtx.borrowMut(cs).queue.isEmpty()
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
        let first = ctx.queue.isEmpty();
        ctx.queue.enFIFO(e)?;
        Ok(first)
    }

    /// LIFO variant: insert at the front of the queue. Caller holds
    /// the Critical Section. `Ok(true)` = was empty.
    fn takeEvtLIFO(
        &self,
        cs: &P::CritGuard,
        e: EvtRef<H::Evt>,
    ) -> Result<bool, EvtRef<H::Evt>> {
        let ctx = self.critCtx.borrowMut(cs);
        let first = ctx.queue.isEmpty();
        ctx.queue.enLIFO(e)?;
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
        let e = ctx.queue.pop()?;
        let emptied = ctx.queue.isEmpty();
        let task = ctx.task.take().expect("task");
        Some((e, task, emptied))
    }

    pub fn getQueueUse(&self) -> u16 {
        withCritical::<P, _>(|cs| self.critCtx.borrowMut(cs).queue.getUse())
    }

    pub fn getQueueFree(&self) -> u16 {
        withCritical::<P, _>(|cs| self.critCtx.borrowMut(cs).queue.getFree())
    }

    pub fn getQueueMin(&self) -> u16 {
        withCritical::<P, _>(|cs| self.critCtx.borrowMut(cs).queue.getMin())
    }

    /// Defer an event into a separate queue. Clones the handle; returns
    /// `false` if the deferred queue is full (C `SST_Task_defer`).
    pub fn defer<const N: usize>(
        &'static self,
        eq: &'static SST_EQueue<H::Evt, P, N>,
        e: &EvtRef<H::Evt>,
    ) -> bool {
        let _ = self;
        eq.enFIFO(e)
    }

    /// Recall one deferred event to the front of this task's queue.
    /// Returns `false` if the deferred queue is empty.
    pub fn recall<const N: usize>(
        &'static self,
        eq: &'static SST_EQueue<H::Evt, P, N>,
    ) -> bool {
        let Some(e) = eq.get() else {
            return false;
        };
        P::scheduler().postLIFO(self, e);
        true
    }

    /// Drop up to `num` deferred events and recycle them.
    pub fn flushDeferred<const N: usize>(
        &'static self,
        eq: &'static SST_EQueue<H::Evt, P, N>,
        num: u16,
    ) -> u16 {
        let _ = self;
        let mut n = 0u16;
        while n < num {
            let Some(e) = eq.get() else {
                break;
            };
            drop(e);
            n += 1;
        }
        n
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
    fn queueUse(&self) -> u16;
    fn queueFree(&self) -> u16;
    fn queueMin(&self) -> u16;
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

    fn queueUse(&self) -> u16 {
        self.getQueueUse()
    }

    fn queueFree(&self) -> u16 {
        self.getQueueFree()
    }

    fn queueMin(&self) -> u16 {
        self.getQueueMin()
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
        self.enqueue(task, e, false);
    }

    /// LIFO variant of [`SST_Scheduler::post`].
    pub fn postLIFO<H, const Q: usize>(
        &'static self,
        task: &'static SST_Task<H, P, Q>,
        e: EvtRef<H::Evt>,
    ) where
        H: SST_TaskHandler,
    {
        self.enqueue(task, e, true);
    }

    fn enqueue<H, const Q: usize>(
        &'static self,
        task: &'static SST_Task<H, P, Q>,
        e: EvtRef<H::Evt>,
        lifo: bool,
    ) where
        H: SST_TaskHandler,
    {
        let prio = task.prio();
        assert!(prio != 0, "post before start");
        let rejected = withCritical::<P, _>(|cs| {
            match if lifo {
                task.takeEvtLIFO(cs, e)
            } else {
                task.takeEvt(cs, e)
            } {
                Err(e) => Some(e),
                Ok(first) => {
                    if first {
                        self.readySet
                            .fetch_or(1u32 << (prio - 1), Ordering::Release);
                        P::pend(prio, cs);
                    }
                    None
                }
            }
        });
        if let Some(rejected) = rejected {
            // Outside the Critical Section: pooled Drop recycles via
            // enterCritical.
            drop(rejected);
            panic!("AO queue overflow");
        }
    }

    /// Unregister an AO started at `prio` (C `SST_Task_unregister_`).
    /// Clears its slot and priority so the priority can be reused.
    pub fn unregister<H, const Q: usize>(
        &'static self,
        task: &'static SST_Task<H, P, Q>,
    ) where
        H: SST_TaskHandler,
    {
        let prio = task.prio();
        assert!(prio != 0, "task not started");
        let i = (prio as usize) - 1;
        let registered = withCritical::<P, _>(|cs| {
            let slots = self.slots.borrowMut(cs);
            let same = match slots[i] {
                Some(slot) => {
                    let slot_ptr = slot as *const dyn SST_Slot as *const ();
                    let task_ptr =
                        task as *const SST_Task<H, P, Q> as *const ();
                    slot_ptr == task_ptr
                }
                None => false,
            };
            if same {
                slots[i] = None;
                self.readySet.fetch_and(!(1u32 << i), Ordering::Release);
                task.setPrio(0);
            }
            same
        });
        assert!(registered, "task not registered");
    }

    fn registeredSlot(&'static self, prio: Prio) -> &'static dyn SST_Slot {
        assert!(
            prio > 0 && (prio as usize) <= MAX_PRIO,
            "priority out of range"
        );
        self.slot(prio).expect("task not registered")
    }

    /// Queue usage of the task registered at `prio` (C
    /// `SST_Task_getQueueUse`).
    pub fn getQueueUse(&'static self, prio: Prio) -> u16 {
        self.registeredSlot(prio).queueUse()
    }

    /// Queue free slots of the task registered at `prio`.
    pub fn getQueueFree(&'static self, prio: Prio) -> u16 {
        self.registeredSlot(prio).queueFree()
    }

    /// Queue minimum-free watermark of the task registered at `prio`.
    pub fn getQueueMin(&'static self, prio: Prio) -> u16 {
        self.registeredSlot(prio).queueMin()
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

/// Application-owned event queue for deferred events (C `SST_EQueue`).
/// Capacity is `N + 1` events: one front cell plus an N-entry ring.
pub struct SST_EQueue<E, P, const N: usize>
where
    E: Send + Sync + 'static,
    P: SST_Kernel,
{
    queue: Locked<SST_Queue<E, N>, P>,
}

impl<E, P, const N: usize> SST_EQueue<E, P, N>
where
    E: Send + Sync + 'static,
    P: SST_Kernel,
{
    pub const fn new() -> Self {
        Self {
            queue: Locked::new(SST_Queue::new()),
        }
    }

    /// Clone `e` into the back of the queue. Returns `false` when full.
    pub fn enFIFO(&'static self, e: &EvtRef<E>) -> bool {
        let copy = e.clone();
        let res =
            withCritical::<P, _>(|cs| self.queue.borrowMut(cs).enFIFO(copy));
        match res {
            Ok(()) => true,
            Err(copy) => {
                drop(copy);
                false
            }
        }
    }

    /// Clone `e` into the front of the queue. Returns `false` when full.
    pub fn enLIFO(&'static self, e: &EvtRef<E>) -> bool {
        let copy = e.clone();
        let res =
            withCritical::<P, _>(|cs| self.queue.borrowMut(cs).enLIFO(copy));
        match res {
            Ok(()) => true,
            Err(copy) => {
                drop(copy);
                false
            }
        }
    }

    /// Remove and return the front event, or `None` when empty.
    pub fn get(&'static self) -> Option<EvtRef<E>> {
        withCritical::<P, _>(|cs| self.queue.borrowMut(cs).pop())
    }

    pub fn isEmpty(&'static self) -> bool {
        withCritical::<P, _>(|cs| self.queue.borrowMut(cs).isEmpty())
    }

    pub fn getUse(&'static self) -> u16 {
        withCritical::<P, _>(|cs| self.queue.borrowMut(cs).getUse())
    }

    pub fn getFree(&'static self) -> u16 {
        withCritical::<P, _>(|cs| self.queue.borrowMut(cs).getFree())
    }

    pub fn getMin(&'static self) -> u16 {
        withCritical::<P, _>(|cs| self.queue.borrowMut(cs).getMin())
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

struct PoolCrit<const N: usize> {
    refCtr: [u8; N],
    /// A slot whose last handle is being dropped in place outside the
    /// Critical Section. It has `refCtr == 0` but is not free yet.
    dropping: [bool; N],
    nFree: u16,
    nMin: u16,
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
    crit: Locked<PoolCrit<N>, P>,
    slots: [UnsafeCell<MaybeUninit<E>>; N],
}

// SAFETY: `refCtr` / `dropping` / watermarks only mutate under
// `CritGuard`. Live `EvtRef`s share the slot; `E` is written at
// `refCtr == 0`, read only while `refCtr > 0`, and dropped outside
// the Critical Section while `dropping` is true.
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
            crit: Locked::new(PoolCrit {
                refCtr: [0u8; N],
                dropping: [false; N],
                nFree: N as u16,
                nMin: N as u16,
            }),
            slots: [const { UnsafeCell::new(MaybeUninit::uninit()) }; N],
        }
    }

    pub fn alloc(&'static self, evt: E) -> EvtRef<E> {
        let placed = withCritical::<P, _>(|cs| {
            let crit = self.crit.borrowMut(cs);
            for (i, n) in crit.refCtr.iter_mut().enumerate() {
                if *n == 0 && !crit.dropping[i] {
                    *n = 1;
                    crit.nFree -= 1;
                    if crit.nMin > crit.nFree {
                        crit.nMin = crit.nFree;
                    }
                    let cell = self.slots[i].get();
                    unsafe {
                        (*cell).write(evt);
                    }
                    return Ok(EvtRef::fromPooled(self, i as u16));
                }
            }
            Err(evt)
        });
        match placed {
            Ok(e) => e,
            Err(_) => panic!("event pool empty"),
        }
    }

    /// Number of live slots.
    pub fn getUse(&self) -> u16 {
        withCritical::<P, _>(|cs| N as u16 - self.crit.borrowMut(cs).nFree)
    }

    /// Number of free slots.
    pub fn getFree(&self) -> u16 {
        withCritical::<P, _>(|cs| self.crit.borrowMut(cs).nFree)
    }

    /// Sticky minimum number of free slots.
    pub fn getMin(&self) -> u16 {
        withCritical::<P, _>(|cs| self.crit.borrowMut(cs).nMin)
    }

    /// Exact slot size for this typed, single-size-class pool.
    pub fn getBlockSize(&self) -> usize {
        core::mem::size_of::<E>()
    }

    /// Single-size-class pool: the maximum block size equals the block
    /// size. Multi-size event pools are intentionally not part of
    /// `rs_sst` (see `docs/parity.md`).
    pub fn getMaxBlockSize(&self) -> usize {
        core::mem::size_of::<E>()
    }
}

impl<E, P, const N: usize> SST_EvtRecycle<E> for SST_EvtPool<E, P, N>
where
    E: Send + Sync + 'static,
    P: SST_Kernel,
{
    fn evt(&self, slot: u16) -> &E {
        let i = slot as usize;
        assert!(i < N, "slot out of range");
        // SAFETY: an `EvtRef` holds this slot, so `refCtr > 0` and the
        // value is initialized until that handle drops.
        unsafe { (*self.slots[i].get()).assume_init_ref() }
    }

    fn share(&self, slot: u16) {
        let i = slot as usize;
        let r = withCritical::<P, _>(|cs| {
            let crit = self.crit.borrowMut(cs);
            if i >= N || crit.dropping[i] || crit.refCtr[i] == 0 {
                return 0u8;
            }
            if crit.refCtr[i] == 255 {
                return 255u8;
            }
            crit.refCtr[i] += 1;
            1u8
        });
        match r {
            1 => {}
            0 => panic!("share of free slot"),
            _ => panic!("event refCtr overflow"),
        }
    }

    fn recycle(&self, slot: u16) {
        let i = slot as usize;
        let drop_now = withCritical::<P, _>(|cs| {
            let crit = self.crit.borrowMut(cs);
            if i >= N || crit.dropping[i] || crit.refCtr[i] == 0 {
                return Err(());
            }
            if crit.refCtr[i] > 1 {
                crit.refCtr[i] -= 1;
                return Ok(false);
            }
            crit.refCtr[i] = 0;
            crit.dropping[i] = true;
            Ok(true)
        });
        let drop_now = match drop_now {
            Err(()) => panic!("recycle of free slot"),
            Ok(v) => v,
        };
        if !drop_now {
            return;
        }
        // SAFETY: `refCtr == 0` and no `EvtRef` exists for this slot;
        // `dropping` keeps `alloc` from reusing it until the drop ends.
        // Dropping outside the Critical Section avoids re-entrant pool
        // operations in `E::drop`.
        unsafe {
            core::ptr::drop_in_place((*self.slots[i].get()).as_mut_ptr());
        }
        withCritical::<P, _>(|cs| {
            let crit = self.crit.borrowMut(cs);
            crit.dropping[i] = false;
            crit.nFree += 1;
        });
    }
}

/// Board / application lifecycle. The crate never calls these.
/// `init` is the app's `main`; `onStart` is wired by the kernel
/// impl inside `SST_Kernel::run`.
pub trait SST_Bsp {
    fn init();
    fn onStart();
}
