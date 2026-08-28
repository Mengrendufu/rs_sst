//============================================================================
// Copyright (C) 2026 Sunny Matato
//============================================================================
use core::cell::UnsafeCell;
use core::marker::PhantomData;
use core::ptr;
use core::sync::atomic::{AtomicBool, AtomicPtr, Ordering};

use crate::evt::EvtRef;
use crate::pubsub::SST_Inbox;
use crate::sst::{
    Locked, SST_Kernel, SST_Task, SST_TaskHandler, withCritical,
};

/// C `timeEvt_head`: one list per event type / kernel. BSP tick
/// calls `tick`; that is C `SST_TimeEvt_tick`.
pub struct SST_Ticker<E, P>
where
    E: Send + Sync + 'static,
    P: SST_Kernel,
{
    head: AtomicPtr<SST_TimeEvt<E, P>>,
    _e: PhantomData<E>,
}

/// Static time event (C `SST_TimeEvt`). Posts `EvtRef::fromStatic`;
/// not a pool slot. `ctor` bakes the signal (the `'static E`) and
/// destination AO. `SST_TimeEvt_tick` is `SST_Ticker::tick`.
///
/// Keep this object as a sibling `'static`, not a field of
/// `SST_TaskHandler` (RTC moves `H`) and not inside the HSM `Ctx`.
/// The AO wrapper holds `&'static Self` beside `SM_Hsm<Ctx>` — see
/// blinky `BlinkyTimeEvt`.
pub struct SST_TimeEvt<E, P>
where
    E: Send + Sync + 'static,
    P: SST_Kernel,
{
    evt: UnsafeCell<Option<&'static E>>,
    task: UnsafeCell<Option<&'static dyn SST_Inbox<E>>>,
    timing: Locked<Timing, P>,
    next: AtomicPtr<SST_TimeEvt<E, P>>,
    linked: AtomicBool,
}

struct Timing {
    ctr: u16,
    interval: u16,
}

// SAFETY: `evt` / `task` / `next` are written once in `ctor` before
// `tick` from other threads. `timing` only mutates under `CritGuard`.
unsafe impl<E, P> Sync for SST_TimeEvt<E, P>
where
    E: Send + Sync + 'static,
    P: SST_Kernel,
{
}

impl<E, P> SST_Ticker<E, P>
where
    E: Send + Sync + 'static,
    P: SST_Kernel,
{
    pub const fn new() -> Self {
        Self {
            head: AtomicPtr::new(ptr::null_mut()),
            _e: PhantomData,
        }
    }

    /// C `SST_TimeEvt_tick`. Post is outside the Critical Section.
    pub fn tick(&'static self) {
        let mut p = self.head.load(Ordering::Acquire);
        while !p.is_null() {
            let te = unsafe { &*p };
            let fire = withCritical::<P, _>(|cs| {
                let t = te.timing.borrowMut(cs);
                if t.ctr == 0 {
                    false
                } else if t.ctr == 1 {
                    t.ctr = t.interval;
                    true
                } else {
                    t.ctr -= 1;
                    false
                }
            });
            if fire {
                let evt = unsafe { (*te.evt.get()).expect("ctor") };
                let task = unsafe { (*te.task.get()).expect("ctor") };
                task.postTo(EvtRef::fromStatic(evt));
            }
            p = te.next.load(Ordering::Acquire);
        }
    }
}

impl<E, P> SST_TimeEvt<E, P>
where
    E: Send + Sync + 'static,
    P: SST_Kernel,
{
    pub const fn new() -> Self {
        Self {
            evt: UnsafeCell::new(None),
            task: UnsafeCell::new(None),
            timing: Locked::new(Timing {
                ctr: 0,
                interval: 0,
            }),
            next: AtomicPtr::new(ptr::null_mut()),
            linked: AtomicBool::new(false),
        }
    }

    /// C `SST_TimeEvt_ctor`: bind static signal + AO, insert on ticker.
    /// Call once, from the AO wrapper (`init` / `ctorArm`), not from
    /// HSM handlers.
    pub fn ctor<H, const Q: usize>(
        &'static self,
        ticker: &'static SST_Ticker<E, P>,
        evt: &'static E,
        task: &'static SST_Task<H, P, Q>,
    ) where
        H: SST_TaskHandler<Evt = E>,
    {
        if self.linked.swap(true, Ordering::AcqRel) {
            panic!("time evt already constructed");
        }
        unsafe {
            *self.evt.get() = Some(evt);
            *self.task.get() = Some(task);
        }
        let old = ticker.head.load(Ordering::Relaxed);
        self.next.store(old, Ordering::Relaxed);
        ticker.head.store(
            self as *const SST_TimeEvt<E, P> as *mut SST_TimeEvt<E, P>,
            Ordering::Release,
        );
    }

    pub fn arm(&self, ctr: u16, interval: u16) {
        assert!(self.linked.load(Ordering::Acquire), "time evt before ctor");
        withCritical::<P, _>(|cs| {
            let t = self.timing.borrowMut(cs);
            t.ctr = ctr;
            t.interval = interval;
        });
    }

    pub fn disarm(&self) -> bool {
        assert!(self.linked.load(Ordering::Acquire), "time evt before ctor");
        withCritical::<P, _>(|cs| {
            let t = self.timing.borrowMut(cs);
            let armed = t.ctr != 0;
            t.ctr = 0;
            t.interval = 0;
            armed
        })
    }
}
