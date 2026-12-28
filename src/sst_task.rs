//============================================================================
// Copyright (C) 2026 Sunny Matato
//============================================================================
use core::sync::atomic::{AtomicU16, AtomicU32, Ordering};

use crate::sst_equeue::SST_EvtQueueCore;
use crate::sst_evt::EvtRef;
use crate::sst_kernel::{Locked, SST_Kernel, withCritical};

pub type Prio = u16;

pub(crate) const fn lowPrio(prio: Prio) -> u8 {
    (prio & 0xFF) as u8
}

pub trait SST_TaskHandler: Send + 'static {
    type Event: Send + Sync + 'static;

    fn init(&mut self, ie: Option<&Self::Event>);
    fn dispatch(&mut self, e: &Self::Event);
}
struct SST_TaskCtx<E, H, const Q: usize>
where
    E: Send + Sync + 'static,
{
    queue: SST_EvtQueueCore<E, Q>,
    task: Option<H>,
}

pub struct SST_Task<H, P, const Q: usize>
where
    H: SST_TaskHandler,
    P: SST_Kernel,
{
    prio: AtomicU16,
    ctx: Locked<SST_TaskCtx<H::Event, H, Q>, P>,
}

impl<H, P, const Q: usize> SST_Task<H, P, Q>
where
    H: SST_TaskHandler,
    P: SST_Kernel,
{
    pub const fn new(task: H) -> Self {
        assert!(Q > 0);
        Self {
            prio: AtomicU16::new(0),
            ctx: Locked::new(SST_TaskCtx {
                queue: SST_EvtQueueCore::new(),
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
        self.ctx.borrowMut(cs).queue.isEmpty()
    }

    fn getEvt(&self, cs: &P::CritGuard) -> Option<(EvtRef<H::Event>, H, bool)> {
        let ctx = self.ctx.borrowMut(cs);
        if ctx.task.is_none() {
            return None;
        }
        let e = ctx.queue.pop()?;
        let emptied = ctx.queue.isEmpty();
        let task = ctx.task.take().expect("task");
        Some((e, task, emptied))
    }

    fn enqueue(&'static self, e: EvtRef<H::Event>, lifo: bool) {
        let prio = self.prio();
        let p = lowPrio(prio);
        assert!(p != 0, "post before start");
        let rejected = withCritical::<P, _>(|cs| {
            let queued = {
                let ctx = self.ctx.borrowMut(cs);
                let first = ctx.queue.isEmpty();
                if lifo {
                    ctx.queue.enLIFO(e).map(|()| first)
                } else {
                    ctx.queue.enFIFO(e).map(|()| first)
                }
            };
            match queued {
                Err(e) => Some(e),
                Ok(first) => {
                    if first {
                        P::scheduler()
                            .readySet
                            .fetch_or(1u32 << (p - 1), Ordering::Release);
                        P::pend(prio, cs);
                    }
                    None
                }
            }
        });
        if let Some(rejected) = rejected {
            drop(rejected);
            panic!("AO queue overflow");
        }
    }

    pub fn post(&'static self, e: EvtRef<H::Event>) {
        self.enqueue(e, false);
    }

    pub fn postLIFO(&'static self, e: EvtRef<H::Event>) {
        self.enqueue(e, true);
    }
    pub fn getQueueUse(&self) -> u16 {
        withCritical::<P, _>(|cs| self.ctx.borrowMut(cs).queue.getUse())
    }

    pub fn getQueueFree(&self) -> u16 {
        withCritical::<P, _>(|cs| self.ctx.borrowMut(cs).queue.getFree())
    }

    pub fn getQueueMin(&self) -> u16 {
        withCritical::<P, _>(|cs| self.ctx.borrowMut(cs).queue.getMin())
    }

    fn putTask(&self, task: H) {
        withCritical::<P, _>(|cs| {
            self.ctx.borrowMut(cs).task = Some(task);
        });
    }

    fn runRtc(&self, e: EvtRef<H::Event>, task: H) {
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
        }
        drop(e);
    }

    fn initRtc(&self, ie: Option<&H::Event>) {
        let mut task = withCritical::<P, _>(|cs| self.ctx.borrowMut(cs).task.take()).expect("task");
        task.init(ie);
        self.putTask(task);
    }
}

pub trait SST_TaskImpl: Sync {
    type Event: Send + Sync + 'static;

    fn prio(&self) -> Prio;
    fn post(&'static self, e: EvtRef<Self::Event>);
    fn postLIFO(&'static self, e: EvtRef<Self::Event>);
    fn getQueueUse(&self) -> u16;
    fn getQueueFree(&self) -> u16;
    fn getQueueMin(&self) -> u16;
}

impl<H, P, const Q: usize> SST_TaskImpl for SST_Task<H, P, Q>
where
    H: SST_TaskHandler,
    P: SST_Kernel,
{
    type Event = H::Event;

    fn prio(&self) -> Prio {
        SST_Task::prio(self)
    }

    fn post(&'static self, e: EvtRef<Self::Event>) {
        SST_Task::post(self, e)
    }

    fn postLIFO(&'static self, e: EvtRef<Self::Event>) {
        SST_Task::postLIFO(self, e)
    }

    fn getQueueUse(&self) -> u16 {
        SST_Task::getQueueUse(self)
    }

    fn getQueueFree(&self) -> u16 {
        SST_Task::getQueueFree(self)
    }

    fn getQueueMin(&self) -> u16 {
        SST_Task::getQueueMin(self)
    }
}

pub const SST_TASK_MAX: usize = 8;

pub trait SST_SchedSlot: Sync {
    fn wait(&self);
    fn activate(&self);
    fn queueUse(&self) -> u16;
    fn queueFree(&self) -> u16;
    fn queueMin(&self) -> u16;
}

impl<H, P, const Q: usize> SST_SchedSlot for SST_Task<H, P, Q>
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

pub struct SST_Scheduler<P>
where
    P: SST_Kernel,
{
    pub(crate) slots: Locked<[Option<&'static dyn SST_SchedSlot>; SST_TASK_MAX], P>,
    pub(crate) readySet: AtomicU32,
}

impl<P> SST_Scheduler<P>
where
    P: SST_Kernel,
{
    pub const fn new() -> Self {
        const {
            assert!(SST_TASK_MAX > 0 && SST_TASK_MAX <= 32);
        }
        Self {
            slots: Locked::new([None; SST_TASK_MAX]),
            readySet: AtomicU32::new(0),
        }
    }

    pub fn readySet(&self) -> u32 {
        self.readySet.load(Ordering::Acquire)
    }

    pub fn slot(&'static self, prio: Prio) -> Option<&'static dyn SST_SchedSlot> {
        let p = lowPrio(prio) as usize;
        if p == 0 || p > SST_TASK_MAX {
            return None;
        }
        withCritical::<P, _>(|cs| self.slots.borrowMut(cs)[p - 1])
    }

    pub fn start<H, const Q: usize>(
        &'static self,
        task: &'static SST_Task<H, P, Q>,
        prio: Prio,
        ie: Option<&H::Event>,
    ) where
        H: SST_TaskHandler,
    {
        let p = lowPrio(prio) as usize;
        assert!(p > 0 && p <= SST_TASK_MAX);
        let i = p - 1;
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

    pub fn unregister<H, const Q: usize>(&'static self, task: &'static SST_Task<H, P, Q>)
    where
        H: SST_TaskHandler,
    {
        let prio = task.prio();
        let p = lowPrio(prio) as usize;
        assert!(p != 0, "task not started");
        let i = p - 1;
        let registered = withCritical::<P, _>(|cs| {
            let slots = self.slots.borrowMut(cs);
            let same = match slots[i] {
                Some(slot) => {
                    let slot_ptr = slot as *const dyn SST_SchedSlot as *const ();
                    let task_ptr = task as *const SST_Task<H, P, Q> as *const ();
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

    fn registeredSlot(&'static self, prio: Prio) -> &'static dyn SST_SchedSlot {
        let p = lowPrio(prio) as usize;
        assert!(p > 0 && p <= SST_TASK_MAX, "priority out of range");
        self.slot(prio).expect("task not registered")
    }

    pub fn getQueueUse(&'static self, prio: Prio) -> u16 {
        self.registeredSlot(prio).queueUse()
    }

    pub fn getQueueFree(&'static self, prio: Prio) -> u16 {
        self.registeredSlot(prio).queueFree()
    }

    pub fn getQueueMin(&'static self, prio: Prio) -> u16 {
        self.registeredSlot(prio).queueMin()
    }

    pub fn wait<H, const Q: usize>(&'static self, task: &SST_Task<H, P, Q>)
    where
        H: SST_TaskHandler,
    {
        let prio = task.prio();
        assert!(lowPrio(prio) != 0, "wait before start");
        let mut cs = P::enterCritical();
        while task.isEmpty(&cs) {
            cs = P::take(prio, cs);
        }
    }

    pub fn activate<H, const Q: usize>(&'static self, task: &SST_Task<H, P, Q>)
    where
        H: SST_TaskHandler,
    {
        let prio = task.prio();
        let p = lowPrio(prio) as usize;
        let cs = P::enterCritical();
        let Some((e, h, empty)) = task.getEvt(&cs) else {
            if p != 0 && p <= SST_TASK_MAX && task.isEmpty(&cs) {
                self.readySet
                    .fetch_and(!(1u32 << (p - 1)), Ordering::Release);
            }
            return;
        };
        if empty && p != 0 && p <= SST_TASK_MAX {
            self.readySet
                .fetch_and(!(1u32 << (p - 1)), Ordering::Release);
        }
        drop(cs);
        task.runRtc(e, h);
    }
}
