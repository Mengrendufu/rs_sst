//============================================================================
// Copyright (C) 2026 Sunny Matato
//
// This program is free software. It comes without any warranty, to
// the extent permitted by applicable law. You can redistribute it
// and/or modify it under the terms of the Do What The Fuck You Want
// To Public License, Version 2, as published by Sam Hocevar.
// See http://www.wtfpl.net/ for more details.
//============================================================================
#![no_std]
#![allow(non_camel_case_types, non_snake_case, non_upper_case_globals)]

//============================================================================
#[cfg(test)]
extern crate std;

//============================================================================
use core::any::Any;

//============================================================================
// SST events -----------------------------------------------------------------

//============================================================================
pub type SST_Signal = u16;

//============================================================================
pub struct SST_Evt {
    sig: SST_Signal,
}

//============================================================================
impl SST_Evt {
    pub const fn new(sig: SST_Signal) -> Self {
        Self { sig }
    }

    pub const fn sig(&self) -> SST_Signal {
        self.sig
    }
}

//============================================================================
pub trait SST_EvtPayload: Any + Send + Sync {
    fn superEvt(&self) -> &SST_Evt;
    fn asAny(&self) -> &dyn Any;
}

//============================================================================
impl dyn SST_EvtPayload + '_ {
    pub fn sig(&self) -> SST_Signal {
        self.superEvt().sig()
    }

    pub fn downcastRef<Evt>(&self) -> Option<&Evt>
    where
        Evt: SST_EvtPayload,
    {
        self.asAny().downcast_ref::<Evt>()
    }
}

//============================================================================
pub trait SST_EvtPool: Sync {
    fn withEvent(&self, index: usize, visit: &mut dyn FnMut(&dyn SST_EvtPayload));
    fn recycle(&self, index: usize);
}

//============================================================================
enum EvtRefInner {
    staticEvt(&'static dyn SST_EvtPayload),
    pooledEvt {
        pool: &'static dyn SST_EvtPool,
        index: usize,
    },
}

//============================================================================
pub struct SST_EvtRef {
    inner: Option<EvtRefInner>,
}

//============================================================================
impl SST_EvtRef {
    pub fn withRef(&self, visit: impl FnOnce(&dyn SST_EvtPayload)) {
        match self.inner.as_ref().expect("SST event already recycled") {
            EvtRefInner::staticEvt(evt) => visit(*evt),
            EvtRefInner::pooledEvt { pool, index } => {
                let mut visit = Some(visit);
                pool.withEvent(*index, &mut |evt| {
                    let visit = visit.take().expect("SST event visitor called twice");
                    visit(evt);
                });
                assert!(visit.is_none(), "SST event pool did not provide event");
            }
        }
    }

    pub fn gc(mut self) {
        self.recycle();
    }

    fn recycle(&mut self) {
        if let Some(EvtRefInner::pooledEvt { pool, index }) = self.inner.take() {
            pool.recycle(index);
        }
    }
}

//============================================================================
impl Drop for SST_EvtRef {
    fn drop(&mut self) {
        self.recycle();
    }
}

//============================================================================
pub fn SST_evtStatic(evt: &'static dyn SST_EvtPayload) -> SST_EvtRef {
    SST_EvtRef {
        inner: Some(EvtRefInner::staticEvt(evt)),
    }
}

//============================================================================
pub fn SST_evtPooled(pool: &'static dyn SST_EvtPool, index: usize) -> SST_EvtRef {
    SST_EvtRef {
        inner: Some(EvtRefInner::pooledEvt { pool, index }),
    }
}

//============================================================================
pub fn SST_evtGc(evt: SST_EvtRef) {
    evt.gc();
}

//============================================================================
// SST tasks ------------------------------------------------------------------

//============================================================================
pub trait SST_Task {
    fn init(&mut self, _ie: Option<&dyn SST_EvtPayload>) {}

    fn dispatch(&mut self, e: &dyn SST_EvtPayload);
}

//============================================================================
pub trait SST_TaskRef: Clone {
    fn post(&self, e: SST_EvtRef);
}

//============================================================================
pub type SST_TaskPrio = u8;

//============================================================================
// SST lifecycle --------------------------------------------------------------

//============================================================================
pub fn SST_init<Error>(initHandler: impl FnOnce() -> Result<(), Error>) -> Result<(), Error> {
    initHandler()
}

//============================================================================
pub fn SST_start<Error>(startHandler: impl FnOnce() -> Result<(), Error>) -> Result<(), Error> {
    startHandler()
}

//============================================================================
pub fn SST_onStart<Error>(onStartHandler: impl FnOnce() -> Result<(), Error>) -> Result<(), Error> {
    onStartHandler()
}

//============================================================================
pub fn SST_run<Error>(
    run: impl FnOnce() -> Result<(), Error>,
    startHandler: impl FnOnce() -> Result<(), Error>,
    onStartHandler: impl FnOnce() -> Result<(), Error>,
) -> Result<(), Error> {
    SST_start(startHandler)?;
    SST_onStart(onStartHandler)?;
    run()
}

//============================================================================
pub fn SST_taskStart<Task, TaskRef, ThreadHandle, Error>(
    name: &'static str,
    prio: SST_TaskPrio,
    task: Task,
    queueLen: usize,
    initEvt: Option<&dyn SST_EvtPayload>,
    taskStartHandler: fn(
        &'static str,
        SST_TaskPrio,
        Task,
        usize,
        Option<&dyn SST_EvtPayload>,
    ) -> Result<(TaskRef, ThreadHandle), Error>,
) -> Result<(TaskRef, ThreadHandle), Error>
where
    Task: SST_Task,
    TaskRef: SST_TaskRef,
{
    assert!(prio > 0, "SST task priority must be non-zero");
    assert!(queueLen > 0, "SST task queue length must be non-zero");

    taskStartHandler(name, prio, task, queueLen, initEvt)
}

//============================================================================
// SST time events ------------------------------------------------------------

//============================================================================
pub trait SST_TimeEvtTick {
    fn tick(&mut self);
}

//============================================================================
pub struct SST_TimeEvt<TaskRef> {
    task: TaskRef,
    evt: &'static dyn SST_EvtPayload,
    ctr: u16,
    interval: u16,
}

//============================================================================
impl<TaskRef> SST_TimeEvt<TaskRef> {
    pub fn new<Evt>(task: TaskRef, evt: &'static Evt) -> Self
    where
        Evt: SST_EvtPayload,
    {
        Self {
            task,
            evt,
            ctr: 0,
            interval: 0,
        }
    }

    pub fn arm(&mut self, ctr: u16, interval: u16) {
        self.ctr = ctr;
        self.interval = interval;
    }

    pub fn disarm(&mut self) -> bool {
        let wasArmed = self.ctr != 0;

        self.ctr = 0;
        self.interval = 0;
        wasArmed
    }
}

//============================================================================
impl<TaskRef> SST_TimeEvtTick for SST_TimeEvt<TaskRef>
where
    TaskRef: SST_TaskRef,
{
    fn tick(&mut self) {
        if self.ctr == 0 {
            return;
        }

        if self.ctr == 1 {
            self.ctr = self.interval;
            self.task.post(SST_evtStatic(self.evt));
            return;
        }

        self.ctr -= 1;
    }
}

//============================================================================
// SST kernel -----------------------------------------------------------------

//============================================================================
pub struct SST<'a, const N: usize> {
    timeEvents: [Option<&'a mut dyn SST_TimeEvtTick>; N],
    nTimeEvents: usize,
}

//============================================================================
impl<'a, const N: usize> SST<'a, N> {
    pub fn new() -> Self {
        Self {
            timeEvents: core::array::from_fn(|_| None),
            nTimeEvents: 0,
        }
    }

    pub fn addTimeEvt<TimeEvt>(&mut self, timeEvt: &'a mut TimeEvt) -> bool
    where
        TimeEvt: SST_TimeEvtTick + 'a,
    {
        if self.nTimeEvents == N {
            return false;
        }

        self.timeEvents[self.nTimeEvents] = Some(timeEvt);
        self.nTimeEvents += 1;
        true
    }

    pub fn tick(&mut self) {
        for timeEvt in self.timeEvents.iter_mut().take(self.nTimeEvents) {
            if let Some(timeEvt) = timeEvt.as_deref_mut() {
                timeEvt.tick();
            }
        }
    }
}

//============================================================================
impl<'a, const N: usize> Default for SST<'a, N> {
    fn default() -> Self {
        Self::new()
    }
}

//============================================================================
#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        cell::RefCell,
        rc::Rc,
        sync::atomic::{AtomicBool, Ordering},
    };

    const testInitSig: SST_Signal = 1;
    const testTimeoutSig: SST_Signal = 2;

    struct TestEvt {
        superEvt: SST_Evt,
    }

    impl TestEvt {
        const fn new(sig: SST_Signal) -> Self {
            Self {
                superEvt: SST_Evt::new(sig),
            }
        }
    }

    impl SST_EvtPayload for TestEvt {
        fn superEvt(&self) -> &SST_Evt {
            &self.superEvt
        }

        fn asAny(&self) -> &dyn Any {
            self
        }
    }

    static testInitEvt: TestEvt = TestEvt::new(testInitSig);
    static testTimeoutEvt: TestEvt = TestEvt::new(testTimeoutSig);

    struct TestPool {
        evt: TestEvt,
        recycled: AtomicBool,
    }

    impl SST_EvtPool for TestPool {
        fn withEvent(&self, index: usize, visit: &mut dyn FnMut(&dyn SST_EvtPayload)) {
            assert_eq!(index, 7);
            visit(&self.evt);
        }

        fn recycle(&self, index: usize) {
            assert_eq!(index, 7);
            self.recycled.store(true, Ordering::SeqCst);
        }
    }

    #[test]
    fn pooledEventUsesPortPoolInterfaceForEventAndGc() {
        let pool = std::boxed::Box::leak(std::boxed::Box::new(TestPool {
            evt: TestEvt::new(testTimeoutSig),
            recycled: AtomicBool::new(false),
        }));
        let evt = SST_evtPooled(pool, 7);

        evt.withRef(|evt| assert_eq!(evt.sig(), testTimeoutSig));
        SST_evtGc(evt);
        assert!(pool.recycled.load(Ordering::SeqCst));
    }

    #[test]
    fn pooledEventRecyclesOnDrop() {
        let pool = std::boxed::Box::leak(std::boxed::Box::new(TestPool {
            evt: TestEvt::new(testTimeoutSig),
            recycled: AtomicBool::new(false),
        }));

        drop(SST_evtPooled(pool, 7));

        assert!(pool.recycled.load(Ordering::SeqCst));
    }

    #[derive(Clone)]
    struct RecordingTaskRef {
        posted: Rc<RefCell<std::vec::Vec<SST_Signal>>>,
    }

    impl SST_TaskRef for RecordingTaskRef {
        fn post(&self, e: SST_EvtRef) {
            e.withRef(|evt| self.posted.borrow_mut().push(evt.sig()));
            SST_evtGc(e);
        }
    }

    #[test]
    fn timeEventPostsStaticEventWhenCounterExpires() {
        let posted = Rc::new(RefCell::new(std::vec::Vec::new()));
        let task = RecordingTaskRef {
            posted: posted.clone(),
        };
        let mut timeEvt = SST_TimeEvt::new(task, &testTimeoutEvt);
        timeEvt.arm(2, 3);

        let mut sst = SST::<1>::new();
        assert!(sst.addTimeEvt(&mut timeEvt));

        sst.tick();
        assert!(posted.borrow().is_empty());

        sst.tick();
        assert_eq!(posted.borrow().as_slice(), &[testTimeoutSig]);
    }

    #[test]
    fn timeEventStorageRefusesOverflow() {
        let posted = Rc::new(RefCell::new(std::vec::Vec::new()));
        let task = RecordingTaskRef {
            posted: posted.clone(),
        };
        let mut timeEvt0 = SST_TimeEvt::new(task.clone(), &testTimeoutEvt);
        let mut timeEvt1 = SST_TimeEvt::new(task, &testTimeoutEvt);
        let mut sst = SST::<1>::new();

        assert!(sst.addTimeEvt(&mut timeEvt0));
        assert!(!sst.addTimeEvt(&mut timeEvt1));
    }

    struct InitTask {
        initialized: Rc<RefCell<bool>>,
    }

    impl SST_Task for InitTask {
        fn init(&mut self, ie: Option<&dyn SST_EvtPayload>) {
            assert_eq!(ie.map(|evt| evt.sig()), Some(testInitSig));
            *self.initialized.borrow_mut() = true;
        }

        fn dispatch(&mut self, _e: &dyn SST_EvtPayload) {}
    }

    #[derive(Clone)]
    struct InitTaskRef;

    impl SST_TaskRef for InitTaskRef {
        fn post(&self, _e: SST_EvtRef) {}
    }

    fn initTaskStartHandler(
        name: &'static str,
        prio: SST_TaskPrio,
        mut task: InitTask,
        queueLen: usize,
        initEvt: Option<&dyn SST_EvtPayload>,
    ) -> Result<(InitTaskRef, ()), &'static str> {
        assert_eq!(name, "init_task");
        assert_eq!(prio, 1);
        assert_eq!(queueLen, 4);

        task.init(initEvt);

        Ok((InitTaskRef, ()))
    }

    #[test]
    fn taskStartPassesInitEventToPortHandler() {
        let initialized = Rc::new(RefCell::new(false));
        let task = InitTask {
            initialized: initialized.clone(),
        };

        SST_taskStart(
            "init_task",
            1,
            task,
            4,
            Some(&testInitEvt),
            initTaskStartHandler,
        )
        .expect("SST_taskStart should delegate to handler");

        assert!(*initialized.borrow());
    }
}
