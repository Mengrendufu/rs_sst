//============================================================================
// Copyright (C) 2026 Sunny Matato
//============================================================================
//! no_std AO scheduler (`SST_Kernel` / `SST_Scheduler` / `SST_Bsp`).
#![no_std]
#![allow(non_camel_case_types, non_snake_case)]

pub mod evt;
mod sst;

pub use evt::EvtRef;
pub use sst::{
    MAX_PRIO, Prio, SST_Bsp, SST_Kernel, SST_Scheduler, SST_Slot, SST_Task,
    SST_TaskHandler, withCritical,
};

#[cfg(test)]
mod tests {
    extern crate std;

    use super::*;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
    use std::vec::Vec;

    #[derive(Clone, Copy, PartialEq, Eq, Debug)]
    enum TestSig {
        A,
    }

    static EVT_A: TestSig = TestSig::A;

    struct TestPort;

    std::thread_local! {
        static PEND: AtomicU32 = const { AtomicU32::new(0) };
        static TAKE: AtomicU32 = const { AtomicU32::new(0) };
    }

    struct TestCritGuard {
        _priv: (),
    }

    fn leak<T>(v: T) -> &'static mut T {
        std::boxed::Box::leak(std::boxed::Box::new(v))
    }

    impl TestPort {
        fn runHighest() -> bool {
            let sched = Self::scheduler();
            let ready = sched.readySet();
            if ready == 0 {
                return false;
            }
            let p = (32 - ready.leading_zeros()) as Prio;
            let slot = sched.slot(p).expect("ready bit with empty slot");
            slot.activate();
            true
        }
    }

    impl SST_Kernel for TestPort {
        type CritGuard = TestCritGuard;

        fn enterCritical() -> TestCritGuard {
            TestCritGuard { _priv: () }
        }

        fn pend(_prio: Prio, _cs: &TestCritGuard) {
            PEND.with(|v| {
                v.fetch_add(1, Ordering::SeqCst);
            });
        }

        fn take(_prio: Prio, cs: TestCritGuard) -> TestCritGuard {
            TAKE.with(|v| {
                v.fetch_add(1, Ordering::SeqCst);
            });
            cs
        }

        fn idle() {}

        fn setPrio(_slot: &'static dyn SST_Slot, _prio: Prio) {}

        fn start() {}

        fn scheduler() -> &'static SST_Scheduler<Self> {
            std::thread_local! {
                static S: std::cell::Cell<
                    Option<&'static SST_Scheduler<TestPort>>,
                > = const { std::cell::Cell::new(None) };
            }
            S.with(|c| {
                if let Some(s) = c.get() {
                    s
                } else {
                    let s: &'static SST_Scheduler<TestPort> =
                        leak(SST_Scheduler::new());
                    c.set(Some(s));
                    s
                }
            })
        }

        fn run() -> ! {
            Self::start();
            loop {
                if !Self::runHighest() {
                    Self::idle();
                }
            }
        }
    }

    struct RecLog {
        log: Mutex<Vec<TestSig>>,
        inited: AtomicBool,
    }

    impl RecLog {
        fn new() -> Self {
            Self {
                log: Mutex::new(Vec::new()),
                inited: AtomicBool::new(false),
            }
        }

        fn snapshot(&self) -> Vec<TestSig> {
            self.log.lock().expect("log").clone()
        }

        fn isEmpty(&self) -> bool {
            self.log.lock().expect("log").is_empty()
        }
    }

    struct RecHandler {
        rec: &'static RecLog,
    }

    impl SST_TaskHandler for RecHandler {
        type Evt = TestSig;

        fn init(&mut self, ie: Option<&TestSig>) {
            self.rec.inited.store(ie.is_some(), Ordering::SeqCst);
        }

        fn dispatch(&mut self, e: &TestSig) {
            self.rec.log.lock().expect("log").push(*e);
        }
    }

    fn recAo() -> (&'static RecLog, &'static SST_Task<RecHandler, TestPort, 4>)
    {
        let rec = leak(RecLog::new());
        let task = leak(SST_Task::<_, TestPort, 4>::new(RecHandler { rec }));
        (rec, task)
    }

    struct NestLog {
        log: Mutex<Vec<&'static str>>,
    }

    impl NestLog {
        fn snapshot(&self) -> Vec<&'static str> {
            self.log.lock().expect("log").clone()
        }
    }

    struct NestHandler {
        high: &'static SST_Task<RecHandler, TestPort, 4>,
        log: &'static NestLog,
    }

    impl SST_TaskHandler for NestHandler {
        type Evt = TestSig;

        fn init(&mut self, _ie: Option<&TestSig>) {}

        fn dispatch(&mut self, _e: &TestSig) {
            self.log.log.lock().expect("log").push("low");
            TestPort::scheduler().post(self.high, EvtRef::fromStatic(&EVT_A));
            self.log.log.lock().expect("log").push("low-after");
        }
    }

    fn pendCount() -> u32 {
        PEND.with(|v| v.load(Ordering::SeqCst))
    }

    fn takeCount() -> u32 {
        TAKE.with(|v| v.load(Ordering::SeqCst))
    }

    fn resetPort() {
        PEND.with(|v| v.store(0, Ordering::SeqCst));
        TAKE.with(|v| v.store(0, Ordering::SeqCst));
    }

    #[test]
    fn bspInitAndOnStart() {
        struct OkBsp;
        impl SST_Bsp for OkBsp {
            fn init() {}
            fn onStart() {}
        }
        OkBsp::init();
        OkBsp::onStart();
    }

    #[test]
    fn postPendsDoesNotDispatch() {
        resetPort();
        let sched = TestPort::scheduler();
        let (rec, task) = recAo();

        sched.start(task, 2, Some(&EVT_A));
        assert!(rec.inited.load(Ordering::SeqCst));

        sched.post(task, EvtRef::fromStatic(&EVT_A));
        assert_eq!(pendCount(), 1);
        assert_eq!(takeCount(), 0);
        assert!(rec.isEmpty());

        sched.activate(task);
        assert_eq!(takeCount(), 0);
        assert_eq!(rec.snapshot(), [TestSig::A]);
    }

    #[test]
    fn waitOnPostedDoesNotTake() {
        resetPort();
        let sched = TestPort::scheduler();
        let (rec, task) = recAo();
        sched.start(task, 1, None);
        sched.post(task, EvtRef::fromStatic(&EVT_A));
        sched.wait(task);
        assert_eq!(takeCount(), 0);
        assert_eq!(pendCount(), 1);
        assert!(rec.isEmpty());
    }

    #[test]
    fn qvActivateHighestFirst() {
        resetPort();
        let sched = TestPort::scheduler();
        let (lowRec, low) = recAo();
        let (highRec, high) = recAo();

        sched.start(low, 1, None);
        sched.start(high, 3, None);
        sched.post(low, EvtRef::fromStatic(&EVT_A));
        sched.post(high, EvtRef::fromStatic(&EVT_A));
        assert_eq!(pendCount(), 2);
        assert!(lowRec.isEmpty());
        assert!(highRec.isEmpty());

        assert!(TestPort::runHighest());
        assert_eq!(highRec.snapshot(), [TestSig::A]);
        assert!(lowRec.isEmpty());
        assert!(TestPort::runHighest());
        assert_eq!(lowRec.snapshot(), [TestSig::A]);
        assert!(!TestPort::runHighest());
    }

    #[test]
    fn postFromDispatchDoesNotTakePeer() {
        resetPort();
        let sched = TestPort::scheduler();
        let (highRec, high) = recAo();
        let nestLog = leak(NestLog {
            log: Mutex::new(Vec::new()),
        });
        let low = leak(SST_Task::<_, TestPort, 4>::new(NestHandler {
            high,
            log: nestLog,
        }));

        sched.start(high, 3, None);
        sched.start(low, 1, None);
        sched.post(low, EvtRef::fromStatic(&EVT_A));
        sched.activate(low);
        assert_eq!(nestLog.snapshot(), ["low", "low-after"]);
        assert!(highRec.isEmpty());
        assert_eq!(pendCount(), 2);
        sched.activate(high);
        assert_eq!(highRec.snapshot(), [TestSig::A]);
    }

    #[test]
    #[should_panic(expected = "priority already taken")]
    fn duplicatePrioRejected() {
        let sched = TestPort::scheduler();
        let (_aRec, a) = recAo();
        let (_bRec, b) = recAo();
        sched.start(a, 1, None);
        sched.start(b, 1, None);
    }

    #[test]
    #[should_panic(expected = "post before start")]
    fn postBeforeStartRejected() {
        let (_rec, task) = recAo();
        TestPort::scheduler().post(task, EvtRef::fromStatic(&EVT_A));
    }
}
