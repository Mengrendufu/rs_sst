//============================================================================
// Copyright (C) 2026 Sunny Matato
//============================================================================
#![no_std]
#![allow(non_camel_case_types, non_snake_case)]

mod sst_defer;
mod sst_equeue;
mod sst_evt;
mod sst_kernel;
mod sst_mpool;
mod sst_pubsub;
mod sst_task;
mod sst_time_evt;

pub use sst_equeue::SST_EvtQueue;
pub use sst_evt::{EvtRef, SST_EvtSig};
pub use sst_kernel::{SST_Bsp, SST_Kernel, withCritical};
pub use sst_mpool::{SST_MPool, SST_MPoolBroker};
pub use sst_pubsub::SST_PubSub;
pub use sst_task::{
    Prio, SST_SchedSlot, SST_Scheduler, SST_TASK_MAX, SST_Task, SST_TaskHandler, SST_TaskImpl,
};
pub use sst_time_evt::{SST_Ticker, SST_TimeEvt, SST_TimeNode, SST_TimeTick};

#[cfg(test)]
mod tests {
    extern crate std;

    use super::*;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
    use std::sync::{Condvar, Mutex, MutexGuard};
    use std::time::{Duration, Instant};
    use std::vec::Vec;

    #[derive(Clone, Copy, PartialEq, Eq, Debug)]
    enum TestSig {
        A,
        B,
        C,
        D,
        Zero,
    }

    static EVT_A: TestSig = TestSig::A;
    static EVT_B: TestSig = TestSig::B;
    static EVT_C: TestSig = TestSig::C;
    static EVT_D: TestSig = TestSig::D;
    static EVT_ZERO: TestSig = TestSig::Zero;

    const EVT_BLOCK: usize = 16;

    struct TestPort;

    std::thread_local! {
        static PEND: AtomicU32 = const { AtomicU32::new(0) };
        static TAKE: AtomicU32 = const { AtomicU32::new(0) };
        static SETPRIO: AtomicU32 = const { AtomicU32::new(0) };
        static IDLE: AtomicU32 = const { AtomicU32::new(0) };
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

        fn pumpUntilIdle() {
            loop {
                if !Self::runHighest() {
                    Self::idle();
                    return;
                }
            }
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

        fn idle() {
            IDLE.with(|v| {
                v.fetch_add(1, Ordering::SeqCst);
            });
        }

        fn setPrio(_slot: &'static dyn SST_SchedSlot, _prio: Prio) {
            SETPRIO.with(|v| {
                v.fetch_add(1, Ordering::SeqCst);
            });
        }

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
                    let s: &'static SST_Scheduler<TestPort> = leak(SST_Scheduler::new());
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
        type Event = TestSig;

        fn init(&mut self, ie: Option<&TestSig>) {
            self.rec.inited.store(ie.is_some(), Ordering::SeqCst);
        }

        fn dispatch(&mut self, e: &TestSig) {
            self.rec.log.lock().expect("log").push(*e);
        }
    }

    fn recAo() -> (&'static RecLog, &'static SST_Task<RecHandler, TestPort, 4>) {
        recAoWith::<4>()
    }

    fn recAoWith<const Q: usize>() -> (&'static RecLog, &'static SST_Task<RecHandler, TestPort, Q>)
    {
        let rec = leak(RecLog::new());
        let task = leak(SST_Task::<_, TestPort, Q>::new(RecHandler { rec }));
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
        type Event = TestSig;

        fn init(&mut self, _ie: Option<&TestSig>) {}

        fn dispatch(&mut self, _e: &TestSig) {
            self.log.log.lock().expect("log").push("low");
            self.high.post(EvtRef::fromStatic(&EVT_A));
            self.log.log.lock().expect("log").push("low-after");
        }
    }

    fn pendCount() -> u32 {
        PEND.with(|v| v.load(Ordering::SeqCst))
    }

    fn takeCount() -> u32 {
        TAKE.with(|v| v.load(Ordering::SeqCst))
    }

    fn idleCount() -> u32 {
        IDLE.with(|v| v.load(Ordering::SeqCst))
    }

    fn resetPort() {
        PEND.with(|v| v.store(0, Ordering::SeqCst));
        TAKE.with(|v| v.store(0, Ordering::SeqCst));
        SETPRIO.with(|v| v.store(0, Ordering::SeqCst));
        IDLE.with(|v| v.store(0, Ordering::SeqCst));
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

        task.post(EvtRef::fromStatic(&EVT_A));
        assert_eq!(pendCount(), 1);
        assert_eq!(takeCount(), 0);
        assert!(rec.isEmpty());

        sched.activate(task);
        assert_eq!(takeCount(), 0);
        assert_eq!(rec.snapshot(), [TestSig::A]);
    }

    #[test]
    fn priorityUsesLowByteAndPreservesHighBits() {
        resetPort();
        let sched = TestPort::scheduler();
        let (rec, task) = recAo();
        sched.start(task, 0x0102, None);
        assert_eq!(task.prio(), 0x0102);
        assert_eq!(sched.getQueueUse(2), 0);
        assert_eq!(sched.getQueueUse(0x0102), 0);
        task.post(EvtRef::fromStatic(&EVT_A));
        assert_eq!(sched.getQueueUse(2), 1);
        assert_eq!(sched.readySet(), 1u32 << 1);
        sched.activate(task);
        assert_eq!(rec.snapshot(), [TestSig::A]);
        sched.unregister(task);
        assert_eq!(task.prio(), 0);
    }

    #[test]
    fn waitOnPostedDoesNotTake() {
        resetPort();
        let sched = TestPort::scheduler();
        let (rec, task) = recAo();
        sched.start(task, 1, None);
        task.post(EvtRef::fromStatic(&EVT_A));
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
        low.post(EvtRef::fromStatic(&EVT_A));
        high.post(EvtRef::fromStatic(&EVT_A));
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
        low.post(EvtRef::fromStatic(&EVT_A));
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
        task.post(EvtRef::fromStatic(&EVT_A));
    }

    #[test]
    fn poolDropReusesSlot() {
        let pool = leak(SST_MPool::<TestPort, EVT_BLOCK, 1>::new());
        let e = pool.alloc(TestSig::A);
        drop(e);
        let e2 = pool.alloc(TestSig::A);
        assert_eq!(*e2.asEvt(), TestSig::A);
        drop(e2);
    }

    #[test]
    #[should_panic(expected = "event pool empty")]
    fn poolEmptyPanics() {
        let pool = leak(SST_MPool::<TestPort, EVT_BLOCK, 1>::new());
        let _e1 = pool.alloc(TestSig::A);
        let _e2 = pool.alloc(TestSig::A);
    }

    #[test]
    #[should_panic(expected = "event pool empty")]
    fn poolEmptyWhileTwoLivePanics() {
        let pool = leak(SST_MPool::<TestPort, EVT_BLOCK, 2>::new());
        let a = pool.alloc(TestSig::A);
        let b = pool.alloc(TestSig::A);
        assert_eq!(*a.asEvt(), TestSig::A);
        assert_eq!(*b.asEvt(), TestSig::A);
        let _ = pool.alloc(TestSig::A);
    }

    #[test]
    fn pooledPostActivateDispatches() {
        resetPort();
        let pool = leak(SST_MPool::<TestPort, EVT_BLOCK, 1>::new());
        let sched = TestPort::scheduler();
        let (rec, task) = recAo();
        sched.start(task, 1, None);
        task.post(pool.alloc(TestSig::A));
        sched.activate(task);
        assert_eq!(rec.snapshot(), [TestSig::A]);
        let e = pool.alloc(TestSig::A);
        drop(e);
    }

    #[test]
    fn initRtcBeforeKernelSetPrio() {
        resetPort();
        struct InitOrder {
            setPrioAtInit: &'static AtomicU32,
        }
        impl SST_TaskHandler for InitOrder {
            type Event = TestSig;
            fn init(&mut self, _ie: Option<&TestSig>) {
                self.setPrioAtInit
                    .store(SETPRIO.with(|v| v.load(Ordering::SeqCst)), Ordering::SeqCst);
            }
            fn dispatch(&mut self, _e: &TestSig) {}
        }
        let seen = leak(AtomicU32::new(u32::MAX));
        let task = leak(SST_Task::<_, TestPort, 4>::new(InitOrder {
            setPrioAtInit: seen,
        }));
        TestPort::scheduler().start(task, 1, None);
        assert_eq!(seen.load(Ordering::SeqCst), 0);
        assert_eq!(SETPRIO.with(|v| v.load(Ordering::SeqCst)), 1);
    }

    #[test]
    fn nestedActivateDuringRtcLeavesQueuedEvt() {
        resetPort();
        struct SelfAct {
            rec: &'static RecLog,
            me: &'static Mutex<Option<&'static SST_Task<SelfAct, TestPort, 4>>>,
        }
        impl SST_TaskHandler for SelfAct {
            type Event = TestSig;
            fn init(&mut self, _ie: Option<&TestSig>) {}
            fn dispatch(&mut self, e: &TestSig) {
                self.rec.log.lock().expect("log").push(*e);
                if let Some(me) = *self.me.lock().expect("me") {
                    me.post(EvtRef::fromStatic(&EVT_A));
                    TestPort::scheduler().activate(me);
                }
            }
        }
        let rec = leak(RecLog::new());
        let me = leak(Mutex::new(None));
        let task = leak(SST_Task::<_, TestPort, 4>::new(SelfAct { rec, me }));
        *me.lock().expect("me") = Some(task);
        let sched = TestPort::scheduler();
        sched.start(task, 1, None);
        task.post(EvtRef::fromStatic(&EVT_A));
        sched.activate(task);
        assert_eq!(rec.snapshot(), [TestSig::A]);
        sched.activate(task);
        assert_eq!(rec.snapshot(), [TestSig::A, TestSig::A]);
    }

    #[test]
    fn staleReadyBitClearedOnEmptyActivate() {
        resetPort();
        let sched = TestPort::scheduler();
        let (_rec, task) = recAo();
        sched.start(task, 1, None);
        sched.readySet.fetch_or(1, Ordering::Release);
        assert!(TestPort::runHighest());
        assert_eq!(sched.readySet(), 0);
    }

    #[test]
    fn dispatchPanicPutsHandlerBack() {
        resetPort();
        struct Boom {
            rec: &'static RecLog,
            boom: AtomicBool,
        }
        impl SST_TaskHandler for Boom {
            type Event = TestSig;
            fn init(&mut self, _ie: Option<&TestSig>) {}
            fn dispatch(&mut self, e: &TestSig) {
                if self.boom.swap(false, Ordering::SeqCst) {
                    panic!("dispatch boom");
                }
                self.rec.log.lock().expect("log").push(*e);
            }
        }
        let rec = leak(RecLog::new());
        let task = leak(SST_Task::<_, TestPort, 4>::new(Boom {
            rec,
            boom: AtomicBool::new(true),
        }));
        let sched = TestPort::scheduler();
        sched.start(task, 1, None);
        task.post(EvtRef::fromStatic(&EVT_A));
        task.post(EvtRef::fromStatic(&EVT_A));
        let first = catch_unwind(AssertUnwindSafe(|| sched.activate(task)));
        assert!(first.is_err());
        sched.activate(task);
        assert_eq!(rec.snapshot(), [TestSig::A]);
    }

    #[test]
    fn qvIdleWhenReadySetEmpty() {
        resetPort();
        let sched = TestPort::scheduler();
        let (rec, task) = recAo();
        sched.start(task, 6, None);
        assert_eq!(sched.readySet(), 0);
        TestPort::pumpUntilIdle();
        assert_eq!(idleCount(), 1);
        assert!(rec.isEmpty());
        assert_eq!(sched.readySet(), 0);
    }

    #[test]
    fn qvRunReadsReadySetActivatesThenIdle() {
        resetPort();
        let sched = TestPort::scheduler();
        let (lowRec, low) = recAo();
        let (highRec, high) = recAo();
        sched.start(low, 7, None);
        sched.start(high, 8, None);
        low.post(EvtRef::fromStatic(&EVT_A));
        high.post(EvtRef::fromStatic(&EVT_A));
        TestPort::pumpUntilIdle();
        assert_eq!(highRec.snapshot(), [TestSig::A]);
        assert_eq!(lowRec.snapshot(), [TestSig::A]);
        assert_eq!(idleCount(), 1);
        assert_eq!(sched.readySet(), 0);
        TestPort::pumpUntilIdle();
        assert_eq!(idleCount(), 2);
    }

    struct QxkState {
        crit: Mutex<()>,
        cvars: [Condvar; SST_TASK_MAX],
        sched: SST_Scheduler<QxkPort>,
        inTake: AtomicU32,
    }

    struct QxkPort;

    fn qxkState() -> &'static QxkState {
        static INIT: Mutex<Option<&'static QxkState>> = Mutex::new(None);
        let mut g = INIT.lock().expect("qxk init");
        if g.is_none() {
            *g = Some(leak(QxkState {
                crit: Mutex::new(()),
                cvars: [const { Condvar::new() }; SST_TASK_MAX],
                sched: SST_Scheduler::new(),
                inTake: AtomicU32::new(0),
            }));
        }
        g.unwrap()
    }

    impl SST_Kernel for QxkPort {
        type CritGuard = MutexGuard<'static, ()>;

        fn enterCritical() -> Self::CritGuard {
            qxkState().crit.lock().expect("qxk crit")
        }

        fn pend(prio: Prio, _cs: &Self::CritGuard) {
            qxkState().cvars[((prio & 0xFF) as usize) - 1].notify_one();
        }

        fn take(prio: Prio, cs: Self::CritGuard) -> Self::CritGuard {
            qxkState().inTake.fetch_add(1, Ordering::SeqCst);
            qxkState().cvars[((prio & 0xFF) as usize) - 1]
                .wait(cs)
                .expect("qxk cvar")
        }

        fn idle() {}

        fn scheduler() -> &'static SST_Scheduler<Self> {
            &qxkState().sched
        }

        fn setPrio(slot: &'static dyn SST_SchedSlot, _prio: Prio) {
            std::thread::spawn(move || {
                loop {
                    slot.wait();
                    slot.activate();
                }
            });
        }

        fn start() {}

        fn run() -> ! {
            Self::start();
            loop {
                Self::idle();
            }
        }
    }

    fn waitUntil(mut pred: impl FnMut() -> bool, what: &str) {
        let deadline = Instant::now() + Duration::from_secs(2);
        while !pred() {
            assert!(Instant::now() < deadline, "{what}");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn qxkWaitBlocksUntilPostThenActivate() {
        let rec = leak(RecLog::new());
        let task = leak(SST_Task::<_, QxkPort, 4>::new(RecHandler { rec }));
        let sched = QxkPort::scheduler();
        sched.start(task, 1, None);
        waitUntil(
            || qxkState().inTake.load(Ordering::SeqCst) >= 1,
            "QXK wait did not enter take",
        );
        assert!(rec.isEmpty());
        task.post(EvtRef::fromStatic(&EVT_A));
        waitUntil(
            || rec.snapshot() == [TestSig::A],
            "QXK activate did not dispatch",
        );
        waitUntil(
            || qxkState().inTake.load(Ordering::SeqCst) >= 2,
            "QXK did not block again after RTC",
        );
        task.post(EvtRef::fromStatic(&EVT_A));
        waitUntil(
            || rec.snapshot() == [TestSig::A, TestSig::A],
            "QXK second activate did not dispatch",
        );
        waitUntil(
            || qxkState().inTake.load(Ordering::SeqCst) >= 3,
            "QXK did not block after second RTC",
        );
    }

    impl SST_EvtSig for TestSig {
        fn sig(&self) -> u16 {
            match self {
                TestSig::A => 1,
                TestSig::B => 2,
                TestSig::C => 3,
                TestSig::D => 4,
                TestSig::Zero => 0,
            }
        }
    }

    #[test]
    fn clonePooledSharesSlotUntilLastDrop() {
        let pool = leak(SST_MPool::<TestPort, EVT_BLOCK, 1>::new());
        let a = pool.alloc(TestSig::A);
        let b = a.clone();
        assert_eq!(*a.asEvt(), TestSig::A);
        assert_eq!(*b.asEvt(), TestSig::A);
        drop(a);
        assert_eq!(*b.asEvt(), TestSig::A);
        drop(b);
        let c = pool.alloc(TestSig::A);
        assert_eq!(*c.asEvt(), TestSig::A);
        drop(c);
    }

    #[test]
    fn rawPoolSharesStorageAcrossEventTypes() {
        struct AltEvt {
            value: u32,
        }
        let pool = leak(SST_MPool::<TestPort, EVT_BLOCK, 2>::new());
        let a = pool.alloc(TestSig::A);
        let b = pool.alloc(AltEvt { value: 7 });
        assert_eq!(*a.asEvt(), TestSig::A);
        assert_eq!(b.asEvt().value, 7);
        assert_eq!(pool.getUse(), 2);
        drop(a);
        let c = pool.alloc(TestSig::B);
        assert_eq!(*c.asEvt(), TestSig::B);
        drop(b);
        drop(c);
        assert_eq!(pool.getUse(), 0);
    }

    #[test]
    fn sameEventTypeFromDifferentPoolsIsIndependent() {
        let p1 = leak(SST_MPool::<TestPort, EVT_BLOCK, 1>::new());
        let p2 = leak(SST_MPool::<TestPort, EVT_BLOCK, 1>::new());
        let a = p1.alloc(TestSig::A);
        let b = p2.alloc(TestSig::B);
        assert_eq!(*a.asEvt(), TestSig::A);
        assert_eq!(*b.asEvt(), TestSig::B);
        assert_eq!(p1.getUse(), 1);
        assert_eq!(p2.getUse(), 1);
        drop(a);
        assert_eq!(p1.getUse(), 0);
        assert_eq!(p2.getUse(), 1);
        drop(b);
        assert_eq!(p2.getUse(), 0);
    }

    #[test]
    #[should_panic]
    fn poolRejectsOversizedEvent() {
        let pool = leak(SST_MPool::<TestPort, EVT_BLOCK, 1>::new());
        let _ = pool.alloc([0u8; EVT_BLOCK + 1]);
    }

    #[test]
    #[should_panic]
    fn poolRejectsOverAlignedEvent() {
        #[repr(align(32))]
        struct OverAligned;
        let pool = leak(SST_MPool::<TestPort, 32, 1>::new());
        let _ = pool.alloc(OverAligned);
    }

    #[test]
    fn poolRecyclesValueInPlace() {
        struct DropEvt {
            drops: &'static AtomicU32,
            pool: &'static SST_MPool<TestPort, EVT_BLOCK, 1>,
        }

        impl Drop for DropEvt {
            fn drop(&mut self) {
                self.drops.fetch_add(1, Ordering::SeqCst);
                assert_eq!(self.pool.getUse(), 1);
            }
        }

        let drops: &'static AtomicU32 = leak(AtomicU32::new(0));
        let pool: &'static SST_MPool<TestPort, EVT_BLOCK, 1> = leak(SST_MPool::new());
        let e = pool.alloc(DropEvt { drops, pool });
        assert_eq!(pool.getUse(), 1);
        drop(e);
        assert_eq!(drops.load(Ordering::SeqCst), 1);
        assert_eq!(pool.getUse(), 0);
        assert_eq!(pool.getFree(), 1);

        let e2 = pool.alloc(DropEvt { drops, pool });
        drop(e2);
        assert_eq!(drops.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn poolSelectsSmallestFittingBlock() {
        let pools: &'static SST_MPoolBroker<TestPort, 2> = leak(SST_MPoolBroker::new());
        let small = leak(SST_MPool::<TestPort, 8, 2>::new());
        let large = leak(SST_MPool::<TestPort, 32, 2>::new());
        pools.register(small);
        pools.register(large);
        let tiny = pools.alloc([1u8; 4]);
        assert_eq!(small.getUse(), 1);
        assert_eq!(large.getUse(), 0);
        let big = pools.alloc([2u8; 24]);
        assert_eq!(small.getUse(), 1);
        assert_eq!(large.getUse(), 1);
        assert_eq!(*tiny.asEvt(), [1u8; 4]);
        assert_eq!(*big.asEvt(), [2u8; 24]);
        drop(tiny);
        drop(big);
        assert_eq!(small.getUse(), 0);
        assert_eq!(large.getUse(), 0);
    }

    #[test]
    #[should_panic(expected = "no event pool fits")]
    fn poolPanicsWhenNoBlockFits() {
        let pools: &'static SST_MPoolBroker<TestPort, 1> = leak(SST_MPoolBroker::new());
        let pool = leak(SST_MPool::<TestPort, 8, 1>::new());
        pools.register(pool);
        let _ = pools.alloc([0u8; 16]);
    }

    #[test]
    #[should_panic(expected = "event pools must be registered in increasing block size")]
    fn poolRejectsNonIncreasingRegistration() {
        let pools: &'static SST_MPoolBroker<TestPort, 2> = leak(SST_MPoolBroker::new());
        let first = leak(SST_MPool::<TestPort, 16, 1>::new());
        let second = leak(SST_MPool::<TestPort, 8, 1>::new());
        pools.register(first);
        pools.register(second);
    }

    #[test]
    fn poolPanicsOnExhaustedSelectedBlockWithoutOverflow() {
        let pools: &'static SST_MPoolBroker<TestPort, 2> = leak(SST_MPoolBroker::new());
        let small = leak(SST_MPool::<TestPort, 8, 1>::new());
        let large = leak(SST_MPool::<TestPort, 32, 1>::new());
        pools.register(small);
        pools.register(large);
        let held = pools.alloc([3u8; 4]);
        let res = catch_unwind(AssertUnwindSafe(|| {
            let _ = pools.alloc([4u8; 4]);
        }));
        let payload = res.expect_err("small pool exhaustion must panic");
        let msg = payload
            .downcast_ref::<&str>()
            .copied()
            .or_else(|| {
                payload
                    .downcast_ref::<std::string::String>()
                    .map(|s| s.as_str())
            })
            .unwrap_or("");
        assert!(msg.contains("event pool empty"));
        assert_eq!(small.getUse(), 1);
        assert_eq!(large.getUse(), 0);
        drop(held);
        assert_eq!(small.getUse(), 0);
    }

    #[test]
    fn newThenPublishDeliversAndReclaims() {
        resetPort();
        let pool = leak(SST_MPool::<TestPort, EVT_BLOCK, 1>::new());
        let pubsub = leak(SST_PubSub::<TestSig, TestPort, 4>::new());
        let sched = TestPort::scheduler();
        let (lowRec, low) = recAo();
        let (highRec, high) = recAo();
        sched.start(low, 4, None);
        sched.start(high, 5, None);
        pubsub.subscribe(low, 1);
        pubsub.subscribe(high, 1);
        pubsub.publish(pool.alloc(TestSig::A));
        assert!(lowRec.isEmpty());
        assert!(highRec.isEmpty());
        sched.activate(high);
        sched.activate(low);
        assert_eq!(highRec.snapshot(), [TestSig::A]);
        assert_eq!(lowRec.snapshot(), [TestSig::A]);
        let e2 = pool.alloc(TestSig::A);
        drop(e2);
    }

    #[test]
    fn publishNoSubscribersRecycles() {
        let pool = leak(SST_MPool::<TestPort, EVT_BLOCK, 1>::new());
        let pubsub = leak(SST_PubSub::<TestSig, TestPort, 4>::new());
        pubsub.publish(pool.alloc(TestSig::A));
        let e2 = pool.alloc(TestSig::A);
        drop(e2);
    }

    #[test]
    fn unsubscribeStopsDelivery() {
        resetPort();
        let pool = leak(SST_MPool::<TestPort, EVT_BLOCK, 1>::new());
        let pubsub = leak(SST_PubSub::<TestSig, TestPort, 4>::new());
        let sched = TestPort::scheduler();
        let (rec, task) = recAo();
        sched.start(task, 4, None);
        pubsub.subscribe(task, 1);
        pubsub.unsubscribe(task, 1);
        pubsub.publish(pool.alloc(TestSig::A));
        assert_eq!(sched.readySet(), 0);
        assert!(rec.isEmpty());
        let e2 = pool.alloc(TestSig::A);
        drop(e2);
    }

    #[test]
    fn timeEvtOneShotPostsAfterCtrTicks() {
        resetPort();
        let sched = TestPort::scheduler();
        let (rec, task) = recAo();
        sched.start(task, 1, None);
        let ticker = leak(SST_Ticker::<TestPort>::new());
        let te = leak(SST_TimeEvt::new());
        te.ctor(&EVT_A, task);
        te.arm(ticker, 2, 0);
        ticker.tick();
        assert!(rec.isEmpty());
        ticker.tick();
        sched.activate(task);
        assert_eq!(rec.snapshot(), [TestSig::A]);
        ticker.tick();
        ticker.tick();
        assert_eq!(rec.snapshot(), [TestSig::A]);
    }

    #[test]
    fn timeEvtPeriodicRearms() {
        resetPort();
        let sched = TestPort::scheduler();
        let (rec, task) = recAo();
        sched.start(task, 1, None);
        let ticker = leak(SST_Ticker::<TestPort>::new());
        let te = leak(SST_TimeEvt::new());
        te.ctor(&EVT_A, task);
        te.arm(ticker, 1, 1);
        ticker.tick();
        sched.activate(task);
        ticker.tick();
        sched.activate(task);
        assert_eq!(rec.snapshot(), [TestSig::A, TestSig::A]);
    }

    #[test]
    fn timeEvtDisarmSkipsPost() {
        resetPort();
        let sched = TestPort::scheduler();
        let (rec, task) = recAo();
        sched.start(task, 1, None);
        let ticker = leak(SST_Ticker::<TestPort>::new());
        let te = leak(SST_TimeEvt::new());
        te.ctor(&EVT_A, task);
        te.arm(ticker, 1, 0);
        assert!(te.disarm());
        ticker.tick();
        assert_eq!(sched.readySet(), 0);
        assert!(rec.isEmpty());
    }

    #[test]
    fn oneTickerServesDifferentEventTypes() {
        resetPort();
        struct OtherEvt(u32);
        struct OtherHandler {
            seen: &'static AtomicU32,
        }
        impl SST_TaskHandler for OtherHandler {
            type Event = OtherEvt;
            fn init(&mut self, _ie: Option<&OtherEvt>) {}
            fn dispatch(&mut self, e: &OtherEvt) {
                self.seen.store(e.0, Ordering::SeqCst);
            }
        }
        static OTHER_EVT: OtherEvt = OtherEvt(9);
        let sched = TestPort::scheduler();
        let (rec, taskA) = recAo();
        let seen = leak(AtomicU32::new(0));
        let taskB = leak(SST_Task::<_, TestPort, 2>::new(OtherHandler { seen }));
        sched.start(taskA, 1, None);
        sched.start(taskB, 2, None);
        let ticker = leak(SST_Ticker::<TestPort>::new());
        let teA = leak(SST_TimeEvt::<TestSig, TestPort>::new());
        let teB = leak(SST_TimeEvt::<OtherEvt, TestPort>::new());
        teA.ctor(&EVT_A, taskA);
        teB.ctor(&OTHER_EVT, taskB);
        teA.arm(ticker, 1, 0);
        teB.arm(ticker, 1, 0);
        ticker.tick();
        sched.activate(taskB);
        sched.activate(taskA);
        assert_eq!(seen.load(Ordering::SeqCst), 9);
        assert_eq!(rec.snapshot(), [TestSig::A]);
    }

    #[test]
    fn evtPoolWatermarksAndStickyMin() {
        let pool = leak(SST_MPool::<TestPort, EVT_BLOCK, 2>::new());
        assert_eq!(pool.getUse(), 0);
        assert_eq!(pool.getFree(), 2);
        assert_eq!(pool.getMin(), 2);
        assert_eq!(pool.getBlockSize(), EVT_BLOCK);
        assert_eq!(pool.getMaxBlockSize(), EVT_BLOCK);

        let a = pool.alloc(TestSig::A);
        assert_eq!(pool.getUse(), 1);
        assert_eq!(pool.getFree(), 1);
        assert_eq!(pool.getMin(), 1);

        let b = a.clone();
        assert_eq!(pool.getUse(), 1);
        assert_eq!(pool.getFree(), 1);
        drop(a);
        assert_eq!(pool.getUse(), 1);
        drop(b);
        assert_eq!(pool.getUse(), 0);
        assert_eq!(pool.getFree(), 2);
        assert_eq!(pool.getMin(), 1);
    }

    #[test]
    fn staticEventIsNeverRecycled() {
        let pool = leak(SST_MPool::<TestPort, EVT_BLOCK, 1>::new());
        let e = EvtRef::fromStatic(&EVT_A);
        assert_eq!(*e.asEvt(), TestSig::A);
        assert_eq!(pool.getUse(), 0);
        drop(e);
        assert_eq!(pool.getUse(), 0);
        assert_eq!(pool.getFree(), 1);
    }

    #[test]
    fn taskQueueCapacityWatermarksAndQueries() {
        resetPort();
        let sched = TestPort::scheduler();
        let (rec, task) = recAoWith::<2>();
        sched.start(task, 1, None);
        assert_eq!(sched.getQueueUse(1), 0);
        assert_eq!(sched.getQueueFree(1), 3);
        assert_eq!(sched.getQueueMin(1), 3);
        assert_eq!(task.getQueueUse(), 0);
        assert_eq!(task.getQueueFree(), 3);
        assert_eq!(task.getQueueMin(), 3);

        task.post(EvtRef::fromStatic(&EVT_B));
        assert_eq!(sched.getQueueUse(1), 1);
        assert_eq!(sched.getQueueFree(1), 2);
        assert_eq!(sched.getQueueMin(1), 2);
        sched.activate(task);
        assert_eq!(rec.snapshot(), [TestSig::B]);
        assert_eq!(sched.getQueueUse(1), 0);
        assert_eq!(sched.getQueueFree(1), 3);
        assert_eq!(sched.getQueueMin(1), 2);
    }

    #[test]
    fn postLIFODeliversFrontOfQueue() {
        resetPort();
        let sched = TestPort::scheduler();
        let (rec, task) = recAoWith::<2>();
        sched.start(task, 1, None);
        task.post(EvtRef::fromStatic(&EVT_B));
        task.post(EvtRef::fromStatic(&EVT_C));
        task.postLIFO(EvtRef::fromStatic(&EVT_D));
        assert_eq!(task.getQueueUse(), 3);
        sched.activate(task);
        sched.activate(task);
        sched.activate(task);
        assert_eq!(rec.snapshot(), [TestSig::D, TestSig::B, TestSig::C]);
    }

    #[test]
    fn postOverflowPanicsAndLeavesQueueIntact() {
        resetPort();
        let sched = TestPort::scheduler();
        let (rec, task) = recAoWith::<2>();
        sched.start(task, 1, None);
        task.post(EvtRef::fromStatic(&EVT_B));
        task.post(EvtRef::fromStatic(&EVT_C));
        task.post(EvtRef::fromStatic(&EVT_D));
        assert_eq!(task.getQueueUse(), 3);
        let e = catch_unwind(AssertUnwindSafe(|| {
            task.post(EvtRef::fromStatic(&EVT_A));
        }));
        assert!(e.is_err());
        assert_eq!(task.getQueueUse(), 3);
        let e = catch_unwind(AssertUnwindSafe(|| {
            task.postLIFO(EvtRef::fromStatic(&EVT_A));
        }));
        assert!(e.is_err());
        assert_eq!(task.getQueueUse(), 3);
        sched.activate(task);
        sched.activate(task);
        sched.activate(task);
        assert_eq!(rec.snapshot(), [TestSig::B, TestSig::C, TestSig::D]);
    }

    #[test]
    fn unregisterFreesPriorityAndClearsStarts() {
        resetPort();
        let sched = TestPort::scheduler();
        let (_recA, taskA) = recAoWith::<2>();
        sched.start(taskA, 2, None);
        assert_eq!(sched.getQueueUse(2), 0);
        sched.unregister(taskA);
        assert_eq!(taskA.prio(), 0);
        let e = catch_unwind(AssertUnwindSafe(|| {
            taskA.post(EvtRef::fromStatic(&EVT_A));
        }));
        assert!(e.is_err());
        let e = catch_unwind(AssertUnwindSafe(|| {
            sched.unregister(taskA);
        }));
        assert!(e.is_err());

        let (_recB, taskB) = recAoWith::<2>();
        sched.start(taskB, 2, None);
        assert_eq!(sched.getQueueUse(2), 0);
    }

    #[test]
    #[should_panic(expected = "priority out of range")]
    fn queueQueryRejectsPriorityZero() {
        TestPort::scheduler().getQueueUse(0);
    }

    #[test]
    #[should_panic(expected = "task not registered")]
    fn queueQueryRejectsUnregisteredPriority() {
        resetPort();
        let sched = TestPort::scheduler();
        sched.getQueueFree(7);
    }

    #[test]
    fn deferredQueueRecallOrderAndWrap() {
        resetPort();
        let sched = TestPort::scheduler();
        let (rec, task) = recAoWith::<4>();
        sched.start(task, 1, None);
        let q = leak(SST_EvtQueue::<TestSig, TestPort, 2>::new());
        let a = EvtRef::fromStatic(&EVT_A);
        let b = EvtRef::fromStatic(&EVT_B);
        let c = EvtRef::fromStatic(&EVT_C);
        let d = EvtRef::fromStatic(&EVT_D);
        assert!(task.defer(q, &a));
        assert!(task.defer(q, &b));
        assert!(task.defer(q, &c));
        assert!(!task.defer(q, &d));
        assert!(task.recall(q));
        assert!(task.recall(q));
        assert!(task.recall(q));
        assert!(!task.recall(q));
        assert_eq!(task.getQueueUse(), 3);
        sched.activate(task);
        sched.activate(task);
        sched.activate(task);
        assert_eq!(rec.snapshot(), [TestSig::C, TestSig::B, TestSig::A]);

        for _ in 0..3 {
            assert!(task.defer(q, &a));
            assert!(task.defer(q, &b));
            assert!(task.recall(q));
            assert!(task.defer(q, &c));
            assert!(task.recall(q));
            assert!(task.recall(q));
            sched.activate(task);
            sched.activate(task);
            sched.activate(task);
        }
        assert_eq!(
            rec.snapshot(),
            [
                TestSig::C,
                TestSig::B,
                TestSig::A,
                TestSig::C,
                TestSig::B,
                TestSig::A,
                TestSig::C,
                TestSig::B,
                TestSig::A,
                TestSig::C,
                TestSig::B,
                TestSig::A
            ]
        );
    }

    #[test]
    fn deferRecallTransfersReference() {
        resetPort();
        let sched = TestPort::scheduler();
        let (rec, task) = recAo();
        sched.start(task, 1, None);
        let q = leak(SST_EvtQueue::<TestSig, TestPort, 2>::new());
        let pool = leak(SST_MPool::<TestPort, EVT_BLOCK, 1>::new());
        let e = pool.alloc(TestSig::A);
        assert!(task.defer(q, &e));
        assert_eq!(task.getQueueUse(), 0);
        assert_eq!(pool.getUse(), 1);
        drop(e);
        assert_eq!(pool.getUse(), 1);

        assert!(task.recall(q));
        assert_eq!(task.getQueueUse(), 1);
        assert_eq!(pool.getUse(), 1);
        sched.activate(task);
        assert_eq!(rec.snapshot(), [TestSig::A]);
        assert_eq!(pool.getUse(), 0);
        assert!(!task.recall(q));
    }

    #[test]
    fn deferFullAndFlushDeferredRecycles() {
        resetPort();
        let sched = TestPort::scheduler();
        let (rec, task) = recAoWith::<4>();
        sched.start(task, 1, None);
        let q = leak(SST_EvtQueue::<TestSig, TestPort, 1>::new());
        let pool = leak(SST_MPool::<TestPort, EVT_BLOCK, 4>::new());
        let e1 = pool.alloc(TestSig::A);
        let e2 = pool.alloc(TestSig::B);
        let e3 = pool.alloc(TestSig::C);
        assert!(task.defer(q, &e1));
        assert!(task.defer(q, &e2));
        assert!(!task.defer(q, &e3));
        drop(e1);
        drop(e2);
        drop(e3);
        assert_eq!(pool.getUse(), 2);
        assert_eq!(task.flushDeferred(q, 5), 2);
        assert_eq!(pool.getUse(), 0);
        assert_eq!(task.flushDeferred(q, 5), 0);
        assert!(rec.isEmpty());
    }

    #[test]
    fn timeEvtPeriodicDisarmTickAndRearm() {
        resetPort();
        let sched = TestPort::scheduler();
        let (rec, task) = recAo();
        sched.start(task, 1, None);
        let ticker = leak(SST_Ticker::<TestPort>::new());
        let te = leak(SST_TimeEvt::new());
        te.ctor(&EVT_A, task);
        te.arm(ticker, 1, 2);
        ticker.tick();
        assert_eq!(task.getQueueUse(), 1);
        sched.activate(task);
        assert_eq!(rec.snapshot(), [TestSig::A]);

        ticker.tick();
        assert_eq!(task.getQueueUse(), 0);
        ticker.tick();
        assert_eq!(task.getQueueUse(), 1);
        sched.activate(task);
        assert_eq!(rec.snapshot(), [TestSig::A, TestSig::A]);

        assert!(te.disarm());
        ticker.tick();
        assert_eq!(task.getQueueUse(), 0);
        te.arm(ticker, 1, 0);
        ticker.tick();
        assert_eq!(task.getQueueUse(), 1);
        sched.activate(task);
        assert_eq!(rec.snapshot(), [TestSig::A, TestSig::A, TestSig::A]);
        assert!(!te.disarm());
    }

    #[test]
    fn timeEvtSignalZeroIsOrdinary() {
        resetPort();
        let sched = TestPort::scheduler();
        let (rec, task) = recAo();
        sched.start(task, 1, None);
        let ticker = leak(SST_Ticker::<TestPort>::new());
        let te = leak(SST_TimeEvt::new());
        te.ctor(&EVT_ZERO, task);
        te.arm(ticker, 1, 0);
        ticker.tick();
        sched.activate(task);
        assert_eq!(rec.snapshot(), [TestSig::Zero]);
    }

    #[test]
    #[should_panic(expected = "time evt arm ctr == 0")]
    fn timeEvtArmRejectsZeroCtr() {
        let ticker = leak(SST_Ticker::<TestPort>::new());
        let te = leak(SST_TimeEvt::<TestSig, TestPort>::new());
        te.arm(ticker, 0, 0);
    }

    #[test]
    #[should_panic(expected = "time evt before ctor")]
    fn timeEvtArmBeforeCtorPanics() {
        let ticker = leak(SST_Ticker::<TestPort>::new());
        let te = leak(SST_TimeEvt::<TestSig, TestPort>::new());
        te.arm(ticker, 1, 0);
    }

    #[test]
    #[should_panic(expected = "time evt already armed")]
    fn timeEvtArmTwicePanics() {
        resetPort();
        let sched = TestPort::scheduler();
        let (_rec, task) = recAo();
        sched.start(task, 1, None);
        let ticker = leak(SST_Ticker::<TestPort>::new());
        let te = leak(SST_TimeEvt::new());
        te.ctor(&EVT_A, task);
        te.arm(ticker, 1, 0);
        te.arm(ticker, 1, 0);
    }

    #[test]
    #[should_panic(expected = "time evt already constructed")]
    fn timeEvtCtorTwicePanics() {
        resetPort();
        let sched = TestPort::scheduler();
        let (_rec, task) = recAo();
        sched.start(task, 1, None);
        let te = leak(SST_TimeEvt::<TestSig, TestPort>::new());
        te.ctor(&EVT_A, task);
        te.ctor(&EVT_A, task);
    }

    #[test]
    #[should_panic(expected = "time evt before ctor")]
    fn timeEvtDisarmBeforeCtorPanics() {
        let te = leak(SST_TimeEvt::<TestSig, TestPort>::new());
        let _ = te.disarm();
    }

    #[test]
    fn pubsubSignalZeroIsOrdinary() {
        resetPort();
        let sched = TestPort::scheduler();
        let (rec, task) = recAo();
        sched.start(task, 1, None);
        let pubsub = leak(SST_PubSub::<TestSig, TestPort, 2>::new());
        pubsub.subscribe(task, 0);
        pubsub.publish(EvtRef::fromStatic(&EVT_ZERO));
        assert_eq!(task.getQueueUse(), 1);
        sched.activate(task);
        assert_eq!(rec.snapshot(), [TestSig::Zero]);
        pubsub.unsubscribe(task, 0);
    }

    #[test]
    fn pubsubDeliversHighestPriorityFirstAndHoldsPoolSlot() {
        resetPort();
        let sched = TestPort::scheduler();
        let pool = leak(SST_MPool::<TestPort, EVT_BLOCK, 1>::new());
        let pubsub = leak(SST_PubSub::<TestSig, TestPort, 4>::new());
        let (lowRec, low) = recAo();
        let (highRec, high) = recAo();
        sched.start(low, 4, None);
        sched.start(high, 5, None);
        pubsub.subscribe(low, 1);
        pubsub.subscribe(high, 1);
        pubsub.publish(pool.alloc(TestSig::A));
        assert_eq!(pool.getUse(), 1);

        assert!(TestPort::runHighest());
        assert_eq!(highRec.snapshot(), [TestSig::A]);
        assert!(lowRec.isEmpty());
        assert_eq!(pool.getUse(), 1);
        assert!(TestPort::runHighest());
        assert_eq!(lowRec.snapshot(), [TestSig::A]);
        assert_eq!(pool.getUse(), 0);
        assert!(!TestPort::runHighest());
    }

    #[test]
    fn pubsubDuplicateSubscribeAndUnsubscribeAreIdempotent() {
        resetPort();
        let sched = TestPort::scheduler();
        let pool = leak(SST_MPool::<TestPort, EVT_BLOCK, 1>::new());
        let pubsub = leak(SST_PubSub::<TestSig, TestPort, 4>::new());
        let (rec, task) = recAo();
        sched.start(task, 1, None);
        pubsub.subscribe(task, 1);
        pubsub.subscribe(task, 1);
        pubsub.publish(pool.alloc(TestSig::A));
        assert_eq!(task.getQueueUse(), 1);
        sched.activate(task);
        assert_eq!(rec.snapshot(), [TestSig::A]);
        assert_eq!(pool.getUse(), 0);

        pubsub.unsubscribe(task, 1);
        pubsub.unsubscribe(task, 1);
        pubsub.publish(pool.alloc(TestSig::A));
        assert_eq!(task.getQueueUse(), 0);
        assert_eq!(pool.getUse(), 0);
    }

    #[test]
    fn pubsubPublishWithNoSubscribersRecycles() {
        let pool = leak(SST_MPool::<TestPort, EVT_BLOCK, 1>::new());
        let pubsub = leak(SST_PubSub::<TestSig, TestPort, 4>::new());
        pubsub.publish(pool.alloc(TestSig::A));
        assert_eq!(pool.getUse(), 0);
        let e2 = pool.alloc(TestSig::A);
        drop(e2);
    }

    static LIFE_ORDER: Mutex<Vec<&'static str>> = Mutex::new(Vec::new());
    static LIFE_CRIT: Mutex<()> = Mutex::new(());

    struct LifeBsp;
    impl SST_Bsp for LifeBsp {
        fn init() {
            LIFE_ORDER.lock().expect("order").push("bspInit");
        }
        fn onStart() {
            LIFE_ORDER.lock().expect("order").push("bspOnStart");
        }
    }

    struct LifeHandler;
    impl SST_TaskHandler for LifeHandler {
        type Event = TestSig;
        fn init(&mut self, _ie: Option<&TestSig>) {
            LIFE_ORDER.lock().expect("order").push("taskInit");
        }
        fn dispatch(&mut self, _e: &TestSig) {}
    }

    struct LifePort;
    impl SST_Kernel for LifePort {
        type CritGuard = MutexGuard<'static, ()>;
        fn enterCritical() -> Self::CritGuard {
            LIFE_CRIT.lock().expect("life crit")
        }
        fn pend(_prio: Prio, _cs: &Self::CritGuard) {}
        fn take(_prio: Prio, cs: Self::CritGuard) -> Self::CritGuard {
            cs
        }
        fn idle() {
            LIFE_ORDER.lock().expect("order").push("idle");
            panic!("lifecycle stop");
        }
        fn scheduler() -> &'static SST_Scheduler<Self> {
            static SCHED: SST_Scheduler<LifePort> = SST_Scheduler::new();
            &SCHED
        }
        fn setPrio(_slot: &'static dyn SST_SchedSlot, _prio: Prio) {
            LIFE_ORDER.lock().expect("order").push("setPrio");
        }
        fn start() {
            LIFE_ORDER.lock().expect("order").push("kernelStart");
        }
        fn run() -> ! {
            Self::start();
            LifeBsp::onStart();
            loop {
                Self::idle();
            }
        }
    }

    #[test]
    fn kernelLifecycleOrderMatchesC() {
        LIFE_ORDER.lock().expect("order").clear();
        LifeBsp::init();
        let task = leak(SST_Task::<_, LifePort, 2>::new(LifeHandler));
        LifePort::scheduler().start(task, 1, None);
        let res = catch_unwind(AssertUnwindSafe(|| {
            LifePort::run();
        }));
        assert!(res.is_err());
        assert_eq!(
            *LIFE_ORDER.lock().expect("order"),
            [
                "bspInit",
                "taskInit",
                "setPrio",
                "kernelStart",
                "bspOnStart",
                "idle"
            ]
        );
    }
}
