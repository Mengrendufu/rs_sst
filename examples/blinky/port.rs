//============================================================================
// Copyright (C) 2026 Sunny Matato
//============================================================================
//! std 主机端口：crit / pend / take，`setPrio` 起线程，
//! `run` = `start` → `StdBsp::onStart` → idle。
#![allow(non_camel_case_types, non_snake_case, non_upper_case_globals)]

use std::sync::{Condvar, Mutex, MutexGuard};
use std::thread;

use crate::bsp::StdBsp;
use rs_sst::{Prio, SST_Bsp, SST_Kernel, SST_SchedSlot, SST_Scheduler, SST_TASK_MAX};

pub struct StdPort;

static StdPort_crit_: Mutex<()> = Mutex::new(());
static StdPort_cvars_: [Condvar; SST_TASK_MAX] = [const { Condvar::new() }; SST_TASK_MAX];
static StdPort_sched_: SST_Scheduler<StdPort> = SST_Scheduler::new();

impl SST_Kernel for StdPort {
    type CritGuard = MutexGuard<'static, ()>;

    fn enterCritical() -> Self::CritGuard {
        // 本口：线程 Mutex，ISR 里无效。要在 ISR 里 post/alloc，
        // 换一个把 enterCritical 做成关 IRQ 的 Kernel。
        StdPort_crit_.lock().expect("crit")
    }

    fn pend(prio: Prio, _cs: &Self::CritGuard) {
        let i = ((prio & 0xFF) as usize) - 1;
        StdPort_cvars_[i].notify_one();
    }

    fn take(prio: Prio, cs: Self::CritGuard) -> Self::CritGuard {
        let i = ((prio & 0xFF) as usize) - 1;
        StdPort_cvars_[i].wait(cs).expect("cvar")
    }

    fn idle() {
        thread::park();
    }

    fn scheduler() -> &'static SST_Scheduler<Self> {
        &StdPort_sched_
    }

    fn setPrio(slot: &'static dyn SST_SchedSlot, _prio: Prio) {
        thread::spawn(move || {
            loop {
                slot.wait();
                slot.activate();
            }
        });
    }

    fn start() {}

    fn run() -> ! {
        Self::start();
        StdBsp::onStart();
        loop {
            Self::idle();
        }
    }
}
