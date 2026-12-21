//============================================================================
// Copyright (C) 2026 Sunny Matato
//============================================================================
//! Blinky AO：On/Off HSM。`Blinky` = hsm + Ctx + TimeEvt；超时走静态
//! TimeEvt，Ping 走事件池。
#![allow(non_camel_case_types, non_snake_case, non_upper_case_globals)]

use rs_hsm_::{Hsm, HsmStateRet, HsmTrait, SM_HSM_TOP, SM_State, StateRef};
use rs_sst::{
    SST_EvtPool, SST_Kernel, SST_Task, SST_TaskHandler, SST_Ticker,
    SST_TimeEvt,
};

use crate::bsp::BSP_print;
use crate::port::StdPort;

const Blinky_Q_LEN: usize = 4;
/// 2 个 AO ×（队列 + RTC 中一封）+ 一次在途 alloc。
const Blinky_PING_POOL_LEN: usize = 2 * (Blinky_Q_LEN + 1) + 1;

#[derive(Clone, Copy, Debug)]
pub enum Blinky_Evt {
    TIMEOUT_SIG,
    PING_SIG,
}

static Blinky1_timeEvt: Blinky_Evt = Blinky_Evt::TIMEOUT_SIG;
static Blinky2_timeEvt: Blinky_Evt = Blinky_Evt::TIMEOUT_SIG;
static Blinky_ticker_: SST_Ticker<Blinky_Evt, StdPort> = SST_Ticker::new();
static Blinky1_te_: SST_TimeEvt<Blinky_Evt, StdPort> = SST_TimeEvt::new();
static Blinky2_te_: SST_TimeEvt<Blinky_Evt, StdPort> = SST_TimeEvt::new();
// Ping 走事件池（post 时 alloc，dispatch 后 Drop）。超时保持静态。
static Blinky_pingPool_: SST_EvtPool<
    Blinky_Evt,
    StdPort,
    Blinky_PING_POOL_LEN,
> = SST_EvtPool::new();

/// HSM `me`：只有状态图要碰的数据。
struct BlinkyCtx {
    id: &'static str,
    peer: &'static SST_Task<Blinky, StdPort, Blinky_Q_LEN>,
}

/// AO 旁路：静态 TimeEvt 接线。不进 Ctx，避免 RTC 搬 `H` 时悬链。
struct BlinkyTimeEvt {
    te: &'static SST_TimeEvt<Blinky_Evt, StdPort>,
    sig: &'static Blinky_Evt,
    ao: &'static SST_Task<Blinky, StdPort, Blinky_Q_LEN>,
}

impl BlinkyTimeEvt {
    const fn new(
        te: &'static SST_TimeEvt<Blinky_Evt, StdPort>,
        sig: &'static Blinky_Evt,
        ao: &'static SST_Task<Blinky, StdPort, Blinky_Q_LEN>,
    ) -> Self {
        Self { te, sig, ao }
    }

    fn ctorArm(&self) {
        self.te.ctor(&Blinky_ticker_, self.sig, self.ao);
        self.te.arm(1, 1);
    }
}

pub struct Blinky {
    hsm: Option<Hsm<BlinkyCtx>>,
    ctx: BlinkyCtx,
    timer: BlinkyTimeEvt,
}

impl Blinky {
    const fn new(
        id: &'static str,
        peer: &'static SST_Task<Blinky, StdPort, Blinky_Q_LEN>,
        timer: BlinkyTimeEvt,
    ) -> Self {
        Self {
            hsm: None,
            ctx: BlinkyCtx { id, peer },
            timer,
        }
    }
}

pub fn tick() {
    Blinky_ticker_.tick();
}

pub static AO_Blinky1: SST_Task<Blinky, StdPort, Blinky_Q_LEN> =
    SST_Task::new(Blinky::new(
        "Blinky1",
        &AO_Blinky2,
        BlinkyTimeEvt::new(&Blinky1_te_, &Blinky1_timeEvt, &AO_Blinky1),
    ));

pub static AO_Blinky2: SST_Task<Blinky, StdPort, Blinky_Q_LEN> =
    SST_Task::new(Blinky::new(
        "Blinky2",
        &AO_Blinky1,
        BlinkyTimeEvt::new(&Blinky2_te_, &Blinky2_timeEvt, &AO_Blinky2),
    ));

fn Blinky_postPing_(me: &BlinkyCtx) {
    StdPort::scheduler()
        .post(me.peer, Blinky_pingPool_.alloc(Blinky_Evt::PING_SIG));
}

fn Blinky_off_entry_(me: &mut BlinkyCtx) {
    BSP_print(me.id, "->Off\n");
}

fn Blinky_on_entry_(me: &mut BlinkyCtx) {
    BSP_print(me.id, "->On\n");
}

fn Blinky_off_(me: &mut BlinkyCtx, e: &Blinky_Evt) -> HsmStateRet<BlinkyCtx> {
    match e {
        Blinky_Evt::TIMEOUT_SIG => {
            Blinky_postPing_(me);
            HsmStateRet::SM_TRANSITION(&Blinky_on)
        }
        Blinky_Evt::PING_SIG => {
            BSP_print(me.id, " got PING_SIG\n");
            HsmStateRet::SM_HANDLED
        }
    }
}

fn Blinky_on_(me: &mut BlinkyCtx, e: &Blinky_Evt) -> HsmStateRet<BlinkyCtx> {
    match e {
        Blinky_Evt::TIMEOUT_SIG => {
            Blinky_postPing_(me);
            HsmStateRet::SM_TRANSITION(&Blinky_off)
        }
        Blinky_Evt::PING_SIG => {
            BSP_print(me.id, " got PING_SIG\n");
            HsmStateRet::SM_HANDLED
        }
    }
}

static Blinky_off: SM_State<BlinkyCtx> = SM_State {
    parent: SM_HSM_TOP,
    init: None,
    entry: Some(Blinky_off_entry_),
    exit: None,
    handler: Blinky_off_,
};

static Blinky_on: SM_State<BlinkyCtx> = SM_State {
    parent: SM_HSM_TOP,
    init: None,
    entry: Some(Blinky_on_entry_),
    exit: None,
    handler: Blinky_on_,
};

impl HsmTrait for BlinkyCtx {
    type Event = Blinky_Evt;

    fn top_initial(_me: &mut Self) -> StateRef<Self> {
        &Blinky_off
    }
}

impl SST_TaskHandler for Blinky {
    type Evt = Blinky_Evt;

    fn init(&mut self, _ie: Option<&Blinky_Evt>) {
        self.hsm = Some(Hsm::init(&mut self.ctx));
        self.timer.ctorArm();
    }

    fn dispatch(&mut self, e: &Blinky_Evt) {
        let Self { hsm, ctx, .. } = self;
        let hsm = hsm.as_mut().expect("HSM not initialized");
        hsm.dispatch(ctx, e);
    }
}
