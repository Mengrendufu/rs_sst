//============================================================================
// Copyright (C) 2026 Sunny Matato
//============================================================================
//! Blinky AO：On/Off HSM，周期超时事件。
#![allow(non_camel_case_types, non_snake_case, non_upper_case_globals)]

use rs_hsm_::{Hsm, HsmStateRet, HsmTrait, SM_HSM_TOP, SM_State, StateRef};
use rs_sst::{SST_Task, SST_TaskHandler, SST_Ticker, SST_TimeEvt};

use crate::bsp::BSP_print;
use crate::port::StdPort;

const Blinky_Q_LEN: usize = 4;

#[derive(Clone, Copy, Debug)]
pub enum BlinkyEvent {
    TIMEOUT_SIG,
}

static Blinky_timeout_evt: BlinkyEvent = BlinkyEvent::TIMEOUT_SIG;
static Blinky_ticker_: SST_Ticker<StdPort> = SST_Ticker::new();
static Blinky_timeEvt_: SST_TimeEvt<BlinkyEvent, StdPort> = SST_TimeEvt::new();

/// HSM `me`：只有状态图要碰的数据。
struct BlinkyCtx {
    id: &'static str,
}

pub struct Blinky {
    hsm: Option<Hsm<BlinkyCtx>>,
    ctx: BlinkyCtx,
}

impl Blinky {
    const fn new(id: &'static str) -> Self {
        Self {
            hsm: None,
            ctx: BlinkyCtx { id },
        }
    }
}

pub fn tick() {
    Blinky_ticker_.tick();
}

pub static AO_Blinky: SST_Task<Blinky, StdPort, Blinky_Q_LEN> =
    SST_Task::new(Blinky::new("Blinky"));

fn Blinky_off_entry_(me: &mut BlinkyCtx) {
    BSP_print(me.id, "->Off\n");
}

fn Blinky_on_entry_(me: &mut BlinkyCtx) {
    BSP_print(me.id, "->On\n");
}

fn Blinky_off_(_me: &mut BlinkyCtx, e: &BlinkyEvent) -> HsmStateRet<BlinkyCtx> {
    match e {
        BlinkyEvent::TIMEOUT_SIG => HsmStateRet::SM_TRANSITION(&Blinky_on),
    }
}

fn Blinky_on_(_me: &mut BlinkyCtx, e: &BlinkyEvent) -> HsmStateRet<BlinkyCtx> {
    match e {
        BlinkyEvent::TIMEOUT_SIG => HsmStateRet::SM_TRANSITION(&Blinky_off),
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
    type Event = BlinkyEvent;

    fn top_initial(_me: &mut Self) -> StateRef<Self> {
        &Blinky_off
    }
}

impl SST_TaskHandler for Blinky {
    type Event = BlinkyEvent;

    fn init(&mut self, _ie: Option<&BlinkyEvent>) {
        self.hsm = Some(Hsm::init(&mut self.ctx));
        Blinky_timeEvt_.ctor(&Blinky_timeout_evt, &AO_Blinky);
        Blinky_timeEvt_.arm(&Blinky_ticker_, 1, 1);
    }

    fn dispatch(&mut self, e: &BlinkyEvent) {
        let Self { hsm, ctx } = self;
        let hsm = hsm.as_mut().expect("HSM not initialized");
        hsm.dispatch(ctx, e);
    }
}
