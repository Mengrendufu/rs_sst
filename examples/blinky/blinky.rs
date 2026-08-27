//============================================================================
// Copyright (C) 2026 Sunny Matato
//============================================================================
//! Blinky AO：On/Off HSM。超时翻转并给对端 post Ping。
#![allow(non_camel_case_types, non_snake_case, non_upper_case_globals)]

use rs_hsm_::{SM_Hsm, SM_HsmState, SM_HsmTrait, SM_RetState, SM_StatePtr};
use rs_sst::{EvtRef, SST_Kernel, SST_Task, SST_TaskHandler};

use crate::bsp::{BSP_armTimeEvt, BSP_print};
use crate::port::StdPort;

const Blinky_Q_LEN: usize = 4;

#[derive(Clone, Copy, Debug)]
pub enum Blinky_Evt {
    TIMEOUT_SIG,
    PING_SIG,
}

static Blinky1_timeEvt: Blinky_Evt = Blinky_Evt::TIMEOUT_SIG;
static Blinky2_timeEvt: Blinky_Evt = Blinky_Evt::TIMEOUT_SIG;
static Blinky1_pingEvt: Blinky_Evt = Blinky_Evt::PING_SIG;
static Blinky2_pingEvt: Blinky_Evt = Blinky_Evt::PING_SIG;

struct BlinkyCtx {
    id: &'static str,
    peer: &'static SST_Task<Blinky, StdPort, Blinky_Q_LEN>,
    pingEvt: &'static Blinky_Evt,
    onTick: fn(),
}

pub struct Blinky {
    hsm: SM_Hsm<BlinkyCtx>,
    ctx: BlinkyCtx,
}

impl Blinky {
    const fn new(
        id: &'static str,
        peer: &'static SST_Task<Blinky, StdPort, Blinky_Q_LEN>,
        pingEvt: &'static Blinky_Evt,
        onTick: fn(),
    ) -> Self {
        Self {
            hsm: SM_Hsm::new(),
            ctx: BlinkyCtx {
                id,
                peer,
                pingEvt,
                onTick,
            },
        }
    }
}

fn Blinky1_onTick_() {
    StdPort::scheduler()
        .post(&AO_Blinky1, EvtRef::fromStatic(&Blinky1_timeEvt));
}

fn Blinky2_onTick_() {
    StdPort::scheduler()
        .post(&AO_Blinky2, EvtRef::fromStatic(&Blinky2_timeEvt));
}

pub static AO_Blinky1: SST_Task<Blinky, StdPort, Blinky_Q_LEN> =
    SST_Task::new(Blinky::new(
        "Blinky1",
        &AO_Blinky2,
        &Blinky1_pingEvt,
        Blinky1_onTick_,
    ));

pub static AO_Blinky2: SST_Task<Blinky, StdPort, Blinky_Q_LEN> =
    SST_Task::new(Blinky::new(
        "Blinky2",
        &AO_Blinky1,
        &Blinky2_pingEvt,
        Blinky2_onTick_,
    ));

fn Blinky_postPing_(me: &BlinkyCtx) {
    StdPort::scheduler().post(me.peer, EvtRef::fromStatic(me.pingEvt));
}

fn Blinky_off_entry_(me: &mut BlinkyCtx) {
    BSP_print(me.id, "->Off\n");
}

fn Blinky_on_entry_(me: &mut BlinkyCtx) {
    BSP_print(me.id, "->On\n");
}

fn Blinky_off_(me: &mut BlinkyCtx, e: &Blinky_Evt) -> SM_RetState<BlinkyCtx> {
    match e {
        Blinky_Evt::TIMEOUT_SIG => {
            Blinky_postPing_(me);
            SM_RetState::TRAN(&Blinky_on)
        }
        Blinky_Evt::PING_SIG => {
            BSP_print(me.id, " got PING_SIG\n");
            SM_RetState::HANDLED
        }
    }
}

fn Blinky_on_(me: &mut BlinkyCtx, e: &Blinky_Evt) -> SM_RetState<BlinkyCtx> {
    match e {
        Blinky_Evt::TIMEOUT_SIG => {
            Blinky_postPing_(me);
            SM_RetState::TRAN(&Blinky_off)
        }
        Blinky_Evt::PING_SIG => {
            BSP_print(me.id, " got PING_SIG\n");
            SM_RetState::HANDLED
        }
    }
}

static Blinky_off: SM_HsmState<BlinkyCtx> = SM_HsmState {
    super_: None,
    init_: None,
    entry_: Some(Blinky_off_entry_),
    exit_: None,
    handler_: Blinky_off_,
};

static Blinky_on: SM_HsmState<BlinkyCtx> = SM_HsmState {
    super_: None,
    init_: None,
    entry_: Some(Blinky_on_entry_),
    exit_: None,
    handler_: Blinky_on_,
};

impl SM_HsmTrait for BlinkyCtx {
    type Evt = Blinky_Evt;

    fn topInitial(_me: &mut Self) -> SM_StatePtr<Self> {
        &Blinky_off
    }

    fn init(hsm: &mut SM_Hsm<Self>, me: &mut Self) {
        hsm.init(me);
    }

    fn dispatch(hsm: &mut SM_Hsm<Self>, me: &mut Self, e: &Self::Evt) {
        hsm.dispatch(me, e);
    }
}

impl SST_TaskHandler for Blinky {
    type Evt = Blinky_Evt;

    fn init(&mut self, _ie: Option<&Blinky_Evt>) {
        BlinkyCtx::init(&mut self.hsm, &mut self.ctx);
        BSP_armTimeEvt(self.ctx.onTick);
    }

    fn dispatch(&mut self, e: &Blinky_Evt) {
        BlinkyCtx::dispatch(&mut self.hsm, &mut self.ctx, e);
    }
}
