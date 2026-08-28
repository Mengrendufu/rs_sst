//============================================================================
// Copyright (C) 2026 Sunny Matato
//============================================================================
//! 板级：控制台、节拍源。节拍里调应用登记的 `SST_Ticker::tick`。
#![allow(non_camel_case_types, non_snake_case, non_upper_case_globals)]

use std::sync::Mutex;
use std::thread;
use std::time::Duration;

use rs_sst::SST_Bsp;

pub const BSP_TICKS_PER_SEC: u32 = 2;

static BSP_console_: Mutex<()> = Mutex::new(());
static BSP_timeTick_: Mutex<Option<fn()>> = Mutex::new(None);

pub struct StdBsp;

pub fn BSP_print(id: &str, msg: &str) {
    let _g = BSP_console_.lock().expect("console");
    print!("{id}{msg}");
}

/// C BSP SysTick → `SST_TimeEvt_tick`。应用把 `SST_Ticker::tick` 塞进来。
pub fn BSP_setTimeTick(tick: fn()) {
    *BSP_timeTick_.lock().expect("timeTick") = Some(tick);
}

fn BSP_ticker_() {
    let period = Duration::from_millis(1000 / u64::from(BSP_TICKS_PER_SEC));
    loop {
        thread::sleep(period);
        let tick =
            BSP_timeTick_.lock().expect("timeTick").expect("time tick");
        tick();
    }
}

impl SST_Bsp for StdBsp {
    fn init() {}

    fn onStart() {
        thread::Builder::new()
            .name("SysTick".into())
            .spawn(BSP_ticker_)
            .expect("SysTick");
    }
}
