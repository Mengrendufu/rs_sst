//============================================================================
// Copyright (C) 2026 Sunny Matato
//============================================================================
//! 板级：控制台、节拍源。时间事件组件不在本 crate，节拍只回调已 arm 的钩子。
#![allow(non_camel_case_types, non_snake_case, non_upper_case_globals)]

use std::sync::Mutex;
use std::thread;
use std::time::Duration;

use rs_sst::SST_Bsp;

pub const BSP_TICKS_PER_SEC: u32 = 2;
const BSP_TIME_EVT_MAX_: usize = 8;

static BSP_console_: Mutex<()> = Mutex::new(());
static BSP_timeEvts_: Mutex<[Option<fn()>; BSP_TIME_EVT_MAX_]> =
    Mutex::new([None; BSP_TIME_EVT_MAX_]);

pub struct StdBsp;

pub fn BSP_print(id: &str, msg: &str) {
    let _g = BSP_console_.lock().expect("console");
    print!("{id}{msg}");
}

/// AO 在 `init` 里登记自己的超时投递。BSP 不认识具体 Task 类型。
pub fn BSP_armTimeEvt(onTick: fn()) {
    let mut slots = BSP_timeEvts_.lock().expect("timeEvts");
    for slot in slots.iter_mut() {
        if slot.is_none() {
            *slot = Some(onTick);
            return;
        }
    }
    panic!("BSP time-evt table full");
}

fn BSP_ticker_() {
    let period = Duration::from_millis(1000 / u64::from(BSP_TICKS_PER_SEC));
    loop {
        thread::sleep(period);
        let hooks = *BSP_timeEvts_.lock().expect("timeEvts");
        for onTick in hooks.iter().flatten() {
            onTick();
        }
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
