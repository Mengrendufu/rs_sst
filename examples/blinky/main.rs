//============================================================================
// Copyright (C) 2026 Sunny Matato
//============================================================================
//! 接线：BSP init → start 各 AO → Kernel::run（start → onStart → idle）。
#![allow(non_camel_case_types, non_snake_case)]

mod blinky;
mod bsp;
mod port;

use blinky::{AO_Blinky1, AO_Blinky2};
use bsp::StdBsp;
use port::StdPort;
use rs_sst::{SST_Bsp, SST_Kernel};

fn main() {
    std::panic::set_hook(Box::new(|info| {
        eprintln!("{info}");
        std::process::abort();
    }));

    StdBsp::init();

    let sched = StdPort::scheduler();
    sched.start(&AO_Blinky1, 1, None);
    sched.start(&AO_Blinky2, 2, None);

    StdPort::run();
}
