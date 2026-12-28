//============================================================================
// Copyright (C) 2026 Sunny Matato
//============================================================================
use crate::sst_equeue::SST_EvtQueue;
use crate::sst_evt::EvtRef;
use crate::sst_kernel::SST_Kernel;
use crate::sst_task::{SST_Task, SST_TaskHandler};

impl<H, P, const Q: usize> SST_Task<H, P, Q>
where
    H: SST_TaskHandler,
    P: SST_Kernel,
{
    pub fn defer<const N: usize>(
        &'static self,
        q: &'static SST_EvtQueue<H::Event, P, N>,
        e: &EvtRef<H::Event>,
    ) -> bool {
        q.enFIFO(e)
    }

    pub fn recall<const N: usize>(&'static self, q: &'static SST_EvtQueue<H::Event, P, N>) -> bool {
        let Some(e) = q.get() else {
            return false;
        };
        self.postLIFO(e);
        true
    }

    pub fn flushDeferred<const N: usize>(
        &'static self,
        q: &'static SST_EvtQueue<H::Event, P, N>,
        num: u16,
    ) -> u16 {
        let mut n = 0u16;
        while n < num {
            let Some(e) = q.get() else {
                break;
            };
            drop(e);
            n += 1;
        }
        n
    }
}
