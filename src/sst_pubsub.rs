//============================================================================
// Copyright (C) 2026 Sunny Matato
//============================================================================
use core::marker::PhantomData;

use crate::sst_evt::{EvtRef, SST_EvtSig};
use crate::sst_kernel::{Locked, SST_Kernel, withCritical};
use crate::sst_task::{Prio, SST_TASK_MAX, SST_TaskImpl};

pub struct SST_PubSub<E, P, const SIGS: usize>
where
    E: SST_EvtSig,
    P: SST_Kernel,
{
    subscr: Locked<[u32; SIGS], P>,
    subscribers: Locked<[Option<&'static dyn SST_TaskImpl<Event = E>>; SST_TASK_MAX], P>,
    _evt: PhantomData<E>,
}

impl<E, P, const SIGS: usize> SST_PubSub<E, P, SIGS>
where
    E: SST_EvtSig,
    P: SST_Kernel,
{
    pub const fn new() -> Self {
        const {
            assert!(SIGS > 0 && SIGS <= 0x10000);
        }
        Self {
            subscr: Locked::new([0u32; SIGS]),
            subscribers: Locked::new([None; SST_TASK_MAX]),
            _evt: PhantomData,
        }
    }

    pub fn subscribe(&'static self, task: &'static dyn SST_TaskImpl<Event = E>, sig: u16) {
        let p = (task.prio() & 0xFF) as usize;
        assert!(p != 0, "subscribe before start");
        Self::checkSig(sig);
        let i = p - 1;
        withCritical::<P, _>(|cs| {
            self.subscr.borrowMut(cs)[sig as usize] |= 1u32 << i;
            self.subscribers.borrowMut(cs)[i] = Some(task);
        });
    }

    pub fn unsubscribe(&'static self, task: &'static dyn SST_TaskImpl<Event = E>, sig: u16) {
        let p = (task.prio() & 0xFF) as usize;
        assert!(p != 0, "unsubscribe before start");
        Self::checkSig(sig);
        let i = p - 1;
        withCritical::<P, _>(|cs| {
            self.subscr.borrowMut(cs)[sig as usize] &= !(1u32 << i);
        });
    }

    pub fn publish(&'static self, e: EvtRef<E>) {
        let sig = e.asEvt().sig();
        Self::checkSig(sig);
        let (mut bits, subscribers) = withCritical::<P, _>(|cs| {
            (
                self.subscr.borrowMut(cs)[sig as usize],
                *self.subscribers.borrowMut(cs),
            )
        });
        while bits != 0 {
            let prio = (32 - bits.leading_zeros()) as Prio;
            let i = (prio as usize) - 1;
            bits &= !(1u32 << i);
            subscribers[i].expect("subscribed prio").post(e.clone());
        }
        drop(e);
    }

    fn checkSig(sig: u16) {
        assert!((sig as usize) < SIGS, "signal out of range");
    }
}
