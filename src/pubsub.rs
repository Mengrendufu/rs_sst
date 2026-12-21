//============================================================================
// Copyright (C) 2026 Sunny Matato
//============================================================================
use core::marker::PhantomData;

use crate::evt::{EvtRef, SST_Evt};
use crate::sst::Locked;
use crate::sst::{
    MAX_PRIO, Prio, SST_Kernel, SST_Task, SST_TaskHandler, withCritical,
};

/// Post a cloned `EvtRef`. `SST_PubSub` stores one per subscribed prio.
pub(crate) trait SST_Inbox<E>: Sync
where
    E: Send + Sync + 'static,
{
    fn postTo(&'static self, e: EvtRef<E>);
}

impl<H, P, const Q: usize> SST_Inbox<H::Evt> for SST_Task<H, P, Q>
where
    H: SST_TaskHandler,
    P: SST_Kernel,
{
    fn postTo(&'static self, e: EvtRef<H::Evt>) {
        P::scheduler().post(self, e);
    }
}

/// Signal → subscriber prio bitmask. App-owned.
/// Participating AOs share `E` (one type for the bus; wrapping a
/// broadcast enum in per-AO enums does not unify them). See
/// `SST_TaskHandler::dispatch`.
pub struct SST_PubSub<E, P, const SIGS: usize>
where
    E: SST_Evt,
    P: SST_Kernel,
{
    subscr: Locked<[u32; SIGS], P>,
    inboxes: Locked<[Option<&'static dyn SST_Inbox<E>>; MAX_PRIO], P>,
    _evt: PhantomData<E>,
}

impl<E, P, const SIGS: usize> SST_PubSub<E, P, SIGS>
where
    E: SST_Evt,
    P: SST_Kernel,
{
    pub const fn new() -> Self {
        const {
            assert!(SIGS > 0 && SIGS <= 0x10000);
        }
        Self {
            subscr: Locked::new([0u32; SIGS]),
            inboxes: Locked::new([None; MAX_PRIO]),
            _evt: PhantomData,
        }
    }

    pub fn subscribe<H, const Q: usize>(
        &'static self,
        task: &'static SST_Task<H, P, Q>,
        sig: u16,
    ) where
        H: SST_TaskHandler<Evt = E>,
    {
        let prio = task.prio();
        assert!(prio != 0, "subscribe before start");
        Self::checkSig(sig);
        let i = (prio as usize) - 1;
        withCritical::<P, _>(|cs| {
            self.subscr.borrowMut(cs)[sig as usize] |= 1u32 << i;
            self.inboxes.borrowMut(cs)[i] = Some(task);
        });
    }

    pub fn unsubscribe<H, const Q: usize>(
        &'static self,
        task: &'static SST_Task<H, P, Q>,
        sig: u16,
    ) where
        H: SST_TaskHandler<Evt = E>,
    {
        let prio = task.prio();
        assert!(prio != 0, "unsubscribe before start");
        Self::checkSig(sig);
        let i = (prio as usize) - 1;
        withCritical::<P, _>(|cs| {
            self.subscr.borrowMut(cs)[sig as usize] &= !(1u32 << i);
        });
    }

    /// `alloc` then `publish`: clone into each subscriber queue, then
    /// drop the publisher's handle. Zero subscribers recycles immediately.
    pub fn publish(&'static self, e: EvtRef<E>) {
        let sig = e.asEvt().sig();
        Self::checkSig(sig);
        let (mut bits, inboxes) = withCritical::<P, _>(|cs| {
            (
                self.subscr.borrowMut(cs)[sig as usize],
                *self.inboxes.borrowMut(cs),
            )
        });
        while bits != 0 {
            let prio = (32 - bits.leading_zeros()) as Prio;
            let i = (prio as usize) - 1;
            bits &= !(1u32 << i);
            inboxes[i].expect("subscribed prio").postTo(e.clone());
        }
        drop(e);
    }

    fn checkSig(sig: u16) {
        assert!((sig as usize) < SIGS, "signal out of range");
    }
}
