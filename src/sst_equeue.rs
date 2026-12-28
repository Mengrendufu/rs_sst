//============================================================================
// Copyright (C) 2026 Sunny Matato
//============================================================================
use crate::sst_evt::EvtRef;
use crate::sst_kernel::{Locked, SST_Kernel, withCritical};

pub(crate) struct SST_EvtQueueCore<E, const N: usize>
where
    E: Send + Sync + 'static,
{
    front: Option<EvtRef<E>>,
    ring: [Option<EvtRef<E>>; N],
    head: usize,
    tail: usize,
    nFree: u16,
    nMin: u16,
}

impl<E, const N: usize> SST_EvtQueueCore<E, N>
where
    E: Send + Sync + 'static,
{
    pub(crate) const fn new() -> Self {
        const {
            assert!(N > 0 && N < u16::MAX as usize);
        }
        Self {
            front: None,
            ring: [const { None }; N],
            head: 0,
            tail: 0,
            nFree: (N + 1) as u16,
            nMin: (N + 1) as u16,
        }
    }

    pub(crate) fn isEmpty(&self) -> bool {
        self.front.is_none()
    }

    pub(crate) fn getUse(&self) -> u16 {
        (N as u16 + 1) - self.nFree
    }

    pub(crate) fn getFree(&self) -> u16 {
        self.nFree
    }

    pub(crate) fn getMin(&self) -> u16 {
        self.nMin
    }

    fn notePush(&mut self) {
        self.nFree -= 1;
        if self.nMin > self.nFree {
            self.nMin = self.nFree;
        }
    }

    pub(crate) fn enFIFO(&mut self, e: EvtRef<E>) -> Result<(), EvtRef<E>> {
        if self.nFree == 0 {
            return Err(e);
        }
        self.notePush();
        if self.front.is_none() {
            self.front = Some(e);
            return Ok(());
        }
        self.ring[self.head] = Some(e);
        self.head = if self.head == 0 { N - 1 } else { self.head - 1 };
        Ok(())
    }

    pub(crate) fn enLIFO(&mut self, e: EvtRef<E>) -> Result<(), EvtRef<E>> {
        if self.nFree == 0 {
            return Err(e);
        }
        self.notePush();
        let Some(old) = self.front.replace(e) else {
            return Ok(());
        };
        self.tail = if self.tail == N - 1 { 0 } else { self.tail + 1 };
        self.ring[self.tail] = Some(old);
        Ok(())
    }

    pub(crate) fn pop(&mut self) -> Option<EvtRef<E>> {
        let e = self.front.take()?;
        self.nFree += 1;
        if self.nFree <= N as u16 {
            let next = self.ring[self.tail].take().expect("ring event");
            self.tail = if self.tail == 0 { N - 1 } else { self.tail - 1 };
            self.front = Some(next);
        }
        Some(e)
    }
}

pub struct SST_EvtQueue<E, P, const N: usize>
where
    E: Send + Sync + 'static,
    P: SST_Kernel,
{
    core: Locked<SST_EvtQueueCore<E, N>, P>,
}

impl<E, P, const N: usize> SST_EvtQueue<E, P, N>
where
    E: Send + Sync + 'static,
    P: SST_Kernel,
{
    pub const fn new() -> Self {
        Self {
            core: Locked::new(SST_EvtQueueCore::new()),
        }
    }

    pub fn enFIFO(&'static self, e: &EvtRef<E>) -> bool {
        let copy = e.clone();
        let res = withCritical::<P, _>(|cs| self.core.borrowMut(cs).enFIFO(copy));
        match res {
            Ok(()) => true,
            Err(copy) => {
                drop(copy);
                false
            }
        }
    }

    pub fn enLIFO(&'static self, e: &EvtRef<E>) -> bool {
        let copy = e.clone();
        let res = withCritical::<P, _>(|cs| self.core.borrowMut(cs).enLIFO(copy));
        match res {
            Ok(()) => true,
            Err(copy) => {
                drop(copy);
                false
            }
        }
    }

    pub fn get(&'static self) -> Option<EvtRef<E>> {
        withCritical::<P, _>(|cs| self.core.borrowMut(cs).pop())
    }

    pub fn isEmpty(&'static self) -> bool {
        withCritical::<P, _>(|cs| self.core.borrowMut(cs).isEmpty())
    }

    pub fn getUse(&self) -> u16 {
        withCritical::<P, _>(|cs| self.core.borrowMut(cs).getUse())
    }

    pub fn getFree(&self) -> u16 {
        withCritical::<P, _>(|cs| self.core.borrowMut(cs).getFree())
    }

    pub fn getMin(&self) -> u16 {
        withCritical::<P, _>(|cs| self.core.borrowMut(cs).getMin())
    }
}
