//============================================================================
// Copyright (C) 2026 Sunny Matato
//============================================================================
use core::cell::UnsafeCell;
use core::marker::PhantomData;

use crate::sst_task::{Prio, SST_SchedSlot, SST_Scheduler};

pub(crate) struct Locked<T, P>
where
    P: SST_Kernel,
{
    value: UnsafeCell<T>,
    _kernel: PhantomData<P>,
}

unsafe impl<T, P> Sync for Locked<T, P>
where
    T: Send,
    P: SST_Kernel,
{
}

impl<T, P> Locked<T, P>
where
    P: SST_Kernel,
{
    pub(crate) const fn new(value: T) -> Self {
        Self {
            value: UnsafeCell::new(value),
            _kernel: PhantomData,
        }
    }

    pub(crate) fn borrowMut<'a>(&'a self, _cs: &'a P::CritGuard) -> &'a mut T {
        unsafe { &mut *self.value.get() }
    }
}

pub trait SST_Kernel: 'static + Sync {
    type CritGuard;

    fn enterCritical() -> Self::CritGuard;
    fn pend(prio: Prio, cs: &Self::CritGuard);
    fn take(prio: Prio, cs: Self::CritGuard) -> Self::CritGuard;
    fn idle();
    fn scheduler() -> &'static SST_Scheduler<Self>
    where
        Self: Sized;
    fn setPrio(slot: &'static dyn SST_SchedSlot, prio: Prio)
    where
        Self: Sized;
    fn start()
    where
        Self: Sized;
    fn run() -> !
    where
        Self: Sized;
}

pub fn withCritical<P, R>(f: impl FnOnce(&P::CritGuard) -> R) -> R
where
    P: SST_Kernel,
{
    let crit = P::enterCritical();
    f(&crit)
}
pub trait SST_Bsp {
    fn init();
    fn onStart();
}
