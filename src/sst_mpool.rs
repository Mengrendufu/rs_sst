//============================================================================
// Copyright (C) 2026 Sunny Matato
//============================================================================
use core::cell::UnsafeCell;
use core::mem::MaybeUninit;

use crate::sst_evt::EvtRef;
use crate::sst_kernel::{Locked, SST_Kernel, withCritical};

pub(crate) trait SST_MPoolTrait: Sync {
    fn blockSize(&self) -> usize;
    fn blockAlign(&self) -> usize;
    fn allocSlot(&self, dropFn: Option<unsafe fn(*mut u8)>) -> Result<u16, ()>;
    fn slotPtr(&self, slot: u16) -> *mut u8;
    fn share(&self, slot: u16);
    fn recycle(&self, slot: u16);
}

struct PoolCtx<const N: usize> {
    refCtr: [u8; N],
    dropping: [bool; N],
    dropFn: [Option<unsafe fn(*mut u8)>; N],
    nFree: u16,
    nMin: u16,
}

#[repr(C, align(16))]
struct PoolSlot<const BLOCK: usize> {
    data: UnsafeCell<MaybeUninit<[u8; BLOCK]>>,
}

impl<const BLOCK: usize> PoolSlot<BLOCK> {
    const fn new() -> Self {
        Self {
            data: UnsafeCell::new(MaybeUninit::uninit()),
        }
    }

    fn ptr(&self) -> *mut u8 {
        self.data.get().cast::<u8>()
    }
}

pub struct SST_MPool<P, const BLOCK: usize, const N: usize>
where
    P: SST_Kernel,
{
    ctx: Locked<PoolCtx<N>, P>,
    slots: [PoolSlot<BLOCK>; N],
}

unsafe impl<P, const BLOCK: usize, const N: usize> Sync for SST_MPool<P, BLOCK, N> where
    P: SST_Kernel
{
}

unsafe fn dropAt<E>(ptr: *mut u8) {
    unsafe {
        core::ptr::drop_in_place(ptr.cast::<E>());
    }
}

impl<P, const BLOCK: usize, const N: usize> SST_MPool<P, BLOCK, N>
where
    P: SST_Kernel,
{
    pub const fn new() -> Self {
        const {
            assert!(N > 0 && N <= u16::MAX as usize);
        }
        Self {
            ctx: Locked::new(PoolCtx {
                refCtr: [0u8; N],
                dropping: [false; N],
                dropFn: [None; N],
                nFree: N as u16,
                nMin: N as u16,
            }),
            slots: [const { PoolSlot::new() }; N],
        }
    }

    pub fn alloc<E>(&'static self, evt: E) -> EvtRef<E>
    where
        E: Send + Sync + 'static,
    {
        assert!(
            core::mem::size_of::<E>() <= BLOCK,
            "event too large for pool block"
        );
        assert!(
            core::mem::align_of::<E>() <= core::mem::align_of::<PoolSlot<BLOCK>>(),
            "event alignment exceeds pool block alignment"
        );
        let dropFn: Option<unsafe fn(*mut u8)> = if core::mem::needs_drop::<E>() {
            Some(dropAt::<E>)
        } else {
            None
        };
        match self.tryAllocSlot(dropFn) {
            Some(slot) => {
                unsafe {
                    core::ptr::write(self.slots[slot as usize].ptr().cast::<E>(), evt);
                }
                EvtRef::fromPooled(self, slot)
            }
            None => {
                drop(evt);
                panic!("event pool empty");
            }
        }
    }

    fn tryAllocSlot(&self, dropFn: Option<unsafe fn(*mut u8)>) -> Option<u16> {
        withCritical::<P, _>(|cs| {
            let crit = self.ctx.borrowMut(cs);
            for i in 0..N {
                if crit.refCtr[i] == 0 && !crit.dropping[i] {
                    crit.refCtr[i] = 1;
                    crit.dropFn[i] = dropFn;
                    crit.nFree -= 1;
                    if crit.nMin > crit.nFree {
                        crit.nMin = crit.nFree;
                    }
                    return Some(i as u16);
                }
            }
            None
        })
    }

    pub fn getUse(&self) -> u16 {
        withCritical::<P, _>(|cs| N as u16 - self.ctx.borrowMut(cs).nFree)
    }

    pub fn getFree(&self) -> u16 {
        withCritical::<P, _>(|cs| self.ctx.borrowMut(cs).nFree)
    }

    pub fn getMin(&self) -> u16 {
        withCritical::<P, _>(|cs| self.ctx.borrowMut(cs).nMin)
    }

    pub fn getBlockSize(&self) -> usize {
        BLOCK
    }

    pub fn getMaxBlockSize(&self) -> usize {
        BLOCK
    }
}

impl<P, const BLOCK: usize, const N: usize> SST_MPoolTrait for SST_MPool<P, BLOCK, N>
where
    P: SST_Kernel,
{
    fn blockSize(&self) -> usize {
        BLOCK
    }

    fn blockAlign(&self) -> usize {
        core::mem::align_of::<PoolSlot<BLOCK>>()
    }

    fn allocSlot(&self, dropFn: Option<unsafe fn(*mut u8)>) -> Result<u16, ()> {
        match self.tryAllocSlot(dropFn) {
            Some(slot) => Ok(slot),
            None => Err(()),
        }
    }

    fn slotPtr(&self, slot: u16) -> *mut u8 {
        let i = slot as usize;
        assert!(i < N, "slot out of range");
        self.slots[i].ptr()
    }

    fn share(&self, slot: u16) {
        let i = slot as usize;
        let r = withCritical::<P, _>(|cs| {
            let crit = self.ctx.borrowMut(cs);
            if i >= N || crit.dropping[i] || crit.refCtr[i] == 0 {
                return 0u8;
            }
            if crit.refCtr[i] == 255 {
                return 255u8;
            }
            crit.refCtr[i] += 1;
            1u8
        });
        match r {
            1 => {}
            0 => panic!("share of free slot"),
            _ => panic!("event refCtr overflow"),
        }
    }

    fn recycle(&self, slot: u16) {
        let i = slot as usize;
        let outcome = withCritical::<P, _>(|cs| {
            let crit = self.ctx.borrowMut(cs);
            if i >= N || crit.dropping[i] || crit.refCtr[i] == 0 {
                return Err(());
            }
            if crit.refCtr[i] > 1 {
                crit.refCtr[i] -= 1;
                return Ok(None);
            }
            crit.refCtr[i] = 0;
            crit.dropping[i] = true;
            Ok(Some(crit.dropFn[i].take()))
        });
        let dropFn = match outcome {
            Err(()) => panic!("recycle of free slot"),
            Ok(None) => return,
            Ok(Some(dropFn)) => dropFn,
        };
        if let Some(dropFn) = dropFn {
            unsafe {
                dropFn(self.slots[i].ptr());
            }
        }
        withCritical::<P, _>(|cs| {
            let crit = self.ctx.borrowMut(cs);
            crit.dropping[i] = false;
            crit.nFree += 1;
        });
    }
}
pub struct SST_MPoolBroker<P, const M: usize>
where
    P: SST_Kernel,
{
    pools: Locked<[Option<&'static dyn SST_MPoolTrait>; M], P>,
}

impl<P, const M: usize> SST_MPoolBroker<P, M>
where
    P: SST_Kernel,
{
    pub const fn new() -> Self {
        const {
            assert!(M > 0);
        }
        Self {
            pools: Locked::new([None; M]),
        }
    }

    pub fn register<const BLOCK: usize, const N: usize>(
        &'static self,
        pool: &'static SST_MPool<P, BLOCK, N>,
    ) {
        withCritical::<P, _>(|cs| {
            let pools = self.pools.borrowMut(cs);
            let mut slot = None;
            for i in 0..M {
                if pools[i].is_none() {
                    slot = Some(i);
                    break;
                }
            }
            let slot = match slot {
                Some(i) => i,
                None => panic!("event pool registry full"),
            };
            if slot > 0 {
                if let Some(prev) = pools[slot - 1] {
                    assert!(
                        prev.blockSize() < BLOCK,
                        "event pools must be registered in increasing block size"
                    );
                }
            }
            pools[slot] = Some(pool);
        });
    }

    pub fn alloc<E>(&'static self, evt: E) -> EvtRef<E>
    where
        E: Send + Sync + 'static,
    {
        let size = core::mem::size_of::<E>();
        let align = core::mem::align_of::<E>();
        let selected = withCritical::<P, _>(|cs| {
            let pools = self.pools.borrowMut(cs);
            let mut selected = None;
            for i in 0..M {
                if let Some(pool) = pools[i] {
                    if size <= pool.blockSize() && align <= pool.blockAlign() {
                        selected = Some(pool);
                        break;
                    }
                }
            }
            selected
        });
        let Some(pool) = selected else {
            drop(evt);
            panic!("no event pool fits");
        };
        let dropFn: Option<unsafe fn(*mut u8)> = if core::mem::needs_drop::<E>() {
            Some(dropAt::<E>)
        } else {
            None
        };
        match pool.allocSlot(dropFn) {
            Ok(slot) => {
                unsafe {
                    core::ptr::write(pool.slotPtr(slot).cast::<E>(), evt);
                }
                EvtRef::fromPooled(pool, slot)
            }
            Err(()) => {
                drop(evt);
                panic!("event pool empty");
            }
        }
    }
}
