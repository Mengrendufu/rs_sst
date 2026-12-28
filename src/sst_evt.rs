//============================================================================
// Copyright (C) 2026 Sunny Matato
//============================================================================
use crate::sst_mpool::SST_MPoolTrait;

pub trait SST_EvtSig: Send + Sync + 'static {
    fn sig(&self) -> u16;
}

enum EvtTopology<E>
where
    E: Send + Sync + 'static,
{
    Static(&'static E),
    Pooled {
        pool: &'static dyn SST_MPoolTrait,
        slot: u16,
    },
}

pub struct EvtRef<E>
where
    E: Send + Sync + 'static,
{
    inner: EvtTopology<E>,
}

impl<E> EvtRef<E>
where
    E: Send + Sync + 'static,
{
    pub fn fromStatic(evt: &'static E) -> Self {
        Self {
            inner: EvtTopology::Static(evt),
        }
    }

    pub(crate) fn fromPooled(pool: &'static dyn SST_MPoolTrait, slot: u16) -> Self {
        Self {
            inner: EvtTopology::Pooled { pool, slot },
        }
    }

    pub fn asEvt(&self) -> &E {
        match &self.inner {
            EvtTopology::Static(e) => e,
            EvtTopology::Pooled { pool, slot } => unsafe { &*(pool.slotPtr(*slot) as *const E) },
        }
    }
}

impl<E> Clone for EvtRef<E>
where
    E: Send + Sync + 'static,
{
    fn clone(&self) -> Self {
        match &self.inner {
            EvtTopology::Static(e) => Self::fromStatic(e),
            EvtTopology::Pooled { pool, slot } => {
                pool.share(*slot);
                Self::fromPooled(*pool, *slot)
            }
        }
    }
}

impl<E> Drop for EvtRef<E>
where
    E: Send + Sync + 'static,
{
    fn drop(&mut self) {
        if let EvtTopology::Pooled { pool, slot } = &self.inner {
            pool.recycle(*slot);
        }
    }
}
