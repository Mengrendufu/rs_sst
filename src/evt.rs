//============================================================================
// Copyright (C) 2026 Sunny Matato
//============================================================================
/// Event identity for `SST_PubSub`. Signals are ordinary values;
/// `0..SIGS` are all valid (C `maxPubSig`: `sig < maxPubSig`).
pub trait SST_Evt: Send + Sync + 'static {
    fn sig(&self) -> u16;
}

/// Pool backing for a pooled `EvtRef`. All methods are invoked
/// through a live handle; the pool owns the slot storage and the
/// reference count.
pub(crate) trait SST_EvtRecycle<E>: Sync
where
    E: Send + Sync + 'static,
{
    /// Borrow the slot value while at least one handle is alive.
    fn evt(&self, slot: u16) -> &E;
    /// Increment the slot reference count.
    fn share(&self, slot: u16);
    /// Decrement the slot reference count; the last handle recycles it.
    fn recycle(&self, slot: u16);
}

enum EvtInner<E>
where
    E: Send + Sync + 'static,
{
    Static(&'static E),
    Pooled {
        pool: &'static dyn SST_EvtRecycle<E>,
        slot: u16,
    },
}

/// Static or pooled event handle. `Clone` shares a pooled slot
/// (`refCtr++`); last `Drop` recycles. Not `Copy`.
pub struct EvtRef<E>
where
    E: Send + Sync + 'static,
{
    inner: EvtInner<E>,
}

impl<E> EvtRef<E>
where
    E: Send + Sync + 'static,
{
    pub fn fromStatic(evt: &'static E) -> Self {
        Self {
            inner: EvtInner::Static(evt),
        }
    }

    pub(crate) fn fromPooled(
        pool: &'static dyn SST_EvtRecycle<E>,
        slot: u16,
    ) -> Self {
        Self {
            inner: EvtInner::Pooled { pool, slot },
        }
    }

    /// Borrow the event. Not an `EvtRef` — see `SST_TaskHandler::dispatch`.
    pub fn asEvt(&self) -> &E {
        match &self.inner {
            EvtInner::Static(e) => e,
            EvtInner::Pooled { pool, slot } => pool.evt(*slot),
        }
    }
}

impl<E> Clone for EvtRef<E>
where
    E: Send + Sync + 'static,
{
    fn clone(&self) -> Self {
        match &self.inner {
            EvtInner::Static(e) => Self::fromStatic(e),
            EvtInner::Pooled { pool, slot } => {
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
        if let EvtInner::Pooled { pool, slot } = &self.inner {
            pool.recycle(*slot);
        }
    }
}
