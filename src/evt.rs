//============================================================================
// Copyright (C) 2026 Sunny Matato
//============================================================================
use core::ptr::NonNull;

/// Event identity for `SST_PubSub`. 0 is invalid; publishable
/// signals are `1..SIGS`.
pub trait SST_Evt: Send + Sync + 'static {
    fn sig(&self) -> u16;
}

/// Return a pooled slot. Last handle takes the event out under the
/// Critical Section and drops it after leaving the Critical Section.
pub(crate) trait SST_EvtRecycle: Sync {
    /// Must not panic.
    fn recycle(&self, slot: usize);
    fn share(&self, slot: usize);
}

enum EvtInner<E>
where
    E: Send + Sync + 'static,
{
    Static(&'static E),
    Pooled {
        pool: &'static dyn SST_EvtRecycle,
        slot: u16,
        ptr: NonNull<E>,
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

// SAFETY: `Static` is a shared `&'static`. `Pooled` shares a slot
// whose `refCtr` is the live-handle count. `asEvt` only reads;
// `alloc` writes only when `refCtr == 0`. `E: Send + Sync`.
unsafe impl<E> Send for EvtRef<E> where E: Send + Sync + 'static {}
unsafe impl<E> Sync for EvtRef<E> where E: Send + Sync + 'static {}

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
        pool: &'static dyn SST_EvtRecycle,
        slot: u16,
        ptr: NonNull<E>,
    ) -> Self {
        Self {
            inner: EvtInner::Pooled { pool, slot, ptr },
        }
    }

    /// Borrow the event. Not an `EvtRef` — see `SST_TaskHandler::dispatch`.
    pub fn asEvt(&self) -> &E {
        match &self.inner {
            EvtInner::Static(e) => e,
            EvtInner::Pooled { ptr, .. } => {
                // SAFETY: `refCtr > 0` for this slot until last Drop.
                unsafe { ptr.as_ref() }
            }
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
            EvtInner::Pooled { pool, slot, ptr } => {
                pool.share(*slot as usize);
                Self::fromPooled(*pool, *slot, *ptr)
            }
        }
    }
}

impl<E> Drop for EvtRef<E>
where
    E: Send + Sync + 'static,
{
    fn drop(&mut self) {
        if let EvtInner::Pooled { pool, slot, .. } = &self.inner {
            pool.recycle(*slot as usize);
        }
    }
}
