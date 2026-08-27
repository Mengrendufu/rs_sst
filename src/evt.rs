//============================================================================
// Copyright (C) 2026 Sunny Matato
//============================================================================

/// Handle to a `'static` event. Pool recycle is a later component;
/// this shape stays a borrowed static until then.
#[derive(Clone, Copy)]
pub struct EvtRef<E>
where
    E: Sync + 'static,
{
    inner: &'static E,
}

impl<E> EvtRef<E>
where
    E: Sync + 'static,
{
    pub fn fromStatic(evt: &'static E) -> Self {
        Self { inner: evt }
    }

    pub fn asEvt(&self) -> &E {
        self.inner
    }
}
