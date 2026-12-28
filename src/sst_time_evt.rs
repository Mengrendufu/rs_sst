//============================================================================
// Copyright (C) 2026 Sunny Matato
//============================================================================
use crate::sst_evt::EvtRef;
use crate::sst_kernel::{Locked, SST_Kernel, withCritical};
use crate::sst_task::SST_TaskImpl;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum SST_TimeTick {
    Keep,
    Remove,
    Fire,
    RemoveFire,
}

pub trait SST_TimeNode<P: SST_Kernel>: Sync {
    fn next(&self, cs: &P::CritGuard) -> Option<&'static dyn SST_TimeNode<P>>;
    fn setNext(&'static self, next: Option<&'static dyn SST_TimeNode<P>>, cs: &P::CritGuard);
    fn tick(&'static self, cs: &P::CritGuard) -> SST_TimeTick;
    fn fire(&'static self);
}

struct TickerState<P>
where
    P: SST_Kernel,
{
    head: Option<&'static dyn SST_TimeNode<P>>,
    freshHead: Option<&'static dyn SST_TimeNode<P>>,
}

pub struct SST_Ticker<P>
where
    P: SST_Kernel,
{
    state: Locked<TickerState<P>, P>,
}

enum TickStep<P>
where
    P: SST_Kernel,
{
    Done,
    Continue,
    Fire(&'static dyn SST_TimeNode<P>),
}

impl<P> SST_Ticker<P>
where
    P: SST_Kernel,
{
    pub const fn new() -> Self {
        Self {
            state: Locked::new(TickerState {
                head: None,
                freshHead: None,
            }),
        }
    }

    fn setLink(
        &'static self,
        prev: Option<&'static dyn SST_TimeNode<P>>,
        next: Option<&'static dyn SST_TimeNode<P>>,
        cs: &P::CritGuard,
    ) {
        match prev {
            Some(node) => node.setNext(next, cs),
            None => self.state.borrowMut(cs).head = next,
        }
    }

    pub fn tick(&'static self) {
        let mut prev: Option<&'static dyn SST_TimeNode<P>> = None;
        loop {
            let (new_prev, step) = withCritical::<P, _>(|cs| {
                let mut cur = match prev {
                    Some(node) => node.next(cs),
                    None => self.state.borrowMut(cs).head,
                };
                if cur.is_none() {
                    let fresh = self.state.borrowMut(cs).freshHead.take();
                    let Some(fresh) = fresh else {
                        return (prev, TickStep::Done);
                    };
                    self.setLink(prev, Some(fresh), cs);
                    cur = Some(fresh);
                }
                let node = cur.expect("current time node");
                let tick = node.tick(cs);
                match tick {
                    SST_TimeTick::Keep => (Some(node), TickStep::Continue),
                    SST_TimeTick::Fire => (Some(node), TickStep::Fire(node)),
                    SST_TimeTick::Remove => {
                        let next = node.next(cs);
                        self.setLink(prev, next, cs);
                        node.setNext(None, cs);
                        (prev, TickStep::Continue)
                    }
                    SST_TimeTick::RemoveFire => {
                        let next = node.next(cs);
                        self.setLink(prev, next, cs);
                        node.setNext(None, cs);
                        (prev, TickStep::Fire(node))
                    }
                }
            });
            prev = new_prev;
            match step {
                TickStep::Done => break,
                TickStep::Continue => {}
                TickStep::Fire(node) => node.fire(),
            }
        }
    }
}

struct TimeEvtState<E, P>
where
    E: Send + Sync + 'static,
    P: SST_Kernel,
{
    evt: Option<&'static E>,
    task: Option<&'static dyn SST_TaskImpl<Event = E>>,
    ctr: u16,
    interval: u16,
    next: Option<&'static dyn SST_TimeNode<P>>,
    linked: bool,
}

pub struct SST_TimeEvt<E, P>
where
    E: Send + Sync + 'static,
    P: SST_Kernel,
{
    state: Locked<TimeEvtState<E, P>, P>,
}

impl<E, P> SST_TimeEvt<E, P>
where
    E: Send + Sync + 'static,
    P: SST_Kernel,
{
    pub const fn new() -> Self {
        Self {
            state: Locked::new(TimeEvtState {
                evt: None,
                task: None,
                ctr: 0,
                interval: 0,
                next: None,
                linked: false,
            }),
        }
    }

    pub fn ctor(&'static self, evt: &'static E, task: &'static dyn SST_TaskImpl<Event = E>) {
        let constructed = withCritical::<P, _>(|cs| {
            let st = self.state.borrowMut(cs);
            if st.evt.is_some() {
                return true;
            }
            st.evt = Some(evt);
            st.task = Some(task);
            false
        });
        if constructed {
            panic!("time evt already constructed");
        }
    }

    pub fn arm(&'static self, ticker: &'static SST_Ticker<P>, ctr: u16, interval: u16) {
        assert!(ctr != 0, "time evt arm ctr == 0");
        let bad = withCritical::<P, _>(|cs| {
            let st = self.state.borrowMut(cs);
            if st.evt.is_none() {
                return 1u8;
            }
            if st.ctr != 0 {
                return 2u8;
            }
            st.ctr = ctr;
            st.interval = interval;
            if !st.linked {
                let fresh = ticker.state.borrowMut(cs).freshHead;
                st.next = fresh;
                st.linked = true;
                ticker.state.borrowMut(cs).freshHead = Some(self);
            }
            0u8
        });
        match bad {
            0 => {}
            1 => panic!("time evt before ctor"),
            _ => panic!("time evt already armed"),
        }
    }

    pub fn disarm(&self) -> bool {
        let res = withCritical::<P, _>(|cs| {
            let st = self.state.borrowMut(cs);
            if st.evt.is_none() {
                return Err(());
            }
            let armed = st.ctr != 0;
            st.ctr = 0;
            st.interval = 0;
            Ok(armed)
        });
        match res {
            Ok(armed) => armed,
            Err(()) => panic!("time evt before ctor"),
        }
    }
}

impl<E, P> SST_TimeNode<P> for SST_TimeEvt<E, P>
where
    E: Send + Sync + 'static,
    P: SST_Kernel,
{
    fn next(&self, cs: &P::CritGuard) -> Option<&'static dyn SST_TimeNode<P>> {
        self.state.borrowMut(cs).next
    }

    fn setNext(&'static self, next: Option<&'static dyn SST_TimeNode<P>>, cs: &P::CritGuard) {
        self.state.borrowMut(cs).next = next;
    }

    fn tick(&'static self, cs: &P::CritGuard) -> SST_TimeTick {
        let st = self.state.borrowMut(cs);
        if st.ctr == 0 {
            st.linked = false;
            return SST_TimeTick::Remove;
        }
        if st.ctr == 1 {
            if st.interval != 0 {
                st.ctr = st.interval;
                return SST_TimeTick::Fire;
            }
            st.ctr = 0;
            st.linked = false;
            return SST_TimeTick::RemoveFire;
        }
        st.ctr -= 1;
        SST_TimeTick::Keep
    }

    fn fire(&'static self) {
        let (evt, task) = withCritical::<P, _>(|cs| {
            let st = self.state.borrowMut(cs);
            (
                st.evt.expect("time evt ctor"),
                st.task.expect("time evt ctor"),
            )
        });
        task.post(EvtRef::fromStatic(evt));
    }
}
