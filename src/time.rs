//============================================================================
// Copyright (C) 2026 Sunny Matato
//============================================================================
use crate::evt::EvtRef;
use crate::pubsub::SST_Inbox;
use crate::sst::{
    Locked, SST_Kernel, SST_Task, SST_TaskHandler, withCritical,
};

/// C `timeEvt_head`: one list per event type / kernel. BSP tick
/// calls `tick`; that is C `SST_TimeEvt_tick`.
struct TickerState<E, P>
where
    E: Send + Sync + 'static,
    P: SST_Kernel,
{
    /// Main armed list (C `timeEvt_head`).
    head: Option<&'static SST_TimeEvt<E, P>>,
    /// Newly armed list (C `freshHead`), appended when a tick reaches
    /// the end of the main list so `arm` never mutates the list being
    /// traversed.
    freshHead: Option<&'static SST_TimeEvt<E, P>>,
}

pub struct SST_Ticker<E, P>
where
    E: Send + Sync + 'static,
    P: SST_Kernel,
{
    state: Locked<TickerState<E, P>, P>,
}

/// Static time event (C `SST_TimeEvt`). Posts `EvtRef::fromStatic`;
/// not a pool slot. `ctor` bakes the signal (the `'static E`) and
/// destination AO. `arm` links into the ticker's fresh list; `tick`
/// unlinks one-shot and disarmed events. `SST_TimeEvt_tick` is
/// `SST_Ticker::tick`.
///
/// Keep this object as a sibling `'static`, not a field of
/// `SST_TaskHandler` (RTC moves `H`) and not inside the HSM `Ctx`.
/// The AO wrapper holds `&'static Self` beside `Hsm<Ctx>` — see
/// blinky `BlinkyTimeEvt`.
struct TimeEvtState<E, P>
where
    E: Send + Sync + 'static,
    P: SST_Kernel,
{
    evt: Option<&'static E>,
    task: Option<&'static dyn SST_Inbox<E>>,
    ticker: Option<&'static SST_Ticker<E, P>>,
    ctr: u16,
    interval: u16,
    next: Option<&'static SST_TimeEvt<E, P>>,
    linked: bool,
}

pub struct SST_TimeEvt<E, P>
where
    E: Send + Sync + 'static,
    P: SST_Kernel,
{
    state: Locked<TimeEvtState<E, P>, P>,
}

enum TickStep<E>
where
    E: Send + Sync + 'static,
{
    Done,
    Continue,
    Fire(&'static E, &'static dyn SST_Inbox<E>),
}

impl<E, P> SST_Ticker<E, P>
where
    E: Send + Sync + 'static,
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
        prev: Option<&'static SST_TimeEvt<E, P>>,
        next: Option<&'static SST_TimeEvt<E, P>>,
        cs: &P::CritGuard,
    ) {
        match prev {
            Some(p) => p.state.borrowMut(cs).next = next,
            None => self.state.borrowMut(cs).head = next,
        }
    }

    /// C `SST_TimeEvt_tick`. Post is outside the Critical Section.
    pub fn tick(&'static self) {
        let mut prev: Option<&'static SST_TimeEvt<E, P>> = None;
        loop {
            let (new_prev, step) = withCritical::<P, _>(|cs| {
                let mut cur = match prev {
                    Some(p) => p.state.borrowMut(cs).next,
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
                let te = cur.expect("current time evt");

                let (unlink, next, fire, keep_prev) = {
                    let st = te.state.borrowMut(cs);
                    // Disarmed: unlink during this tick pass.
                    if st.ctr == 0 {
                        st.linked = false;
                        (true, st.next, None, false)
                    } else if st.ctr == 1 {
                        if st.interval != 0 {
                            // Periodic: reload and keep linked.
                            st.ctr = st.interval;
                            let evt = st.evt.expect("time evt ctor");
                            let task = st.task.expect("time evt ctor");
                            (false, None, Some((evt, task)), true)
                        } else {
                            // One-shot: auto-disarm and unlink.
                            st.ctr = 0;
                            st.linked = false;
                            let evt = st.evt.expect("time evt ctor");
                            let task = st.task.expect("time evt ctor");
                            (true, st.next, Some((evt, task)), false)
                        }
                    } else {
                        st.ctr -= 1;
                        (false, None, None, true)
                    }
                };

                if unlink {
                    self.setLink(prev, next, cs);
                }
                let new_prev = if keep_prev { Some(te) } else { prev };
                let step = match fire {
                    Some((evt, task)) => TickStep::Fire(evt, task),
                    None => TickStep::Continue,
                };
                (new_prev, step)
            });
            prev = new_prev;
            match step {
                TickStep::Done => break,
                TickStep::Continue => {}
                TickStep::Fire(evt, task) => {
                    task.postTo(EvtRef::fromStatic(evt));
                }
            }
        }
    }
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
                ticker: None,
                ctr: 0,
                interval: 0,
                next: None,
                linked: false,
            }),
        }
    }

    /// C `SST_TimeEvt_ctor`: bind static signal + AO. Call once, from
    /// the AO wrapper (`init` / `ctorArm`), not from HSM handlers.
    /// Linking happens at the first `arm`.
    pub fn ctor<H, const Q: usize>(
        &'static self,
        ticker: &'static SST_Ticker<E, P>,
        evt: &'static E,
        task: &'static SST_Task<H, P, Q>,
    ) where
        H: SST_TaskHandler<Evt = E>,
    {
        let constructed = withCritical::<P, _>(|cs| {
            let st = self.state.borrowMut(cs);
            if st.ticker.is_some() {
                return true;
            }
            st.ticker = Some(ticker);
            st.evt = Some(evt);
            st.task = Some(task);
            false
        });
        if constructed {
            panic!("time evt already constructed");
        }
    }

    /// Arm with `ctr` ticks; `interval == 0` is one-shot. Matches C
    /// `SST_TimeEvt_arm`: `ctr != 0`, must not already be armed.
    pub fn arm(&'static self, ctr: u16, interval: u16) {
        assert!(ctr != 0, "time evt arm ctr == 0");
        let bad = withCritical::<P, _>(|cs| {
            let st = self.state.borrowMut(cs);
            let Some(ticker) = st.ticker else {
                return 1u8; // before ctor
            };
            if st.ctr != 0 {
                return 2u8; // already armed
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
            if st.ticker.is_none() {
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
