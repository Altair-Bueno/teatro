//! Sleeps kept by the task that drives a silo.

#![expect(
    clippy::redundant_pub_crate,
    reason = "rustc's unreachable_pub asks for pub(crate) on crate-internal items"
)]

use alloc::collections::BTreeMap;
use alloc::rc::Rc;
use alloc::rc::Weak;
use alloc::vec::Vec;
use core::fmt;
use core::future::Future;
use core::mem;
use core::pin::Pin;
use core::task::Context;
use core::task::Poll;
use core::task::Waker;

use embassy_time::Instant;
use embassy_time::Timer;

use crate::lent::Lent;

/// What a [`Sleep`] asks of the [`Sleepers`]: to wake `waker` at `at`,
/// unless `awaited` is gone by then.
struct Asked {
    at: Instant,
    waker: Waker,
    awaited: Weak<()>,
}

/// What the sleeps asked since the driving task last looked. They never wait
/// for room, since one that is kept without being polled would hold the place
/// that others need.
#[derive(Default)]
struct Asks {
    asked: Vec<Asked>,
    /// How many may ask before the dropped ones among them are forgotten, as
    /// the driving task may not run for long.
    room: usize,
    /// The driving task's, until the next sleep to ask wakes it. No channel
    /// keeps it, as embassy's run it while they are borrowed, and it may poll
    /// the driving task at once.
    driver: Option<Waker>,
    /// Whether the [`Sleepers`] are gone. They wake the sleeps while they still
    /// hold this, and a waker may poll its sleep at once.
    over: bool,
}

/// Makes the sleeps of one binding.
#[derive(Clone)]
pub(crate) struct Sleeps(Weak<Lent<Asks>>);

impl Sleeps {
    pub(crate) fn until(&self, at: Instant) -> Sleep {
        Sleep {
            at,
            sleeps: self.clone(),
            asked: None,
        }
    }

    /// Leaves `ask` to the driving task and wakes it, if there still is one.
    fn ask(&self, ask: Asked) {
        let Some(asks) = self.0.upgrade() else {
            return;
        };
        let taken = asks.with(|asks| {
            let mut dropped = Vec::new();
            if asks.asked.len() >= asks.room {
                let gone = |asked: &mut Asked| asked.awaited.strong_count() == 0;
                dropped.extend(asks.asked.extract_if(.., gone));
                asks.room = asks.asked.len() * 2 + 1;
            }
            asks.asked.push(ask);
            (asks.driver.take(), dropped)
        });
        let Some((driver, _dropped_with_the_list_back)) = taken else {
            return;
        };
        if let Some(driver) = driver {
            driver.wake();
        }
    }

    /// Whether the [`Sleepers`] are gone, so that nobody would end a sleep.
    fn is_over(&self) -> bool {
        let asks = self.0.upgrade();
        asks.is_none_or(|asks| asks.with(|asks| asks.over) == Some(true))
    }
}

/// Ends at an instant of embassy's clock, once the task running
/// [`drive`](crate::drive) wakes it, or at once when that task is over; see
/// [Sleeping](crate#sleeping).
#[must_use = "futures do nothing unless polled"]
pub struct Sleep {
    at: Instant,
    sleeps: Sleeps,
    /// The waker the driving task was last given, and what tells it that
    /// this sleep still wants it woken.
    asked: Option<(Waker, Rc<()>)>,
}

impl fmt::Debug for Sleep {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Sleep")
            .field("at", &self.at)
            .finish_non_exhaustive()
    }
}

impl Future for Sleep {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let Self { at, sleeps, asked } = self.get_mut();
        if *at <= Instant::now() {
            return Poll::Ready(());
        }
        if sleeps.is_over() {
            return Poll::Ready(());
        }
        let last = asked.as_ref();
        if last.is_some_and(|(waker, _)| waker.will_wake(cx.waker())) {
            return Poll::Pending;
        }
        let awaited = Rc::new(());
        let ask = Asked {
            at: *at,
            waker: cx.waker().clone(),
            awaited: Rc::downgrade(&awaited),
        };
        *asked = Some((cx.waker().clone(), awaited));
        sleeps.ask(ask);
        Poll::Pending
    }
}

/// Every sleep of a binding that waits, and the one embassy timer that
/// waits for the earliest of them.
pub(crate) struct Sleepers {
    asks: Rc<Lent<Asks>>,
    /// By deadline, then in the order they asked.
    waiting: BTreeMap<(Instant, u64), (Waker, Weak<()>)>,
    next: u64,
    /// How many may wait before the dropped ones among them are forgotten.
    room: usize,
    timer: Option<(Instant, Timer)>,
}

/// Ends the sleeps that wait: each finds that it is over once it is woken.
impl Drop for Sleepers {
    fn drop(&mut self) {
        let asked = self.asks.with(|asks| {
            asks.over = true;
            mem::take(&mut asks.asked)
        });
        for asked in asked.into_iter().flatten() {
            asked.waker.wake();
        }
        while let Some((_, (waker, _))) = self.waiting.pop_first() {
            waker.wake();
        }
    }
}

impl Sleepers {
    pub(crate) fn new() -> (Sleeps, Self) {
        let asks = Rc::new(Lent::new(Asks::default()));
        let sleeps = Sleeps(Rc::downgrade(&asks));
        let sleepers = Self {
            asks,
            waiting: BTreeMap::new(),
            next: 0,
            room: 0,
            timer: None,
        };
        (sleeps, sleepers)
    }

    /// Takes in the sleeps that asked, wakes those that are due, and has
    /// `cx` woken by the next to ask or to be due.
    pub(crate) fn poll(&mut self, cx: &mut Context<'_>) {
        loop {
            for asked in self.take_asked(cx) {
                self.keep(asked);
            }
            let Some(earliest) = self.wake_due(Instant::now()) else {
                self.timer = None;
                return;
            };
            if self.timer.as_ref().is_none_or(|(at, _)| *at != earliest) {
                self.timer = Some((earliest, Timer::at(earliest)));
            }
            let due = self
                .timer
                .as_mut()
                .map(|(_, timer)| Pin::new(timer).poll(cx));
            if due.is_none_or(|due| due.is_pending()) {
                return;
            }
        }
    }

    /// Takes what was asked, and has `cx` woken by the next to ask, also when
    /// that one does so before this turn is over.
    fn take_asked(&self, cx: &Context<'_>) -> Vec<Asked> {
        let waker = cx.waker().clone();
        let taken = self.asks.with(|asks| {
            let earlier = asks.driver.replace(waker);
            asks.room = 0;
            (mem::take(&mut asks.asked), earlier)
        });
        taken.map_or_default(|(asked, _dropped_with_the_list_back)| asked)
    }

    /// Keeps a sleep, first forgetting the dropped ones if they may have
    /// become as many as the others, so each is looked at a few times.
    fn keep(&mut self, asked: Asked) {
        if self.waiting.len() >= self.room {
            self.waiting
                .retain(|_, (_, awaited)| awaited.strong_count() > 0);
            self.room = self.waiting.len() * 2 + 1;
        }
        self.waiting
            .insert((asked.at, self.next), (asked.waker, asked.awaited));
        self.next += 1;
    }

    /// Wakes the sleeps due at `now`, and returns when the next one is.
    fn wake_due(&mut self, now: Instant) -> Option<Instant> {
        while let Some(first) = self.waiting.first_entry() {
            let at = first.key().0;
            let awaited = first.get().1.strong_count() > 0;
            if awaited && at > now {
                return Some(at);
            }
            let (waker, _) = first.remove();
            if awaited {
                waker.wake();
            }
        }
        None
    }
}
