//! Sleeps kept by the task that drives a silo.

#![expect(
    clippy::redundant_pub_crate,
    reason = "rustc's unreachable_pub asks for pub(crate) on crate-internal items"
)]

use alloc::collections::BTreeMap;
use alloc::rc::Rc;
use alloc::rc::Weak;
use core::fmt;
use core::future::Future;
use core::pin::Pin;
use core::task::Context;
use core::task::Poll;
use core::task::Waker;

use embassy_time::Instant;
use embassy_time::Timer;
use teatro_silo::Capacity;
use teatro_silo::Channels as _;

use crate::EmbassyChannels;
use crate::EmbassyReceiver;
use crate::EmbassySender;
use crate::channel::Place;

/// What a [`Sleep`] asks of the [`Sleepers`]: to wake `waker` at `at`,
/// unless `awaited` is gone by then.
struct Asked {
    at: Instant,
    waker: Waker,
    awaited: Weak<()>,
}

/// Makes the sleeps of one binding.
#[derive(Clone)]
pub(crate) struct Sleeps<const T: usize>(EmbassySender<Asked, T>);

impl<const T: usize> Sleeps<T> {
    pub(crate) fn until(&self, at: Instant) -> Sleep<T> {
        Sleep {
            at,
            place: self.0.place(),
            sleeps: self.clone(),
            asked: None,
        }
    }
}

/// Ends at an instant of embassy's clock, once the task running
/// [`drive`](crate::drive) wakes it; see [Sleeping](crate#sleeping).
#[must_use = "futures do nothing unless polled"]
pub struct Sleep<const T: usize> {
    at: Instant,
    sleeps: Sleeps<T>,
    /// Has it woken once there is room to ask, while it lives.
    place: Place<Asked, T>,
    /// The waker the driving task was last given, and what tells it that
    /// this sleep still wants it woken.
    asked: Option<(Waker, Rc<()>)>,
}

impl<const T: usize> fmt::Debug for Sleep<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Sleep")
            .field("at", &self.at)
            .finish_non_exhaustive()
    }
}

impl<const T: usize> Future for Sleep<T> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let Self {
            at,
            sleeps,
            place,
            asked,
        } = self.get_mut();
        if *at <= Instant::now() {
            return Poll::Ready(());
        }
        let last = asked.as_ref();
        if last.is_some_and(|(waker, _)| waker.will_wake(cx.waker())) {
            return Poll::Pending;
        }
        let room = sleeps.0.poll_reserve(place, cx);
        let Poll::Ready(Some(room)) = room else {
            return Poll::Pending;
        };
        let awaited = Rc::new(());
        EmbassyChannels::send(
            room,
            Asked {
                at: *at,
                waker: cx.waker().clone(),
                awaited: Rc::downgrade(&awaited),
            },
        );
        *asked = Some((cx.waker().clone(), awaited));
        Poll::Pending
    }
}

/// Every sleep of a binding that waits, and the one embassy timer that
/// waits for the earliest of them.
pub(crate) struct Sleepers<const T: usize> {
    asked: EmbassyReceiver<Asked, T>,
    /// By deadline, then in the order they asked.
    waiting: BTreeMap<(Instant, u64), (Waker, Weak<()>)>,
    next: u64,
    /// How many may wait before the dropped ones among them are forgotten.
    room: usize,
    timer: Option<(Instant, Timer)>,
}

impl<const T: usize> Sleepers<T> {
    pub(crate) fn new() -> (Sleeps<T>, Self) {
        let (sleeps, asked) = EmbassyChannels::channel(Capacity::Unbounded);
        let sleepers = Self {
            asked,
            waiting: BTreeMap::new(),
            next: 0,
            room: 0,
            timer: None,
        };
        (Sleeps(sleeps), sleepers)
    }

    /// Takes in the sleeps that asked, wakes those that are due, and has
    /// `cx` woken by the next to ask or to be due.
    pub(crate) fn poll(&mut self, cx: &mut Context<'_>) {
        loop {
            while let Poll::Ready(Some(asked)) = EmbassyChannels::poll_recv(&mut self.asked, cx) {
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
