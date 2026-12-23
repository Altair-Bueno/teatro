//! Senders waiting for room, in every order of a few events. After each:
//!
//! - a reservation that still waits while there is room, or while the channel
//!   is closed, was woken since it was last polled;
//! - no wake happened unless the event gave room back or closed;
//! - a reservation that waits and was not woken keeps one waker, its last, and
//!   no other waker is kept.

use alloc::boxed::Box;
use alloc::sync::Arc;
use alloc::task::Wake;
use alloc::vec::Vec;
use core::future::Future as _;
use core::task::Context;
use core::task::Waker;
use std::sync::mpsc;
use std::sync::mpsc::Sender;

use teatro_embassy::EmbassyChannels;
use teatro_silo::Capacity;
use teatro_silo::Channels as _;

/// Holds fewer values than there are senders waiting.
type Small = EmbassyChannels<2>;

#[derive(Clone, Copy, Debug)]
enum Event {
    Poll(usize),
    /// Polled with another waker than before.
    Move(usize),
    /// Dropped while it waits.
    Leave(usize),
    /// A permit taken and dropped unused.
    Take,
    Receive,
    Close,
    DropReceiver,
}

/// Reports which waker of which reservation was woken.
struct Tally {
    waiter: usize,
    generation: usize,
    woken: Sender<(usize, usize)>,
}

impl Wake for Tally {
    fn wake(self: Arc<Self>) {
        let _gone = self.woken.send((self.waiter, self.generation));
    }
}

struct Waiter<F> {
    reserving: Option<core::pin::Pin<Box<F>>>,
    tally: Arc<Tally>,
    woken: bool,
}

/// What holds of the reservation `at` after each event, with the channel full
/// or not.
fn assert_waits_well<F>(at: usize, waiter: &Waiter<F>, full: bool, after: Option<&[Event]>) {
    let waits = waiter.reserving.is_some();
    assert!(
        !waits || full || waiter.woken,
        "{at} sleeps through its news: {after:?}"
    );
    let kept = usize::from(waits && !waiter.woken);
    assert_eq!(
        Arc::strong_count(&waiter.tally),
        1 + kept,
        "wakers kept for {at}: {after:?}"
    );
}

/// Plays `events` on `waiters` reservations that wait for a full channel.
/// Returns whether each event could happen.
fn replay(waiters: usize, events: &[Event]) -> bool {
    let (sender, receiver) = Small::channel::<()>(Capacity::Unbounded);
    while Small::try_send(&sender, ()).is_ok() {}
    let mut receiver = Some(receiver);
    let (woken, wakes) = mpsc::channel();
    let tally = |waiter, generation| {
        Arc::new(Tally {
            waiter,
            generation,
            woken: woken.clone(),
        })
    };
    let mut replaced = Vec::new();
    let mut waiting: Vec<_> = (0..waiters)
        .map(|waiter| Waiter {
            reserving: Some(Box::pin(Small::reserve(&sender))),
            tally: tally(waiter, 0),
            woken: false,
        })
        .collect();
    let first = (0..waiters).map(Event::Poll);
    for (step, event) in first.chain(events.iter().copied()).enumerate() {
        let mut freed = false;
        match event {
            Event::Poll(at) | Event::Move(at) => {
                let Some(waiter) = waiting.get_mut(at) else {
                    return false;
                };
                let Some(reserving) = waiter.reserving.as_mut() else {
                    return false;
                };
                if matches!(event, Event::Move(_)) {
                    let next = tally(at, waiter.tally.generation + 1);
                    replaced.push(core::mem::replace(&mut waiter.tally, next));
                }
                waiter.woken = false;
                let tallying = Waker::from(Arc::clone(&waiter.tally));
                let polled = reserving.as_mut().poll(&mut Context::from_waker(&tallying));
                if let core::task::Poll::Ready(permit) = polled {
                    if let Some(permit) = permit {
                        Small::send(permit, ());
                    }
                    waiter.reserving = None;
                }
            }
            Event::Leave(at) => {
                let Some(waiter) = waiting.get_mut(at) else {
                    return false;
                };
                if waiter.reserving.take().is_none() {
                    return false;
                }
            }
            Event::Take => freed = Small::try_reserve(&sender).is_some(),
            Event::Receive => {
                let Some(receiver) = receiver.as_mut() else {
                    return false;
                };
                freed = Small::try_recv(receiver).is_some();
            }
            Event::Close => {
                let Some(receiver) = receiver.as_mut() else {
                    return false;
                };
                Small::close(receiver);
                freed = true;
            }
            Event::DropReceiver => {
                if receiver.take().is_none() {
                    return false;
                }
                freed = true;
            }
        }
        let after = events.get(..(step + 1).saturating_sub(waiters));
        for (at, generation) in wakes.try_iter() {
            assert!(freed, "{at} was woken for no reason: {after:?}");
            if let Some(waiter) = waiting.get_mut(at) {
                assert_eq!(generation, waiter.tally.generation, "old waker: {after:?}");
                assert!(!waiter.woken, "{at} was woken twice: {after:?}");
                waiter.woken = true;
            }
        }
        let full = Small::room(&sender) == Some(0);
        for (at, waiter) in waiting.iter().enumerate() {
            // The first polls come one by one.
            if step < at {
                continue;
            }
            assert_waits_well(at, waiter, full, after);
        }
        for old in &replaced {
            assert_eq!(Arc::strong_count(old), 1, "old waker kept: {after:?}");
        }
    }
    true
}

/// Every order of at most `left` more events after `events`.
fn explore(waiters: usize, events: &mut Vec<Event>, left: usize) {
    if !replay(waiters, events) || left == 0 {
        return;
    }
    let each = (0..waiters).flat_map(|at| [Event::Poll(at), Event::Move(at), Event::Leave(at)]);
    let others = [
        Event::Take,
        Event::Receive,
        Event::Close,
        Event::DropReceiver,
    ];
    for event in each.chain(others) {
        events.push(event);
        explore(waiters, events, left - 1);
        events.pop();
    }
}

#[test]
fn every_order_of_events_forgets_none_of_three_waiting_senders() {
    explore(3, &mut Vec::new(), 5);
}

#[test]
fn every_order_of_events_forgets_none_of_four_waiting_senders() {
    explore(4, &mut Vec::new(), 4);
}

#[test]
fn every_order_of_events_forgets_none_of_five_waiting_senders() {
    explore(5, &mut Vec::new(), 4);
}
