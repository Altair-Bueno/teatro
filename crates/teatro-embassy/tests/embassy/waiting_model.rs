//! Senders waiting for room, in every order of a few events, next to a model
//! that says who waits in which order, who was given a place, and how many
//! places are free. After each event, the channel has done what the model says:
//!
//! - it woke those that the event serves or ends, in the order in which they
//!   waited, and nobody else;
//! - each poll and each attempt to receive returned what the model expects;
//! - it has as many places free, and refuses who does not wait if it has none;
//! - it keeps the last waker of each reservation that waits, and no other.
//!
//! At the end of each order, an open channel has all its room again once
//! everybody left and the values were received.

use alloc::boxed::Box;
use alloc::sync::Arc;
use alloc::task::Wake;
use alloc::vec;
use alloc::vec::Vec;
use core::future::Future;
use core::mem;
use core::pin::Pin;
use core::task::Context;
use core::task::Poll;
use core::task::Waker;
use std::sync::mpsc;
use std::sync::mpsc::Receiver;
use std::sync::mpsc::Sender;

use teatro_embassy::EmbassyChannels;
use teatro_embassy::EmbassyPermit;
use teatro_embassy::EmbassyReceiver;
use teatro_embassy::EmbassySender;
use teatro_silo::Capacity;
use teatro_silo::Channels as _;

const LIMIT: usize = 2;

/// Holds fewer values than there are senders waiting.
type Small = EmbassyChannels<LIMIT>;

#[derive(Clone, Copy, Debug)]
enum Event {
    /// Polled, as a new reservation if it has none. A permit it gets is held.
    Poll(usize),
    /// Polled with another waker while it waits.
    Move(usize),
    /// Its reservation is dropped.
    Leave(usize),
    /// Somebody who does not wait takes a permit and holds it.
    Hold,
    /// The permit held longest is dropped unused.
    Release,
    /// The permit held longest is used.
    Spend,
    Receive,
    Close,
    DropReceiver,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum State {
    New,
    Waiting,
    Given,
    Ended,
}

/// What the channel should do.
struct Model {
    states: Vec<State>,
    /// Those that wait, the first to be served first.
    line: Vec<usize>,
    free: usize,
    queued: usize,
    held: usize,
    open: bool,
    receiver: bool,
    /// Whom the event at hand wakes.
    woken: Vec<usize>,
}

impl Model {
    /// A channel full of values.
    fn full(waiters: usize) -> Self {
        Self {
            states: vec![State::New; waiters],
            line: Vec::new(),
            free: 0,
            queued: LIMIT,
            held: 0,
            open: true,
            receiver: true,
            woken: Vec::new(),
        }
    }

    fn state(&self, at: usize) -> Option<State> {
        self.states.get(at).copied()
    }

    fn enter(&mut self, at: usize, state: State) {
        if let Some(old) = self.states.get_mut(at) {
            *old = state;
        }
    }

    /// Whether `event` can happen and does something to look at.
    fn allows(&self, event: Event) -> bool {
        match event {
            Event::Poll(at) => self.state(at).is_some(),
            Event::Move(at) => self.state(at) == Some(State::Waiting),
            Event::Leave(at) => self.state(at).is_some_and(|state| state != State::New),
            Event::Hold => self.open && self.free > 0,
            Event::Release | Event::Spend => self.held > 0,
            Event::Close => self.open,
            Event::Receive | Event::DropReceiver => self.receiver,
        }
    }

    fn give_back(&mut self) {
        if !self.open {
            return;
        }
        if self.line.is_empty() {
            self.free += 1;
            return;
        }
        let first = self.line.remove(0);
        self.enter(first, State::Given);
        self.woken.push(first);
    }

    fn end(&mut self) {
        self.open = false;
        self.woken.append(&mut self.line);
        for state in &mut self.states {
            if *state != State::New {
                *state = State::Ended;
            }
        }
    }

    /// `Ready` with whether there is a permit.
    fn poll(&mut self, at: usize) -> Poll<bool> {
        let state = self.state(at);
        if !self.open {
            self.enter(at, State::New);
            return Poll::Ready(false);
        }
        let given = state == Some(State::Given);
        let takes = state == Some(State::New) && self.free > 0;
        if given || takes {
            self.free -= usize::from(takes);
            self.held += 1;
            self.enter(at, State::New);
            return Poll::Ready(true);
        }
        if state == Some(State::New) {
            self.line.push(at);
            self.enter(at, State::Waiting);
        }
        Poll::Pending
    }

    fn leave(&mut self, at: usize) {
        let state = self.state(at);
        self.enter(at, State::New);
        self.line.retain(|other| *other != at);
        if state == Some(State::Given) {
            self.give_back();
        }
    }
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

type Permit<'a> = EmbassyPermit<'a, (), LIMIT>;

struct Waiter<'a> {
    reserving: Option<Pin<Box<dyn Future<Output = Option<Permit<'a>>> + 'a>>>,
    tally: Arc<Tally>,
}

/// A channel, everybody who uses it, and the model of both.
struct Play<'a> {
    model: Model,
    sender: &'a EmbassySender<(), LIMIT>,
    receiver: Option<EmbassyReceiver<(), LIMIT>>,
    waiters: Vec<Waiter<'a>>,
    held: Vec<Permit<'a>>,
    /// The wakers that were replaced.
    replaced: Vec<Arc<Tally>>,
    wakes: Receiver<(usize, usize)>,
}

impl<'a> Play<'a> {
    fn new(
        waiters: usize,
        sender: &'a EmbassySender<(), LIMIT>,
        receiver: EmbassyReceiver<(), LIMIT>,
    ) -> Self {
        while Small::try_send(sender, ()).is_ok() {}
        let (woken, wakes) = mpsc::channel();
        let tally = |waiter| {
            Arc::new(Tally {
                waiter,
                generation: 0,
                woken: woken.clone(),
            })
        };
        Self {
            model: Model::full(waiters),
            sender,
            receiver: Some(receiver),
            waiters: (0..waiters)
                .map(|waiter| Waiter {
                    reserving: None,
                    tally: tally(waiter),
                })
                .collect(),
            held: Vec::new(),
            replaced: Vec::new(),
            wakes,
        }
    }

    fn poll(&mut self, at: usize) {
        let expected = self.model.poll(at);
        let sender = self.sender;
        let Some(waiter) = self.waiters.get_mut(at) else {
            return;
        };
        let reserving = waiter
            .reserving
            .get_or_insert_with(|| Box::pin(Small::reserve(sender)));
        let waker = Waker::from(Arc::clone(&waiter.tally));
        let polled = reserving.as_mut().poll(&mut Context::from_waker(&waker));
        let got = match &polled {
            Poll::Ready(permit) => Poll::Ready(permit.is_some()),
            Poll::Pending => Poll::Pending,
        };
        assert_eq!(got, expected, "whether {at} got a permit");
        if let Poll::Ready(permit) = polled {
            waiter.reserving = None;
            self.held.extend(permit);
        }
    }

    fn another_waker(&mut self, at: usize) {
        if let Some(waiter) = self.waiters.get_mut(at) {
            let next = Arc::new(Tally {
                waiter: at,
                generation: waiter.tally.generation + 1,
                woken: waiter.tally.woken.clone(),
            });
            self.replaced.push(mem::replace(&mut waiter.tally, next));
        }
    }

    fn receive(&mut self) {
        let received = self.receiver.as_mut().and_then(Small::try_recv).is_some();
        assert_eq!(received, self.model.queued > 0, "whether a value came");
        if received {
            self.model.queued -= 1;
            self.model.give_back();
        }
    }

    fn happen(&mut self, event: Event) {
        match event {
            Event::Poll(at) => self.poll(at),
            Event::Move(at) => {
                self.another_waker(at);
                self.poll(at);
            }
            Event::Leave(at) => {
                self.model.leave(at);
                if let Some(waiter) = self.waiters.get_mut(at) {
                    waiter.reserving = None;
                }
            }
            Event::Hold => {
                self.model.free -= 1;
                self.model.held += 1;
                self.held.extend(Small::try_reserve(self.sender));
            }
            Event::Release => {
                self.model.held -= 1;
                self.model.give_back();
                drop(self.held.remove(0));
            }
            Event::Spend => {
                self.model.held -= 1;
                self.model.queued += usize::from(self.model.open);
                Small::send(self.held.remove(0), ());
            }
            Event::Receive => self.receive(),
            Event::Close => {
                self.model.end();
                if let Some(receiver) = &mut self.receiver {
                    Small::close(receiver);
                }
            }
            Event::DropReceiver => {
                self.model.end();
                self.model.receiver = false;
                self.receiver = None;
            }
        }
    }

    /// Compares the channel with the model.
    fn check(&mut self) {
        let woken: Vec<_> = self.wakes.try_iter().collect();
        let expected: Vec<_> = mem::take(&mut self.model.woken)
            .into_iter()
            .filter_map(|at| Some((at, self.waiters.get(at)?.tally.generation)))
            .collect();
        assert_eq!(woken, expected, "who was woken, and by which of its wakers");
        assert_eq!(self.held.len(), self.model.held, "permits held");
        let free = self.model.open.then_some(self.model.free);
        assert_eq!(Small::room(self.sender), free, "places free");
        if free.is_none_or(|free| free == 0) {
            assert!(Small::try_reserve(self.sender).is_none(), "overtook");
            assert!(Small::try_send(self.sender, ()).is_err(), "overtook");
        }
        for (at, waiter) in self.waiters.iter().enumerate() {
            let waits = self.model.state(at) == Some(State::Waiting);
            let kept = Arc::strong_count(&waiter.tally) - 1;
            assert_eq!(kept, usize::from(waits), "wakers kept for {at}");
        }
        for old in &self.replaced {
            assert_eq!(Arc::strong_count(old), 1, "an old waker is kept");
        }
    }

    /// Everybody leaves, and the values are received.
    fn leave_all(&mut self) {
        for at in 0..self.waiters.len() {
            self.happen(Event::Leave(at));
            self.check();
        }
        while self.model.held > 0 {
            self.happen(Event::Release);
            self.check();
        }
        while self.model.receiver && self.model.queued > 0 {
            self.receive();
            self.check();
        }
        if self.model.open {
            assert_eq!(Small::room(self.sender), Some(LIMIT), "places were lost");
        }
    }
}

/// The events played, told only when the test fails.
struct Told<'a>(&'a [Event]);

impl Drop for Told<'_> {
    fn drop(&mut self) {
        assert!(!std::thread::panicking(), "{:?}", self.0);
    }
}

/// Plays `events` on a full channel, on which the first `waiting` of
/// `waiters` senders wait already. Returns whether each could happen.
fn replay(waiters: usize, waiting: usize, events: &[Event]) -> bool {
    let _told = Told(events);
    let (sender, receiver) = Small::channel(Capacity::Unbounded);
    let mut play = Play::new(waiters, &sender, receiver);
    for event in (0..waiting).map(Event::Poll).chain(events.iter().copied()) {
        if !play.model.allows(event) {
            return false;
        }
        play.happen(event);
        play.check();
    }
    play.leave_all();
    true
}

/// Every order of at most `left` more events after `events`.
fn explore(waiters: usize, waiting: usize, events: &mut Vec<Event>, left: usize) {
    if !replay(waiters, waiting, events) || left == 0 {
        return;
    }
    let each = (0..waiters).flat_map(|at| [Event::Poll(at), Event::Move(at), Event::Leave(at)]);
    let others = [
        Event::Hold,
        Event::Release,
        Event::Spend,
        Event::Receive,
        Event::Close,
        Event::DropReceiver,
    ];
    for event in each.chain(others) {
        events.push(event);
        explore(waiters, waiting, events, left - 1);
        events.pop();
    }
}

#[test]
fn every_order_of_events_serves_two_senders_in_line() {
    explore(2, 0, &mut Vec::new(), 6);
}

#[test]
fn every_order_of_events_serves_three_waiting_senders_in_line() {
    explore(3, 3, &mut Vec::new(), 5);
}

#[test]
fn every_order_of_events_serves_four_waiting_senders_in_line() {
    explore(4, 4, &mut Vec::new(), 4);
}

#[test]
fn every_order_of_events_serves_five_waiting_senders_in_line() {
    explore(5, 5, &mut Vec::new(), 4);
}
