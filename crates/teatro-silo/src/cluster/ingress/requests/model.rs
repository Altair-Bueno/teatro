//! What comes into the ingress up to its limit, and past it, in every order of
//! a few events: what [`Requests`] promises holds after each.
//!
//! Left out are the inboxes other than the one links fill, a binding that ends
//! its sleeps, and the replies whose loss a drain hears of.

extern crate std;

use alloc::collections::BTreeMap;
use alloc::format;
use alloc::string::String;
use alloc::sync::Arc;
use alloc::task::Wake;
use alloc::vec::Vec;
use core::task::Context;
use core::task::Poll;
use core::task::Waker;
use core::time::Duration;

use hashbrown::HashMap;
use rstest::rstest;
use teatro::system::IngressApi;
use teatro::system::IngressApiRequest;
use teatro::system::Kind;
use teatro::system::Receive;

use super::Entry;
use super::Requests;
use super::tests::Ends;
use super::tests::frame;
use super::tests::ingress;
use crate::Declined;
use crate::activator::model::NOW;
use crate::activator::model::Node;
use crate::activator::model::THIS;
use crate::activator::model::node_at;
use crate::binding::Capacity;
use crate::binding::Channels;
use crate::cluster::ingress::receipts::took;
use crate::handle::SiloHandle;
use crate::host::ChannelsOf;
use crate::host::Envelope;
use crate::host::Finished;
use crate::host::ReplyReceiver;
use crate::host::Sink;

type Wires = ChannelsOf<Node>;
type Queued = Envelope<IngressApi<Vec<u8>, u8>, Node>;

const PEER: u8 = 2;

/// How long an offer may wait for room, and how long any other message lives
/// that is not a call, in seconds, which is how the clock goes.
const LEAVE: u8 = 1;
const TTL: u8 = 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Sort {
    Call,
    Send,
    Offer,
    Outcome,
    Reply,
    /// A one-way message that the silo hands itself.
    Own,
}

impl Sort {
    const ALL: [Self; 6] = [
        Self::Call,
        Self::Send,
        Self::Offer,
        Self::Outcome,
        Self::Reply,
        Self::Own,
    ];

    /// The door it comes in through, if it is counted.
    const fn door(self) -> Option<usize> {
        match self {
            Self::Call | Self::Send | Self::Offer => Some(0),
            Self::Outcome => Some(1),
            Self::Reply | Self::Own => None,
        }
    }

    /// The door whose drains wait for it.
    fn shut_by(self) -> Option<usize> {
        self.door().filter(|_| self != Self::Call)
    }

    fn receive(self, id: u8) -> Receive<Vec<u8>, u8> {
        let mut frame = frame(match self {
            Self::Call => Kind::Call(u64::from(id)),
            Self::Send | Self::Offer | Self::Own => Kind::Send,
            Self::Outcome => Kind::Outcome,
            Self::Reply => Kind::Reply(u64::from(id)),
        });
        frame.key.push(id);
        let seconds = |seconds: u8| Duration::from_secs(seconds.into());
        frame.header.ttl = matches!(self, Self::Send | Self::Outcome).then(|| seconds(TTL));
        frame.header.leave = (self == Self::Offer).then(|| seconds(LEAVE));
        let from = if self == Self::Own { THIS } else { PEER };
        Receive { from, frame }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Event {
    Comes(Sort),
    /// The mailbox of its grain has it, or it left, and its sender hears so.
    Received(u8),
    /// Its task ends, or never starts, and tells nobody.
    Dropped(u8),
    /// The same as [`Received`](Self::Received), on another thread, after the
    /// ingress looked at what waits for a place and before it lets in what it
    /// read next.
    Crosses(u8, Sort),
    /// A second passes.
    Ticks,
    /// A drain has the silo take no more through a door.
    Shuts(usize),
    /// A drain that retired its activations waits, for a one-way message too
    /// that the ingress did not read yet.
    Retires {
        unread: bool,
    },
}

/// How often each kind of event may happen.
#[derive(Debug, Clone, Copy, Default)]
struct Budget {
    limit: usize,
    calls: u8,
    sends: u8,
    offers: u8,
    outcomes: u8,
    passing: u8,
    crossing: u8,
    ticks: u8,
    shuts: u8,
    retires: u8,
}

impl Budget {
    /// What is left of `event`, unless what came is what bounds it.
    const fn of(&mut self, event: Event) -> Option<&mut u8> {
        Some(match event {
            Event::Comes(Sort::Call) => &mut self.calls,
            Event::Comes(Sort::Send) => &mut self.sends,
            Event::Comes(Sort::Offer) => &mut self.offers,
            Event::Comes(Sort::Outcome) => &mut self.outcomes,
            Event::Comes(Sort::Reply | Sort::Own) => &mut self.passing,
            Event::Crosses(..) => &mut self.crossing,
            Event::Ticks => &mut self.ticks,
            Event::Shuts(_) => &mut self.shuts,
            Event::Received(_) | Event::Dropped(_) => return None,
            Event::Retires { .. } => &mut self.retires,
        })
    }
}

/// A request that came and was neither handed on nor answered.
struct Live {
    sort: Sort,
    /// When it is over while it is set aside.
    ends: u8,
    /// Once taken, and whether it has a place then.
    taken: Option<(Entry<Node>, bool)>,
    told: ReplyReceiver<Node>,
}

struct Drain {
    /// Those it waits for.
    waits: Vec<u8>,
    ended: Finished<Node>,
}

/// Tells that it was woken.
struct Woken(<Wires as Channels>::Sender<()>);

impl Wake for Woken {
    fn wake(self: Arc<Self>) {
        let _told_already = Wires::try_send(&self.0, ());
    }
}

struct World {
    silos: Arc<[SiloHandle<Node>]>,
    ends: Ends,
    requests: Requests<Node>,
    waker: Waker,
    woken: <Wires as Channels>::Receiver<()>,
    budget: Budget,
    now: u8,
    came: u8,
    live: BTreeMap<u8, Live>,
    shut: [bool; 2],
    drains: Vec<Drain>,
    wrong: Option<&'static str>,
}

impl World {
    fn new(budget: Budget, silos: Arc<[SiloHandle<Node>]>) -> Self {
        let (ends, requests) = ingress(Capacity::from_const(budget.limit));
        let (wakes, woken) = Wires::channel(Capacity::ONE);
        let mut world = Self {
            silos,
            ends,
            requests,
            waker: Waker::from(Arc::new(Woken(wakes))),
            woken,
            budget,
            now: 0,
            came: 0,
            live: BTreeMap::new(),
            shut: [false; 2],
            drains: Vec::new(),
            wrong: None,
        };
        world.run(true);
        world
    }

    fn check(&mut self, holds: bool, wrong: &'static str) {
        if !holds {
            self.wrong.get_or_insert(wrong);
        }
    }

    /// How many requests have a place at `door`.
    fn placed(&self, door: usize) -> usize {
        self.live
            .values()
            .filter(|live| live.sort.door() == Some(door))
            .filter(|live| matches!(live.taken, Some((_, true))))
            .count()
    }

    /// Whether something waits for a place at `door`.
    fn waits(&self, door: usize) -> bool {
        self.live
            .values()
            .any(|live| live.taken.is_none() && live.sort.door() == Some(door))
    }

    fn events(&self) -> Vec<Event> {
        let mut events: Vec<_> = Sort::ALL.into_iter().map(Event::Comes).collect();
        events.push(Event::Ticks);
        events.extend([0, 1].map(Event::Shuts));
        events.extend([false, true].map(|unread| Event::Retires { unread }));
        let mut left = self.budget;
        events.retain(|event| left.of(*event).is_some_and(|left| *left > 0));
        for (id, live) in &self.live {
            if live.taken.is_some() {
                events.extend([Event::Received(*id), Event::Dropped(*id)]);
                if left.crossing > 0 {
                    let counted = Sort::ALL.into_iter().filter(|sort| sort.door().is_some());
                    events.extend(counted.map(|sort| Event::Crosses(*id, sort)));
                }
            }
        }
        events
    }

    /// A request of `sort` reaches the inbox. Tells whether it is still there
    /// once the ingress ran, or is refused.
    fn comes(&mut self, sort: Sort) -> (u8, bool) {
        let (envelope, came) = self.sent(sort);
        let sent = Wires::try_send(&self.ends.link, envelope).is_ok();
        self.check(sent, "the inbox is full");
        came
    }

    /// A request of `sort` that the ingress read, and lets in now.
    fn crosses(&mut self, sort: Sort) -> (u8, bool) {
        let (envelope, came) = self.sent(sort);
        let silo = &self.silos[usize::from(self.now)];
        let passage = self.requests.hold(silo, &envelope);
        if let Some(held) = self.requests.admit(silo, (envelope, passage)) {
            self.taken(held, &mut [None; 2]);
        }
        came
    }

    /// A request of `sort`, and whether it stays or is refused.
    fn sent(&mut self, sort: Sort) -> (Queued, (u8, bool)) {
        let id = self.came;
        self.came += 1;
        let (receipt, told) = Wires::channel(Capacity::ONE);
        let receive = sort.receive(id);
        let queued = Envelope::new((), receive.into(), Sink::awaiting(receipt), None);
        let full = sort
            .door()
            .is_some_and(|door| self.waits(door) || self.placed(door) == self.budget.limit);
        let live = Live {
            sort,
            ends: self.now + if sort == Sort::Offer { LEAVE } else { TTL },
            taken: None,
            told,
        };
        self.live.insert(id, live);
        (queued, (id, !full || sort != Sort::Call))
    }

    fn drains(&mut self, at: impl FnOnce(&Ends) -> &crate::host::Stopper<Node>, waits: Vec<u8>) {
        let (drain, ended) = Wires::channel(Capacity::ONE);
        let heard = Wires::try_send(at(&self.ends), drain).is_ok();
        self.check(heard, "the ingress does not hear a drain");
        self.drains.push(Drain { waits, ended });
    }

    fn step(&mut self, event: Event) {
        if let Some(left) = self.budget.of(event) {
            *left -= 1;
        }
        let mut came = None;
        match event {
            Event::Comes(sort) => came = Some(self.comes(sort)),
            Event::Received(id) => self.leaves(id, true),
            Event::Dropped(id) => self.leaves(id, false),
            Event::Crosses(id, sort) => {
                self.leaves(id, true);
                came = Some(self.crosses(sort));
            }
            Event::Ticks => self.now += 1,
            Event::Shuts(door) => {
                let before =
                    |(id, live): (&u8, &Live)| (live.sort.shut_by() == Some(door)).then_some(*id);
                let waits = self.live.iter().filter_map(before).collect();
                self.shut[door] = true;
                self.drains(|ends| &ends.shutters[door], waits);
            }
            Event::Retires { unread } => {
                if unread {
                    self.comes(Sort::Send);
                }
                let waits = self.live.keys().copied().collect();
                self.drains(|ends| &ends.retire, waits);
            }
        }
        self.run(matches!(event, Event::Ticks | Event::Crosses(..)));
        self.look();
        if let Some((id, stays)) = came {
            let there = self.live.contains_key(&id);
            self.check(there == stays, "a call was refused, or was not, wrongly");
        }
    }

    /// The request `id` that was taken is gone, and its sender hears so if it
    /// was `received`.
    fn leaves(&mut self, id: u8, received: bool) {
        let taken = self.live.remove(&id).and_then(|live| live.taken);
        if let Some(((envelope, passage), _)) = taken
            && received
        {
            took(envelope.sink);
            drop(passage);
        }
        for drain in &mut self.drains {
            drain.waits.retain(|wait| *wait != id);
        }
    }

    /// Poll the ingress until it waits, as its task does once it is woken, or
    /// `anyway`: as time passed, which wakes nobody here, or as it was not
    /// done.
    fn run(&mut self, anyway: bool) {
        let waker = self.waker.clone();
        let cx = &mut Context::from_waker(&waker);
        let silo = &self.silos[usize::from(self.now)].clone();
        let mut last = [None; 2];
        let mut runs = Wires::try_recv(&mut self.woken).is_some() || anyway;
        while runs {
            let Poll::Ready(next) = self.requests.poll_next(silo, cx) else {
                runs = Wires::try_recv(&mut self.woken).is_some();
                continue;
            };
            let Some(held) = next else {
                return self.check(false, "the ingress ended");
            };
            self.taken(held, &mut last);
        }
    }

    /// The ingress handed out `held`, after the `last` through each door.
    fn taken(&mut self, held: Entry<Node>, last: &mut [Option<u8>; 2]) {
        let IngressApiRequest::Receive(receive) = &held.0.request else {
            return self.check(false, "something else came");
        };
        let id = receive.frame.key.first().copied().unwrap_or_default();
        let Some(live) = self.live.get_mut(&id) else {
            return self.check(false, "one came that was answered");
        };
        let sort = live.sort;
        let over = live.taken.is_some() || self.now >= live.ends;
        let shut = sort.shut_by().is_some_and(|door| self.shut[door]);
        live.taken = Some((held, sort.door().is_some() && !shut));
        self.check(!over, "one came twice, or after its time");
        if let Some(door) = sort.shut_by() {
            self.check(last[door] < Some(id), "one overtook another");
            last[door] = Some(id);
            let overtaken = self.live.iter().any(|(other, live)| {
                let waits = live.taken.is_none() && live.ends > self.now;
                *other < id && waits && live.sort.shut_by() == Some(door)
            });
            self.check(!overtaken, "one left another behind");
        }
    }

    fn look(&mut self) {
        let (now, limit) = (self.now, self.budget.limit);
        for door in [0, 1] {
            let (placed, waits) = (self.placed(door), self.waits(door));
            self.check(placed <= limit, "more were taken than the limit");
            self.answered(now, waits && placed == limit && !self.shut[door], door);
        }
        let passes = self
            .live
            .values()
            .all(|live| live.taken.is_some() || live.sort.door().is_some());
        self.check(passes, "one that is not counted waits");
        // One that waits for nothing may still wait for another drain.
        let cx = &mut Context::from_waker(Waker::noop());
        let idle = self.drains.iter().all(|drain| drain.waits.is_empty());
        let (mut early, mut late) = (false, false);
        for drain in &mut self.drains {
            let ended = Wires::poll_recv(&mut drain.ended, cx).is_ready();
            early |= ended && !drain.waits.is_empty();
            late |= !ended && idle;
        }
        self.check(!early, "a drain ended early");
        self.check(!late, "a drain waits for nothing");
    }

    /// Hear what those that were not taken were told at `door`, where they
    /// `may_wait` or not.
    fn answered(&mut self, now: u8, may_wait: bool, door: usize) {
        let mut wrong = None;
        let mut gone = Vec::new();
        for (id, live) in &mut self.live {
            if live.taken.is_some() || live.sort.door() != Some(door) {
                continue;
            }
            let told = Wires::try_recv(&mut live.told).map(|told| {
                told.ok()
                    .and_then(|told| told.0.downcast::<Declined>().ok())
            });
            let over = now >= live.ends;
            let expected = match live.sort {
                Sort::Offer => Declined::Full,
                Sort::Call | Sort::Send | Sort::Outcome | Sort::Reply | Sort::Own => Declined::Busy,
            };
            match told {
                Some(Some(why)) if *why == expected && (over || live.sort == Sort::Call) => {
                    gone.push(*id);
                }
                Some(_) => wrong = Some("one was told something else"),
                None if over => wrong = Some("one waits past its time"),
                None if !may_wait => wrong = Some("one waits although there is room"),
                None => {}
            }
        }
        for id in gone {
            self.live.remove(&id);
            for drain in &mut self.drains {
                drain.waits.retain(|wait| *wait != id);
            }
        }
        if let Some(wrong) = wrong {
            self.check(false, wrong);
        }
    }

    /// What matters for how it goes on.
    fn state(&self) -> String {
        let numbers: Vec<_> = self.live.keys().collect();
        let live = self.live.values().map(|live| {
            let taken = live.taken.as_ref().map(|(_, placed)| *placed);
            let left = taken.is_none().then(|| live.ends.saturating_sub(self.now));
            format!("{:?} {taken:?} {left:?}", live.sort)
        });
        let live: Vec<_> = live.collect();
        let drains = self.drains.iter().map(|drain| {
            let waits = drain.waits.iter().map(|id| numbers.binary_search(&id).ok());
            waits.collect::<Vec<_>>()
        });
        let drains: Vec<_> = drains.filter(|waits| !waits.is_empty()).collect();
        format!(
            "{live:?} {drains:?} {:?} {} {:?}",
            self.shut, self.now, self.budget
        )
    }

    /// What is wrong once all that was taken went on: as many calls are taken
    /// then as the limit says, and one more is refused.
    fn finish(mut self) -> Option<&'static str> {
        while let Some(id) = self
            .live
            .iter()
            .find_map(|(id, live)| live.taken.is_some().then_some(*id))
        {
            self.step(Event::Received(id));
        }
        self.check(self.live.is_empty(), "one waits for ever");
        self.budget.calls = u8::MAX;
        for _ in 0..=self.budget.limit {
            self.step(Event::Comes(Sort::Call));
        }
        let placed = self.placed(0);
        self.check(placed == self.budget.limit, "room was lost");
        self.wrong
    }
}

/// Runs every order of the events a budget allows, checking after each, and
/// after each order what is left once all went on. From a state seen before, an
/// order goes on as from there.
struct Explorer {
    budget: Budget,
    silos: Arc<[SiloHandle<Node>]>,
    seen: HashMap<String, u64>,
    events: Vec<Event>,
}

impl Explorer {
    fn world(&self) -> World {
        let mut world = World::new(self.budget, Arc::clone(&self.silos));
        for event in &self.events {
            world.step(*event);
        }
        world
    }

    fn explore(&mut self) -> Result<u64, String> {
        let world = self.world();
        if let Some(wrong) = world.wrong {
            return Err(format!("{wrong} after {:#?}", self.events));
        }
        let (next, state) = (world.events(), world.state());
        if let Some(orders) = self.seen.get(&state) {
            return Ok(*orders);
        }
        if let Some(wrong) = world.finish() {
            return Err(format!("{wrong} once all went on after {:#?}", self.events));
        }
        let mut orders = u64::from(next.is_empty());
        for event in next {
            self.events.push(event);
            orders += self.explore()?;
            self.events.pop();
        }
        self.seen.insert(state, orders);
        Ok(orders)
    }
}

#[rstest]
#[case::one_of_each(Budget { limit: 1, calls: 1, sends: 1, offers: 1, outcomes: 2, passing: 1, ticks: 1, ..Budget::default() })]
#[case::two_places(Budget { limit: 2, calls: 2, sends: 2, offers: 1, ticks: 1, ..Budget::default() })]
#[case::in_order(Budget { limit: 1, sends: 2, offers: 2, ticks: 2, ..Budget::default() })]
#[case::doors_shut(Budget { limit: 1, calls: 1, sends: 2, outcomes: 2, shuts: 2, ..Budget::default() })]
#[case::doors_shut_in_time(Budget { limit: 1, sends: 1, offers: 2, ticks: 2, shuts: 2, ..Budget::default() })]
#[case::retiring(Budget { limit: 1, sends: 1, offers: 1, passing: 1, ticks: 1, retires: 2, ..Budget::default() })]
#[case::shut_and_retiring(Budget { limit: 1, sends: 2, outcomes: 1, ticks: 1, shuts: 1, retires: 1, ..Budget::default() })]
#[case::crossing(Budget { limit: 1, calls: 1, sends: 1, offers: 1, outcomes: 1, crossing: 2, ticks: 1, ..Budget::default() })]
#[case::crossing_at_two_places(Budget { limit: 2, sends: 3, outcomes: 1, crossing: 2, ..Budget::default() })]
fn every_order_keeps_the_limit_and_the_drains_right(#[case] budget: Budget) {
    let silos = (0..=budget.ticks)
        .map(|now| node_at(NOW + Duration::from_secs(now.into())))
        .collect();
    let mut explorer = Explorer {
        budget,
        silos,
        seen: HashMap::new(),
        events: Vec::new(),
    };
    let orders = explorer.explore().unwrap_or_else(|wrong| panic!("{wrong}"));
    let states = explorer.seen.len();
    std::eprintln!("{orders} orders through {states} states");
}
