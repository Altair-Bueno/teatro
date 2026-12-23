//! The queues against callers, the ingress and other silos, in every order of
//! a few events: which calls have a turn, and which of them drains wait for,
//! holds after each.
//!
//! A call that has a turn arrives, is lost, comes back or is never heard of
//! again, before its leave ended, after that, or once it was given up. The
//! link may refuse a call of this silo, which then asks to leave again, or one
//! whose sender is gone. The ingress reads one word at a time, so that its
//! channel may be full.
//!
//! Left out:
//!
//! - calls given up at different instants: they all end at [`END`];
//! - places among the requests on their way to a peer, for which drains wait
//!   too;
//! - a limit of the calls that are awaited at once.

extern crate std;

use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;
use core::task::Context;
use core::task::Poll;
use core::task::Waker;
use core::time::Duration;

use hashbrown::HashMap;
use rstest::rstest;
use teatro::system::Allow;
use teatro::system::CallId;
use teatro::system::IngressApiRequest;

use super::Fate;
use super::GivenBack;
use super::Waiting;
use super::tests::END;
use super::tests::Fixture;
use super::tests::LATER;
use super::tests::START;
use super::tests::departure;
use super::tests::grain;
use super::tests::own;
use super::tests::sent_on;
use crate::binding::Capacity;
use crate::binding::Channels;
use crate::cluster::calls::Forget;
use crate::cluster::calls::Sound;
use crate::cluster::calls::tests::Probe;
use crate::host::ChannelsOf;
use crate::host::ReplyReceiver;

/// How long before a call is given up its leave ends, at most.
const MARGIN: Duration = Duration::from_secs(2);

/// The grains that calls are for.
const GRAINS: [u8; 2] = [1, 2];

/// How often each event that nothing else brings about may happen, and how
/// much the channels hold.
#[derive(Debug, Clone, Copy, Default)]
struct Budget {
    room: usize,
    asks: u8,
    quits: u8,
    comes: u8,
    backs: u8,
    refusals: u8,
    reuses: u8,
    ticks: u8,
    sounds: u8,
}

#[derive(Debug, Clone)]
enum Event {
    /// This silo makes a call to this grain.
    Ask(u8),
    /// The caller of this call of this silo stops waiting for its turn.
    Quit(usize),
    /// A call that was sent on for another silo comes back for the first
    /// time, from this grain, which is full, or from a fenced silo.
    Come { to: u8, full: bool },
    /// This call, which was offered, arrived.
    Arrive(CallId<u8>),
    /// Nobody knows how this call, which was offered, fared.
    Lose(CallId<u8>),
    /// This call comes back, as its grain is full, or from a fenced silo.
    Back { call: CallId<u8>, full: bool },
    /// The link refuses this call: one that this silo made, which rests then,
    /// or one whose sender went away before and said that it was lost.
    Refuse(CallId<u8>),
    /// This one of the calls that rest asks to leave again.
    Resume(usize),
    /// A later run of another silo made a call under the id of this one, which
    /// comes back without having been offered.
    Again(CallId<u8>),
    /// The ingress reads a word.
    Read,
    /// Time goes on to the next instant at which something is due.
    Tick,
    /// A drain asks to hear once nothing is on its way.
    Sound,
}

/// A call that left.
#[derive(Debug, Clone, Copy)]
struct Gone {
    to: u8,
    offered: bool,
    /// Whether its sender is its caller, rather than the ingress.
    first: bool,
    /// Whether word of it came already, which only its coming back, or its
    /// link's refusal, may follow.
    settled: bool,
}

/// What the model holds of a turn.
#[derive(Debug, Clone, Copy)]
struct Expected {
    fate: Fate,
    ends: Duration,
    until: Duration,
}

/// How a drain that asked fares.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Heard {
    Nothing,
    Answered,
    /// It gets no answer, and is cut short.
    Cut,
}

struct Drain {
    told: <ChannelsOf<Probe> as Channels>::Receiver<usize>,
    /// The calls it waits for.
    waits: Vec<CallId<u8>>,
    heard: Heard,
    expected: Heard,
}

/// A call of this silo, whose caller waits for its turn or for its reply.
struct Asked {
    to: u8,
    /// Its place in the order, if it asked before.
    place: Option<u64>,
    _replies: ReplyReceiver<Probe>,
    /// Where its turn is granted, until it left or its caller went away.
    granted: Option<ReplyReceiver<Probe>>,
}

struct World {
    on: Fixture,
    now: Duration,
    budget: Budget,
    /// How many calls came from other silos.
    came: u64,
    asked: Vec<Asked>,
    /// The grain and the place of each call that rests, as its link refused it.
    resting: Vec<(u8, u64)>,
    /// The calls that are elsewhere, in the order they left.
    away: Vec<(CallId<u8>, Gone)>,
    turns: HashMap<CallId<u8>, Expected>,
    /// The grain each call is for.
    grains: HashMap<CallId<u8>, u8>,
    /// The place each call had in the order when it was first seen. One that
    /// was lost and has no turn any more is forgotten, and new if it comes
    /// back all the same.
    places: HashMap<CallId<u8>, u64>,
    drains: Vec<Drain>,
    wrong: Option<&'static str>,
}

impl World {
    fn new(budget: Budget) -> Self {
        let mut on = Fixture::new(Capacity::from_const(budget.room));
        on.calls.queues.margin = MARGIN;
        Self {
            on,
            now: START,
            budget,
            came: 0,
            asked: Vec::new(),
            resting: Vec::new(),
            away: Vec::new(),
            turns: HashMap::new(),
            grains: HashMap::new(),
            places: HashMap::new(),
            drains: Vec::new(),
            wrong: None,
        }
    }

    /// What may happen next.
    fn events(&mut self) -> Vec<Event> {
        let mut events = Vec::new();
        let budget = self.budget;
        if budget.asks > 0 {
            events.extend(GRAINS.map(Event::Ask));
        }
        if budget.comes > 0 {
            events.extend(GRAINS.map(|to| Event::Come { to, full: true }));
            events.push(Event::Come { to: 1, full: false });
        }
        if budget.quits > 0 {
            let waits = |(at, asked): (_, &Asked)| asked.granted.is_some().then_some(at);
            let waiting = self.asked.iter().enumerate().filter_map(waits);
            events.extend(waiting.map(Event::Quit));
        }
        for (call, gone) in &self.away {
            if gone.offered && !gone.settled {
                events.push(Event::Arrive(call.clone()));
                events.push(Event::Lose(call.clone()));
            }
            if budget.backs > 0 {
                events.extend([true, false].map(|full| Event::Back {
                    call: call.clone(),
                    full,
                }));
            }
            if budget.refusals > 0 && (gone.first || gone.settled) {
                events.push(Event::Refuse(call.clone()));
            }
            if budget.reuses > 0 && call.origin.is_some() && self.turns.contains_key(call) {
                events.push(Event::Again(call.clone()));
            }
        }
        events.extend((0..self.resting.len()).map(Event::Resume));
        if self.unread() {
            events.push(Event::Read);
        }
        if budget.ticks > 0 && self.now < END {
            events.push(Event::Tick);
        }
        if budget.sounds > 0 {
            events.push(Event::Sound);
        }
        events
    }

    /// Whether the ingress has a word to read.
    fn unread(&self) -> bool {
        !self.on.words.is_empty()
    }

    fn step(&mut self, event: &Event) {
        let budget = &mut self.budget;
        match event {
            Event::Ask(to) => {
                budget.asks -= 1;
                self.ask(*to, None);
            }
            Event::Quit(at) => {
                budget.quits -= 1;
                self.asked[*at].granted = None;
            }
            Event::Come { to, full } => {
                budget.comes -= 1;
                self.came += 1;
                self.take_back(sent_on(self.came), *to, *full, false);
            }
            Event::Arrive(call) => self.settle(call, false),
            Event::Lose(call) => self.settle(call, true),
            Event::Back { call, full } => {
                budget.backs -= 1;
                let at = self.away.iter().position(|(other, _)| other == call);
                let (_, gone) = self.away.remove(at.unwrap());
                if gone.offered {
                    self.turns.remove(call);
                    self.calm(call);
                }
                self.take_back(call.clone(), gone.to, *full, gone.offered);
            }
            Event::Refuse(call) => {
                budget.refusals -= 1;
                self.refuse(call);
            }
            Event::Resume(at) => {
                let (to, place) = self.resting.remove(*at);
                self.ask(to, Some(place));
            }
            Event::Again(call) => {
                budget.reuses -= 1;
                self.take_back(call.clone(), 1, true, false);
            }
            Event::Read => self.read(),
            Event::Tick => {
                budget.ticks -= 1;
                let turns = self.turns.values().flat_map(|turn| [turn.ends, turn.until]);
                let due = turns.chain([LATER, END]).filter(|due| *due > self.now);
                self.go_to(due.min().unwrap_or(END));
            }
            Event::Sound => {
                budget.sounds -= 1;
                let (told, count) = ChannelsOf::<Probe>::channel(Capacity::ONE);
                self.on.calls.catch_up(self.now);
                self.on.calls.sound(Sound { told });
                self.on.calls.plan_ahead();
                let waits = |(call, turn): (&CallId<u8>, &Expected)| {
                    (turn.fate != Fate::Lost).then(|| call.clone())
                };
                self.drains.push(Drain {
                    told: count,
                    waits: self.turns.iter().filter_map(waits).collect(),
                    heard: Heard::Nothing,
                    expected: Heard::Nothing,
                });
            }
        }
        self.look();
    }

    fn ask(&mut self, to: u8, place: Option<u64>) {
        self.on.calls.catch_up(self.now);
        let (replies, granted) = self.on.ask_at(to, place, self.now);
        self.on.calls.plan_ahead();
        self.asked.push(Asked {
            to,
            place,
            _replies: replies,
            granted: Some(granted),
        });
    }

    fn refuse(&mut self, call: &CallId<u8>) {
        let at = self.away.iter().position(|(other, _)| other == call);
        let (_, gone) = self.away.remove(at.unwrap());
        if gone.offered {
            self.settle(call, false);
        }
        let place = self.places.remove(call);
        if !gone.settled {
            self.on.calls.forget(self.now, Forget { id: call.id });
            self.resting.extend(place.map(|place| (gone.to, place)));
        }
    }

    fn take_back(&mut self, call: CallId<u8>, to: u8, full: bool, offered: bool) {
        self.grains.insert(call.clone(), to);
        self.on.calls.catch_up(self.now);
        let back = GivenBack {
            call,
            to: grain(to),
            until: END,
            rests: LATER,
            full,
            offered,
        };
        self.on.calls.take_back(self.now, back);
        self.on.calls.plan_ahead();
    }

    /// Word of how `call` fared arrives, or that it is `lost`.
    fn settle(&mut self, call: &CallId<u8>, lost: bool) {
        for (other, gone) in &mut self.away {
            gone.settled |= other == call;
        }
        self.away
            .retain(|(other, gone)| lost || !gone.settled || other != call);
        match self.turns.get_mut(call) {
            Some(turn) if lost && turn.fate == Fate::Out => turn.fate = Fate::Lost,
            _ => {
                self.turns.remove(call);
                if lost {
                    self.places.remove(call);
                }
            }
        }
        self.calm(call);
        assert!(self.on.landing.free(call.clone(), lost));
        self.on.calls.catch_up(self.now);
        self.on.calls.plan_ahead();
    }

    /// No drain waits for `call` any more.
    fn calm(&mut self, call: &CallId<u8>) {
        for drain in &mut self.drains {
            drain.waits.retain(|other| other != call);
        }
    }

    /// Time goes on to `now`, and with it what the model holds of each turn.
    fn go_to(&mut self, now: Duration) {
        self.now = now;
        let (drains, places) = (&mut self.drains, &mut self.places);
        self.turns.retain(|call, turn| {
            if turn.fate == Fate::Lost {
                if turn.ends <= now {
                    places.remove(call);
                }
                return turn.ends > now;
            }
            if turn.ends <= now {
                turn.fate = Fate::Late;
            }
            if turn.until > now {
                return true;
            }
            let waits = drains.iter_mut().filter(|it| it.waits.contains(call));
            for drain in waits.filter(|it| it.expected == Heard::Nothing) {
                drain.expected = Heard::Cut;
            }
            false
        });
        self.on.calls.catch_up(now);
        self.on.calls.plan_ahead();
    }

    /// The ingress reads the next word, and sends the call it may be about.
    fn read(&mut self) {
        if let Some(Allow::Leave { call, offered, .. }) = self.on.read(self.now) {
            let to = self.grains.get(&call).copied().unwrap_or(0);
            self.leaves(call, to, (offered, false));
        }
    }

    fn leaves(&mut self, call: CallId<u8>, to: u8, (offered, first): (bool, bool)) {
        let settled = false;
        let gone = Gone {
            to,
            offered,
            first,
            settled,
        };
        self.away.push((call, gone));
    }

    /// Take in what callers and drains heard, and which turns are new.
    fn look(&mut self) {
        let mut left = Vec::new();
        for asked in &mut self.asked {
            let Some(granted) = &mut asked.granted else {
                continue;
            };
            if let Some(departure) = departure(granted) {
                let place = asked.place.unwrap_or(departure.place);
                left.push((departure.id, asked.to, place, departure.turn.is_some()));
                asked.granted = None;
            }
        }
        for (id, to, place, offered) in left {
            if let Some(id) = id {
                self.places.insert(own(id), place);
                self.leaves(own(id), to, (offered, true));
            }
        }
        for (call, turn) in &self.on.calls.queues.turns {
            self.turns.entry(call.clone()).or_insert(Expected {
                fate: Fate::Out,
                ends: turn.ends,
                until: turn.until,
            });
        }
        let mut cx = Context::from_waker(Waker::noop());
        for drain in &mut self.drains {
            if drain.expected == Heard::Nothing && drain.waits.is_empty() {
                drain.expected = Heard::Answered;
            }
            if drain.heard == Heard::Nothing {
                drain.heard = match ChannelsOf::<Probe>::poll_recv(&mut drain.told, &mut cx) {
                    Poll::Ready(Some(_)) => Heard::Answered,
                    Poll::Ready(None) => Heard::Cut,
                    Poll::Pending => Heard::Nothing,
                };
            }
        }
        self.wrong = self.wrong.or_else(|| self.check());
    }

    /// What does not hold after the last event.
    fn check(&mut self) -> Option<&'static str> {
        let calls = &self.on.calls;
        let queues = &calls.queues;
        if queues.turns.len() != self.turns.len()
            || queues
                .turns
                .iter()
                .any(|(call, turn)| self.turns.get(call).is_none_or(|it| it.fate != turn.fate))
        {
            return Some("another call has a turn, or one of another fate");
        }
        if queues.turns.len() > queues.room {
            return Some("there are more turns than there is room for");
        }
        for (to, line) in &queues.lines {
            let out = queues.turns.values().filter(|turn| turn.to == *to);
            if line.out != out.filter(|turn| turn.fate != Fate::Late).count() {
                return Some("a queue counts another number of turns out");
            }
            if !line.waiting.iter().is_sorted_by_key(|(order, _)| *order) {
                return Some("a queue is not in the order of its calls");
            }
            if line.is_over() {
                return Some("a queue is left that is over");
            }
            if line.wants(queues.offers) && !line.listed {
                return Some("a queue that wants a turn is not in the rota");
            }
            let listed = queues.rota.iter().filter(|other| *other == to).count();
            if listed != usize::from(line.listed) {
                return Some("the rota does not hold the queues it should");
            }
        }
        if queues.rota.iter().any(|to| !queues.lines.contains_key(to)) {
            return Some("the rota holds a queue that is gone");
        }
        if !queues.stuck && !queues.rota.is_empty() && queues.turns.len() < queues.room {
            return Some("a queue waits although there is room for a turn");
        }
        if !queues.stuck && queues.next.is_some() && queues.next != queues.asked {
            return Some("nobody wakes the grain for what comes next");
        }
        let heard = |drain: &Drain| drain.heard == drain.expected;
        if !self.drains.iter().all(heard) {
            return Some("a drain heard something else than it should");
        }
        let kept = queues.kept.iter().map(|(call, kept)| (call, kept.order));
        let turns = queues.turns.iter().map(|(call, turn)| (call, turn.order));
        let pending = calls.pending.iter();
        let pending = pending.map(|(id, pending)| (own(*id), pending.order));
        let pending: Vec<_> = pending.collect();
        let pending = pending.iter().map(|(call, order)| (call, *order));
        for (call, order) in kept.chain(turns).chain(pending) {
            let place = self.places.entry(call.clone()).or_insert(order);
            if *place != order {
                return Some("a call lost its place in the order");
            }
        }
        None
    }

    /// Everything but the order of the events that led here. Takes the words
    /// that the ingress did not read.
    fn state(mut self) -> String {
        let read = || ChannelsOf::<Probe>::try_recv(&mut self.on.words);
        let words: Vec<_> = core::iter::from_fn(read)
            .map(|word| {
                let IngressApiRequest::Allow(word) = word.request else {
                    return String::new();
                };
                format!("{word:?}")
            })
            .collect();
        let calls = &self.on.calls;
        let queues = &calls.queues;
        let mut parts = Vec::new();
        parts.extend(queues.lines.iter().map(|(to, line)| {
            let waiting = line.waiting.iter().map(|(order, waiting)| match waiting {
                Waiting::Caller(expect) => {
                    let there = ChannelsOf::<Probe>::room(&expect.grant).is_some();
                    format!("{order} {there}")
                }
                Waiting::Kept(call) => format!("{order} {call:?}"),
            });
            let waiting: Vec<_> = waiting.collect();
            format!("line {:?} {waiting:?} {} {}", to.key, line.out, line.listed)
        }));
        parts.extend(queues.kept.iter().map(|(call, kept)| {
            format!(
                "kept {call:?} {:?} {} {:?}",
                kept.to.key, kept.order, kept.stage
            )
        }));
        parts.extend(queues.turns.iter().map(|(call, turn)| {
            format!(
                "turn {call:?} {:?} {} {:?} {:?}",
                turn.to.key, turn.order, turn.ends, turn.fate
            )
        }));
        parts.extend(queues.away.iter().map(|it| format!("away {it:?}")));
        parts.extend(
            calls
                .pending
                .iter()
                .map(|(id, pending)| format!("pending {id} {} {}", pending.order, pending.waiting)),
        );
        parts.extend(self.away.iter().map(|it| format!("gone {it:?}")));
        parts.extend(self.places.iter().map(|it| format!("place {it:?}")));
        parts.sort_unstable();
        let rota: Vec<_> = queues.rota.iter().map(|to| &to.key).collect();
        parts.push(format!("{rota:?} {:?} {}", queues.ended, queues.order));
        parts.push(format!(
            "{:?} {:?} {}",
            queues.next, queues.asked, queues.stuck
        ));
        parts.extend(
            self.asked
                .iter()
                .map(|it| format!("{} {:?} {}", it.to, it.place, it.granted.is_some())),
        );
        parts.push(format!("{:?}", self.resting));
        for drain in &mut self.drains {
            drain
                .waits
                .sort_unstable_by_key(|call| (call.origin, call.id));
            parts.push(format!("drain {:?} {:?}", drain.waits, drain.heard));
        }
        parts.push(format!(
            "{words:?} {:?} {:?} {}",
            self.now, self.budget, self.came
        ));
        parts.join("\n")
    }

    /// What is wrong once no more word comes and the time of every call ran
    /// out.
    fn finish(mut self) -> Option<&'static str> {
        self.go_to(END);
        self.look();
        while self.unread() {
            self.read();
            self.look();
        }
        let queues = &self.on.calls.queues;
        let left = queues.lines.len() + queues.kept.len() + queues.turns.len();
        let left = left + queues.away.len() + queues.rota.len() + queues.ended.len();
        self.wrong
            .or_else(|| (left > 0).then_some("something is left in the queues"))
            .or_else(|| {
                let waits = |drain: &Drain| drain.heard == Heard::Nothing;
                self.drains
                    .iter()
                    .any(waits)
                    .then_some("a drain waits for ever")
            })
    }
}

/// The events, one to a line.
fn listed(events: &[Event]) -> String {
    let lines: Vec<_> = events.iter().map(|it| format!("\n  {it:?}")).collect();
    lines.concat()
}

/// Runs every order of the events a budget allows, checking after each, and
/// from each state also what is left once all time ran out. From a state seen
/// before, an order goes on as from there.
struct Explorer {
    budget: Budget,
    /// How many orders lead on from each state.
    seen: HashMap<String, u64>,
    /// The order being run.
    events: Vec<Event>,
}

impl Explorer {
    /// The world the events so far lead to.
    fn world(&self) -> World {
        let mut world = World::new(self.budget);
        for event in &self.events {
            world.step(event);
        }
        world
    }

    /// Run every order that goes on from the events so far. Tells how many
    /// there are, or what is wrong in the first that fails, with its events.
    fn explore(&mut self) -> Result<u64, String> {
        let mut world = self.world();
        if let Some(wrong) = world.wrong {
            return Err(format!("{wrong} after{}", listed(&self.events)));
        }
        let next = world.events();
        let state = world.state();
        if let Some(orders) = self.seen.get(&state) {
            return Ok(*orders);
        }
        if let Some(wrong) = self.world().finish() {
            return Err(format!(
                "{wrong} once all time ran out after{}",
                listed(&self.events)
            ));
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
#[case::draining(Budget { room: 4, asks: 1, comes: 1, backs: 1, ticks: 3, sounds: 1, ..Budget::default() })]
#[case::drained_twice(Budget { room: 4, comes: 2, ticks: 3, sounds: 2, ..Budget::default() })]
#[case::coming_back(Budget { room: 4, comes: 2, backs: 3, ticks: 2, ..Budget::default() })]
#[case::one_turn_for_all(Budget { room: 1, asks: 1, comes: 2, backs: 1, ticks: 2, ..Budget::default() })]
#[case::two_turns_for_all(Budget { room: 2, asks: 2, comes: 2, ticks: 2, ..Budget::default() })]
#[case::callers_gone(Budget { room: 1, asks: 2, quits: 2, comes: 1, ticks: 2, sounds: 1, ..Budget::default() })]
#[case::links_refuse(Budget { room: 2, asks: 2, comes: 1, refusals: 2, ticks: 1, ..Budget::default() })]
#[case::links_refuse_late(Budget { room: 1, asks: 1, comes: 2, refusals: 1, ticks: 2, sounds: 1, ..Budget::default() })]
#[case::ids_used_again(Budget { room: 2, comes: 2, backs: 1, reuses: 1, ticks: 2, sounds: 1, ..Budget::default() })]
fn every_order_keeps_the_turns_and_the_drains_right(#[case] budget: Budget) {
    let mut explorer = Explorer {
        budget,
        seen: HashMap::new(),
        events: Vec::new(),
    };
    let orders = explorer.explore().unwrap_or_else(|wrong| panic!("{wrong}"));
    let states = explorer.seen.len();
    std::eprintln!("{orders} orders through {states} states");
}
