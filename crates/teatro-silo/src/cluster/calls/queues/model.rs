//! The queues against callers, the ingress and other silos, in every order of
//! a few events: which calls have a turn, and which of them drains wait for,
//! holds after each.
//!
//! A call that has a turn arrives, is lost, comes back or is never heard of
//! again, before its leave ended, after that, or once it was given up. Its
//! sender may go away while its link still has it. The link may refuse a call
//! of this silo, which then asks to leave again, or one whose sender is gone.
//! The ingress reads one word at a time, so that its channel may be full, and
//! while the grain stalls, the words that settle turns lie unread together, up
//! to one of each turn there is.
//!
//! One-way messages that this silo sends to the same grains fare alike. One
//! without a turn holds the only place among the requests on their way to
//! [`PEER`], for which the drains wait too. The first one ends at [`SOON`], and
//! the ingress may name a later end as it comes back.
//!
//! Left out:
//!
//! - calls given up at different instants: they all end at [`END`], as do the
//!   one-way messages after the first;
//! - messages that reach the grain's mailbox while it stalls, as the grain
//!   takes in every turn given back before it reads one;
//! - outcomes, and the places among the requests on their way to a second peer;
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
use super::tests::ME;
use super::tests::PEER;
use super::tests::SOON;
use super::tests::START;
use super::tests::departure;
use super::tests::grain;
use super::tests::own;
use super::tests::sent;
use super::tests::sent_on;
use crate::binding::Capacity;
use crate::binding::Channels;
use crate::cluster::calls::Berth;
use crate::cluster::calls::Forget;
use crate::cluster::calls::Rider;
use crate::cluster::calls::Sound;
use crate::cluster::calls::Toward;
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
    sends: u8,
    quits: u8,
    comes: u8,
    backs: u8,
    refusals: u8,
    reuses: u8,
    ticks: u8,
    sounds: u8,
    stalls: u8,
}

#[derive(Debug, Clone)]
enum Event {
    /// This silo makes a call to this grain.
    Ask(u8),
    /// This silo sends a one-way message to this grain.
    Send(u8),
    /// The caller of this call of this silo, or the sender of this one-way
    /// message, stops waiting for its turn.
    Quit(usize),
    /// A call that was sent on for another silo comes back for the first
    /// time, from this grain, which is full, or from a fenced silo.
    Come { to: u8, full: bool },
    /// This call, which was offered, arrived.
    Arrive(CallId<u8>),
    /// Nobody will know how this call, which was offered, fared.
    Lose(CallId<u8>),
    /// The sender of this call goes away, as its link did not answer.
    Abandon(CallId<u8>),
    /// This call comes back, as its grain is full, or from a fenced silo.
    Back { call: CallId<u8>, full: bool },
    /// The link refuses this call: one that this silo made, which rests then,
    /// or one whose sender went away before.
    Refuse(CallId<u8>),
    /// This one of the calls that rest asks to leave again.
    Resume(usize),
    /// A later run of another silo made a call under the id of this one, which
    /// comes back without having been offered.
    Again(CallId<u8>),
    /// The place of a one-way message that ended or came back is free.
    Land,
    /// The ingress reads a word.
    Read,
    /// Time goes on to the next instant at which something is due.
    Tick,
    /// A drain asks to hear once nothing is on its way.
    Sound,
    /// The grain does not run until it goes on.
    Stall,
    /// The grain reads what came since it stalled.
    GoOn,
}

/// What a call that left holds until word of it came.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Holds {
    /// Its turn, as it was offered.
    Turn,
    /// A place, as a one-way message without a turn does.
    Place,
    Nothing,
}

/// A call that left.
#[derive(Debug, Clone, Copy)]
struct Gone {
    to: u8,
    holds: Holds,
    /// Whether its sender is its caller, rather than the ingress.
    first: bool,
    /// Whether its sender went away.
    abandoned: bool,
}

impl Gone {
    /// Whether drains wait until its link settles it.
    fn is_out(self) -> bool {
        self.holds == Holds::Place || (self.holds == Holds::Turn && !self.abandoned)
    }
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
    /// Whether it waits for the place on the way to [`PEER`].
    lands: bool,
    /// The one-way messages that a link had not settled as it asked, and that
    /// did not come back since.
    sent: Vec<CallId<u8>>,
    heard: Heard,
    expected: Heard,
}

/// A call of this silo, whose caller waits for its turn or for its reply, or a
/// one-way message, whose sender waits for a turn or a place.
struct Asked {
    to: u8,
    one_way: bool,
    /// Whether the ingress keeps it, and asks for a place alone.
    kept: bool,
    /// Its place in the order, if it asked before.
    place: Option<u64>,
    /// When its sender stops waiting.
    until: Duration,
    _replies: Option<ReplyReceiver<Probe>>,
    /// Where its turn is granted, until it left or its caller went away.
    granted: Option<ReplyReceiver<Probe>>,
}

/// A call that rests, as its link refused it.
#[derive(Debug, Clone, Copy)]
struct Resting {
    to: u8,
    place: u64,
    one_way: bool,
    until: Duration,
}

struct World {
    on: Fixture,
    now: Duration,
    budget: Budget,
    /// How many calls came from other silos.
    came: u64,
    /// How many one-way messages this silo sent.
    sent: u8,
    asked: Vec<Asked>,
    resting: Vec<Resting>,
    /// How many places are to be given back, and whether each held a one-way
    /// message that came back.
    landing: Vec<bool>,
    /// The calls that are elsewhere, in the order they left.
    away: Vec<(CallId<u8>, Gone)>,
    turns: HashMap<CallId<u8>, Expected>,
    /// The grain each call is for.
    grains: HashMap<CallId<u8>, u8>,
    /// The place each call had in the order when it was first seen.
    places: HashMap<CallId<u8>, u64>,
    /// When each one-way message that left is given up.
    ends: HashMap<CallId<u8>, Duration>,
    drains: Vec<Drain>,
    /// While the grain stalls, the words it did not read: whose turn each
    /// settles, and whether the call was lost.
    stalled: Option<Vec<(CallId<u8>, bool)>>,
    wrong: Option<&'static str>,
}

impl World {
    fn new(budget: Budget) -> Self {
        let mut on = Fixture::new(Capacity::from_const(budget.room));
        on.calls.queues.margin = MARGIN;
        on.calls.in_flight = Some(1);
        Self {
            on,
            now: START,
            budget,
            came: 0,
            sent: 0,
            asked: Vec::new(),
            resting: Vec::new(),
            landing: Vec::new(),
            away: Vec::new(),
            turns: HashMap::new(),
            grains: HashMap::new(),
            places: HashMap::new(),
            ends: HashMap::new(),
            drains: Vec::new(),
            stalled: None,
            wrong: None,
        }
    }

    /// What may happen next.
    fn events(&mut self) -> Vec<Event> {
        let mut events = Vec::new();
        let budget = self.budget;
        let offered = self
            .away
            .iter()
            .filter(|(_, gone)| gone.holds == Holds::Turn);
        for (call, _) in offered.clone() {
            events.extend([Event::Arrive(call.clone()), Event::Lose(call.clone())]);
        }
        if budget.ticks > 0 && self.now < END {
            events.push(Event::Tick);
        }
        if self.stalled.is_some() {
            events.push(Event::GoOn);
            return events;
        }
        // With one word, it is as if the grain had run at once.
        if budget.stalls > 0 && offered.count() > 1 {
            events.push(Event::Stall);
        }
        if budget.asks > 0 {
            events.extend(GRAINS.map(Event::Ask));
        }
        if budget.sends > 0 {
            events.extend(GRAINS.map(Event::Send));
        }
        if !self.landing.is_empty() {
            events.push(Event::Land);
        }
        if budget.comes > 0 {
            events.extend(GRAINS.map(|to| Event::Come { to, full: true }));
            events.push(Event::Come { to: 1, full: false });
        }
        if budget.quits > 0 {
            let waits =
                |(at, asked): (_, &Asked)| (asked.granted.is_some() && !asked.kept).then_some(at);
            let waiting = self.asked.iter().enumerate().filter_map(waits);
            events.extend(waiting.map(Event::Quit));
        }
        for (call, gone) in &self.away {
            if gone.holds == Holds::Place {
                events.push(Event::Arrive(call.clone()));
            }
            if gone.holds != Holds::Nothing && !gone.abandoned {
                events.push(Event::Abandon(call.clone()));
            }
            if budget.backs > 0 {
                events.extend([true, false].map(|full| Event::Back {
                    call: call.clone(),
                    full,
                }));
            }
            if budget.refusals > 0 && (gone.first || gone.abandoned) {
                events.push(Event::Refuse(call.clone()));
            }
            if budget.reuses > 0
                && call.origin.is_some_and(|by| by != ME)
                && self.turns.contains_key(call)
            {
                events.push(Event::Again(call.clone()));
            }
        }
        events.extend((0..self.resting.len()).map(Event::Resume));
        if self.unread() {
            events.push(Event::Read);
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
            Event::Send(to) => {
                budget.sends -= 1;
                self.sent += 1;
                let until = if self.sent == 1 { SOON } else { END };
                self.send(*to, None, until, false);
            }
            Event::Land => {
                let returned = self.landing.remove(0);
                self.land(returned);
            }
            Event::Quit(at) => {
                budget.quits -= 1;
                self.asked[*at].granted = None;
            }
            Event::Come { to, full } => {
                budget.comes -= 1;
                self.came += 1;
                self.take_back(sent_on(self.came), *to, (*full, false), END);
            }
            Event::Arrive(call) => self.arrive(call),
            Event::Lose(call) => self.settle(call, true),
            Event::Abandon(call) => self.abandon(call),
            Event::Back { call, full } => {
                budget.backs -= 1;
                let at = self.away.iter().position(|(other, _)| other == call);
                let (_, gone) = self.away.remove(at.unwrap());
                self.returned(call);
                let offered = gone.holds == Holds::Turn;
                if offered {
                    self.turns.remove(call);
                    self.calm(call);
                }
                // The ingress knows the end of one that left on a place, and
                // names a later one for any other.
                let known = self.ends.get(call).copied().unwrap_or(END);
                let named = if *full && !offered { known } else { END };
                if !*full {
                    self.ends.insert(call.clone(), END);
                }
                self.take_back(call.clone(), gone.to, (*full, offered), named);
                self.landing
                    .extend((gone.holds == Holds::Place).then_some(true));
            }
            Event::Refuse(call) => {
                budget.refusals -= 1;
                self.refuse(call);
            }
            Event::Resume(at) => {
                let Resting {
                    to,
                    place,
                    one_way,
                    until,
                } = self.resting.remove(*at);
                if one_way {
                    self.send(to, Some(place), until, false);
                } else {
                    self.ask(to, Some(place));
                }
            }
            Event::Again(call) => {
                budget.reuses -= 1;
                self.take_back(call.clone(), 1, (true, false), END);
            }
            Event::Read => self.read(),
            Event::Tick => {
                budget.ticks -= 1;
                self.tick();
            }
            Event::Stall => {
                budget.stalls -= 1;
                self.stalled = Some(Vec::new());
            }
            Event::GoOn => self.go_on(),
            Event::Sound => {
                budget.sounds -= 1;
                self.sound();
            }
        }
        self.look();
    }

    /// Time passes until the next instant at which something is due.
    fn tick(&mut self) {
        let turns = self.turns.values().flat_map(|turn| [turn.ends, turn.until]);
        let asked = self.asked.iter().filter(|asked| asked.granted.is_some());
        let due = turns.chain(asked.map(|asked| asked.until));
        let due = due.chain([LATER, END]).filter(|due| *due > self.now);
        let now = due.min().unwrap_or(END);
        if self.stalled.is_some() {
            self.now = now;
        } else {
            self.go_to(now);
        }
    }

    /// A drain asks to hear once nothing is on its way.
    fn sound(&mut self) {
        let (told, count) = ChannelsOf::<Probe>::channel(Capacity::ONE);
        self.on.calls.catch_up(self.now);
        self.on.calls.sound(Sound { told });
        self.on.calls.plan_ahead();
        let waits = |(call, turn): (&CallId<u8>, &Expected)| {
            matches!(turn.fate, Fate::Out | Fate::Late).then(|| call.clone())
        };
        let out = self.away.iter().filter(|(_, gone)| gone.is_out());
        let sent = out.filter(|(call, _)| call.origin == Some(ME));
        self.drains.push(Drain {
            told: count,
            sent: sent.map(|(call, _)| call.clone()).collect(),
            waits: self.turns.iter().filter_map(waits).collect(),
            lands: self.placed() > 0,
            heard: Heard::Nothing,
            expected: Heard::Nothing,
        });
    }

    fn ask(&mut self, to: u8, place: Option<u64>) {
        self.on.calls.catch_up(self.now);
        let (replies, granted) = self.on.ask_at(to, place, (self.now, END));
        self.on.calls.plan_ahead();
        self.asked.push(Asked {
            to,
            one_way: false,
            kept: false,
            place,
            until: END,
            _replies: Some(replies),
            granted: Some(granted),
        });
    }

    fn send(&mut self, to: u8, place: Option<u64>, until: Duration, kept: bool) {
        self.on.calls.catch_up(self.now);
        let granted = self.on.send_at(to, !kept, place, (self.now, until));
        self.on.calls.plan_ahead();
        self.asked.push(Asked {
            to,
            one_way: true,
            kept,
            place,
            until,
            _replies: None,
            granted: Some(granted),
        });
    }

    /// How many one-way messages hold a place, or are to give it back.
    fn placed(&self) -> usize {
        let away = self
            .away
            .iter()
            .filter(|(_, gone)| gone.holds == Holds::Place);
        away.count() + self.landing.len()
    }

    /// The grain runs again, and reads what came meanwhile.
    fn go_on(&mut self) {
        for (call, lost) in self.stalled.take().into_iter().flatten() {
            self.hear(&call, lost);
        }
        self.go_to(self.now);
    }

    fn arrive(&mut self, call: &CallId<u8>) {
        let placed =
            |(other, gone): &(CallId<u8>, Gone)| other == call && gone.holds == Holds::Place;
        if let Some(at) = self.away.iter().position(placed) {
            self.away.remove(at);
            self.places.remove(call);
            self.landing.push(false);
        } else {
            self.settle(call, false);
        }
    }

    /// The sender of `call` goes away, whose link still has it, and its turn
    /// or place.
    fn abandon(&mut self, call: &CallId<u8>) {
        for (_, gone) in self.away.iter_mut().filter(|(other, _)| other == call) {
            gone.abandoned = true;
        }
        let Some(turn) = self.turns.get_mut(call) else {
            return;
        };
        turn.fate = match turn.fate {
            Fate::Out => Fate::Abandoned,
            Fate::Late => Fate::Over,
            settled @ (Fate::Abandoned | Fate::Over | Fate::Lost) => settled,
        };
        self.calm(call);
        self.on.calls.catch_up(self.now);
        self.on.calls.abandon(call);
        self.on.calls.plan_ahead();
    }

    /// A place comes back, and the grain takes it in.
    fn land(&mut self, returned: bool) {
        let berth = Berth {
            toward: Toward::Peer(PEER),
            rider: Rider::Request,
        };
        assert!(self.on.landing.give_back(berth, returned));
        self.on.calls.absorb_places(self.now);
        self.on.calls.catch_up(self.now);
        self.on.calls.plan_ahead();
    }

    fn refuse(&mut self, call: &CallId<u8>) {
        let at = self.away.iter().position(|(other, _)| other == call);
        let (_, gone) = self.away.remove(at.unwrap());
        self.returned(call);
        if gone.holds == Holds::Turn {
            self.settle(call, false);
        }
        self.landing
            .extend((gone.holds == Holds::Place).then_some(false));
        let place = self.places.remove(call);
        if !gone.abandoned {
            let one_way = call.origin.is_some();
            if !one_way {
                self.on.calls.forget(self.now, Forget { id: call.id });
            }
            let until = self.ends.get(call).copied().unwrap_or(END);
            self.resting.extend(place.map(|place| Resting {
                to: gone.to,
                place,
                one_way,
                until,
            }));
        }
    }

    fn take_back(
        &mut self,
        call: CallId<u8>,
        to: u8,
        (full, offered): (bool, bool),
        until: Duration,
    ) {
        self.grains.insert(call.clone(), to);
        self.on.calls.catch_up(self.now);
        let back = GivenBack {
            call,
            to: grain(to),
            until,
            rests: LATER,
            full,
            offered,
        };
        self.on.calls.take_back(self.now, back);
        self.on.calls.plan_ahead();
    }

    /// The link settles the turn of `call`, which arrived or is `lost`: that
    /// word finds room, however many the grain did not read yet.
    fn settle(&mut self, call: &CallId<u8>, lost: bool) {
        self.away.retain(|(other, _)| other != call);
        if !self.on.landing.free(call.clone(), lost) {
            self.wrong = Some("a word that settles a turn found no room");
        }
        if let Some(unread) = &mut self.stalled {
            unread.push((call.clone(), lost));
            return;
        }
        self.hear(call, lost);
        self.on.calls.catch_up(self.now);
        self.on.calls.plan_ahead();
    }

    /// The grain hears how `call` fared, or that it is `lost`.
    fn hear(&mut self, call: &CallId<u8>, lost: bool) {
        match self.turns.get_mut(call) {
            Some(turn) if lost && matches!(turn.fate, Fate::Out | Fate::Abandoned) => {
                turn.fate = Fate::Lost;
            }
            _ => drop(self.turns.remove(call)),
        }
        self.calm(call);
    }

    /// The silo has `call` again, for which its drains wait elsewhere.
    fn returned(&mut self, call: &CallId<u8>) {
        for drain in &mut self.drains {
            drain.sent.retain(|other| other != call);
        }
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
        for asked in &mut self.asked {
            if asked.one_way && asked.until <= now {
                asked.granted = None;
            }
        }
        let drains = &mut self.drains;
        self.turns.retain(|call, turn| {
            if turn.ends > now {
                return true;
            }
            turn.fate = match turn.fate {
                Fate::Lost => return false,
                Fate::Abandoned | Fate::Over => Fate::Over,
                // Only its link settles a one-way message.
                Fate::Out | Fate::Late if turn.until > now || call.origin == Some(ME) => Fate::Late,
                Fate::Out | Fate::Late => {
                    let waits = drains.iter_mut().filter(|it| it.waits.contains(call));
                    for drain in waits.filter(|it| it.expected == Heard::Nothing) {
                        drain.expected = Heard::Cut;
                    }
                    Fate::Over
                }
            };
            true
        });
        self.on.calls.catch_up(now);
        self.on.calls.plan_ahead();
    }

    /// The ingress reads the next word, and sends the call it may be about.
    fn read(&mut self) {
        if let Some(Allow::Leave { call, offered, .. }) = self.on.read(self.now) {
            let to = self.grains.get(&call).copied().unwrap_or(0);
            if !offered && call.origin == Some(ME) {
                let until = self.ends.get(&call).copied().unwrap_or(END);
                return self.send(to, Some(call.id), until, true);
            }
            self.leaves(call, to, (offered, false));
        }
    }

    fn leaves(&mut self, call: CallId<u8>, to: u8, (offered, first): (bool, bool)) {
        let holds = match (offered, call.origin) {
            (true, _) => Holds::Turn,
            (false, Some(ME)) => Holds::Place,
            (false, _) => Holds::Nothing,
        };
        let gone = Gone {
            to,
            holds,
            first,
            abandoned: false,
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
                let call = if asked.one_way { sent } else { own };
                let how = (departure.turn.is_some(), !asked.kept);
                left.push((departure.id.map(call), asked.to, (place, asked.until), how));
                asked.granted = None;
            }
        }
        for (call, to, (place, until), how) in left {
            if let Some(call) = call {
                self.grains.insert(call.clone(), to);
                self.places.insert(call.clone(), place);
                if call.origin.is_some() {
                    self.ends.insert(call.clone(), until);
                }
                self.leaves(call, to, how);
            }
        }
        let placed = self.placed() > 0;
        for (call, turn) in &self.on.calls.queues.turns {
            self.turns.entry(call.clone()).or_insert(Expected {
                fate: Fate::Out,
                ends: turn.ends,
                until: turn.until,
            });
        }
        let mut cx = Context::from_waker(Waker::noop());
        for drain in &mut self.drains {
            drain.lands &= placed;
            if drain.expected == Heard::Nothing && drain.waits.is_empty() && !drain.lands {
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
            if line.out
                != out
                    .filter(|turn| !matches!(turn.fate, Fate::Late | Fate::Over))
                    .count()
            {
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
        let lane = calls.lanes.get(&Toward::Peer(PEER));
        let held = lane.map_or(0, |lane| lane.requests);
        if held != self.placed() || calls.requests.out != held {
            return Some("another number of places is out");
        }
        if let Some(lane) = lane {
            if held == 0 {
                return Some("a one-way message waits for a place that is free");
            }
            if !lane.waiting.iter().is_sorted_by_key(|(order, _)| *order) {
                return Some("one-way messages wait for a place out of their order");
            }
        }
        let heard = |drain: &Drain| drain.heard == drain.expected;
        if !self.drains.iter().all(heard) {
            return Some("a drain heard something else than it should");
        }
        let answered = |drain: &&Drain| drain.heard == Heard::Answered;
        let mut waited_for = self.drains.iter().filter(answered).flat_map(|it| &it.sent);
        if waited_for.any(|call| {
            let out = |(other, gone): &(CallId<u8>, Gone)| other == call && gone.is_out();
            self.away.iter().any(out)
        }) {
            return Some("a drain ended while a link had a one-way message");
        }
        let kept = queues.kept.iter().map(|(call, kept)| (call, kept.until));
        let turns = queues.turns.iter().map(|(call, turn)| (call, turn.until));
        let mut sent = kept
            .chain(turns)
            .filter(|(call, _)| call.origin == Some(ME));
        if sent.any(|(call, until)| self.ends.get(call) != Some(&until)) {
            return Some("a one-way message has another end");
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
        parts.extend(calls.lanes.values().map(|lane| {
            let waiting = lane.waiting.iter().map(|(order, expect)| {
                let there = ChannelsOf::<Probe>::room(&expect.grant).is_some();
                format!("{order} {:?} {there}", expect.to.key)
            });
            let waiting: Vec<_> = waiting.collect();
            format!("lane {} {waiting:?}", lane.requests)
        }));
        parts.push(format!("landing {:?}", self.landing));
        parts.push(format!("stalled {:?}", self.stalled));
        parts.extend(queues.away.iter().map(|it| format!("away {it:?}")));
        parts.extend(
            calls
                .pending
                .iter()
                .map(|(id, pending)| format!("pending {id} {} {}", pending.order, pending.waiting)),
        );
        parts.extend(self.away.iter().map(|it| format!("gone {it:?}")));
        parts.extend(self.ends.iter().map(|it| format!("ends {it:?}")));
        parts.extend(self.places.iter().map(|it| format!("place {it:?}")));
        parts.sort_unstable();
        let rota: Vec<_> = queues.rota.iter().map(|to| &to.key).collect();
        parts.push(format!("{rota:?} {:?} {}", queues.ended, queues.order));
        parts.push(format!(
            "{:?} {:?} {}",
            queues.next, queues.asked, queues.stuck
        ));
        parts.extend(self.asked.iter().map(|it| {
            format!(
                "{} {} {} {:?} {:?} {}",
                it.to,
                it.one_way,
                it.kept,
                it.place,
                it.until,
                it.granted.is_some()
            )
        }));
        parts.push(format!("{:?}", self.resting));
        for drain in &mut self.drains {
            drain
                .waits
                .sort_unstable_by_key(|call| (call.origin, call.id));
            parts.push(format!(
                "drain {:?} {} {:?} {:?}",
                drain.waits, drain.lands, drain.sent, drain.heard
            ));
        }
        parts.push(format!(
            "{words:?} {:?} {:?} {} {}",
            self.now, self.budget, self.came, self.sent
        ));
        parts.join("\n")
    }

    /// What is wrong once the time of every call ran out, and links then
    /// settled what they still have.
    fn finish(mut self) -> Option<&'static str> {
        self.go_on();
        self.look();
        self.go_to(END);
        self.look();
        loop {
            self.away.retain(|(_, gone)| {
                self.landing
                    .extend((gone.holds == Holds::Place).then_some(false));
                gone.holds != Holds::Place
            });
            let silent = |(_, gone): &&(CallId<u8>, Gone)| gone.holds == Holds::Turn;
            if let Some((call, _)) = self.away.iter().find(silent) {
                let call = call.clone();
                self.settle(&call, false);
            } else if let Some(returned) = self.landing.pop() {
                self.land(returned);
            } else if self.unread() {
                self.read();
            } else {
                break;
            }
            self.look();
        }
        let queues = &self.on.calls.queues;
        let left = queues.lines.len() + queues.kept.len() + queues.turns.len();
        let left = left + self.on.calls.lanes.len();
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
#[case::sends_and_calls(Budget { room: 4, asks: 1, sends: 2, backs: 1, ticks: 2, ..Budget::default() })]
#[case::sends_drained(Budget { room: 4, sends: 2, backs: 1, ticks: 2, sounds: 1, ..Budget::default() })]
#[case::sends_refused(Budget { room: 2, sends: 2, comes: 1, refusals: 2, ticks: 1, ..Budget::default() })]
#[case::senders_gone(Budget { room: 1, sends: 2, quits: 1, comes: 1, backs: 1, ticks: 1, sounds: 1, ..Budget::default() })]
#[case::sends_silent(Budget { room: 2, sends: 1, comes: 1, backs: 1, ticks: 4, sounds: 1, ..Budget::default() })]
#[case::words_unread(Budget { room: 2, comes: 2, sends: 1, ticks: 2, stalls: 2, ..Budget::default() })]
#[case::words_unread_in_a_drain(Budget { room: 3, sends: 2, comes: 1, ticks: 2, sounds: 1, stalls: 1, ..Budget::default() })]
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
