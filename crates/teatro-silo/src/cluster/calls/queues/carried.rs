//! The places of calls that this silo sends on, against its ingress, their
//! links and a drain, in every order of a few events.
//!
//! The ingress has each call first, and lets go of it only once a link took
//! it, which takes a place. The call arrives, or comes back to the ingress, or
//! nobody can tell and the ingress tells its caller, unless the link refuses
//! that; its place comes back after that, and in between other things happen.
//! The drain asks the calls grain, waits for what the ingress has, and asks
//! again until nothing came back meanwhile, each step of it at any time.
//!
//! Left out: calls offered to full grains, which hold a turn instead, and the
//! other kinds of places, both of which [`model`](super::model) has.

extern crate std;

use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;

use hashbrown::HashMap;
use rstest::rstest;

use super::tests::Fixture;
use super::tests::PEER;
use super::tests::START;
use crate::binding::Capacity;
use crate::binding::Channels;
use crate::cluster::Board;
use crate::cluster::Load;
use crate::cluster::calls::Berth;
use crate::cluster::calls::Lane;
use crate::cluster::calls::Rider;
use crate::cluster::calls::Sound;
use crate::cluster::calls::Toward;
use crate::cluster::calls::tests::Probe;
use crate::host::ChannelsOf;
use crate::host::ReplyReceiver;

/// How many places there are, which peer each call goes to, how many of them
/// come only later, how often each may ask for a place, and whether the window
/// of the drain may pass.
#[derive(Debug, Clone, Copy)]
struct Plan {
    room: usize,
    peers: &'static [u8],
    late: usize,
    asks: u8,
    window: bool,
}

#[derive(Debug, Clone, Copy)]
enum Event {
    /// Another call reaches the ingress.
    Come,
    /// The ingress asks for a place for this call.
    Ask(usize),
    /// The link takes this call, which has a place.
    Leave(usize),
    /// The link refuses this call, which stays with the ingress.
    Refuse(usize),
    /// The time of this call runs out at the ingress, which tells its caller.
    Expire(usize),
    /// The peer took this call.
    Arrive(usize),
    /// The peer declined this call, or the link never reached it.
    Back(usize),
    /// Nobody can tell how this call fared, and the ingress has the notice for
    /// its caller.
    Lose(usize),
    /// The link to the caller of this call takes that notice.
    Tell(usize),
    /// That link refuses the notice.
    Hush(usize),
    /// The link gives the place of this call back.
    Land(usize),
    /// The drain takes its next step.
    Drain,
    /// The window of the drain passes.
    Window,
}

/// Who has a call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Has {
    /// The ingress, which a drain waits for: how often it had it before.
    Ingress(u8),
    /// The ingress has the notice for its caller, which a drain waits for too.
    Notice,
    Link,
    /// It arrived, or its caller was told, or cannot be.
    Nobody,
}

struct Carried {
    peer: u8,
    has: Has,
    /// How often the ingress had it.
    kept: u8,
    asks: u8,
    grant: Option<ReplyReceiver<Probe>>,
    placed: bool,
    /// Its link is about to give its place back, with whether it came back.
    landing: Option<bool>,
    /// Its caller could not be told, since the drain began.
    unheard: bool,
}

/// How far the drain is.
enum Stage {
    /// It did not begin.
    Idle,
    /// It asked the calls grain, for the first time or knowing how much had
    /// come back `before`.
    Asked {
        told: <ChannelsOf<Probe> as Channels>::Receiver<usize>,
        before: Option<usize>,
    },
    /// It waits for what the ingress had.
    Steers {
        waits: Vec<(usize, Has)>,
        before: usize,
    },
    Clean,
    CutShort,
}

struct World {
    on: Fixture,
    plan: Plan,
    calls: Vec<Carried>,
    drain: Stage,
    /// How many calls there were as the drain began.
    known: usize,
}

impl World {
    fn new(plan: Plan) -> Self {
        let mut world = Self {
            on: Fixture::new(Capacity::from_const(plan.room)),
            plan,
            calls: Vec::new(),
            drain: Stage::Idle,
            known: 0,
        };
        while world.calls.len() + plan.late < plan.peers.len() {
            world.come();
        }
        world
    }

    fn come(&mut self) {
        self.calls.push(Carried {
            peer: self.plan.peers[self.calls.len()],
            has: Has::Ingress(0),
            kept: 0,
            asks: self.plan.asks,
            grant: None,
            placed: false,
            landing: None,
            unheard: false,
        });
    }

    /// What may happen next.
    fn events(&self) -> Vec<Event> {
        let mut events = Vec::new();
        if self.calls.len() < self.plan.peers.len() {
            events.push(Event::Come);
        }
        for (at, call) in self.calls.iter().enumerate() {
            match call.has {
                Has::Ingress(_) if call.landing.is_some() => {}
                Has::Ingress(_) if call.placed => {
                    events.extend([Event::Leave(at), Event::Refuse(at), Event::Expire(at)]);
                }
                Has::Ingress(_) => {
                    if call.grant.is_none() && call.asks > 0 {
                        events.push(Event::Ask(at));
                    }
                    events.push(Event::Expire(at));
                }
                Has::Link => {
                    events.extend([Event::Arrive(at), Event::Back(at), Event::Lose(at)]);
                }
                Has::Notice => events.extend([Event::Tell(at), Event::Hush(at)]),
                Has::Nobody => {}
            }
            if call.landing.is_some() {
                events.push(Event::Land(at));
            }
        }
        if self.may_go_on() {
            events.push(Event::Drain);
        }
        let waits = matches!(self.drain, Stage::Asked { .. } | Stage::Steers { .. });
        if self.plan.window && waits {
            events.push(Event::Window);
        }
        events
    }

    /// Whether what the drain waits for has happened.
    fn may_go_on(&self) -> bool {
        match &self.drain {
            Stage::Idle => true,
            Stage::Asked { told, .. } => !told.is_empty(),
            Stage::Steers { waits, .. } => waits.iter().all(|&(at, has)| self.calls[at].has != has),
            Stage::Clean | Stage::CutShort => false,
        }
    }

    fn step(&mut self, event: Event) {
        match event {
            Event::Come => self.come(),
            Event::Ask(at) => {
                let call = &mut self.calls[at];
                call.asks -= 1;
                let (grant, granted) = ChannelsOf::<Probe>::channel(Capacity::ONE);
                call.grant = Some(granted);
                let board = Board {
                    toward: Toward::Peer(call.peer),
                    load: Load::SentOn,
                    grant,
                };
                self.on.calls.absorb_places(START);
                self.on.calls.board(START, board);
            }
            Event::Leave(at) => self.calls[at].has = Has::Link,
            Event::Refuse(at) => self.give_back(at, false),
            Event::Expire(at) => {
                self.calls[at].grant = None;
                self.calls[at].has = Has::Nobody;
                if self.calls[at].placed {
                    self.give_back(at, false);
                }
            }
            Event::Arrive(at) => {
                self.calls[at].has = Has::Nobody;
                self.calls[at].landing = Some(false);
            }
            Event::Back(at) => {
                let call = &mut self.calls[at];
                call.kept += 1;
                call.has = Has::Ingress(call.kept);
                call.landing = Some(true);
            }
            Event::Lose(at) => {
                self.calls[at].has = Has::Notice;
                self.calls[at].landing = Some(true);
            }
            Event::Tell(at) => self.calls[at].has = Has::Nobody,
            Event::Hush(at) => {
                self.calls[at].has = Has::Nobody;
                self.calls[at].unheard = !matches!(self.drain, Stage::Idle);
            }
            Event::Land(at) => {
                if let Some(returned) = self.calls[at].landing.take() {
                    self.give_back(at, returned);
                }
            }
            Event::Drain => self.go_on(),
            Event::Window => self.drain = Stage::CutShort,
        }
        for call in &mut self.calls {
            let granted =
                |grant: &mut ReplyReceiver<Probe>| ChannelsOf::<Probe>::try_recv(grant).is_some();
            if call.grant.as_mut().is_some_and(granted) {
                call.grant = None;
                call.placed = true;
            }
        }
    }

    fn give_back(&mut self, at: usize, returned: bool) {
        self.calls[at].placed = false;
        let berth = Berth {
            toward: Toward::Peer(self.calls[at].peer),
            rider: Rider::SentOn,
        };
        assert!(self.on.landing.give_back(berth, returned));
        self.on.calls.absorb_places(START);
    }

    /// The next step of the drain, as `landed` of the ingress takes them.
    fn go_on(&mut self) {
        let (before, returned) = match &mut self.drain {
            Stage::Idle => {
                self.known = self.calls.len();
                self.drain = self.sound(None);
                return;
            }
            Stage::Steers { before, .. } => {
                let before = *before;
                self.drain = self.sound(Some(before));
                return;
            }
            Stage::Asked { told, before } => (*before, ChannelsOf::<Probe>::try_recv(told)),
            Stage::Clean | Stage::CutShort => return,
        };
        self.drain = match returned {
            None => Stage::CutShort,
            // The ingress tells the drain of a notice lost since it began.
            Some(returned) if before == Some(returned) => {
                if self.calls.iter().any(|call| call.unheard) {
                    Stage::CutShort
                } else {
                    Stage::Clean
                }
            }
            Some(before) => {
                let held = |(at, call): (usize, &Carried)| match call.has {
                    has @ (Has::Ingress(_) | Has::Notice) => Some((at, has)),
                    Has::Link | Has::Nobody => None,
                };
                let waits = self.calls.iter().enumerate().filter_map(held).collect();
                Stage::Steers { waits, before }
            }
        };
    }

    fn sound(&mut self, before: Option<usize>) -> Stage {
        let (sender, told) = ChannelsOf::<Probe>::channel(Capacity::ONE);
        self.on.calls.absorb_places(START);
        self.on.calls.sound(Sound { told: sender });
        Stage::Asked { told, before }
    }

    /// What does not hold after the last event.
    fn wrong(&self) -> Option<&'static str> {
        let grain = &self.on.calls;
        let placed = self.calls.iter().filter(|call| call.placed).count();
        let held: usize = grain.lanes.values().map(Lane::flying).sum();
        if (grain.sent_on.out, held) != (placed, placed) {
            return Some("another number of places is out");
        }
        if placed > self.plan.room {
            return Some("more places are out than can come back");
        }
        let waits = |call: &Carried| call.grant.is_some();
        if placed < self.plan.room && self.calls.iter().any(waits) {
            return Some("a call waits although there is a place");
        }
        let bare = |call: &Carried| call.has == Has::Link && !call.placed;
        if self.calls.iter().any(bare) {
            return Some("a link has a call without a place");
        }
        let left = |call: &Carried| call.has != Has::Nobody || call.placed || call.unheard;
        let known = &self.calls[..self.known];
        if matches!(self.drain, Stage::Clean) && known.iter().any(left) {
            return Some("the drain ended clean over a call on its way or a caller not told");
        }
        None
    }

    /// Everything but the order of the events that led here.
    fn state(&self) -> String {
        let grain = &self.on.calls;
        let since = |before: usize| grain.returned.wrapping_sub(before);
        let drain = match &self.drain {
            Stage::Idle => String::from("idle"),
            Stage::Asked { told, before } => {
                format!("asked {:?} {}", before.map(since), told.is_empty())
            }
            Stage::Steers { waits, before } => format!("steers {waits:?} {}", since(*before)),
            Stage::Clean => String::from("clean"),
            Stage::CutShort => String::from("cut short"),
        };
        let calls = self.calls.iter().map(|call| {
            let waits = call.grant.is_some();
            let Carried {
                has,
                kept,
                asks,
                placed,
                landing,
                unheard,
                ..
            } = call;
            format!("{has:?} {kept} {asks} {waits} {placed} {landing:?} {unheard}")
        });
        let calls: Vec<_> = calls.collect();
        let stranded: Vec<_> = grain.stranded.iter().map(|(toward, _)| toward).collect();
        let soundings: Vec<_> = grain.soundings.iter().map(|it| &it.toward).collect();
        format!(
            "{drain} {} {calls:?} {stranded:?} {soundings:?}",
            self.known
        )
    }

    /// What is wrong once every call that is left ended.
    fn finish(mut self) -> Option<&'static str> {
        loop {
            let ends = |event: &Event| {
                matches!(
                    event,
                    Event::Expire(_)
                        | Event::Arrive(_)
                        | Event::Tell(_)
                        | Event::Land(_)
                        | Event::Drain
                )
            };
            let Some(event) = self.events().into_iter().find(ends) else {
                break;
            };
            self.step(event);
            if let Some(wrong) = self.wrong() {
                return Some(wrong);
            }
        }
        if !self.on.calls.lanes.is_empty() {
            return Some("something is left on its way");
        }
        let ended = matches!(self.drain, Stage::Clean | Stage::CutShort);
        (!ended).then_some("the drain waits for ever")
    }
}

/// Runs every order of the events that `plan` allows from those in `events`,
/// checking after each, and what is left once all calls ended. From a state
/// `seen` before, an order goes on as from there.
fn explore(
    plan: Plan,
    seen: &mut HashMap<String, ()>,
    events: &mut Vec<Event>,
) -> Result<(), String> {
    let world = || {
        let mut world = World::new(plan);
        for event in events.iter() {
            world.step(*event);
        }
        world
    };
    let reached = world();
    if let Some(wrong) = reached.wrong() {
        return Err(format!("{wrong} after {events:?}"));
    }
    if seen.insert(reached.state(), ()).is_some() {
        return Ok(());
    }
    let next = reached.events();
    if let Some(wrong) = world().finish() {
        return Err(format!("{wrong} once all calls ended after {events:?}"));
    }
    for event in next {
        events.push(event);
        explore(plan, seen, events)?;
        events.pop();
    }
    Ok(())
}

#[rstest]
#[case::one_call(Plan { room: 2, peers: &[PEER], late: 0, asks: 3, window: true })]
#[case::one_place(Plan { room: 1, peers: &[PEER, PEER], late: 0, asks: 2, window: true })]
#[case::one_peer(Plan { room: 2, peers: &[PEER, PEER], late: 0, asks: 2, window: true })]
#[case::two_peers(Plan { room: 2, peers: &[PEER, 4], late: 0, asks: 2, window: true })]
#[case::another_comes(Plan { room: 2, peers: &[PEER, PEER], late: 1, asks: 2, window: true })]
#[case::three_calls(Plan { room: 2, peers: &[PEER, PEER, 4], late: 1, asks: 1, window: false })]
fn drains_end_clean_only_once_no_call_sent_on_is_left(#[case] plan: Plan) {
    let mut seen = HashMap::new();
    let explored = explore(plan, &mut seen, &mut Vec::new());
    explored.unwrap_or_else(|wrong| panic!("{wrong}"));
}
