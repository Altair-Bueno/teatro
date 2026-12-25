//! The activator of a grain that several silos may serve at once, against a
//! directory that names any of them, in every order of a few events.
//!
//! What it remembers is checked after each event against the table of what the
//! event does to it, and so is who hears what.
//!
//! Left out:
//!
//! - virtual grains, but for the
//!   [answer](virtual_grains_named_with_other_silos_are_claimed) that names
//!   this silo with others;
//! - several keys, but for the [bound](a_set_counts_as_one_location) on how
//!   many are remembered;
//! - keys that cannot be encoded;
//! - the drain of a silo that hosts the grain as a virtual one, which a set may
//!   reach while silos change from one kind to the other: the model of drains
//!   has it, and [messages that
//!   wait](messages_do_not_go_back_while_another_silo_serves_the_grain) show
//!   how they are drawn then.

use alloc::boxed::Box;
use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;
use core::task::Context;
use core::task::Poll;
use core::task::Waker;
use core::time::Duration;

use hashbrown::HashMap;
use hashbrown::HashSet;
use rstest::rstest;
use teatro::NoReply;
use teatro::system::Located;

use super::GRAIN;
use super::ModelApi;
use super::NOW;
use super::Node;
use super::OTHER;
use super::THIS;
use super::Trust;
use super::Wires;
use super::listed;
use super::node;
use crate::activator::Activator;
use crate::activator::Allows;
use crate::activator::Decide as _;
use crate::activator::Drain;
use crate::activator::Evict;
use crate::activator::Mode;
use crate::activator::Plan;
use crate::activator::Question;
use crate::activator::Relocated;
use crate::activator::Resolve;
use crate::activator::Settled;
use crate::activator::Slot;
use crate::activator::directory::located;
use crate::activator::whereabouts::Whereabouts;
use crate::binding::Capacity;
use crate::binding::Channels as _;
use crate::config::Locating;
use crate::delivery::Need;
use crate::handle::SiloHandle;
use crate::host::Reply;
use crate::host::Resolution;
use crate::host::Resolved;
use crate::host::Standing;

const THIRD: u8 = 3;
/// A silo that the directory never names.
const STRANGER: u8 = 4;

const TTL: Duration = Duration::from_secs(30);

/// Every set of up to three silos.
const SETS: [&[u8]; 7] = [
    &[THIS],
    &[OTHER],
    &[THIRD],
    &[THIS, OTHER],
    &[OTHER, THIS],
    &[OTHER, THIRD],
    &[OTHER, THIS, THIRD],
];

type Hired = Activator<ModelApi, Node, (), u32>;

/// What this silo does with the grain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Hires {
    /// It runs it, as a stateless one.
    Here,
    /// It runs stateless grains of the interface, but not this one.
    Barred,
    /// It has none of the interface: others pool it.
    Elsewhere,
}

fn activator(mode: Mode, allows: bool, locations: Capacity) -> Hired {
    let (_, standings) = Wires::channel(Capacity::ONE);
    let (asker, _) = Wires::channel(Capacity::ONE);
    let locating = Locating {
        locations,
        ttl: Some(TTL),
        prefer_own_silo: false,
        by_name: false,
    };
    let allows: Allows<ModelApi, Node> = if allows { |_, _| true } else { |_, _| false };
    Activator::new(
        |_, _, _, _| (),
        allows,
        mode,
        Capacity::Unbounded,
        locating,
        (standings, asker, None),
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Answer {
    At(u8),
    Among(&'static [u8]),
    Draining,
    Nowhere,
    Lost,
}

impl Answer {
    fn all() -> impl Iterator<Item = Self> {
        let sets = SETS.into_iter().map(Self::Among);
        [
            Self::At(THIS),
            Self::At(OTHER),
            Self::Draining,
            Self::Nowhere,
            Self::Lost,
        ]
        .into_iter()
        .chain(sets)
    }

    fn reply(self) -> Result<Reply, NoReply> {
        let located = match self {
            Self::At(peer) => Located::At(peer),
            Self::Among(peers) => Located::Among(peers.to_vec()),
            Self::Draining => Located::Draining,
            Self::Nowhere => Located::Nowhere,
            Self::Lost => return Err(NoReply),
        };
        Ok(Reply(Box::new(located)))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Event {
    /// A sender asks for the grain: a peer, or this silo.
    Asks {
        fresh: bool,
        from: Option<u8>,
    },
    /// The directory answers a question.
    Answers(Question, Answer),
    /// The last question went unanswered for too long.
    TimesOut,
    /// What is remembered was learnt too long ago.
    Ages,
    Evicts(u8),
    Relocates {
        from: u8,
        to: u8,
    },
    Fence,
    Renewal,
    /// The silo starts to drain.
    Leaves,
}

/// How often each kind of event may happen.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct Budget {
    asks: u8,
    delays: u8,
    news: u8,
    leases: u8,
}

/// Where the silo should remember the grain to be served.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum Known {
    Nothing,
    One(u8),
    Among(Vec<u8>),
}

impl Known {
    /// What is left without `gone`.
    fn without(self, gone: u8) -> Self {
        match self {
            Self::One(peer) if peer == gone => Self::Nothing,
            Self::Among(mut peers) => {
                peers.retain(|peer| *peer != gone);
                if peers.is_empty() {
                    Self::Nothing
                } else {
                    Self::Among(peers)
                }
            }
            known @ (Self::Nothing | Self::One(_)) => known,
        }
    }

    fn names(&self, peer: u8) -> bool {
        match self {
            Self::Nothing => false,
            Self::One(one) => *one == peer,
            Self::Among(peers) => peers.contains(&peer),
        }
    }

    /// Whether a message that came `from` a silo may go `to` another, or back
    /// to it when no other is known.
    fn takes(&self, (from, to): (Option<u8>, u8)) -> bool {
        let back = from == Some(to);
        self.names(to) && (!back || self.clone().without(to) == Self::Nothing)
    }
}

/// What the senders heard in one event.
#[derive(Default)]
struct Heard {
    /// Where each message came from, and where it went.
    sent_to: Vec<(Option<u8>, u8)>,
    fenced: usize,
    asked_again: usize,
    /// Those with an activation here.
    started: usize,
    dropped: usize,
}

impl Heard {
    const fn total(&self) -> usize {
        self.sent_to.len() + self.fenced + self.asked_again + self.started + self.dropped
    }
}

/// What tells two worlds apart: what the silo knows, whether that is old,
/// whether a question waits, for messages from where and whether for too long,
/// how many older ones may still be answered, and the rest of the world.
type State = (
    (Known, bool),
    (bool, Vec<Option<u8>>, bool),
    usize,
    Stands,
    Budget,
);

/// How the silo stands with its lease and its drain.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
struct Stands {
    fenced: bool,
    leaving: bool,
}

struct World {
    silo: SiloHandle<Node>,
    hires: Hires,
    activator: Hired,
    known: Known,
    aged: bool,
    /// The question whose answer counts.
    asked: Option<Question>,
    overdue: bool,
    /// Those the directory did not answer yet.
    questions: Vec<Question>,
    /// Those that wait, and the silos their messages came from.
    senders: Vec<(Option<u8>, Resolution<ModelApi, Node, u32>)>,
    stands: Stands,
    left: Budget,
}

impl World {
    fn new(silo: &SiloHandle<Node>, hires: Hires, left: Budget) -> Self {
        let mode = match hires {
            Hires::Here | Hires::Barred => Mode::PerRequest,
            Hires::Elsewhere => Mode::Remote,
        };
        Self {
            silo: silo.clone(),
            hires,
            activator: activator(mode, hires != Hires::Barred, Capacity::Unbounded),
            known: Known::Nothing,
            aged: false,
            asked: None,
            overdue: false,
            questions: Vec::new(),
            senders: Vec::new(),
            stands: Stands::default(),
            left,
        }
    }

    fn state(&self) -> State {
        let older = self.questions.iter().filter(|it| self.asked != Some(**it));
        (
            (self.known.clone(), self.aged),
            (self.asked.is_some(), self.waiting(), self.overdue),
            older.count(),
            self.stands,
            self.left,
        )
    }

    /// Where the messages came from that wait, in order.
    fn waiting(&self) -> Vec<Option<u8>> {
        let mut from: Vec<_> = self.senders.iter().map(|(from, _)| *from).collect();
        from.sort_unstable();
        from
    }

    fn events(&self) -> Vec<Event> {
        let mut events = Vec::new();
        for question in &self.questions {
            events.extend(Answer::all().map(|answer| Event::Answers(*question, answer)));
        }
        if self.left.asks > 0 {
            let from = [None, Some(OTHER), Some(THIRD), Some(STRANGER)];
            events.extend(from.map(|from| Event::Asks { fresh: false, from }));
            events.push(Event::Asks {
                fresh: true,
                from: Some(OTHER),
            });
        }
        if self.left.delays > 0 {
            if self.asked.is_some() && !self.overdue {
                events.push(Event::TimesOut);
            }
            if self.known != Known::Nothing && !self.aged {
                events.push(Event::Ages);
            }
        }
        if self.left.news > 0 {
            let peers = [OTHER, THIRD, STRANGER];
            events.extend(peers.map(Event::Evicts));
            for from in peers {
                let to = [THIS, OTHER, THIRD].into_iter().filter(|to| *to != from);
                events.extend(to.map(|to| Event::Relocates { from, to }));
            }
        }
        if self.left.leases > 0 {
            events.push(if self.stands.fenced {
                Event::Renewal
            } else {
                Event::Fence
            });
            if self.hires != Hires::Elsewhere && !self.stands.leaving {
                events.push(Event::Leaves);
            }
        }
        events
    }

    /// Do what `plan` says, and tell what the senders heard since the last
    /// event.
    fn hear(&mut self, plan: Option<Plan<ModelApi, Node, u32>>) -> Result<Heard, &'static str> {
        let mut heard = Heard::default();
        match plan {
            None | Some(Plan::Done) => {}
            Some(Plan::Start(_, _, replies) | Plan::StartEach(_, replies)) => {
                heard.started = replies.len();
            }
            Some(Plan::Locate(_, question)) => self.look_up(question),
            Some(Plan::Seek(_, question, _, late)) => {
                self.look_up(question);
                heard.started = late.len();
            }
            Some(Plan::Claim(..) | Plan::Release(..) | Plan::Hand(..)) => {
                return Err("a grain that is not virtual was claimed");
            }
        }
        if heard.started > 0 && self.hires != Hires::Here {
            return Err("a grain ran on a silo that may not run it");
        }
        let cx = &mut Context::from_waker(Waker::noop());
        let mut closed = 0;
        self.senders.retain_mut(|(from, sender)| {
            match Wires::poll_recv(sender, cx) {
                Poll::Pending => return true,
                Poll::Ready(None) => closed += 1,
                Poll::Ready(Some(Resolved::Remote(to))) => heard.sent_to.push((*from, to)),
                Poll::Ready(Some(Resolved::Fenced(_))) => heard.fenced += 1,
                Poll::Ready(Some(_)) => heard.asked_again += 1,
            }
            false
        });
        heard.dropped = closed - heard.started;
        Ok(heard)
    }

    fn look_up(&mut self, question: Question) {
        self.known = Known::Nothing;
        self.asked = Some(question);
        self.overdue = false;
        self.questions.push(question);
    }

    fn step(&mut self, event: Event) -> Result<(), &'static str> {
        match event {
            Event::Asks { fresh, from } => {
                self.left.asks -= 1;
                self.ask(fresh, from)?;
            }
            Event::Answers(question, answer) => self.answer(question, answer)?,
            Event::TimesOut | Event::Ages => {
                self.left.delays -= 1;
                self.wait();
            }
            Event::Evicts(peer) => {
                self.left.news -= 1;
                let evict = Evict { key: GRAIN, peer };
                let plan = self.activator.decide(&self.silo, evict);
                self.known = self.known.clone().without(peer);
                self.nothing_heard(&plan)?;
            }
            Event::Relocates { from, to } => {
                self.left.news -= 1;
                let relocated = Relocated {
                    key: GRAIN,
                    peers: alloc::vec![to],
                    from,
                };
                let plan = self.activator.decide(&self.silo, relocated);
                self.known = match self.known.clone() {
                    Known::One(peer) if peer == from && to != THIS => Known::One(to),
                    known @ (Known::Nothing | Known::One(_) | Known::Among(_)) => {
                        known.without(from)
                    }
                };
                self.nothing_heard(&plan)?;
            }
            Event::Fence => {
                self.left.leases -= 1;
                self.stands.fenced = true;
                let waiting = self.senders.len();
                self.activator.stand(&self.silo, Standing::Fenced(NOW));
                self.known = Known::Nothing;
                if self.hear(None)?.fenced != waiting {
                    return Err("a sender did not hear of the fence");
                }
            }
            Event::Renewal => {
                self.left.leases -= 1;
                self.stands.fenced = false;
                self.activator.stand(&self.silo, Standing::Renewed);
            }
            Event::Leaves => {
                self.left.leases -= 1;
                self.stands.leaving = true;
                self.activator.stand(&self.silo, Standing::Leaving);
            }
        }
        if self.known == Known::Nothing {
            self.aged = false;
        }
        self.wrong().map_or(Ok(()), Err)
    }

    fn nothing_heard(&mut self, plan: &Plan<ModelApi, Node, u32>) -> Result<(), &'static str> {
        if !matches!(plan, Plan::Done) || self.hear(None)?.total() > 0 {
            return Err("news of other silos did more than change what is known");
        }
        Ok(())
    }

    /// The clock of the model stands still, so what it is held against moves.
    fn wait(&mut self) {
        match self.activator.slots.get_mut(&GRAIN) {
            Some(Slot::Pending { since, sought, .. }) => {
                *since = Duration::ZERO;
                *sought = sought.map(|_| NOW);
                self.overdue = true;
            }
            Some(Slot::Elsewhere { since, .. }) => {
                *since = NOW.saturating_sub(TTL);
                self.aged = true;
            }
            Some(Slot::Active(_)) | None => {}
        }
    }

    /// A sender asks for a message that came `from` another silo, or was sent
    /// here.
    fn send(&mut self, fresh: bool, from: Option<u8>) -> Result<Heard, &'static str> {
        let (reply, answer) = Wires::channel(Capacity::ONE);
        self.senders.push((from, answer));
        let resolve = Resolve {
            key: GRAIN,
            reply,
            trust: Trust::unless(fresh),
            crosses: true,
            foreign: from.map(|_| NOW * 2),
            from,
            need: Need::Needed,
        };
        let plan = self.activator.decide(&self.silo, resolve);
        self.hear(Some(plan))
    }

    fn ask(&mut self, fresh: bool, from: Option<u8>) -> Result<(), &'static str> {
        let known = self.known.clone();
        let (waiting, overdue) = (self.asked.is_some(), self.overdue);
        let questions = self.questions.len();
        let heard = self.send(fresh, from)?;
        let asked = self.questions.len() > questions;
        let here = self.hires == Hires::Here && !(self.stands.leaving && from.is_some());
        let leaves = self.hires == Hires::Here && self.stands.leaving;
        if self.stands.fenced && !leaves {
            // Only what the directory answered since the fence is known.
            let told = heard.fenced == 1
                || !fresh
                    && !self.aged
                    && matches!(&heard.sent_to[..], [sent] if known.takes(*sent));
            return (told && !asked).then_some(()).ok_or("a fenced silo asked");
        }
        if here {
            let alone = heard.started == 1 && !asked;
            return alone.then_some(()).ok_or("a grain of this silo left it");
        }
        // A silo that leaves sends on what others sent it, `fresh` or not.
        let trusted = !self.aged && (!fresh || leaves);
        match known {
            Known::One(THIS) if trusted => (heard.started == 1 && !asked)
                .then_some(())
                .ok_or("the last silo did not run a grain"),
            Known::One(_) | Known::Among(_) if trusted => {
                let sent = matches!(&heard.sent_to[..], [sent] if known.takes(*sent));
                (sent && !asked).then_some(()).ok_or(
                    "a message went to no silo remembered to serve its grain, or back for no reason",
                )
            }
            _ if waiting && !overdue => (heard.total() == 0 && !asked)
                .then_some(())
                .ok_or("a message did not wait for the answer under way"),
            Known::Nothing | Known::One(_) | Known::Among(_) => (heard.sent_to.is_empty() && asked)
                .then_some(())
                .ok_or("a message went somewhere before the directory was asked"),
        }
    }

    fn answer(&mut self, question: Question, answer: Answer) -> Result<(), &'static str> {
        self.questions.retain(|it| *it != question);
        let waiting = self.senders.len();
        let settled = Settled {
            key: GRAIN,
            settlement: located(&self.silo, answer.reply()),
            question,
        };
        let plan = self.activator.decide(&self.silo, settled);
        let heard = self.hear(Some(plan))?;
        if self.asked != Some(question) {
            return (heard.total() == 0)
                .then_some(())
                .ok_or("a late answer reached a sender");
        }
        self.asked = None;
        self.overdue = false;
        let leaves = self.hires == Hires::Here;
        self.known = match answer {
            Answer::At(peer) if peer != THIS => Known::One(peer),
            Answer::Among(peers) => Known::Among(peers.to_vec()).without(THIS),
            Answer::Draining | Answer::Nowhere if leaves => Known::One(THIS),
            Answer::At(_) | Answer::Draining | Answer::Nowhere | Answer::Lost => Known::Nothing,
        };
        if matches!(self.known, Known::Nothing | Known::One(THIS)) {
            let settled = if leaves {
                heard.started
            } else if self.stands.fenced {
                heard.fenced
            } else if answer == Answer::Draining {
                heard.asked_again
            } else {
                heard.dropped
            };
            return (settled == waiting)
                .then_some(())
                .ok_or("a sender heard the wrong thing of a grain no other silo serves");
        }
        let known = heard.sent_to.iter().all(|sent| self.known.takes(*sent));
        (known && heard.sent_to.len() == waiting)
            .then_some(())
            .ok_or(
                "a waiting message went to no silo that the directory named, or back for no reason",
            )
    }

    /// What holds no matter what happened last.
    fn wrong(&self) -> Option<&'static str> {
        let slots = &self.activator.slots;
        let slot = slots.get(&GRAIN);
        if slots.remembered() != usize::from(self.known != Known::Nothing) {
            return Some("the remembered locations are miscounted");
        }
        let (known, waiting) = match slot {
            Some(Slot::Elsewhere { at, since }) => {
                if (*since < NOW) != self.aged {
                    return Some("a location is trusted for another time than the directory's");
                }
                let known = match at {
                    Whereabouts::One(peer) => Known::One(*peer),
                    Whereabouts::Among(peers) if peers.is_empty() => {
                        return Some("a set of silos is empty");
                    }
                    Whereabouts::Among(peers) => Known::Among(peers.clone()),
                };
                (known, None)
            }
            Some(Slot::Pending {
                question, parked, ..
            }) => {
                if !self.questions.contains(question) {
                    return Some("a message waits for no question");
                }
                let mut from: Vec<_> = parked.iter().map(|asking| asking.from).collect();
                from.sort_unstable();
                (Known::Nothing, Some((*question, from)))
            }
            Some(Slot::Active(_)) => return Some("an activation is remembered"),
            None => (Known::Nothing, None),
        };
        if known != self.known {
            return Some("other silos are remembered than should be");
        }
        let (question, parked) = waiting.unzip();
        if question != self.asked {
            return Some("another question counts than the last");
        }
        (parked.unwrap_or_default() != self.waiting())
            .then_some("a sender is lost, or where its message came from")
    }
}

/// Runs every order of the events that a budget allows, checking after each.
/// From a state seen before, an order goes on as from there.
struct Explorer {
    silo: SiloHandle<Node>,
    hires: Hires,
    budget: Budget,
    seen: HashSet<State>,
    events: Vec<Event>,
}

impl Explorer {
    /// Run the events so far and then `event`.
    fn world(&self, event: Event) -> Result<World, &'static str> {
        let mut world = World::new(&self.silo, self.hires, self.budget);
        for event in self.events.iter().chain([&event]) {
            world.step(*event)?;
        }
        Ok(world)
    }

    fn explore(&mut self, world: &World) -> Result<(), String> {
        if !self.seen.insert(world.state()) {
            return Ok(());
        }
        for event in world.events() {
            let following = self.world(event);
            self.events.push(event);
            let following =
                following.map_err(|wrong| format!("{wrong} after{}", listed(&self.events)))?;
            self.explore(&following)?;
            self.events.pop();
        }
        Ok(())
    }
}

#[rstest]
fn every_order_remembers_what_the_directory_named_less_what_left(
    #[values(Hires::Here, Hires::Barred, Hires::Elsewhere)] hires: Hires,
    #[values(
        Budget { asks: 4, delays: 1, news: 2, leases: 1 },
        Budget { asks: 2, delays: 1, news: 4, leases: 1 },
        Budget { asks: 3, delays: 1, news: 1, leases: 3 }
    )]
    budget: Budget,
) {
    let silo = node();
    let mut explorer = Explorer {
        silo: silo.clone(),
        hires,
        budget,
        seen: HashSet::new(),
        events: Vec::new(),
    };
    let explored = explorer.explore(&World::new(&silo, hires, budget));
    assert_eq!(explored, Ok(()));
}

/// Where the messages that came `from` these silos go that wait for the
/// directory together, and where as many more go that come after it named
/// `peers`. The silo pools none of the interface or, if it `drains`, drains
/// as the host of a virtual grain.
fn drawn(drains: bool, peers: &'static [u8], from: &[Option<u8>]) -> [Vec<(Option<u8>, u8)>; 2] {
    let silo = node();
    let budget = Budget {
        asks: 0,
        delays: 0,
        news: 0,
        leases: 0,
    };
    let mut world = World::new(&silo, Hires::Elsewhere, budget);
    let (done, _finished) = Wires::channel(Capacity::ONE);
    if drains {
        world.activator = activator(Mode::PerKey, true, Capacity::Unbounded);
        let drain = Drain {
            done,
            until: None,
            last: false,
        };
        assert!(matches!(world.activator.decide(&silo, drain), Plan::Done));
    }
    for from in from {
        assert_eq!(world.send(false, *from).unwrap().total(), 0);
    }
    let settled = Settled {
        key: GRAIN,
        settlement: located(&silo, Answer::Among(peers).reply()),
        question: world.asked.unwrap(),
    };
    let plan = world.activator.decide(&silo, settled);
    let waited = world.hear(Some(plan)).unwrap().sent_to;
    let mut later = Vec::new();
    for from in from {
        later.extend(world.send(false, *from).unwrap().sent_to);
    }
    [waited, later]
}

/// Messages that waited together leave out each its own sender, and so do
/// later ones, sent where the silo remembers.
#[rstest]
fn messages_do_not_go_back_while_another_silo_serves_the_grain(
    #[values(false, true)] drains: bool,
) {
    let from = [None, Some(OTHER), Some(THIRD)].repeat(32);
    for sent in drawn(drains, &[THIS, OTHER, THIRD, STRANGER], &from) {
        assert_eq!(sent.len(), from.len());
        let mut ways: Vec<_> = sent;
        ways.sort_unstable();
        ways.dedup();
        assert_eq!(
            ways,
            [
                (None, OTHER),
                (None, THIRD),
                (None, STRANGER),
                (Some(OTHER), THIRD),
                (Some(OTHER), STRANGER),
                (Some(THIRD), OTHER),
                (Some(THIRD), STRANGER),
            ]
        );
    }
}

#[rstest]
fn messages_go_back_when_no_other_silo_serves_the_grain(#[values(false, true)] drains: bool) {
    let from = [Some(OTHER); 4];
    for sent in drawn(drains, &[THIS, OTHER], &from) {
        assert_eq!(sent, [(Some(OTHER), OTHER); 4]);
    }
}

/// Messages that waited are drawn one by one, as later ones are.
#[test]
fn every_silo_that_serves_the_grain_gets_messages() {
    for sent in drawn(false, &[THIS, OTHER, THIRD, STRANGER], &[None; 64]) {
        assert_eq!(sent.len(), 64);
        let mut each = HashMap::new();
        for (_, to) in sent {
            *each.entry(to).or_insert(0) += 1;
        }
        let mut silos: Vec<u8> = each.keys().copied().collect();
        silos.sort_unstable();
        assert_eq!(silos, [OTHER, THIRD, STRANGER], "{each:?}");
    }
}

#[test]
fn one_seed_draws_the_same_silos_again() {
    let draw = || drawn(false, &[THIS, OTHER, THIRD, STRANGER], &[None; 16]);
    assert_eq!(draw(), draw());
}

/// Remembering a set for a second key forgets that of the first when only one
/// may be remembered, however many silos it names.
#[test]
fn a_set_counts_as_one_location() {
    let silo = node();
    let mut activator = activator(Mode::Remote, true, Capacity::ONE);
    for key in [GRAIN, GRAIN + 1] {
        let (reply, _answer) = Wires::channel(Capacity::ONE);
        let resolve = Resolve {
            key,
            reply,
            trust: Trust::Remembered,
            crosses: true,
            foreign: None,
            from: None,
            need: Need::Needed,
        };
        let Plan::Locate(_, question) = activator.decide(&silo, resolve) else {
            panic!("the directory is not asked");
        };
        let settled = Settled {
            key,
            settlement: located(&silo, Answer::Among(&[OTHER, THIRD]).reply()),
            question,
        };
        assert!(matches!(activator.decide(&silo, settled), Plan::Done));
        assert_eq!(activator.slots.remembered(), 1);
        assert!(activator.slots.get(&key).is_some_and(Slot::is_elsewhere));
    }
    assert!(activator.slots.get(&GRAIN).is_none());
}

/// A silo that may run a virtual grain claims it when it is among those named,
/// and sends it to the others otherwise.
#[rstest]
#[case::with_this_silo(&[OTHER, THIS], true, true)]
#[case::without_it(&[OTHER, THIRD], true, false)]
#[case::where_it_may_not_run(&[OTHER, THIS], false, false)]
fn virtual_grains_named_with_other_silos_are_claimed(
    #[case] peers: &'static [u8],
    #[case] allows: bool,
    #[case] claims: bool,
) {
    let silo = node();
    let mut activator = activator(Mode::PerKey, allows, Capacity::Unbounded);
    let (reply, mut answer) = Wires::channel(Capacity::ONE);
    let resolve = Resolve {
        key: GRAIN,
        reply,
        trust: Trust::Remembered,
        crosses: true,
        foreign: None,
        from: None,
        need: Need::Needed,
    };
    let Plan::Locate(_, question) = activator.decide(&silo, resolve) else {
        panic!("the directory is not asked");
    };
    let settled = Settled {
        key: GRAIN,
        settlement: located(&silo, Answer::Among(peers).reply()),
        question,
    };
    let plan = activator.decide(&silo, settled);
    assert_eq!(matches!(plan, Plan::Claim(..)), claims);
    let sent = matches!(Wires::try_recv(&mut answer), Some(Resolved::Remote(to)) if to != THIS);
    assert_eq!(sent, !claims);
}
