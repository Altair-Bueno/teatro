//! The activator against a directory and another silo, in every order of a
//! few events: what the table of its slots promises holds after each.
//!
//! The directory follows the contract of
//! [`conformance::directory`](crate::conformance::directory). Requests under
//! way are served in any order, and answers arrive in any order, or as a
//! failure although the request was served. A release may never be served,
//! which nobody hears.
//!
//! In a world with [names](Budget::names), the interface has a grain link. Its
//! mailbox holds one hint, so that later ones may find no room, and it takes
//! them late. A message by name reaches any silo that listens, whatever the
//! directory says: the other silo stops listening late or never, and may hang,
//! and then nobody hears of the message but its sender, later. Nor does
//! anybody of a message lost on its way.
//!
//! Left out:
//!
//! - an answer that is never reported: a claim served after its own release
//!   stands then;
//! - the end of a drain's window ([`Overdue`](super::Overdue)), and what an
//!   activation that ended hands on, which are in [`drains`];
//! - what other silos tell of the grain ([`Evict`](super::Evict),
//!   [`Relocated`](super::Relocated)), and keys that may not run here, which
//!   are in [`sets`] for grains that are not virtual;
//! - a silo without a network, whose drains are in [`outcomes`];
//! - stateless and pooled grains, which are in [`sets`], and more grains than
//!   one.

extern crate std;

use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;
use core::num::NonZeroUsize;
use core::task::Context;
use core::task::Poll;
use core::task::Waker;
use core::time::Duration;

use hashbrown::HashMap;
use rstest::rstest;
use teatro::system::CallId;
use teatro::system::ClaimNumber;
use teatro::system::IngressApi;

use super::Activator;
use super::Decide as _;
use super::Drain;
use super::Evict;
use super::Mode;
use super::Overdue;
use super::Parked;
use super::Plan;
use super::Question;
use super::Relocated;
use super::Resolve;
use super::Retired;
use super::Seed;
use super::Settled;
use super::Settlement;
use super::Slot;
use super::Trust;
use super::Whereabouts;
use super::named::Hint;
use crate::binding::Capacity;
use crate::binding::Channels;
use crate::binding::Silo;
use crate::cluster::Cluster;
use crate::cluster::Network;
use crate::cluster::Unencoded;
use crate::config::Locating;
use crate::config::SiloConfig;
use crate::delivery::Need;
use crate::handle::SiloHandle;
use crate::host::ChannelsOf;
use crate::host::DeadlineReceiver;
use crate::host::Done;
use crate::host::Envelope;
use crate::host::Finished;
use crate::host::Host;
use crate::host::Inbox;
use crate::host::Resolution;
use crate::host::Resolved;
use crate::host::Sink;
use crate::host::Standing;
use crate::host::StandingSender;
use crate::host::Stop;
use crate::still::Still;

mod drains;
mod outcomes;
mod sets;

#[teatro::interface(
    name = "model.grain",
    version = 1,
    key = u8,
    placement = teatro::Anywhere,
)]
trait ModelApi {}

/// The only grain, and the two silos.
const GRAIN: u8 = 0;
pub(crate) const THIS: u8 = 1;
const OTHER: u8 = 2;

/// Where the clock stands: far enough from its origin for a question asked
/// there to have waited too long.
pub(crate) const NOW: Duration = Duration::from_secs(3_600);

pub(crate) struct Wire;

impl Cluster for Wire {
    type Codec = Unencoded;
    type Buffer = Vec<u8>;
    type Peer = u8;
}

/// A silo of the model.
pub(crate) struct Node {
    binding: Still,
    config: SiloConfig,
    network: Option<Network<Self>>,
}

impl Silo for Node {
    type Binding = Still;
    type Flavor = crate::binding::Local;
    type Cluster = Wire;

    fn binding(&self) -> &Still {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }

    fn network(&self) -> Option<&Network<Self>> {
        self.network.as_ref()
    }
}

type Wires = ChannelsOf<Node>;

pub(crate) fn node() -> SiloHandle<Node> {
    node_at(NOW)
}

/// A silo whose clock stands at `now`.
pub(crate) fn node_at(now: Duration) -> SiloHandle<Node> {
    node_with_aside(now).0
}

type Ingress = Inbox<IngressApi<Vec<u8>, u8>, Node>;

/// The far ends of what a silo writes, each with room for one at a time.
pub(crate) struct Ends {
    /// What the silo hands to its ingress itself.
    pub(crate) aside: Ingress,
    /// The frames that found the ingress's mailbox full.
    pub(crate) overflow: Ingress,
    /// The turns given back, each with whether it was lost.
    pub(crate) turns: <Wires as Channels>::Receiver<(CallId<u8>, bool)>,
}

/// A silo whose clock stands at `now`, and what it hands to its ingress itself,
/// for which there is room for one at a time.
pub(crate) fn node_with_aside(now: Duration) -> (SiloHandle<Node>, Ingress) {
    let (node, ends) = node_with_ends(now);
    (node, ends.aside)
}

/// A silo whose clock stands at `now`, and the far ends of what it writes.
pub(crate) fn node_with_ends(now: Duration) -> (SiloHandle<Node>, Ends) {
    let (alarm, _) = Wires::channel(Capacity::ONE);
    let (landing, _, turns) = crate::cluster::Landing::open(Capacity::ONE);
    let (serving, _) = Wires::channel(Capacity::ONE);
    let (outlasted, _) = Wires::channel(Capacity::ONE);
    let (aside, handed) = Wires::channel(Capacity::ONE);
    let (overflow, overflowing) = Wires::channel(Capacity::ONE);
    let node = SiloHandle::share(Node {
        binding: Still(now),
        config: SiloConfig::default(),
        network: Some(Network {
            me: THIS,
            codec: Unencoded,
            seed: crate::Seed::from_bytes([7; 16]),
            max_forwards: 1,
            fence_margin: Duration::ZERO,
            fenced_retry: Duration::ZERO,
            refusal_margin: Duration::ZERO,
            alarm,
            outlasted,
            serving,
            links: Host::nothing(),
            directory: Host::nothing(),
            calls: Host::nothing(),
            landing,
            ingress: Host::nothing(),
            aside,
            overflow,
        }),
    });
    let ends = Ends {
        aside: handed,
        overflow: overflowing,
        turns,
    };
    (node, ends)
}

/// A silo without a network.
fn alone() -> SiloHandle<Node> {
    SiloHandle::share(Node {
        binding: Still(NOW),
        config: SiloConfig::default(),
        network: None,
    })
}

/// What is under way to the directory. The lookup after a hand-over waits
/// for its release.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Request {
    Claim(ClaimNumber),
    Lookup(Question),
    Release(ClaimNumber, Option<Question>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Event {
    /// A sender asks for the grain, with a message that may cross to another
    /// silo or not, which matters in a drain only.
    Asks {
        crosses: bool,
    },
    /// A message arrives that the other silo sent on, or handed back.
    Arrives,
    /// The outcome of a call asks for the grain while the silo drains.
    Outcome,
    /// The last question went unanswered for the response timeout.
    TimesOut,
    /// The directory serves a request.
    Serves(Request),
    /// The directory, which knows of no holder, names the other silo.
    Draws(Question),
    /// The answer to a question arrives.
    Answers(Question),
    /// The directory never serves a release, though it goes on.
    Drops(Request),
    /// An answer is lost, and reported as a failure.
    Loses(Question),
    /// An idle activation closes its mailbox.
    Closes(u64),
    /// An activation ends, and its end is reported later.
    Ends(u64),
    Reports(u64),
    OtherClaims,
    OtherReleases,
    Fence,
    Renewal,
    /// The claims of the fenced silo lapse in the directory.
    Lapse,
    Drain,
    /// The last round of the drain, before the lease ends.
    LastRound,
    /// The window of the drains passes.
    Passes,
    /// The silo leaves the directory, once that round is over, unless an
    /// activation outlasted a window.
    Leaves,
    /// The spawner takes the next activation no more.
    Refuses,
    /// These happen to the silo's lease while the activator next asks the
    /// spawner.
    Meanwhile(&'static [Lease]),
    /// A sender asks for the grain that can have it found by name.
    AsksByName,
    /// A message that went by name ends there.
    Finds(End),
    /// The sender of a message in doubt tells the activator: one that went to
    /// the other silo, or, with this one, by name.
    Doubts(u8),
    Around(Around),
}

/// What the grain link and the other silo do by themselves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Around {
    /// The link takes the next hint out of its mailbox.
    Takes,
    Listens,
    Ceases,
    /// The other silo answers nobody any more, though it is still listened for.
    Hangs,
}

/// Where a message that went by name ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum End {
    Here,
    Other,
    /// Nobody listens, as the sender hears.
    Nobody,
    /// Nobody hears of it.
    Lost,
}

impl Names {
    /// Put `hint` into the link's mailbox, if it has room.
    fn take_in(&mut self, hint: Hint) -> bool {
        let room = self.hint.is_none();
        if room {
            self.hint = Some(hint == Hint::Listen);
        }
        room
    }

    /// Do what happens to the link or the other silo.
    fn step(&mut self, around: Around) {
        match around {
            Around::Takes => self.comes.0 = self.hint.take().unwrap_or(self.comes.0),
            Around::Listens => self.comes.1 = true,
            Around::Ceases => self.comes.1 = false,
            Around::Hangs => self.hung = true,
        }
    }

    /// What may happen next, when the other silo holds the grain or not.
    fn events(&self, held: bool, left: Budget) -> impl Iterator<Item = Event> {
        let sent = self.going > 0;
        [
            (left.names > 0, Event::AsksByName),
            (self.hint.is_some(), Event::Around(Around::Takes)),
            (sent && self.comes.0, Event::Finds(End::Here)),
            (sent && self.comes.1, Event::Finds(End::Other)),
            (
                sent && !self.comes.0 && !self.comes.1,
                Event::Finds(End::Nobody),
            ),
            (sent && left.losses > 0, Event::Finds(End::Lost)),
            (self.doubts.0 > 0, Event::Doubts(THIS)),
            (self.doubts.1 > 0, Event::Doubts(OTHER)),
            (
                held && !self.comes.1 && !self.hung,
                Event::Around(Around::Listens),
            ),
            (
                !held && self.comes.1 && !self.hung,
                Event::Around(Around::Ceases),
            ),
            (
                left.hangs > 0 && (held || self.comes.1),
                Event::Around(Around::Hangs),
            ),
        ]
        .into_iter()
        .filter_map(|(may, event)| may.then_some(event))
    }
}

/// What happens to the silo's lease, as [`Event`] tells.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Lease {
    Fence,
    Renewal,
    Lapse,
}

/// What may happen to the silo's lease while the spawner is asked: a fence,
/// alone or lifted by a renewal, before its claims lapse or after.
const MEANWHILE: [&[Lease]; 3] = [
    &[Lease::Fence],
    &[Lease::Fence, Lease::Renewal],
    &[Lease::Fence, Lease::Lapse, Lease::Renewal],
];

/// How often each event that nothing else brings about may happen.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
struct Budget {
    asks: u8,
    outcomes: u8,
    windows: u8,
    arrivals: u8,
    draws: u8,
    timeouts: u8,
    losses: u8,
    drops: u8,
    closes: u8,
    claims: u8,
    fences: u8,
    drains: u8,
    refusals: u8,
    meanwhiles: u8,
    /// Asks that can go by name: the interface has no grain link without any.
    names: u8,
    hangs: u8,
}

/// The grain link, and what the other silo and the messages do with it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
struct Names {
    /// The hint in the link's mailbox: whether it is to listen.
    hint: Option<bool>,
    /// Whether messages for the grain come here, and to the other silo.
    comes: (bool, bool),
    /// Whether the other silo hangs.
    hung: bool,
    /// How many messages are on their way by name.
    going: u8,
    /// How many messages by name, and to the other silo, are in doubt, which
    /// the activator did not hear yet.
    doubts: (u8, u8),
    /// Whether the activator heard of a doubt, and no location since.
    doubted: bool,
    /// Whether the last `Listen` found no room.
    unheard: bool,
    /// The first thing that went wrong.
    wrong: Option<&'static str>,
}

struct Activation {
    generation: u64,
    after: Option<u64>,
    inbox: Option<Inbox<ModelApi, Node, u32>>,
    fence: Option<DeadlineReceiver<Node>>,
    fenced: bool,
    /// Whether the claims of the silo lapsed since it was prepared.
    lapsed: bool,
    stop: Stop<Node>,
    /// The drains it holds until it ends, by the order they began in.
    drains: Vec<(usize, Done<Node>)>,
    _held: (Done<Node>, Option<Finished<Node>>),
}

/// A sender still waiting to hear where its message goes.
struct Sender {
    answer: Resolution<ModelApi, Node, u32>,
    draining: bool,
    /// Whether the silo was fenced at any time since it asked.
    fenced: bool,
    /// Whether the other silo sent its message on.
    sent_on: bool,
    /// What its message is to the grain.
    need: Need,
}

/// Whether the window of the drains passed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Window {
    Ahead,
    Passed,
}

/// How far a silo that drains is with leaving the directory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Leaving {
    Not,
    /// It drains for the last time.
    LastRound,
    Left,
}

struct World {
    silo: SiloHandle<Node>,
    activator: Activator<ModelApi, Node, (), u32>,
    _fences: StandingSender<Node>,
    /// The silo holding the grain, and under which claim.
    holder: Option<(u8, ClaimNumber)>,
    requests: Vec<Request>,
    answers: Vec<(Question, Settlement<u8>)>,
    /// The questions answered with the other silo although it held nothing.
    drawn: Vec<Question>,
    running: Vec<Activation>,
    ended: Vec<u64>,
    senders: Vec<Sender>,
    /// Where each activation that ended hears of the messages to send on.
    offers: Vec<<Wires as Channels>::Receiver<Parked<ModelApi, Node, u32>>>,
    /// Where each drain hears that it may end, in the order they began in, and
    /// the last activation it asked to retire.
    drains: Vec<(Finished<Node>, u64)>,
    /// How often a drain could end while an activation it asked to retire
    /// still ran.
    early: usize,
    /// How far the end of the lease got.
    leaving: Leaving,
    window: Window,
    /// The oldest activation that still ran as the window of a drain passed.
    outlasted: Option<u64>,
    /// Outcomes that got the mailbox of an activation.
    heard: usize,
    /// Messages taken in for the grain while it retired, and those of them
    /// handed to the activation that ended or given up.
    taken_in: usize,
    accounted: usize,
    /// Senders of a draining silo dropped without an answer.
    dropped: usize,
    /// Up to which number claims may stand although nothing runs, as their
    /// release was dropped.
    unreleased: Option<ClaimNumber>,
    /// Claims asked for once the silo drains.
    late: usize,
    /// Senders told of a fence that did not stand since they asked.
    misled: usize,
    /// Senders a draining silo told of a fence that keeps the grain, which
    /// neither runs here nor ended without the activator hearing of it.
    held_up: usize,
    /// Messages sent back to the silo that sent them on, though it did not
    /// hold the grain when the directory was asked.
    returned: usize,
    /// The question whose answer arrives now.
    answering: Option<Question>,
    fenced: bool,
    lapsed: bool,
    refusing: bool,
    /// What happens to the lease while the activator next asks the spawner.
    meanwhile: &'static [Lease],
    /// How often each event may happen, and how often it still may.
    given: Budget,
    /// The grain link, if the interface has one.
    names: Option<Names>,
    left: Budget,
}

impl World {
    fn new(silo: &SiloHandle<Node>, prefer_own_silo: bool, left: Budget) -> Self {
        let (fences, standings) = Wires::channel(Capacity::Unbounded);
        let (asker, _) = Wires::channel(Capacity::ONE);
        let locating = Locating {
            locations: Capacity::Unbounded,
            ttl: None,
            prefer_own_silo,
            by_name: left.names > 0,
        };
        let mailbox = Capacity::from_const(8);
        Self {
            silo: silo.clone(),
            activator: Activator::new(
                |_, _, _, _| (),
                |_, _| true,
                Mode::PerKey,
                mailbox,
                locating,
                (standings, asker, None),
            ),
            _fences: fences,
            holder: None,
            requests: Vec::new(),
            answers: Vec::new(),
            drawn: Vec::new(),
            running: Vec::new(),
            ended: Vec::new(),
            senders: Vec::new(),
            offers: Vec::new(),
            drains: Vec::new(),
            early: 0,
            leaving: Leaving::Not,
            window: Window::Ahead,
            outlasted: None,
            heard: 0,
            taken_in: 0,
            accounted: 0,
            dropped: 0,
            unreleased: None,
            late: 0,
            misled: 0,
            held_up: 0,
            returned: 0,
            answering: None,
            fenced: false,
            lapsed: false,
            refusing: false,
            meanwhile: &[],
            given: left,
            names: (left.names > 0).then(Names::default),
            left,
        }
    }

    /// Do what a turn of the activator does with its plan.
    fn act(&mut self, plan: Plan<ModelApi, Node, u32>) {
        match plan {
            Plan::Done => {}
            Plan::Claim(_, claim) => {
                let wakes = self.leaving == Leaving::Not
                    && self.window == Window::Ahead
                    && !self.fenced
                    && self
                        .senders
                        .iter()
                        .any(|sender| sender.need == Need::Outcome);
                self.late += usize::from(self.activator.stage.draining() && !wakes);
                self.requests.push(Request::Claim(claim));
            }
            Plan::Locate(_, question) => self.requests.push(Request::Lookup(question)),
            Plan::StartEach(..) | Plan::Seek(..) => unreachable!("the grain is not stateless"),
            Plan::Release(_, claim) => {
                self.hint();
                self.requests.push(Request::Release(claim, None));
            }
            Plan::Hand(_, claim, question) => {
                self.hint();
                self.requests.push(Request::Release(claim, Some(question)));
            }
            Plan::Start(seed, active, replies) => {
                let mut fenced = None;
                let meanwhile = core::mem::take(&mut self.meanwhile);
                for event in meanwhile {
                    if *event == Lease::Fence {
                        fenced = Some(NOW);
                    }
                    self.lease(*event);
                }
                if core::mem::take(&mut self.refusing) {
                    let unclaimed =
                        self.activator
                            .unstarted(&self.silo, seed, active.claim, fenced);
                    if let Some((_, claim)) = unclaimed {
                        self.hint();
                        self.requests.push(Request::Release(claim, None));
                    }
                    self.activator.settle_drain();
                    return;
                }
                let Seed {
                    inbox,
                    lineage,
                    previous,
                    ..
                } = seed;
                self.running.push(Activation {
                    generation: lineage.generation,
                    after: previous
                        .map(|previous| previous.generation)
                        .filter(|after| self.running.iter().any(|it| it.generation == *after)),
                    inbox: Some(inbox),
                    fence: lineage.fence,
                    fenced: false,
                    lapsed: meanwhile.contains(&Lease::Lapse),
                    stop: lineage.stop,
                    drains: Vec::new(),
                    _held: (lineage.done, lineage.after),
                });
                self.activator
                    .started(&self.silo, GRAIN, active, &replies, fenced);
                self.hint();
            }
        }
        self.activator.settle_drain();
    }

    /// Tell the grain link whether this silo holds the grain, as a turn does.
    fn hint(&mut self) {
        let Some(names) = &mut self.names else {
            return;
        };
        let holds = self.activator.holds(&GRAIN);
        let stands = matches!(self.holder, Some((THIS, _)))
            || self.running.iter().any(|activation| activation.lapsed);
        self.activator.named().update(&GRAIN, holds, |_, hint| {
            if hint == Hint::Listen && !stands {
                names.wrong = Some("the grain link listens without a claim");
            }
            let room = names.take_in(hint);
            names.unheard = hint == Hint::Listen && !room;
            room
        });
    }

    /// Tell the grain link what it is owed, as every turn does first.
    fn catch_up(&mut self) {
        if let Some(names) = &mut self.names
            && let Some(named) = &mut self.activator.named
        {
            named.catch_up(|_, hint| names.take_in(hint));
        }
    }

    /// A sender hears that the grain is to be found by name.
    fn name(&mut self) {
        let known = !self.running.is_empty() || self.covered().is_some();
        let shut = self.fenced || self.activator.stage.draining();
        let Some(names) = &mut self.names else {
            unreachable!("there is no grain link");
        };
        names.going += 1;
        if known {
            names.wrong = Some("a grain that runs here was sent for by name");
        } else if shut {
            names.wrong = Some("a silo fenced or draining sent by name");
        } else if names.doubted {
            names.wrong = Some("a message followed one in doubt by name");
        }
    }

    /// A message that went by name ends at `end`.
    fn find(&mut self, end: End) {
        let Some(names) = &mut self.names else {
            return;
        };
        names.going -= 1;
        match end {
            End::Lost => {
                self.left.losses -= 1;
                names.doubts.0 += 1;
            }
            End::Other if names.hung => names.doubts.0 += 1,
            End::Other if self.claim().is_none() => {}
            // A silo that no longer holds the grain sends the message on.
            End::Here | End::Other => {
                let fresh = end == End::Other;
                self.ask(true, Trust::unless(fresh), Some(OTHER));
            }
            End::Nobody => self.ask(true, Trust::Fresh, None),
        }
    }

    /// The activator hears that nobody knows whether a message arrived that
    /// went to `peer`, or by name when that is this silo.
    fn doubt(&mut self, peer: u8) {
        self.catch_up();
        let before = self.waits();
        let remembered = matches!(
            self.activator.slots.get(&GRAIN),
            Some(Slot::Elsewhere { .. })
        );
        let plan = if peer == THIS {
            let (key, from) = (GRAIN, THIS);
            self.activator.decide(
                &self.silo,
                Relocated {
                    key,
                    peers: alloc::vec![peer],
                    from,
                },
            )
        } else {
            self.activator
                .decide(&self.silo, Evict { key: GRAIN, peer })
        };
        self.act(plan);
        let after = self.waits();
        let Some(names) = &mut self.names else {
            return;
        };
        if peer == THIS {
            names.doubts.0 -= 1;
            if before != after {
                names.wrong = Some("a doubt changed what is known of the grain");
            }
        } else {
            names.doubts.1 -= 1;
        }
        names.doubted |= after.0 == 0 && (peer == THIS || remembered);
    }

    /// Do what `event` does to the silo's lease.
    fn lease(&mut self, event: Lease) {
        match event {
            Lease::Fence => {
                self.fenced = true;
                for sender in &mut self.senders {
                    sender.fenced = true;
                }
                self.activator.stand(&self.silo, Standing::Fenced(NOW));
            }
            Lease::Renewal => {
                (self.fenced, self.lapsed) = (false, false);
                self.activator.stand(&self.silo, Standing::Renewed);
            }
            Lease::Lapse => {
                self.lapsed = true;
                for activation in &mut self.running {
                    activation.lapsed = true;
                }
                self.holder = self.holder.filter(|(silo, _)| *silo != THIS);
            }
        }
    }

    fn serve(&mut self, request: Request) {
        let at = self
            .requests
            .iter()
            .position(|under_way| *under_way == request);
        self.requests.remove(at.unwrap());
        match request {
            Request::Claim(claim) => {
                let settlement = match &mut self.holder {
                    _ if self.lapsed || self.leaving == Leaving::Left => Settlement::Failed,
                    Some((THIS, number)) => {
                        *number = claim.max(*number);
                        Settlement::Claimed
                    }
                    Some((other, _)) => Settlement::Held(*other),
                    None => {
                        self.holder = Some((THIS, claim));
                        Settlement::Claimed
                    }
                };
                self.answers.push((Question::Claim(claim), settlement));
            }
            Request::Lookup(question) => {
                let settlement = match self.holder {
                    Some((THIS, _)) => Settlement::Placed,
                    Some((other, _)) => Settlement::Held(other),
                    None if self.activator.stage.draining() => Settlement::Draining,
                    None => Settlement::Nowhere,
                };
                self.answers.push((question, settlement));
            }
            Request::Release(claim, then) => {
                self.holder = self
                    .holder
                    .filter(|(silo, number)| *silo != THIS || *number > claim);
                self.requests.extend(then.map(Request::Lookup));
            }
        }
    }

    fn answer(&mut self, question: Question, lost: bool) {
        self.catch_up();
        let at = self.answers.iter().position(|(of, _)| *of == question);
        let (_, settlement) = self.answers.remove(at.unwrap());
        self.answering = Some(question);
        let settlement = if lost { Settlement::Failed } else { settlement };
        let settled = Settled {
            key: GRAIN,
            settlement,
            question,
        };
        let plan = self.activator.decide(&self.silo, settled);
        self.act(plan);
    }

    fn end(&mut self, generation: u64) {
        self.running.retain(|it| it.generation != generation);
        for following in &mut self.running {
            following.after = following.after.filter(|after| *after != generation);
        }
        self.ended.push(generation);
    }

    fn report(&mut self, generation: u64) {
        self.catch_up();
        self.ended.retain(|ended| *ended != generation);
        let (offer, offered) = Wires::channel(Capacity::ONE);
        self.offers.push(offered);
        let retired = Retired {
            key: GRAIN,
            generation,
            offer,
        };
        let plan = self.activator.decide(&self.silo, retired);
        self.act(plan);
    }

    /// A sender asks for the grain, trusting where the activator remembers it
    /// to live as far as `trust` says. The message came `from` the other silo,
    /// or from this one.
    fn ask(&mut self, crosses: bool, trust: Trust, from: Option<u8>) {
        self.resolve((crosses, trust), from, Need::Needed);
    }

    /// The outcome of a call asks for the grain, as one that asks again does.
    fn ask_for_outcome(&mut self) {
        self.resolve((false, Trust::Fresh), None, Need::Outcome);
    }

    fn resolve(&mut self, (crosses, trust): (bool, Trust), from: Option<u8>, need: Need) {
        self.catch_up();
        let (reply, answer) = Wires::channel(Capacity::ONE);
        self.senders.push(Sender {
            answer,
            draining: self.activator.stage.draining(),
            fenced: self.fenced,
            sent_on: from.is_some(),
            need,
        });
        let resolve = Resolve {
            key: GRAIN,
            reply,
            trust,
            crosses,
            foreign: None,
            from,
            need,
        };
        let plan = self.activator.decide(&self.silo, resolve);
        self.act(plan);
    }

    /// Have the activator drain, for the `last` time before the lease ends or
    /// not.
    fn drain(&mut self, last: bool) {
        self.catch_up();
        let (done, finished) = Wires::channel(Capacity::ONE);
        self.drains.push((finished, self.activator.generations));
        let until = None;
        let plan = self
            .activator
            .decide(&self.silo, Drain { done, until, last });
        self.act(plan);
    }

    /// Let the window of the drain pass.
    fn pass(&mut self) {
        self.left.windows -= 1;
        self.window = Window::Passed;
        self.outlasted = self.outlasted.or(self.activator.oldest());
        self.drains.clear();
        for activation in &mut self.running {
            activation.drains.clear();
        }
        self.catch_up();
        let (done, _finished) = Wires::channel(Capacity::ONE);
        let overdue = Overdue { done, until: NOW };
        let plan = self.activator.decide(&self.silo, overdue);
        self.act(plan);
    }

    fn step(&mut self, event: Event) {
        self.answering = None;
        match event {
            Event::Asks { crosses } => {
                self.left.asks -= 1;
                self.ask(crosses, Trust::Remembered, None);
            }
            Event::Arrives => {
                self.left.arrivals -= 1;
                self.ask(true, Trust::Fresh, Some(OTHER));
            }
            Event::TimesOut => {
                self.left.timeouts -= 1;
                if let Some(Slot::Pending { since, .. }) = self.activator.slots.get_mut(&GRAIN) {
                    *since = Duration::ZERO;
                }
            }
            Event::Serves(request) => self.serve(request),
            Event::Draws(question) => {
                self.left.draws -= 1;
                self.requests
                    .retain(|under_way| *under_way != Request::Lookup(question));
                self.drawn.push(question);
                self.answers.push((question, Settlement::Held(OTHER)));
            }
            Event::Drops(request) => {
                self.left.drops -= 1;
                self.requests.retain(|under_way| *under_way != request);
                if let Request::Release(claim, then) = request {
                    self.unreleased = self.unreleased.max(Some(claim));
                    self.requests.extend(then.map(Request::Lookup));
                }
            }
            Event::Answers(question) => self.answer(question, false),
            Event::Loses(question) => {
                self.left.losses -= 1;
                self.answer(question, true);
            }
            Event::Closes(generation) => {
                self.left.closes -= 1;
                for closing in &mut self.running {
                    if closing.generation == generation {
                        closing.inbox = None;
                    }
                }
            }
            Event::Ends(generation) => self.end(generation),
            Event::Reports(generation) => self.report(generation),
            Event::OtherClaims => {
                self.left.claims -= 1;
                self.holder = Some((OTHER, ClaimNumber(1)));
            }
            Event::OtherReleases => self.holder = None,
            Event::Fence => {
                self.left.fences -= 1;
                self.lease(Lease::Fence);
            }
            Event::Renewal => self.lease(Lease::Renewal),
            Event::Lapse => self.lease(Lease::Lapse),
            Event::Drain => {
                self.left.drains -= 1;
                self.window = Window::Ahead;
                self.drain(false);
            }
            Event::Outcome => {
                self.left.outcomes -= 1;
                self.ask_for_outcome();
            }
            Event::LastRound => {
                self.leaving = Leaving::LastRound;
                self.drain(true);
            }
            Event::Passes => self.pass(),
            Event::Leaves => {
                self.leaving = Leaving::Left;
                self.holder = self.holder.filter(|(silo, _)| *silo != THIS);
            }
            Event::Refuses => {
                self.left.refusals -= 1;
                self.refusing = true;
            }
            Event::Meanwhile(events) => {
                self.left.meanwhiles -= 1;
                self.meanwhile = events;
            }
            Event::AsksByName => {
                self.left.names -= 1;
                self.ask(true, Trust::ByName, None);
            }
            Event::Finds(end) => self.find(end),
            Event::Doubts(peer) => self.doubt(peer),
            Event::Around(around) => {
                self.left.hangs -= u8::from(around == Around::Hangs);
                if let Some(names) = &mut self.names {
                    names.step(around);
                }
            }
        }
        self.listen();
    }

    /// Let activations hear of fences, senders of their answers, and the
    /// activations that ended of what they must hand on.
    fn listen(&mut self) {
        for activation in &mut self.running {
            let fence = activation.fence.as_mut();
            activation.fenced |= fence.is_some_and(|fence| Wires::try_recv(fence).is_some());
            while let Some(done) = Wires::try_recv(&mut activation.stop) {
                activation.drains.push((self.drains.len(), done));
            }
        }
        self.activator.turned_away.clear();
        let cx = &mut Context::from_waker(Waker::noop());
        let oldest = self.running.iter().map(|it| it.generation).min();
        let early = self.drains.iter_mut().any(|(drain, asked)| {
            oldest.is_some_and(|oldest| oldest <= *asked)
                && matches!(Wires::poll_recv(drain, cx), Poll::Ready(None))
        });
        self.early += usize::from(early);
        let (mut named, mut sent) = (0, 0);
        self.senders.retain_mut(|sender| {
            let answer = match Wires::poll_recv(&mut sender.answer, cx) {
                Poll::Pending => return true,
                Poll::Ready(answer) => answer,
            };
            match answer {
                Some(Resolved::OnSilo(..)) if sender.need == Need::Outcome => self.heard += 1,
                Some(Resolved::OnSilo(parking, _)) if sender.draining => {
                    let message = Envelope::new(GRAIN, 0, Sink::ignore(), None);
                    let sent = Wires::try_send(&parking, message);
                    self.taken_in += usize::from(sent.is_ok());
                }
                Some(Resolved::Fenced(_)) => {
                    self.misled += usize::from(!sender.fenced);
                    let here = !self.running.is_empty() || !self.ended.is_empty();
                    self.held_up += usize::from(self.activator.stage.draining() && !here);
                }
                Some(Resolved::ByName) => named += 1,
                Some(Resolved::Remote(peer)) => {
                    sent += 1;
                    if sender.sent_on && peer == OTHER {
                        let drawn = self.answering.is_some_and(|it| self.drawn.contains(&it));
                        let claims = !self.activator.stage.draining();
                        self.returned += usize::from(claims && drawn);
                    }
                }
                Some(Resolved::OnSilo(..) | Resolved::Draining | Resolved::Nowhere) => {}
                None => {
                    self.dropped += usize::from(sender.draining && self.window == Window::Ahead);
                }
            }
            false
        });
        for _ in 0..named {
            self.name();
        }
        let located = matches!(
            self.activator.slots.get(&GRAIN),
            Some(Slot::Elsewhere { .. })
        );
        if let Some(names) = &mut self.names {
            names.doubts.1 += if names.hung { sent } else { 0 };
            names.doubted &= !located;
        }
        let mut handed = core::mem::take(&mut self.activator.abandoned);
        for offered in &mut self.offers {
            handed.extend(Wires::try_recv(offered).map(|parked| parked.inbox));
        }
        for mut inbox in handed {
            while Wires::try_recv(&mut inbox).is_some() {
                self.accounted += 1;
            }
        }
    }

    /// What may happen next.
    fn events(&self) -> Vec<Event> {
        let left = self.left;
        let mut events = Vec::new();
        if left.asks > 0 {
            events.push(Event::Asks { crosses: false });
            if self.activator.stage.draining() {
                events.push(Event::Asks { crosses: true });
            }
        }
        let waiting = matches!(
            self.activator.slots.get(&GRAIN),
            Some(Slot::Pending { since, .. }) if !since.is_zero()
        );
        if left.timeouts > 0 && waiting {
            events.push(Event::TimesOut);
        }
        if left.arrivals > 0 {
            events.push(Event::Arrives);
        }
        if left.outcomes > 0 && self.activator.stage.draining() {
            events.push(Event::Outcome);
        }
        if self.given.outcomes > 0
            && self.activator.stage.draining()
            && self.leaving == Leaving::Not
        {
            events.push(Event::LastRound);
        }
        if left.windows > 0 && self.activator.stage.draining() {
            events.push(Event::Passes);
        }
        let over = self.activator.oldest().is_none();
        if self.leaving == Leaving::LastRound && over && self.outlasted.is_none() {
            events.push(Event::Leaves);
        }
        for request in self.requests.iter().copied() {
            events.push(Event::Serves(request));
            if left.draws > 0
                && self.holder.is_none()
                && let Request::Lookup(question) = request
            {
                events.push(Event::Draws(question));
            }
            if left.drops > 0 && matches!(request, Request::Release(..)) {
                events.push(Event::Drops(request));
            }
        }
        for (question, settlement) in &self.answers {
            events.push(Event::Answers(*question));
            if left.losses > 0 && *settlement != Settlement::Failed {
                events.push(Event::Loses(*question));
            }
        }
        for it in self.running.iter().filter(|it| it.after.is_none()) {
            let open = it.inbox.is_some() && !it.fenced && !self.activator.stage.draining();
            if !open {
                events.push(Event::Ends(it.generation));
            } else if left.closes > 0 {
                events.push(Event::Closes(it.generation));
            }
        }
        events.extend(self.ended.iter().copied().map(Event::Reports));
        match self.holder {
            None if left.claims > 0 && !self.names.as_ref().is_some_and(|names| names.hung) => {
                events.push(Event::OtherClaims);
            }
            Some((OTHER, _)) => events.push(Event::OtherReleases),
            Some(_) | None => {}
        }
        if self.fenced {
            events.push(Event::Renewal);
            if !self.lapsed {
                events.push(Event::Lapse);
            }
        } else if left.fences > 0 {
            events.push(Event::Fence);
        }
        if left.drains > 0 {
            events.push(Event::Drain);
        }
        if left.refusals > 0 && !self.refusing {
            events.push(Event::Refuses);
        }
        if left.meanwhiles > 0 && self.meanwhile.is_empty() {
            events.extend(MEANWHILE.map(Event::Meanwhile));
        }
        if let Some(names) = &self.names {
            let other = matches!(self.holder, Some((OTHER, _)));
            events.extend(names.events(other, left));
        }
        events
    }

    /// The highest claim the slot of the grain covers.
    fn covered(&self) -> Option<ClaimNumber> {
        match self.activator.slots.get(&GRAIN) {
            Some(Slot::Active(active)) => active.claim,
            Some(Slot::Pending { claim, .. }) => *claim,
            Some(Slot::Elsewhere { .. }) | None => None,
        }
    }

    /// The claim of this silo that stands.
    fn claim(&self) -> Option<ClaimNumber> {
        self.holder
            .and_then(|(silo, claim)| (silo == THIS).then_some(claim))
    }

    /// What is wrong now.
    fn wrong(&self) -> Option<&'static str> {
        let claim = self.claim();
        let lost = |it: &Activation| it.fenced && it.lapsed;
        if claim.is_none() && !self.running.iter().all(lost) {
            return Some("an activation runs without a claim");
        }
        let serving = self.running.iter().filter(|it| !it.fenced);
        let begun = serving.filter(|it| it.after.is_none()).count();
        if begun > 1 {
            return Some("two activations run");
        }
        let covered = claim.is_none_or(|claim| {
            self.covered() >= Some(claim)
                || self.unreleased >= Some(claim)
                || self
                    .requests
                    .iter()
                    .any(|request| matches!(request, Request::Release(upto, _) if *upto >= claim))
                || self
                    .answers
                    .iter()
                    .any(|(question, _)| *question == Question::Claim(claim))
        });
        if !covered {
            return Some("nobody will give a claim back");
        }
        if self.late > 0 {
            return Some("a draining silo claimed the grain");
        }
        if self.dropped > 0 {
            return Some("a sender of a draining silo was dropped");
        }
        if self.early > 0 {
            return Some("a drain ended while an activation ran");
        }
        if self.misled > 0 {
            return Some("a silo that is not fenced refused a sender as fenced");
        }
        if self.held_up > 0 {
            return Some("a draining silo refused a sender for a grain it does not run");
        }
        if self.returned > 0 {
            return Some("a message went back to a silo that does not hold the grain");
        }
        let slots = &self.activator.slots;
        if slots.remembered() != slots.values().filter(|slot| slot.is_elsewhere()).count() {
            return Some("the remembered locations are miscounted");
        }
        self.misheard()
    }

    /// What is wrong now with what the grain link was told.
    fn misheard(&self) -> Option<&'static str> {
        let names = self.names.as_ref()?;
        let kept = self.activator.named.as_ref();
        let hears = kept.is_some_and(|kept| kept.hears(&GRAIN));
        let owes = kept.is_some_and(|kept| kept.owes(&GRAIN));
        if hears && !owes && self.covered().is_none() {
            return Some("the grain link listens for a grain given back");
        }
        let active = matches!(self.activator.slots.get(&GRAIN), Some(Slot::Active(_)));
        if active && !names.unheard && (!hears || owes) {
            return Some("the grain link does not listen for a grain held");
        }
        if names.hint.unwrap_or(names.comes.0) != hears {
            return Some("the grain link heard something else");
        }
        names.wrong
    }

    /// Deliver everything and end every activation.
    fn run_down(&mut self) {
        loop {
            let ended = |end| Some(Event::Finds(end));
            let named = self.names.as_ref().and_then(|names| match names {
                Names { hint: Some(_), .. } => Some(Event::Around(Around::Takes)),
                Names { doubts, .. } if doubts.0 > 0 => Some(Event::Doubts(THIS)),
                Names { doubts, .. } if doubts.1 > 0 => Some(Event::Doubts(OTHER)),
                Names { going: 0, .. } => None,
                Names {
                    comes: (true, _), ..
                } => ended(End::Here),
                Names {
                    comes: (_, true), ..
                } => ended(End::Other),
                Names { .. } => ended(End::Nobody),
            });
            if let Some(event) = named {
                self.step(event);
            } else if let Some(request) = self.requests.first().copied() {
                self.serve(request);
            } else if let Some((question, _)) = self.answers.first() {
                self.answer(*question, false);
            } else if let Some(generation) = self.ended.first().copied() {
                self.report(generation);
            } else if let Some(first) = self.running.iter().find(|it| it.after.is_none()) {
                self.end(first.generation);
            } else {
                break;
            }
            self.listen();
        }
    }

    /// Deliver everything and end every activation, and tell what is wrong
    /// then. A claim whose release was dropped may stand until a sender asks
    /// for the grain again.
    fn finish(mut self) -> Option<&'static str> {
        self.run_down();
        if self.unreleased.is_some() && self.claim().is_some() {
            if self.fenced {
                self.step(Event::Renewal);
            }
            self.ask(false, Trust::Fresh, None);
            self.run_down();
            self.unreleased = None;
        }
        if self.holder.is_some_and(|(silo, _)| silo == THIS) {
            return Some("a claim stands in the end");
        }
        if self.activator.stage.draining()
            && self.leaving == Leaving::Not
            && self.window == Window::Ahead
            && !self.fenced
            && self.holder.is_none()
        {
            let heard = self.heard;
            self.ask_for_outcome();
            self.listen();
            self.run_down();
            if self.heard == heard {
                return Some("the outcome of a call reaches no grain");
            }
            if self.holder.is_some() {
                return Some("the claim for the outcome of a call stands in the end");
            }
        }
        self.catch_up();
        if let Some(names) = &mut self.names {
            names.step(Around::Takes);
            if names.comes.0 {
                return Some("the grain link listens for good");
            }
        }
        if !self.senders.is_empty() {
            return Some("a sender waits for nothing");
        }
        if self.accounted < self.taken_in {
            return Some("a message taken in vanished");
        }
        if matches!(
            self.activator.slots.get(&GRAIN),
            Some(Slot::Active(_) | Slot::Pending { .. })
        ) {
            return Some("a slot waits for nothing");
        }
        if self.activator.stage.draining() && !self.activator.drains.is_empty() {
            return Some("the drain never ends");
        }
        self.wrong()
    }

    /// What the slot is, how many wait in it, and two flags of its own.
    fn waits(&self) -> (u8, usize, bool, bool) {
        match self.activator.slots.get(&GRAIN) {
            Some(Slot::Pending {
                parked,
                since,
                fenced,
                ..
            }) => (1, parked.len(), since.is_zero(), *fenced),
            Some(Slot::Active(active)) => (
                2,
                active.waiting.len(),
                active.parking.is_some(),
                active.fenced,
            ),
            Some(Slot::Elsewhere { .. }) => (3, 0, false, false),
            None => (0, 0, false, false),
        }
    }

    /// How many outcomes of calls wait in the slot, and how many at all.
    fn outcomes(&self) -> (usize, usize) {
        let parked: &[_] = match self.activator.slots.get(&GRAIN) {
            Some(Slot::Pending { parked, .. }) => parked,
            Some(Slot::Active(active)) => &active.waiting,
            Some(Slot::Elsewhere { .. }) | None => &[],
        };
        let outcome = |need: Need| usize::from(need == Need::Outcome);
        let waiting = self.senders.iter().map(|sender| outcome(sender.need));
        (
            parked.iter().map(|it| outcome(it.need)).sum(),
            waiting.sum(),
        )
    }

    /// What the silo and its activator are in the middle of.
    fn flags(&self) -> [bool; 10] {
        [
            self.activator.stage.draining(),
            !self.activator.drains.is_empty(),
            self.fenced,
            self.lapsed,
            self.refusing,
            self.activator.lapse.is_some(),
            self.window == Window::Passed,
            self.outlasted.is_some(),
            self.leaving == Leaving::LastRound,
            self.leaving == Leaving::Left,
        ]
    }

    /// Everything the rest of an order depends on. Of the numbers of
    /// questions and activations only their order matters, so each stands
    /// for how many lower ones are left.
    fn state(&self) -> State {
        let slot = self.activator.slots.get(&GRAIN);
        let (question, claim) = match slot {
            Some(Slot::Pending {
                question, claim, ..
            }) => (Some(*question), *claim),
            Some(Slot::Active(active)) => (None, active.claim),
            Some(Slot::Elsewhere { .. }) | None => (None, None),
        };
        let mut asked: Vec<u64> = self.requests.iter().flat_map(Request::numbers).collect();
        asked.extend(self.answers.iter().map(|(question, _)| question.number()));
        asked.extend(question.map(Question::number));
        asked.extend(claim.into_iter().chain(self.claim()).map(|claim| claim.0));
        asked.sort_unstable();
        asked.dedup();
        let rank = |number: u64| asked.partition_point(|lower| *lower < number);
        let of = |question: Question| {
            let kind = match question {
                Question::Claim(_) => 0,
                Question::Lookup(_) => 1,
                Question::Handed(_) => 2,
            };
            (kind, rank(question.number()))
        };
        let previous = match slot {
            Some(Slot::Pending { previous, .. }) => previous.as_ref(),
            Some(Slot::Active(active)) => Some(active),
            Some(Slot::Elsewhere { .. }) | None => None,
        };
        let held = previous.map(|it| it.generation);
        let mut known: Vec<u64> = self.running.iter().map(|it| it.generation).collect();
        known.extend(self.ended.iter().copied().chain(held));
        known.sort_unstable();
        known.dedup();
        let age = |generation: u64| known.partition_point(|older| *older < generation);
        let mut requests: Vec<_> = self
            .requests
            .iter()
            .map(|request| match *request {
                Request::Claim(claim) => (0, rank(claim.0), None),
                Request::Lookup(question) => (1, rank(question.number()), Some(of(question))),
                Request::Release(claim, then) => (2, rank(claim.0), then.map(of)),
            })
            .collect();
        requests.sort_unstable();
        let mut answers: Vec<_> = self
            .answers
            .iter()
            .map(|(question, settlement)| {
                let drawn = self.drawn.contains(question);
                (of(*question), told(settlement), drawn)
            })
            .collect();
        answers.sort_unstable();
        State {
            waits: self.waits(),
            settles: (question.map(of), claim.map(|claim| rank(claim.0))),
            held: held.map(age),
            requests,
            answers,
            running: self
                .running
                .iter()
                .map(|it| {
                    let after = it.after.map(age);
                    let flags = [it.inbox.is_some(), it.fenced, it.lapsed];
                    let drains = it.drains.iter().map(|(drain, _)| *drain).collect();
                    (age(it.generation), after, flags, drains)
                })
                .collect(),
            ended: self.ended.iter().copied().map(age).collect(),
            holder: self.holder.map(|(silo, claim)| {
                let number = if silo == THIS { rank(claim.0) } else { 0 };
                (silo, number)
            }),
            flags: self.flags(),
            drained_at: asked.partition_point(|lower| *lower <= self.activator.drained_at),
            outcomes: self.outcomes(),
            unreleased: self.claim() <= self.unreleased,
            meanwhile: self.meanwhile.len(),
            names: self.names.clone().map(|names| {
                let named = self.activator.named.as_ref();
                (names, named.is_some_and(|named| named.owes(&GRAIN)))
            }),
            owed: (
                self.taken_in - self.accounted,
                self.senders.len(),
                self.senders.iter().filter(|it| it.draining).count(),
                self.senders.iter().filter(|it| it.fenced).count(),
                self.senders.iter().filter(|it| it.sent_on).count(),
            ),
            left: self.left,
        }
    }
}

/// A number for each kind of answer.
const fn told(settlement: &Settlement<u8>) -> u8 {
    match settlement {
        Settlement::Claimed => 0,
        Settlement::Placed => 1,
        Settlement::Held(_) => 2,
        Settlement::Nowhere => 3,
        Settlement::Draining => 4,
        Settlement::Failed => 5,
        Settlement::Among(_) => 6,
    }
}

/// See [`World::state`].
#[derive(Debug, PartialEq, Eq, Hash)]
struct State {
    /// What the slot is, how many wait in it, and two flags of its own.
    waits: (u8, usize, bool, bool),
    settles: (Option<Asked>, Option<usize>),
    held: Option<usize>,
    requests: Vec<(u8, usize, Option<Asked>)>,
    /// Each with what it says, and whether it was drawn.
    answers: Vec<(Asked, u8, bool)>,
    running: Vec<Ran>,
    ended: Vec<usize>,
    holder: Option<(u8, usize)>,
    flags: [bool; 10],
    /// How many of the numbers were asked before the drain began.
    drained_at: usize,
    /// How many outcomes wait in the slot, and how many wait at all.
    outcomes: (usize, usize),
    unreleased: bool,
    /// How much happens to the lease while the activator next asks the
    /// spawner, which tells the lists in [`MEANWHILE`] apart.
    meanwhile: usize,
    /// The grain link, and whether the activator owes it a hint.
    names: Option<(Names, bool)>,
    /// Messages not accounted for, senders waiting, those of a drain, those
    /// that waited through a fence, and those of messages sent on.
    owed: (usize, usize, usize, usize, usize),
    left: Budget,
}

/// The age of an activation and of the one it follows, three flags, and which
/// drains it holds.
type Ran = (usize, Option<usize>, [bool; 3], Vec<usize>);

/// Which kind a question is of, and its place among those left.
type Asked = (u8, usize);

impl Question {
    const fn number(self) -> u64 {
        match self {
            Self::Claim(ClaimNumber(number)) | Self::Lookup(number) | Self::Handed(number) => {
                number
            }
        }
    }
}

impl Request {
    /// The numbers it names.
    fn numbers(&self) -> impl Iterator<Item = u64> + use<> {
        let (number, then) = match *self {
            Self::Claim(claim) => (claim.0, None),
            Self::Lookup(question) => (question.number(), None),
            Self::Release(claim, then) => (claim.0, then),
        };
        [Some(number), then.map(Question::number)]
            .into_iter()
            .flatten()
    }
}

/// `events`, one to a line.
fn listed<E: core::fmt::Debug>(events: &[E]) -> String {
    let lines: Vec<_> = events.iter().map(|it| format!("\n  {it:?}")).collect();
    lines.concat()
}

/// Runs every order of the events a budget allows, each until nothing can
/// happen any more, checking after each event, and wherever nothing is under
/// way also what is left once every activation ended. From a state seen
/// before, an order goes on as from there.
struct Explorer {
    silo: SiloHandle<Node>,
    prefer_own_silo: bool,
    budget: Budget,
    /// How many orders lead on from each state.
    seen: HashMap<State, u64>,
    /// The order being run.
    events: Vec<Event>,
}

impl Explorer {
    fn new(prefer_own_silo: bool, budget: Budget) -> Self {
        Self {
            silo: node(),
            prefer_own_silo,
            budget,
            seen: HashMap::new(),
            events: Vec::new(),
        }
    }

    /// The world the events so far lead to.
    fn world(&self) -> World {
        let mut world = World::new(&self.silo, self.prefer_own_silo, self.budget);
        for event in &self.events {
            world.step(*event);
        }
        world
    }

    /// Run every order that goes on from `world`, to which the events so far
    /// lead. Tells how many there are, or what is wrong in the first that
    /// fails, with its events.
    fn explore(&mut self, world: World) -> Result<u64, String> {
        if let Some(wrong) = world.wrong() {
            return Err(format!("{wrong} after{}", listed(&self.events)));
        }
        let state = world.state();
        if let Some(orders) = self.seen.get(&state) {
            return Ok(*orders);
        }
        let quiet = world.requests.is_empty() && world.answers.is_empty() && world.ended.is_empty();
        let next = world.events();
        let mut world = Some(world);
        if quiet && let Some(wrong) = world.take().and_then(World::finish) {
            let events = listed(&self.events);
            return Err(format!("{wrong} once all activations ended after{events}"));
        }
        let mut orders = u64::from(next.is_empty());
        for event in next {
            let mut following = world.take().unwrap_or_else(|| self.world());
            following.step(event);
            self.events.push(event);
            orders += self.explore(following)?;
            self.events.pop();
        }
        self.seen.insert(state, orders);
        Ok(orders)
    }
}

#[rstest]
#[case::serving(Budget { asks: 3, timeouts: 2, losses: 1, claims: 1, ..Budget::default() })]
#[case::retiring(Budget { asks: 3, timeouts: 1, closes: 2, claims: 1, refusals: 1, ..Budget::default() })]
#[case::fenced(Budget { asks: 3, timeouts: 1, fences: 2, claims: 1, ..Budget::default() })]
#[case::fenced_while_starting(Budget { asks: 3, closes: 1, claims: 1, refusals: 1, meanwhiles: 1, ..Budget::default() })]
#[case::draining(Budget { asks: 4, timeouts: 1, losses: 1, drains: 1, claims: 1, ..Budget::default() })]
#[case::releases_dropped(Budget { asks: 3, drops: 2, closes: 1, claims: 1, ..Budget::default() })]
#[case::releases_dropped_and_draining(Budget { asks: 4, drops: 2, drains: 1, losses: 1, timeouts: 1, claims: 1, ..Budget::default() })]
#[case::releases_dropped_and_fenced(Budget { asks: 3, drops: 1, drains: 1, fences: 1, ..Budget::default() })]
#[case::fenced_and_draining(Budget { asks: 3, timeouts: 1, fences: 1, drains: 1, claims: 1, ..Budget::default() })]
#[case::fenced_and_draining_unanswered(Budget { asks: 3, losses: 1, fences: 1, drains: 1, claims: 1, ..Budget::default() })]
#[case::drained_twice(Budget { asks: 3, fences: 1, drains: 2, ..Budget::default() })]
#[case::sent_on(Budget { asks: 2, arrivals: 2, draws: 2, timeouts: 1, claims: 1, ..Budget::default() })]
#[case::sent_on_unanswered(Budget { asks: 1, arrivals: 2, draws: 1, losses: 1, closes: 1, claims: 1, ..Budget::default() })]
#[case::sent_on_and_fenced(Budget { asks: 2, arrivals: 1, draws: 1, fences: 1, claims: 1, ..Budget::default() })]
#[case::waking(Budget { outcomes: 3, drains: 1, claims: 1, ..Budget::default() })]
#[case::waking_beside_messages(Budget { asks: 2, outcomes: 2, drains: 1, ..Budget::default() })]
#[case::waking_unanswered(Budget { outcomes: 2, timeouts: 1, losses: 1, drains: 1, claims: 1, ..Budget::default() })]
#[case::waking_as_releases_are_dropped(Budget { asks: 1, outcomes: 2, drops: 1, drains: 1, ..Budget::default() })]
#[case::waking_and_fenced(Budget { outcomes: 3, fences: 1, drains: 1, claims: 1, ..Budget::default() })]
#[case::waking_past_the_window(Budget { asks: 1, outcomes: 2, windows: 1, drains: 1, claims: 1, ..Budget::default() })]
#[case::waking_in_two_drains(Budget { asks: 1, outcomes: 2, windows: 1, drains: 2, ..Budget::default() })]
#[case::sent_on_and_draining(Budget { asks: 1, arrivals: 2, draws: 1, drains: 1, claims: 1, ..Budget::default() })]
#[case::by_name(Budget { asks: 1, names: 2, losses: 1, claims: 1, ..Budget::default() })]
#[case::by_name_retiring(Budget { asks: 1, names: 2, closes: 2, drops: 1, refusals: 1, ..Budget::default() })]
#[case::by_name_to_a_silo_that_hangs(Budget { asks: 1, names: 2, claims: 1, hangs: 1, ..Budget::default() })]
#[case::by_name_unanswered(Budget { asks: 2, names: 1, timeouts: 2, losses: 1, ..Budget::default() })]
#[case::by_name_and_fenced(Budget { asks: 1, names: 2, timeouts: 1, fences: 1, closes: 1, ..Budget::default() })]
#[case::by_name_and_fenced_while_starting(Budget { asks: 1, names: 2, closes: 1, refusals: 1, meanwhiles: 1, ..Budget::default() })]
#[case::by_name_and_draining(Budget { asks: 1, names: 2, drains: 1, claims: 1, ..Budget::default() })]
#[case::by_name_and_waking(Budget { names: 1, outcomes: 2, drains: 1, claims: 1, ..Budget::default() })]
#[case::by_name_and_sent_on(Budget { asks: 1, names: 2, arrivals: 1, draws: 1, claims: 1, ..Budget::default() })]
#[case::by_name_sent_on_and_draining(Budget { names: 1, arrivals: 1, draws: 1, drains: 1, claims: 1, ..Budget::default() })]
fn every_order_keeps_one_claim_for_one_activation(
    #[case] budget: Budget,
    #[values(true, false)] prefer_own_silo: bool,
) {
    let mut explorer = Explorer::new(prefer_own_silo, budget);
    let world = explorer.world();
    match explorer.explore(world) {
        Ok(orders) => {
            let states = explorer.seen.len();
            std::eprintln!("{orders} orders through {states} states");
        }
        Err(wrong) => panic!("{wrong}"),
    }
}

/// Take `events` one by one, checking after each.
fn take(prefer_own_silo: bool, budget: Budget, events: &[Event]) -> World {
    let mut world = World::new(&node(), prefer_own_silo, budget);
    for event in events {
        world.step(*event);
        assert_eq!(world.wrong(), None, "after {event:?}");
    }
    world
}

/// A draining silo stops waiting for a claim, hands the grain over, and only
/// then the claim lands and is answered: nothing waits for it, so it is given
/// back.
#[test]
fn claims_that_land_after_a_hand_over_are_given_back() {
    let budget = Budget {
        asks: 2,
        timeouts: 1,
        drains: 1,
        ..Budget::default()
    };
    let claim = ClaimNumber(1);
    let (lookup, next) = (Question::Lookup(2), Question::Handed(3));
    let events = [
        Event::Asks { crosses: false },
        Event::TimesOut,
        Event::Drain,
        Event::Asks { crosses: false },
        Event::Serves(Request::Lookup(lookup)),
        Event::Answers(lookup),
        Event::Serves(Request::Release(claim, Some(next))),
        Event::Serves(Request::Claim(claim)),
        Event::Answers(Question::Claim(claim)),
    ];
    let world = take(true, budget, &events);
    assert!(world.requests.contains(&Request::Release(claim, None)));
    assert_eq!(world.finish(), None);
}

/// The last claim finds the grain on another silo, which lets go of it before
/// an earlier claim is served: that one is granted, and given back although
/// the last answer names another holder.
#[test]
fn claims_granted_after_a_later_one_was_refused_are_given_back() {
    let budget = Budget {
        asks: 2,
        timeouts: 1,
        claims: 1,
        ..Budget::default()
    };
    let (first, last) = (ClaimNumber(1), ClaimNumber(2));
    let events = [
        Event::OtherClaims,
        Event::Asks { crosses: false },
        Event::TimesOut,
        Event::Asks { crosses: false },
        Event::Serves(Request::Claim(last)),
        Event::OtherReleases,
        Event::Serves(Request::Claim(first)),
        Event::Answers(Question::Claim(first)),
        Event::Answers(Question::Claim(last)),
    ];
    let world = take(true, budget, &events);
    assert_eq!(world.requests, [Request::Release(last, None)]);
    assert_eq!(world.finish(), None);
}

/// A silo that lets the directory place its grains does so for a message
/// straight from a peer, which may only remember this silo. One that a peer
/// sent on has it claim the grain, for the message that waits as well.
#[test]
fn only_messages_sent_on_claim_a_grain_the_directory_is_to_place() {
    let mut world = World::new(&node(), false, Budget::default());
    let lookup = Request::Lookup(Question::Lookup(1));
    world.ask(true, Trust::Remembered, Some(OTHER));
    assert_eq!(world.requests, [lookup]);
    world.ask(true, Trust::Fresh, Some(OTHER));
    assert_eq!(world.requests, [lookup, Request::Claim(ClaimNumber(2))]);
    let (_, parked, ..) = world.waits();
    assert_eq!(parked, 2);
}

/// The spawner refuses an activation after a fence, its renewal and a later
/// fence: the one before it hears of the first, and the silo stays fenced as
/// the last says.
#[test]
fn activations_whose_successor_was_refused_hear_of_the_earliest_fence() {
    let budget = Budget {
        asks: 1,
        closes: 1,
        ..Budget::default()
    };
    let claim = ClaimNumber(1);
    let events = [
        Event::Asks { crosses: false },
        Event::Serves(Request::Claim(claim)),
        Event::Answers(Question::Claim(claim)),
        Event::Closes(1),
    ];
    let mut world = take(true, budget, &events);
    let (reply, _answer) = Wires::channel(Capacity::ONE);
    let resolve = Resolve {
        key: GRAIN,
        reply,
        trust: Trust::Remembered,
        crosses: false,
        foreign: None,
        from: None,
        need: Need::Needed,
    };
    let Plan::Start(seed, active, _) = world.activator.decide(&world.silo, resolve) else {
        panic!("no activation follows the one that closed");
    };
    let (early, late) = (NOW, NOW * 2);
    for standing in [
        Standing::Fenced(early),
        Standing::Renewed,
        Standing::Fenced(late),
    ] {
        world.activator.stand(&world.silo, standing);
    }
    let unclaimed = world
        .activator
        .unstarted(&world.silo, seed, active.claim, Some(early));
    assert!(unclaimed.is_none());
    let fence = world.running[0].fence.as_mut();
    assert_eq!(fence.and_then(Wires::try_recv), Some(early));
    assert_eq!(world.activator.lapse, Some(late));
}

/// Grains in doubt take up room among the locations remembered: a location
/// makes way for them, and they for one another and for a location.
#[test]
fn doubts_count_among_the_locations() {
    let silo = node();
    let mut activator = hired();
    activator.locating.locations = Capacity::Bounded(NonZeroUsize::MIN.saturating_add(1));
    activator.find_by_name();
    let remembered = |activator: &Activator<ModelApi, Node, (), u32>| {
        let doubted = activator.named.as_ref().map_or(0, |named| named.doubted());
        (activator.slots.remembered(), doubted)
    };
    for key in 1..=2 {
        activator.remember(key, Whereabouts::One(OTHER), NOW);
    }
    for (key, left) in [(3, (1, 1)), (4, (0, 2)), (5, (0, 2)), (5, (0, 2))] {
        activator.lose_track(&silo, key);
        assert_eq!(remembered(&activator), left, "after {key}");
    }
    activator.remember(5, Whereabouts::One(OTHER), NOW);
    assert_eq!(remembered(&activator), (1, 1));
}

/// The activator of a stateless grain of `silo`.
fn hired() -> Activator<ModelApi, Node, (), u32> {
    let (_, standings) = Wires::channel(Capacity::ONE);
    let (asker, _) = Wires::channel(Capacity::ONE);
    let (starting, _) = Wires::channel(Capacity::ONE);
    let locating = Locating {
        locations: Capacity::Unbounded,
        ttl: None,
        prefer_own_silo: false,
        by_name: false,
    };
    Activator::new(
        |_, _, _, _| (),
        |_, _| true,
        Mode::PerRequest,
        Capacity::ONE,
        locating,
        (standings, asker, Some(starting)),
    )
}

/// What a message for the grain does, and where its sender hears of it: one
/// that a peer sent and that can wait until `foreign`, when given.
fn sent(
    activator: &mut Activator<ModelApi, Node, (), u32>,
    silo: &SiloHandle<Node>,
    foreign: Option<Duration>,
) -> (Plan<ModelApi, Node, u32>, Resolution<ModelApi, Node, u32>) {
    let (reply, answer) = Wires::channel(Capacity::ONE);
    let resolve = Resolve {
        key: GRAIN,
        reply,
        trust: Trust::Remembered,
        crosses: true,
        foreign,
        from: None,
        need: Need::Needed,
    };
    (activator.decide(silo, resolve), answer)
}

/// A message of a peer for a stateless grain starts an activation at once, as
/// one of the silo itself does, until the silo drains. From then on only the
/// silo's own does.
#[test]
fn peers_are_sent_on_only_once_the_silo_drains() {
    let silo = node();
    let mut activator = hired();
    for foreign in [None, Some(NOW * 2)] {
        let (plan, _answer) = sent(&mut activator, &silo, foreign);
        assert!(matches!(plan, Plan::Start(..)), "{foreign:?}");
    }
    activator.stand(&silo, Standing::Leaving);
    let (plan, _answer) = sent(&mut activator, &silo, Some(NOW * 2));
    let Plan::Seek(_, question, ..) = plan else {
        panic!("the directory is not asked");
    };
    let settled = Settled {
        key: GRAIN,
        settlement: Settlement::Held(OTHER),
        question,
    };
    for settled in [None, Some(settled)] {
        let settles = settled.map(|settled| activator.decide(&silo, settled));
        assert!(matches!(settles, None | Some(Plan::Done)));
        let (plan, _answer) = sent(&mut activator, &silo, None);
        assert!(matches!(plan, Plan::Start(..)));
    }
}

/// On a silo that drains, the directory is asked again only for a message of
/// a peer that can wait less long than those before it, and the last answer
/// counts for them all: each of them gets an activation of its own.
#[test]
fn the_directory_has_half_the_time_of_the_message_that_waits_least() {
    let silo = node();
    let mut activator = hired();
    activator.stand(&silo, Standing::Leaving);
    let within = |wait: u32| Some(NOW + Duration::from_secs(1) * wait);
    let (plan, _first) = sent(&mut activator, &silo, within(10));
    let Plan::Seek(_, long, by, _) = plan else {
        panic!("the directory is not asked");
    };
    assert_eq!(Some(by), within(5));
    let (plan, _second) = sent(&mut activator, &silo, within(10));
    assert!(matches!(plan, Plan::Done));
    let (plan, _third) = sent(&mut activator, &silo, within(4));
    let Plan::Seek(_, short, by, _) = plan else {
        panic!("the directory is not asked again");
    };
    assert_eq!(Some(by), within(2));
    for (question, waiting) in [(long, 0), (short, 3)] {
        let settled = Settled {
            key: GRAIN,
            settlement: Settlement::Failed,
            question,
        };
        let plan = activator.decide(&silo, settled);
        let started = if let Plan::StartEach(_, replies) = plan {
            replies.len()
        } else {
            0
        };
        assert_eq!(started, waiting, "{question:?}");
    }
}

/// Once the time that the directory had is over, the messages that waited for
/// it get their activations at once, although a later message comes before the
/// news that the directory did not answer. Only that one asks again.
#[test]
fn messages_that_waited_for_the_directory_run_before_later_ones_ask_again() {
    let silo = node();
    let mut activator = hired();
    activator.stand(&silo, Standing::Leaving);
    let wait = Duration::from_secs(4);
    let (_, _first) = sent(&mut activator, &silo, Some(NOW + wait));
    let (_, _second) = sent(&mut activator, &silo, Some(NOW + wait));
    let Some(Slot::Pending { sought, .. }) = activator.slots.get_mut(&GRAIN) else {
        panic!("the directory is not asked");
    };
    assert_eq!(*sought, Some(NOW + wait / 2));
    // The clock of the model stands still.
    *sought = Some(NOW);
    let (plan, _third) = sent(&mut activator, &silo, Some(NOW + wait));
    let Plan::Seek(_, question, by, late) = plan else {
        panic!("the directory is not asked again");
    };
    assert_eq!((by, late.len()), (NOW + wait / 2, 2));
    let settled = Settled {
        key: GRAIN,
        settlement: Settlement::Failed,
        question,
    };
    let Plan::StartEach(_, replies) = activator.decide(&silo, settled) else {
        panic!("the message has no activation");
    };
    assert_eq!(replies.len(), 1);
}
