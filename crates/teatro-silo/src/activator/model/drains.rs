//! Two drains that overlap and one activation that ends meanwhile, in every
//! order of their steps: what is lost between the beginning of a drain and
//! its last look is in the report of that drain, and nothing else is. An
//! [expendable](Sink::expendable) message given up is no loss. The directory
//! names another silo or a set of them, and a message goes back to the silo it
//! [came from](Traits::from) only when that is the whole set.
//!
//! The [`Activator`], its [`Backlog`] and what a drain [looks](look) at are
//! the real ones. The steps of the task of the activation, of a drain and of
//! the activator's turn are written out here, in the order in which `end`,
//! `hand_parked`, `drain` and `turn` take them.
//!
//! Left out:
//!
//! - channels without room, which put a step off until there is some, while
//!   others go on: whatever another may overtake is a step of its own here;
//! - an activation whose task is gone before it takes what was parked;
//! - a sender that got a mailbox and did not send yet;
//! - fences, which the model above has.

use alloc::boxed::Box;
use alloc::collections::VecDeque;
use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;
use core::mem::take;
use core::pin::pin;
use core::task::Context;
use core::task::Poll;
use core::task::Waker;
use core::time::Duration;

use hashbrown::HashSet;
use rstest::rstest;

use super::super::Handing;
use super::super::Overdue;
use super::*;
use crate::backlog::Backlog;
use crate::backlog::Glance;
use crate::backlog::look;
use crate::handle::SiloHandle;
use crate::host::Ask;
use crate::host::Asker;

/// How an activation ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum End {
    Clean,
    /// It lost the turns it deferred.
    Unsaved,
    /// It never ran a message of its queue.
    Leftovers,
    /// Both, as after a refused save.
    Refused,
    /// It never loaded, and gives its queue up.
    Unserved,
}

const ENDS: [End; 5] = [
    End::Clean,
    End::Unsaved,
    End::Leftovers,
    End::Refused,
    End::Unserved,
];

/// What an activation that ended still does, in this order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Step {
    TellUnsaved,
    TellHanding,
    LetGo,
    TellRetired,
    /// Hand the leftover on, or give it up.
    HandBack,
    /// Tell of the leftover given up, if it was, and let the drains go.
    Finish,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Event {
    /// A drain is called, and reads the clock.
    Begins(usize),
    /// A drain looks for the first time.
    Sees(usize),
    /// A drain tells the activator.
    Tells(usize),
    /// A drain's window passes.
    Passes(usize),
    /// The caller of a drain drops its future.
    Drops(usize),
    /// A drain that waits for nothing more looks, and returns.
    Looks(usize),
    /// A message for the grain asks where to go.
    Asks,
    /// The directory answers the activator that this one of [`NAMED`] holds or
    /// serves the grain.
    Answers(usize),
    /// The activator takes its next message.
    Turn,
    Ends(End),
    /// The activation that ended does its next step, which gives the
    /// leftover up or not.
    Goes {
        gives_up: bool,
    },
    /// It takes or hands on the next message parked for it, or gives up all
    /// that are left.
    Parked {
        gives_up: bool,
    },
}

/// What the activator's mailbox holds.
enum Mail {
    Drain(Drain<Node>),
    Overdue(Overdue<Node>),
    Handing(Handing<Node>),
    Retired(Retired<ModelApi, Node, u32>),
    /// The message of this number asks where to go.
    Resolve(u32),
    /// The directory answered this question with this one of [`NAMED`].
    Settled(Question, usize),
}

/// How far a drain is.
enum Phase {
    Idle,
    /// It read the clock.
    Called,
    /// It looked for the first time.
    Begun,
    Waiting(Finished<Node>),
    /// Its window passed.
    Late(Finished<Node>),
    Over,
}

struct Draining {
    window: Option<Duration>,
    began: Duration,
    first: Option<Glance<Node>>,
    /// How many activations had told that they lost turns as it was called.
    unsaved: usize,
    /// And as it looked for the first time.
    seen: usize,
    phase: Phase,
}

/// The messages parked for the activation, once it took them.
struct Handed {
    left: VecDeque<u32>,
    gave_up: Option<Duration>,
    _stop: Stop<Node>,
}

/// The activation.
struct Ran {
    generation: u64,
    /// What the drains wait for until it ends.
    held: Option<(Done<Node>, Stop<Node>)>,
    steps: VecDeque<Step>,
    leftover: Option<u32>,
    /// When it gave up a message it did not tell of yet.
    gave_up: Option<Duration>,
    /// Held while the leftover is handed on.
    handing: Option<Stop<Node>>,
    offered: Option<<Wires as Channels>::Receiver<Parked<ModelApi, Node, u32>>>,
    handed: Option<Handed>,
}

struct Overlap {
    silo: SiloHandle<Node>,
    now: Duration,
    activator: Activator<ModelApi, Node, (), u32>,
    backlog: Backlog<ModelApi, Node, u32>,
    asker: Asker<Node>,
    _fences: StandingSender<Node>,
    mail: VecDeque<Mail>,
    /// What the activator asked the directory.
    asked: VecDeque<Question>,
    /// The messages that wait to hear where to go.
    senders: Vec<(u32, Answer)>,
    ran: Ran,
    drains: [Draining; 2],
    /// Messages still to ask, and drains that may still be dropped.
    asks: u32,
    drops: u8,
    /// How many ask in all.
    asked_for: u32,
    messages: Traits,
    /// Which of [`NAMED`] the activator heard of last.
    named: Option<usize>,
    /// What became of each message, by its number.
    delivered: Vec<u32>,
    given_up: Vec<u32>,
    /// When a message was given up last that is a loss, and when the turns were
    /// lost.
    lost: Option<Duration>,
    turns: Option<Duration>,
    /// The latest loss the activator was told of, and of how many lost turns.
    told: Option<Duration>,
    unsaved: usize,
    /// When what was parked is given up, as the activation is told.
    cutoff: Option<Duration>,
    /// Whether the window of a drain passed.
    passed: bool,
    wrong: Option<&'static str>,
}

type Answer = <Wires as Channels>::Receiver<Resolved<ModelApi, Node, u32>>;

/// The message the activation never ran.
const LEFTOVER: u32 = 100;

const THIRD: u8 = 3;

/// The silos that the directory may name: the holder, or those that serve the
/// grain.
const NAMED: [&[u8]; 3] = [&[OTHER], &[THIRD], &[OTHER, THIRD]];

/// What tells the messages of a case apart.
#[derive(Clone, Copy)]
struct Traits {
    /// Those whose loss is none.
    expendable: &'static [u32],
    /// Those that cannot cross as requests, so that they wait for the
    /// activation to end.
    waiting: &'static [u32],
    /// The silos that the messages came from, by their number, if peers sent
    /// them.
    from: [Option<u8>; 2],
    /// How many of [`NAMED`] the directory may answer.
    answers: usize,
}

impl Traits {
    /// The silo that `message` came from, if a peer sent it.
    fn came_from(&self, message: u32) -> Option<u8> {
        let at = usize::try_from(message).ok()?;
        *self.from.get(at)?
    }
}

fn once<T>(future: impl Future<Output = T>) -> Poll<T> {
    pin!(future).poll(&mut Context::from_waker(Waker::noop()))
}

fn ended(finished: &mut Finished<Node>) -> bool {
    let cx = &mut Context::from_waker(Waker::noop());
    matches!(Wires::poll_recv(finished, cx), Poll::Ready(None))
}

impl Overlap {
    /// An activation that runs, and two drains to begin.
    fn new(
        silo: &SiloHandle<Node>,
        windows: [Option<Duration>; 2],
        (asks, drops): (u32, u8),
        messages: Traits,
    ) -> Self {
        let (fences, standings) = Wires::channel(Capacity::Unbounded);
        let (asker, questions) = Wires::channel(Capacity::Unbounded);
        let (_, inbox) = Wires::channel(Capacity::ONE);
        let locating = Locating {
            locations: Capacity::Unbounded,
            ttl: None,
            prefer_own_silo: true,
            by_name: false,
        };
        let mut activator = Activator::new(
            |_, _, _, _| (),
            |_, _| true,
            Mode::PerKey,
            Capacity::from_const(8),
            locating,
            (standings, asker.clone(), None),
        );
        let (reply, _answer) = Wires::channel(Capacity::ONE);
        let Plan::Claim(_, claim) = activator.decide(silo, resolve(reply, None, false, false))
        else {
            unreachable!("nothing is known of the grain");
        };
        let settled = Settled {
            key: GRAIN,
            settlement: Settlement::Claimed,
            question: Question::Claim(claim),
        };
        let Plan::Start(seed, active, replies) = activator.decide(silo, settled) else {
            unreachable!("the grain was claimed");
        };
        let lineage = seed.lineage;
        activator.started(silo, GRAIN, active, &replies, None);
        let ran = Ran {
            generation: lineage.generation,
            held: Some((lineage.done, lineage.stop)),
            steps: VecDeque::new(),
            leftover: None,
            gave_up: None,
            handing: None,
            offered: None,
            handed: None,
        };
        let drains = windows.map(|window| Draining {
            window,
            began: Duration::ZERO,
            first: None,
            unsaved: 0,
            seen: 0,
            phase: Phase::Idle,
        });
        Self {
            silo: silo.clone(),
            now: NOW,
            activator,
            backlog: Backlog::new(inbox, questions, Capacity::ONE),
            asker,
            _fences: fences,
            mail: VecDeque::new(),
            asked: VecDeque::new(),
            senders: Vec::new(),
            ran,
            drains,
            asks,
            drops,
            asked_for: asks,
            messages,
            named: None,
            delivered: Vec::new(),
            given_up: Vec::new(),
            lost: None,
            turns: None,
            told: None,
            unsaved: 0,
            cutoff: None,
            passed: false,
            wrong: None,
        }
    }

    fn hear(&mut self) {
        self.backlog.hear(&mut Context::from_waker(Waker::noop()));
    }

    /// Give a message up, and return when, if it is a loss to tell of.
    fn give_up(&mut self, message: u32) -> Option<Duration> {
        self.given_up.push(message);
        if self.messages.expendable.contains(&message) {
            return None;
        }
        self.lost = Some(self.now);
        self.lost
    }

    fn tell_gave_up(&mut self, at: Option<Duration>) {
        if let Some(at) = at {
            let _heard = Wires::try_send(&self.asker, Ask::GaveUp(at));
            self.told = self.told.max(Some(at));
        }
    }

    fn turn(&mut self) {
        let Some(mail) = self.mail.pop_front() else {
            return;
        };
        let plan = match mail {
            Mail::Drain(drain) => self.activator.decide(&self.silo, drain),
            Mail::Overdue(overdue) => self.activator.decide(&self.silo, overdue),
            Mail::Handing(handing) => self.activator.decide(&self.silo, handing),
            Mail::Retired(retired) => {
                self.cutoff = self.window();
                self.activator.decide(&self.silo, retired)
            }
            Mail::Resolve(message) => {
                let (reply, answer) = Wires::channel(Capacity::ONE);
                self.senders.push((message, answer));
                let expendable = self.messages.expendable.contains(&message);
                let crosses = !self.messages.waiting.contains(&message);
                let resolve = resolve(reply, self.messages.came_from(message), crosses, expendable);
                self.activator.decide(&self.silo, resolve)
            }
            Mail::Settled(question, named) => {
                self.named = Some(named);
                let settled = Settled {
                    key: GRAIN,
                    settlement: match NAMED[named] {
                        [holder] if *holder == OTHER => Settlement::Held(OTHER),
                        silos => Settlement::Among(silos.to_vec()),
                    },
                    question,
                };
                self.activator.decide(&self.silo, settled)
            }
        };
        if let Plan::Locate(_, question) | Plan::Hand(_, _, question) = plan {
            self.asked.push_back(question);
        }
        let told = !take(&mut self.activator.turned_away).is_empty();
        let mut dropped = self.answer();
        let mut gave_up = told.then_some(self.now);
        for mut inbox in take(&mut self.activator.abandoned) {
            while let Some(envelope) = Wires::try_recv(&mut inbox) {
                dropped = true;
                gave_up = self.give_up(envelope.request).or(gave_up);
            }
        }
        if (dropped || told) && (!self.passed || self.awaited()) {
            self.wrong = Some("the activator gave a message up while a drain waited for it");
        }
        self.tell_gave_up(gave_up);
        for (stopper, done) in take(&mut self.activator.asking) {
            let _ended = Wires::try_send(&stopper, done);
        }
        self.activator.settle_drain();
    }

    /// Have the messages that heard where to go do so, and tell whether one
    /// was given up, as the peer's that nobody else hears of.
    fn answer(&mut self) -> bool {
        let cx = &mut Context::from_waker(Waker::noop());
        let mut dropped = false;
        for (message, mut answer) in take(&mut self.senders) {
            match Wires::poll_recv(&mut answer, cx) {
                Poll::Pending => self.senders.push((message, answer)),
                Poll::Ready(Some(Resolved::OnSilo(parking, _))) => {
                    let sink = if self.messages.expendable.contains(&message) {
                        Sink::nobody()
                    } else {
                        Sink::ignore()
                    };
                    let envelope = Envelope::new(GRAIN, message, sink, None);
                    let _taken = Wires::try_send(&parking, envelope);
                }
                Poll::Ready(Some(Resolved::Remote(to))) => {
                    let silos = self.named.map_or(&[][..], |named| NAMED[named]);
                    let back = self.messages.came_from(message) == Some(to);
                    if !silos.contains(&to) || back && silos.len() > 1 {
                        self.wrong = Some("a message went to no silo named, or back for no reason");
                    }
                    self.delivered.push(message);
                }
                Poll::Ready(Some(_)) => self.delivered.push(message),
                Poll::Ready(None) => {
                    let _untold = self.give_up(message);
                    dropped = true;
                }
            }
        }
        dropped
    }

    /// Whether a drain whose window did not pass waits for the activator. One
    /// that waits only for what the activation hands on does not: it hears of
    /// what the window of another gives up here.
    fn awaited(&self) -> bool {
        let drains = &self.activator.drains;
        drains.iter().any(|drain| !drain.done.is_closed())
    }

    fn end(&mut self, end: End) {
        let (unsaved, leftovers) = match end {
            End::Clean => (false, false),
            End::Unsaved => (true, false),
            End::Leftovers => (false, true),
            End::Refused => (true, true),
            End::Unserved => {
                self.ran.gave_up = self.give_up(LEFTOVER);
                self.ran.steps.push_back(Step::Finish);
                (false, false)
            }
        };
        if unsaved {
            self.turns = Some(self.now);
            self.ran.steps.push_back(Step::TellUnsaved);
        }
        if leftovers {
            self.ran.leftover = Some(LEFTOVER);
            self.ran.steps.push_back(Step::TellHanding);
        }
        self.ran.steps.extend([Step::LetGo, Step::TellRetired]);
        if leftovers {
            self.ran.steps.extend([Step::HandBack, Step::Finish]);
        }
    }

    fn go(&mut self, gives_up: bool) {
        match self.ran.steps.pop_front() {
            Some(Step::TellUnsaved) => {
                let lost_by = self.turns.unwrap_or_default();
                let _heard = Wires::try_send(&self.asker, Ask::Unsaved(lost_by));
                self.unsaved += 1;
            }
            Some(Step::TellHanding) => {
                let (stopper, stop) = Wires::channel(Capacity::Unbounded);
                self.ran.handing = Some(stop);
                self.mail.push_back(Mail::Handing(Handing { stopper }));
            }
            Some(Step::LetGo) => self.ran.held = None,
            Some(Step::TellRetired) => {
                let (offer, offered) = Wires::channel(Capacity::ONE);
                self.ran.offered = Some(offered);
                self.mail.push_back(Mail::Retired(Retired {
                    key: GRAIN,
                    generation: self.ran.generation,
                    offer,
                }));
            }
            Some(Step::HandBack) => {
                if let Some(message) = self.ran.leftover.take() {
                    if gives_up {
                        self.ran.gave_up = self.give_up(message);
                    } else {
                        self.delivered.push(message);
                    }
                }
            }
            Some(Step::Finish) => {
                let at = self.ran.gave_up.take();
                self.tell_gave_up(at);
                self.ran.handing = None;
            }
            None => {}
        }
    }

    /// The end of the last window among the drains the activator heard of
    /// that still wait, `None` when one has none.
    fn window(&self) -> Option<Duration> {
        let queued = |window| {
            let same = |mail: &Mail| matches!(mail, Mail::Drain(drain) if drain.until == window);
            self.mail.iter().any(same)
        };
        self.drains
            .iter()
            .filter(|drain| matches!(drain.phase, Phase::Waiting(_)) && !queued(drain.window))
            .map(|drain| drain.window)
            .max_by_key(|window| (window.is_none(), *window))
            .flatten()
    }

    fn hand_parked(&mut self, gives_up: bool) {
        let Some(mut handed) = self.ran.handed.take() else {
            let offered = self.ran.offered.as_mut();
            let Some(parked) = offered.and_then(Wires::try_recv) else {
                return;
            };
            let Parked {
                mut inbox,
                stop,
                until,
                ..
            } = parked;
            if until != self.cutoff {
                self.wrong = Some("what was parked has the wrong end");
            }
            let left = core::iter::from_fn(|| Wires::try_recv(&mut inbox));
            self.ran.handed = Some(Handed {
                left: left.map(|envelope| envelope.request).collect(),
                gave_up: None,
                _stop: stop,
            });
            return;
        };
        if gives_up {
            for message in take(&mut handed.left) {
                handed.gave_up = self.give_up(message).or(handed.gave_up);
            }
        } else if let Some(message) = handed.left.pop_front() {
            self.delivered.push(message);
        } else {
            self.tell_gave_up(handed.gave_up);
            return;
        }
        self.ran.handed = Some(handed);
    }

    /// A drain looks for the last time, and its report is checked.
    fn look(&mut self, at: usize) {
        let late = matches!(self.drains[at].phase, Phase::Late(_));
        let began = self.drains[at].began;
        let first = self.drains[at].first.take();
        self.drains[at].phase = Phase::Over;
        let asker = self.asker.clone();
        let held = self.silo.clone();
        let mut looking = Box::pin(look(&held, asker, first, began));
        let drained = loop {
            if let Poll::Ready(drained) = once(looking.as_mut()) {
                break drained;
            }
            self.hear();
        };
        let within = |lost: Option<Duration>| lost.is_some_and(|lost| lost >= began);
        // A drain whose window passed is cut short whatever it sees, and may
        // return before the activation told what it lost.
        if late {
            return;
        }
        if drained.cut_short != within(self.lost) {
            self.wrong = Some(if drained.cut_short {
                "a drain told of a message given up before it began"
            } else {
                "a drain hid that a message was given up"
            });
        }
        let lost = usize::from(within(self.turns));
        // One that ended as the drain began may tell of its turns after.
        let most = self.unsaved - self.drains[at].unsaved;
        if !(lost..=most.max(lost)).contains(&drained.unsaved) {
            self.wrong = Some("a drain told of the wrong number of activations");
        }
        if self.holds() {
            self.wrong = Some("a drain returned while a message was held");
        }
    }

    fn step(&mut self, event: Event) {
        self.now += Duration::from_millis(1);
        match event {
            Event::Begins(at) => {
                let drain = &mut self.drains[at];
                drain.began = self.now;
                drain.unsaved = self.unsaved;
                drain.phase = Phase::Called;
            }
            Event::Sees(at) => {
                let Poll::Ready(first) = once(Glance::at(&self.silo, &self.asker)) else {
                    unreachable!("there is room to ask");
                };
                let drain = &mut self.drains[at];
                drain.first = Some(first);
                drain.seen = self.unsaved;
                drain.phase = Phase::Begun;
            }
            Event::Tells(at) => {
                let (done, finished) = Wires::channel(Capacity::ONE);
                let drain = &mut self.drains[at];
                drain.phase = Phase::Waiting(finished);
                let until = drain.window;
                self.mail.push_back(Mail::Drain(Drain {
                    done,
                    until,
                    last: false,
                }));
            }
            Event::Passes(at) => {
                self.passed = true;
                let (done, finished) = Wires::channel(Capacity::ONE);
                let drain = &mut self.drains[at];
                drain.phase = Phase::Late(finished);
                let until = drain.window.unwrap_or_default();
                self.mail.push_back(Mail::Overdue(Overdue { done, until }));
            }
            Event::Drops(at) => {
                self.drops -= 1;
                self.drains[at].phase = Phase::Over;
                self.drains[at].first = None;
            }
            Event::Looks(at) => self.look(at),
            Event::Asks => {
                self.asks -= 1;
                self.mail.push_back(Mail::Resolve(self.asks));
            }
            Event::Answers(named) => {
                let question = self.asked.pop_front();
                let settled = question.map(|question| Mail::Settled(question, named));
                self.mail.extend(settled);
            }
            Event::Turn => self.turn(),
            Event::Ends(end) => self.end(end),
            Event::Goes { gives_up } => self.go(gives_up),
            Event::Parked { gives_up } => self.hand_parked(gives_up),
        }
        self.hear();
    }

    /// Whether a message is held for the activation once it ended.
    fn holds(&self) -> bool {
        self.ran.leftover.is_some() || self.parked() > 0
    }

    /// How many messages are parked for the activation, wherever they are.
    fn parked(&self) -> usize {
        let slot = match self.activator.slots.get(&GRAIN) {
            Some(Slot::Active(active)) => active.parking.as_ref().map(|(_, inbox)| inbox.len()),
            Some(Slot::Pending { .. } | Slot::Elsewhere { .. }) | None => None,
        };
        let handed = self.ran.handed.as_ref().map(|handed| handed.left.len());
        slot.unwrap_or(0) + handed.unwrap_or(0) + self.offered()
    }

    /// Whether the activation was offered what was parked, and did not take
    /// it yet.
    fn offered(&self) -> usize {
        self.ran
            .offered
            .as_ref()
            .map_or(0, tokio::sync::mpsc::Receiver::len)
    }

    /// Where the messages came from that the activator keeps, in order.
    fn kept(&self) -> Vec<Option<u8>> {
        let kept = match self.activator.slots.get(&GRAIN) {
            Some(Slot::Active(active)) => &active.waiting[..],
            Some(Slot::Pending { parked, .. }) => &parked[..],
            Some(Slot::Elsewhere { .. }) | None => &[],
        };
        let mut from: Vec<_> = kept.iter().map(|asking| asking.from).collect();
        from.sort_unstable();
        from
    }

    /// Where those came from that have yet to hear where to go, in order.
    fn heard(&self) -> Vec<Option<u8>> {
        let waiting = self.senders.iter();
        let mut from: Vec<_> = waiting
            .map(|(message, _)| self.messages.came_from(*message))
            .collect();
        from.sort_unstable();
        from
    }

    /// What may happen next.
    fn events(&mut self) -> Vec<Event> {
        let mut events = Vec::new();
        let shortest = |drains: &[Draining; 2], at: usize| {
            let other = &drains[1 - at];
            let waits = matches!(other.phase, Phase::Waiting(_));
            !waits || other.window.is_none() || other.window >= drains[at].window
        };
        for at in [0, 1] {
            let first = shortest(&self.drains, at);
            let drain = &mut self.drains[at];
            let over = match &mut drain.phase {
                Phase::Idle => {
                    events.push(Event::Begins(at));
                    continue;
                }
                Phase::Called => {
                    events.push(Event::Sees(at));
                    continue;
                }
                Phase::Begun => {
                    events.push(Event::Tells(at));
                    continue;
                }
                Phase::Over => continue,
                Phase::Waiting(finished) => {
                    let over = ended(finished);
                    if !over && drain.window.is_some() && first {
                        events.push(Event::Passes(at));
                    }
                    over
                }
                Phase::Late(finished) => ended(finished),
            };
            if over {
                events.push(Event::Looks(at));
            }
            if self.drops > 0 {
                events.push(Event::Drops(at));
            }
        }
        let early =
            |drain: &Draining| matches!(drain.phase, Phase::Idle | Phase::Called | Phase::Begun);
        if self.asks > 0 && !self.drains.iter().all(early) {
            events.push(Event::Asks);
        }
        if !self.asked.is_empty() {
            events.extend((0..self.messages.answers).map(Event::Answers));
        }
        if !self.mail.is_empty() {
            events.push(Event::Turn);
        }
        if self.ran.steps.is_empty() && self.ran.held.is_some() {
            events.extend(ENDS.map(Event::Ends));
        }
        if let Some(step) = self.ran.steps.front() {
            events.push(Event::Goes { gives_up: false });
            if *step == Step::HandBack {
                events.push(Event::Goes { gives_up: true });
            }
        }
        if self.ran.handed.is_some() || self.offered() > 0 {
            events.push(Event::Parked { gives_up: false });
        }
        if self
            .ran
            .handed
            .as_ref()
            .is_some_and(|it| !it.left.is_empty())
        {
            events.push(Event::Parked { gives_up: true });
        }
        events
    }

    /// What is wrong now, or, when `quiet`, for ever.
    fn wrong(&mut self, quiet: bool) -> Option<&'static str> {
        if self.wrong.is_some() {
            return self.wrong;
        }
        if self.kept() != self.heard() {
            return Some("a sender is lost, or where its message came from");
        }
        let twice = |message| self.given_up.contains(message);
        if self.delivered.iter().any(twice) {
            return Some("a message was both delivered and given up");
        }
        let held = self.holds();
        let waits = |drain: &mut Draining| match &mut drain.phase {
            Phase::Waiting(finished) => !ended(finished),
            Phase::Idle | Phase::Called | Phase::Begun | Phase::Late(_) | Phase::Over => true,
        };
        if held && self.ran.held.is_none() && !self.drains.iter_mut().all(waits) {
            return Some("a drain may return while a message is held");
        }
        if !quiet {
            return None;
        }
        let settled = self.activator.slots.values().all(Slot::is_elsewhere);
        if held || !self.senders.is_empty() || !settled {
            return Some("a message or a slot waits for nothing");
        }
        let over = |drain: &Draining| matches!(drain.phase, Phase::Over);
        (!self.drains.iter().all(over)).then_some("a drain never returns")
    }

    /// Everything the rest of an order depends on: of the instants of the
    /// losses only whether they are in the span of a drain that runs.
    fn state(&mut self) -> String {
        let handed_at = self.ran.handed.as_ref().and_then(|handed| handed.gave_up);
        let drains = self.drains.each_mut().map(|drain| {
            let phase = match &mut drain.phase {
                Phase::Idle => 0,
                Phase::Called => 1,
                Phase::Begun => 2,
                Phase::Waiting(finished) => 3 + u8::from(ended(finished)),
                Phase::Late(finished) => 5 + u8::from(ended(finished)),
                Phase::Over => 7,
            };
            let runs = matches!(phase, 1..=4).then(|| {
                let within = |lost: Option<Duration>| lost >= Some(drain.began);
                let instants = [
                    self.lost,
                    self.turns,
                    self.told,
                    self.ran.gave_up,
                    handed_at,
                ];
                let told = [drain.unsaved, drain.seen].map(|before| self.unsaved - before);
                (instants.map(within), told)
            });
            (phase, runs)
        });
        let mail: Vec<_> = self.mail.iter().map(Mail::kind).collect();
        // They are parked in the order they asked in.
        let ended =
            |message: &u32| self.delivered.contains(message) || self.given_up.contains(message);
        let open: Vec<_> = (self.asks..self.asked_for)
            .filter(|it| !ended(it))
            .collect();
        let activator = &self.activator;
        let kept = (
            activator.stage,
            activator.oldest().is_some(),
            activator
                .drains
                .iter()
                .map(|drain| (!drain.done.is_closed(), drain.until))
                .collect::<Vec<_>>(),
            activator
                .handing
                .iter()
                .map(|(stop, until)| (!stop.is_closed(), *until))
                .collect::<Vec<_>>(),
        );
        let ran = &self.ran;
        let handed = ran.handed.as_ref().map(|handed| &handed.left);
        let task = (
            ran.held.is_some(),
            &ran.steps,
            ran.leftover,
            ran.handing.is_some(),
            handed,
            self.offered(),
            self.parked(),
            self.cutoff,
        );
        let slot = activator.slots.get(&GRAIN).map(|slot| match slot {
            Slot::Active(_) => 0,
            Slot::Pending { parked, .. } => 1 + parked.len(),
            Slot::Elsewhere { .. } => usize::MAX,
        });
        let left = (
            self.asks,
            self.drops,
            self.passed,
            self.senders
                .iter()
                .map(|(message, _)| *message)
                .collect::<Vec<_>>(),
            open,
            self.asked.len(),
            (slot, self.named),
        );
        format!("{drains:?}{mail:?}{kept:?}{task:?}{left:?}")
    }
}

impl Mail {
    const fn kind(&self) -> (usize, Option<Duration>) {
        match self {
            Self::Drain(drain) => (0, drain.until),
            Self::Overdue(overdue) => (1, Some(overdue.until)),
            Self::Handing(_) => (2, None),
            Self::Retired(_) => (3, None),
            Self::Resolve(_) => (4, None),
            Self::Settled(_, named) => (5 + *named, None),
        }
    }
}

/// A sender's question, with a message that came `from` a peer or was sent
/// here, and that may cross to another silo if it `crosses`.
fn resolve(
    reply: <Wires as Channels>::Sender<Resolved<ModelApi, Node, u32>>,
    from: Option<u8>,
    crosses: bool,
    expendable: bool,
) -> Resolve<ModelApi, Node, u32> {
    Resolve {
        key: GRAIN,
        reply,
        trust: Trust::Remembered,
        crosses,
        foreign: None,
        from,
        need: if expendable {
            Need::Expendable
        } else {
            Need::Needed
        },
    }
}

const EARLY: Duration = Duration::from_secs(7_200);
const LATE: Duration = Duration::from_secs(10_800);

#[rstest]
#[case::two_messages([None, None], (2, 0), &[])]
#[case::one_dropped([None, None], (1, 1), &[])]
#[case::one_with_a_window([Some(EARLY), None], (1, 0), &[])]
#[case::one_with_a_window_and_one_dropped([Some(EARLY), None], (1, 1), &[])]
#[case::windows_that_differ([Some(EARLY), Some(LATE)], (1, 0), &[])]
#[case::one_of_two_messages_expendable([None, None], (2, 0), &[1])]
#[case::the_message_expendable([Some(EARLY), None], (1, 0), &[0])]
#[case::the_leftover_expendable([Some(EARLY), None], (1, 0), &[LEFTOVER])]
#[case::all_expendable([Some(EARLY), Some(LATE)], (1, 0), &[0, LEFTOVER])]
#[case::all_expendable_and_one_dropped([Some(EARLY), None], (1, 1), &[0, LEFTOVER])]
fn overlapping_drains_tell_of_every_loss_in_their_span(
    #[case] windows: [Option<Duration>; 2],
    #[case] left: (u32, u8),
    #[case] expendable: &'static [u32],
) {
    let messages = Traits {
        expendable,
        waiting: &[],
        from: [None; 2],
        answers: 1,
    };
    explore(windows, left, messages);
}

/// Messages that cannot cross as requests wait for the activation to end, and
/// then for the directory together with those that came after it ended.
#[rstest]
#[case::that_both_wait([Some(OTHER), Some(THIRD)], &[0, 1])]
#[case::of_which_one_waits([Some(OTHER), Some(THIRD)], &[1])]
#[case::of_which_one_was_sent_here([None, Some(OTHER)], &[0, 1])]
fn messages_for_a_retiring_activation_do_not_go_back(
    #[case] from: [Option<u8>; 2],
    #[case] waiting: &'static [u32],
) {
    let messages = Traits {
        expendable: &[],
        waiting,
        from,
        answers: NAMED.len(),
    };
    explore([None; 2], (2, 0), messages);
}

/// Run every order of the events, checking after each.
fn explore(windows: [Option<Duration>; 2], left: (u32, u8), messages: Traits) {
    let silo = node();
    let mut seen = HashSet::new();
    let mut orders = alloc::vec![Vec::new()];
    while let Some(order) = orders.pop() {
        let mut world = Overlap::new(&silo, windows, left, messages);
        for event in &order {
            world.step(*event);
        }
        let next = world.events();
        if let Some(wrong) = world.wrong(next.is_empty()) {
            let lines: Vec<_> = order.iter().map(|it| format!("\n  {it:?}")).collect();
            panic!("{wrong} after{}", lines.concat());
        }
        if seen.insert(world.state()) {
            for event in next {
                let mut longer = order.clone();
                longer.push(event);
                orders.push(longer);
            }
        }
    }
}
