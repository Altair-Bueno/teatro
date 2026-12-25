//! The outcomes of calls on a silo without a network, while one drain of it
//! runs or two overlap, in every order of their steps: each outcome reaches an
//! activation of its grain, or the drains that did not end yet say that they
//! were cut short. A clean drain leaves no activation and no call behind, and
//! every drain is clean unless the time of one passed.
//!
//! The [`Activator`], its [`Backlog`], and how a drain [asks](Glance::woke)
//! for the activations that outcomes woke, are the real ones. The steps of
//! activations, of the tasks that carry outcomes, and of
//! [`Running::drain`](crate::Running::drain) are written out here.
//!
//! Left out: saves that a store refuses, whose activations are in
//! [`drains`](super::drains), and what outlasts a drain whose time passed.

use alloc::collections::VecDeque;
use core::pin::pin;

use hashbrown::HashSet;

use super::super::Overdue;
use super::*;
use crate::backlog::Backlog;
use crate::backlog::Glance;
use crate::backlog::look;
use crate::host::Asker;

type Answer = <Wires as Channels>::Receiver<Resolved<ModelApi, Node, u32>>;

/// Where a call, and then its outcome, is.
enum Call {
    /// Its callee's turn runs.
    Runs,
    /// The activator is still to say where the outcome goes.
    Asks,
    Told(Answer),
    /// In the mailbox of an activation.
    Queued,
    Heard,
    Lost,
}

struct Life {
    generation: u64,
    after: Option<Finished<Node>>,
    inbox: Inbox<ModelApi, Node, u32>,
    /// Until it ended.
    held: Option<(Done<Node>, Stop<Node>)>,
    /// The drains that wait for it.
    drains: Vec<Done<Node>>,
    closed: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Event {
    Begins(usize),
    /// The next step of a drain.
    Steps(usize),
    /// The time of a drain passes.
    Lapses(usize),
    /// The activator takes its next message.
    Turn,
    /// The callee's turn ends.
    Answers(usize),
    /// The task of an outcome queues it.
    Delivers(usize),
    /// The activation hears that it is to retire.
    Stops(usize),
    /// The activation retires by itself.
    Idles(usize),
    /// The activation runs the turn on an outcome, which calls again or not.
    Hears(usize, bool),
    Ends(usize),
}

enum Mail {
    Drain(Drain<Node>),
    Overdue(Overdue<Node>),
    Resolve(usize),
    Retired(u64),
}

enum Phase {
    Idle,
    /// The activators have the activations retire.
    Retires(Finished<Node>),
    /// They gave up waiting for the activations.
    Overdue(Finished<Node>),
    /// The calls that pinned grains still ran end.
    Waits(Vec<usize>),
    /// The outcomes that tasks carried by then arrive.
    Carries(Vec<usize>),
    /// The drain asks whether an outcome woke an activation.
    Asks,
    /// It looks at the pinned grains and the spawner, and then at the
    /// activator.
    Looks,
    LooksAgain,
    Over,
}

/// The time of a drain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Time {
    /// It begins once the first round is over.
    Unbounded,
    /// It may pass at any time.
    Bounded,
    Passed,
    /// It had passed as the round began, which is the last one.
    LastRound,
}

impl Time {
    fn passed(self) -> bool {
        matches!(self, Self::Passed | Self::LastRound)
    }
}

struct Draining {
    time: Time,
    phase: Phase,
    first: Option<Glance<Node>>,
    /// How many activations had been woken when it last asked.
    seen: usize,
    /// How many outcomes had been lost as it began.
    lost: usize,
    rounds: usize,
    cut_short: bool,
}

struct World {
    silo: &'static Node,
    activator: Activator<ModelApi, Node, (), u32>,
    backlog: Backlog<ModelApi, Node, u32>,
    asker: Asker<Node>,
    _fences: StandingSender<Node>,
    mail: VecDeque<Mail>,
    lives: Vec<Life>,
    calls: Vec<Call>,
    /// How many calls the turns on outcomes may still make, and how many
    /// activations may retire by themselves.
    more: usize,
    idles: usize,
    woken: usize,
    drains: Vec<Draining>,
    wrong: Option<&'static str>,
}

fn over(finished: &mut Finished<Node>) -> bool {
    let cx = &mut Context::from_waker(Waker::noop());
    matches!(Wires::poll_recv(finished, cx), Poll::Ready(None))
}

impl World {
    /// `calls` whose callees run, of a grain with an activation.
    fn new(
        silo: &'static Node,
        (calls, more, idles): (usize, usize, usize),
        times: &[Time],
    ) -> Self {
        let (fences, standings) = Wires::channel(Capacity::Unbounded);
        let (asker, questions) = Wires::channel(Capacity::Unbounded);
        let (own, heard) = Wires::channel(Capacity::Unbounded);
        let (_, inbox) = Wires::channel(Capacity::ONE);
        let locating = Locating {
            locations: Capacity::Unbounded,
            ttl: None,
            prefer_own_silo: true,
        };
        let activator = Activator::new(
            |_, _, _, _| (),
            |_, _| true,
            Mode::PerKey,
            Capacity::from_const(8),
            locating,
            (standings, asker.clone(), Some(own)),
        );
        let drains = times.iter().map(|time| Draining {
            time: *time,
            phase: Phase::Idle,
            first: None,
            seen: 0,
            lost: 0,
            rounds: 0,
            cut_short: false,
        });
        let mut world = Self {
            silo,
            activator,
            backlog: Backlog::new(inbox, questions, Capacity::ONE).hearing(Some(heard)),
            asker,
            _fences: fences,
            mail: VecDeque::new(),
            lives: Vec::new(),
            calls: (0..calls).map(|_| Call::Runs).collect(),
            more,
            idles,
            woken: 0,
            drains: drains.collect(),
            wrong: None,
        };
        let _caller = world.resolve(Need::Needed);
        world.woken = 0;
        world
    }

    /// Ask the activator where a message goes, and start what it starts.
    fn resolve(&mut self, need: Need) -> Answer {
        let (reply, answer) = Wires::channel(Capacity::ONE);
        let resolve = Resolve {
            key: GRAIN,
            reply,
            fresh: false,
            crosses: false,
            foreign: None,
            from: None,
            need,
        };
        match self.activator.decide(self.silo, resolve) {
            Plan::Start(seed, active, replies) => {
                let Seed { inbox, lineage, .. } = seed;
                self.lives.push(Life {
                    generation: lineage.generation,
                    after: lineage.after,
                    inbox,
                    held: Some((lineage.done, lineage.stop)),
                    drains: Vec::new(),
                    closed: false,
                });
                self.woken += 1;
                self.activator
                    .started(self.silo, GRAIN, active, &replies, None);
            }
            Plan::Done => {}
            Plan::StartEach(..)
            | Plan::Claim(..)
            | Plan::Locate(..)
            | Plan::Seek(..)
            | Plan::Release(..)
            | Plan::Hand(..) => self.wrong = Some("the activator asked a directory"),
        }
        answer
    }

    fn hear(&mut self) {
        self.backlog.hear(&mut Context::from_waker(Waker::noop()));
    }

    /// Run `asking`, which asks the activator, while that hears it.
    fn asking<T>(&mut self, asking: impl Future<Output = T>) -> T {
        let mut asking = pin!(asking);
        loop {
            let cx = &mut Context::from_waker(Waker::noop());
            if let Poll::Ready(told) = asking.as_mut().poll(cx) {
                return told;
            }
            self.hear();
        }
    }

    fn turn(&mut self) {
        let Some(mail) = self.mail.pop_front() else {
            return;
        };
        let plan = match mail {
            Mail::Drain(drain) => self.activator.decide(self.silo, drain),
            Mail::Overdue(overdue) => self.activator.decide(self.silo, overdue),
            Mail::Resolve(call) => {
                self.calls[call] = Call::Told(self.resolve(Need::Outcome));
                Plan::Done
            }
            Mail::Retired(generation) => {
                let (offer, _) = Wires::channel(Capacity::ONE);
                let retired = Retired {
                    key: GRAIN,
                    generation,
                    offer,
                };
                self.activator.decide(self.silo, retired)
            }
        };
        if !matches!(plan, Plan::Done) {
            self.wrong = Some("the activator had more to do");
        }
        self.activator.settle_drain();
    }

    fn deliver(&mut self, call: usize) {
        let Call::Told(answer) = &mut self.calls[call] else {
            return;
        };
        self.calls[call] = match Wires::try_recv(answer) {
            Some(Resolved::OnSilo(mailbox, _)) => {
                let id = u32::try_from(call).unwrap_or(u32::MAX);
                let envelope = Envelope::new(GRAIN, id, Sink::ignore(), None);
                if Wires::try_send(&mailbox, envelope).is_ok() {
                    Call::Queued
                } else {
                    self.mail.push_back(Mail::Resolve(call));
                    Call::Asks
                }
            }
            Some(_) | None => Call::Lost,
        };
    }

    /// Have the activations retire, for a drain.
    fn retire(&mut self, at: usize) {
        let (done, finished) = Wires::channel(Capacity::ONE);
        self.mail
            .push_back(Mail::Drain(Drain { done, until: None }));
        self.drains[at].phase = Phase::Retires(finished);
    }

    /// The calls that `under_way` says are.
    fn those(&self, under_way: impl Fn(&Call) -> bool) -> Vec<usize> {
        let calls = self.calls.iter().enumerate();
        calls
            .filter(|(_, call)| under_way(call))
            .map(|(at, _)| at)
            .collect()
    }

    fn lost(&self) -> usize {
        self.those(|call| matches!(call, Call::Lost)).len()
    }

    /// Whether the next step of a drain may come.
    fn may_step(&mut self, at: usize) -> bool {
        let drain = &mut self.drains[at];
        match &mut drain.phase {
            Phase::Idle | Phase::Over => false,
            Phase::Retires(finished) => over(finished) || drain.time.passed(),
            Phase::Overdue(finished) => over(finished),
            Phase::Waits(calls) => {
                let runs = |call: &usize| matches!(self.calls[*call], Call::Runs);
                drain.time.passed() || !calls.iter().any(runs)
            }
            Phase::Carries(calls) => {
                let under_way =
                    |call: &usize| matches!(self.calls[*call], Call::Asks | Call::Told(_));
                drain.time.passed() || !calls.iter().any(under_way)
            }
            Phase::Asks | Phase::Looks | Phase::LooksAgain => true,
        }
    }

    fn drain(&mut self, at: usize) {
        let phase = core::mem::replace(&mut self.drains[at].phase, Phase::Over);
        self.drains[at].phase = match phase {
            Phase::Idle | Phase::Over => phase,
            Phase::Retires(mut finished) => {
                if over(&mut finished) {
                    self.retired(at)
                } else {
                    self.drains[at].cut_short = true;
                    let (done, finished) = Wires::channel(Capacity::ONE);
                    let until = NOW;
                    self.mail.push_back(Mail::Overdue(Overdue { done, until }));
                    Phase::Overdue(finished)
                }
            }
            Phase::Overdue(_) => self.retired(at),
            Phase::Waits(calls) => {
                let runs = |call: &usize| matches!(self.calls[*call], Call::Runs);
                self.drains[at].cut_short |= calls.iter().any(runs);
                Phase::Carries(self.those(|call| matches!(call, Call::Asks | Call::Told(_))))
            }
            Phase::Carries(calls) => {
                let under_way =
                    |call: &usize| matches!(self.calls[*call], Call::Asks | Call::Told(_));
                self.drains[at].cut_short |= calls.iter().any(under_way);
                self.drains[at].rounds += 1;
                Phase::Asks
            }
            Phase::Asks => {
                let Some(mut first) = self.drains[at].first.take() else {
                    unreachable!("a drain asks first");
                };
                let (silo, asker) = (self.silo, self.asker.clone());
                let woke = self.asking(async {
                    let woke = first.woke(silo, &asker).await;
                    (woke, first)
                });
                self.drains[at].first = Some(woke.1);
                self.drains[at].seen = self.woken;
                if woke.0 {
                    if self.drains[at].time.passed() {
                        self.drains[at].time = Time::LastRound;
                    }
                    return self.retire(at);
                }
                Phase::Looks
            }
            Phase::Looks => {
                let left = |call: &Call| matches!(call, Call::Runs | Call::Asks | Call::Told(_));
                let unclean = !self.those(left).is_empty() || self.lost() > self.drains[at].lost;
                self.drains[at].cut_short |= unclean;
                Phase::LooksAgain
            }
            Phase::LooksAgain => {
                let first = self.drains[at].first.take();
                let (silo, asker) = (self.silo, self.asker.clone());
                let drained = self.asking(look(silo, asker, first, NOW));
                self.drains[at].cut_short |= !drained.is_clean();
                self.check(at);
                Phase::Over
            }
        };
    }

    fn retired(&mut self, at: usize) -> Phase {
        if self.drains[at].time == Time::LastRound {
            self.drains[at].cut_short = true;
            return Phase::Looks;
        }
        Phase::Waits(self.those(|call| matches!(call, Call::Runs)))
    }

    /// Whether a drain that returns says the truth.
    fn check(&mut self, at: usize) {
        let heard = |call: &Call| matches!(call, Call::Heard);
        if self.drains[at].cut_short {
            if !self.drains.iter().any(|drain| drain.time.passed()) {
                self.wrong = Some("a drain was cut short although no time passed");
            }
        } else if self.those(heard).len() + self.drains[at].lost != self.calls.len() {
            self.wrong = Some("a clean drain left an outcome behind");
        } else if self.lives.iter().any(|life| life.held.is_some()) {
            self.wrong = Some("a clean drain left an activation behind");
        }
    }

    fn step(&mut self, event: Event) {
        match event {
            Event::Begins(at) => {
                let (silo, asker) = (self.silo, self.asker.clone());
                let first = self.asking(async { Glance::at(silo, &asker).await });
                self.drains[at].first = Some(first);
                self.drains[at].seen = self.woken;
                self.drains[at].lost = self.lost();
                self.retire(at);
            }
            Event::Steps(at) => self.drain(at),
            Event::Lapses(at) => self.drains[at].time = Time::Passed,
            Event::Turn => self.turn(),
            Event::Answers(call) => {
                self.calls[call] = Call::Asks;
                self.mail.push_back(Mail::Resolve(call));
            }
            Event::Delivers(call) => self.deliver(call),
            Event::Stops(at) => {
                let life = &mut self.lives[at];
                if let Some((_, stop)) = &mut life.held {
                    life.drains.extend(Wires::try_recv(stop));
                }
                life.closed = true;
                Wires::close(&mut life.inbox);
            }
            Event::Idles(at) => {
                self.idles -= 1;
                self.lives[at].closed = true;
                Wires::close(&mut self.lives[at].inbox);
            }
            Event::Hears(at, calls) => {
                let Some(outcome) = Wires::try_recv(&mut self.lives[at].inbox) else {
                    return;
                };
                let heard = usize::try_from(outcome.request).unwrap_or(usize::MAX);
                self.calls[heard] = Call::Heard;
                if calls {
                    self.more -= 1;
                    self.calls.push(Call::Runs);
                }
            }
            Event::Ends(at) => {
                let life = &mut self.lives[at];
                life.held = None;
                life.drains.clear();
                self.mail.push_back(Mail::Retired(life.generation));
            }
        }
        self.hear();
    }

    /// Whether the activation loaded its grain and did not end yet.
    fn runs(&mut self, at: usize) -> bool {
        let life = &mut self.lives[at];
        life.held.is_some() && life.after.as_mut().is_none_or(over)
    }

    fn events(&mut self) -> Vec<Event> {
        let mut events = Vec::new();
        if !self.mail.is_empty() {
            events.push(Event::Turn);
        }
        for (at, call) in self.calls.iter().enumerate() {
            match call {
                Call::Runs => events.push(Event::Answers(at)),
                Call::Told(_) => events.push(Event::Delivers(at)),
                Call::Asks | Call::Queued | Call::Heard | Call::Lost => {}
            }
        }
        for at in 0..self.lives.len() {
            if !self.runs(at) {
                continue;
            }
            let life = &self.lives[at];
            let asked = life.held.as_ref().is_some_and(|(_, stop)| !stop.is_empty());
            if !life.inbox.is_empty() {
                events.push(Event::Hears(at, false));
                if self.more > 0 {
                    events.push(Event::Hears(at, true));
                }
            }
            if life.closed {
                if life.inbox.is_empty() {
                    events.push(Event::Ends(at));
                }
            } else {
                if asked {
                    events.push(Event::Stops(at));
                }
                if self.idles > 0 {
                    events.push(Event::Idles(at));
                }
            }
        }
        for at in 0..self.drains.len() {
            if self.may_step(at) {
                events.push(Event::Steps(at));
            }
            let drain = &self.drains[at];
            match drain.phase {
                // Of two alike, the first begins first.
                Phase::Idle
                    if self.drains[..at].iter().any(|other| {
                        other.time == drain.time && matches!(other.phase, Phase::Idle)
                    }) => {}
                Phase::Idle => events.push(Event::Begins(at)),
                Phase::Over => {}
                Phase::Retires(_)
                | Phase::Overdue(_)
                | Phase::Waits(_)
                | Phase::Carries(_)
                | Phase::Asks
                | Phase::Looks
                | Phase::LooksAgain => match drain.time {
                    Time::Bounded => events.push(Event::Lapses(at)),
                    Time::Unbounded if drain.rounds > 0 => events.push(Event::Lapses(at)),
                    Time::Unbounded | Time::Passed | Time::LastRound => {}
                },
            }
        }
        events
    }

    /// What is wrong in this state, in which nothing more happens if `quiet`.
    fn wrong(&mut self, quiet: bool) -> Option<&'static str> {
        let running = (0..self.lives.len()).filter(|at| self.runs(*at)).count();
        if running > 1 {
            return Some("two activations of a grain run at once");
        }
        if quiet {
            if !self.drains.iter().all(|it| matches!(it.phase, Phase::Over)) {
                return Some("a drain does not end");
            }
            let settled = |call: &Call| matches!(call, Call::Heard | Call::Lost);
            if self.those(settled).len() < self.calls.len() {
                return Some("an outcome is neither heard nor lost");
            }
        }
        self.wrong
    }

    fn state(&mut self) -> String {
        let calls: Vec<_> = self.calls.iter().map(core::mem::discriminant).collect();
        let running: Vec<_> = (0..self.lives.len()).map(|at| self.runs(at)).collect();
        let lives: Vec<_> = self
            .lives
            .iter()
            .map(|life| {
                let asked = life.held.as_ref().map(|(_, stop)| stop.len());
                (asked, life.closed, life.inbox.len(), life.drains.len())
            })
            .collect();
        let mail: Vec<_> = self
            .mail
            .iter()
            .map(|mail| match mail {
                Mail::Drain(drain) => format!("drain {}", drain.done.is_closed()),
                Mail::Overdue(_) => String::from("overdue"),
                Mail::Resolve(call) => format!("resolve {call}"),
                Mail::Retired(generation) => format!("retired {generation}"),
            })
            .collect();
        let told: Vec<_> = self
            .calls
            .iter()
            .map(|call| match call {
                Call::Told(answer) => Some((answer.len(), answer.is_closed())),
                Call::Runs | Call::Asks | Call::Queued | Call::Heard | Call::Lost => None,
            })
            .collect();
        let lost = self.lost();
        let woken = self.woken;
        let drains: Vec<_> = self
            .drains
            .iter()
            .map(|drain| {
                let phase = match &drain.phase {
                    Phase::Waits(calls) => format!("waits {calls:?}"),
                    Phase::Carries(calls) => format!("carries {calls:?}"),
                    Phase::Idle
                    | Phase::Retires(_)
                    | Phase::Overdue(_)
                    | Phase::Asks
                    | Phase::Looks
                    | Phase::LooksAgain
                    | Phase::Over => format!("{:?}", core::mem::discriminant(&drain.phase)),
                };
                let rounds = drain.rounds > 0;
                let flags = (drain.time, drain.cut_short, rounds);
                (phase, woken - drain.seen, lost - drain.lost, flags)
            })
            .collect();
        let activator = &self.activator;
        let slot = activator.oldest();
        let waited: Vec<_> = activator
            .drains
            .iter()
            .map(|drain| (drain.asked, drain.done.is_closed()))
            .collect();
        format!(
            "{calls:?} {told:?} {running:?} {lives:?} {mail:?} {drains:?} {slot:?} {waited:?} {:?} {} {}",
            activator.stage, self.more, self.idles
        )
    }
}

/// Of each of the cases, every order of the events ends with every drain
/// over, and with a report that holds.
#[rstest]
#[case::a_call_and_two_drains((1, 0, 1), &[Time::Unbounded, Time::Bounded])]
#[case::two_calls((2, 0, 0), &[Time::Bounded])]
#[case::two_calls_in_a_chain((1, 1, 1), &[Time::Unbounded])]
#[case::two_calls_in_a_chain_and_two_drains((1, 1, 0), &[Time::Unbounded, Time::Unbounded])]
fn drains_hand_over_every_outcome_or_say_that_they_did_not(
    #[case] budget: (usize, usize, usize),
    #[case] times: &[Time],
) {
    let silo = alone();
    let mut seen = HashSet::new();
    let mut orders = VecDeque::from([Vec::new()]);
    while let Some(order) = orders.pop_front() {
        let mut world = World::new(silo, budget, times);
        for event in &order {
            world.step(*event);
        }
        let next = world.events();
        if let Some(wrong) = world.wrong(next.is_empty()) {
            panic!("{wrong} after{}", listed(&order));
        }
        if seen.insert(world.state()) {
            for event in next {
                let mut longer = order.clone();
                longer.push(event);
                orders.push_back(longer);
            }
        }
    }
}
