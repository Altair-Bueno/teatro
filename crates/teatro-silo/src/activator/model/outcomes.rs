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

use super::*;
use crate::backlog::Backlog;
use crate::backlog::Glance;
use crate::backlog::look;
use crate::handle::SiloHandle;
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
    /// The directory answers.
    Settled(Question, Settlement<u8>),
    Resolve(usize),
    Retired(u64),
}

enum Phase {
    Idle,
    /// The activators have the activations retire.
    Retires(Finished<Node>),
    /// They do so for the last time, no activation having been woken since the
    /// round before.
    Closes(Finished<Node>),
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

impl Phase {
    const fn name(&self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::Retires(_) => "retires",
            Self::Closes(_) => "closes",
            Self::Overdue(_) => "overdue",
            Self::Waits(_) => "waits",
            Self::Carries(_) => "carries",
            Self::Asks => "asks",
            Self::Looks => "looks",
            Self::LooksAgain => "looks again",
            Self::Over => "over",
        }
    }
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
    /// Whether it told the activators that the lease ends.
    closes: bool,
    cut_short: bool,
}

struct World {
    silo: SiloHandle<Node>,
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
    /// The claim of the grain that stands in the directory, if the silo has
    /// one.
    claim: Option<ClaimNumber>,
    /// Whether the activators heard that the lease is about to end, and whether
    /// it ended.
    closed: bool,
    left: bool,
    /// Whether an activation ran on past the window of a drain, so that the
    /// silo keeps its lease.
    outlasted: bool,
    drains: Vec<Draining>,
    wrong: Option<&'static str>,
}

fn over(finished: &mut Finished<Node>) -> bool {
    let cx = &mut Context::from_waker(Waker::noop());
    matches!(Wires::poll_recv(finished, cx), Poll::Ready(None))
}

/// As [`over`], where only a look is possible.
fn is_over(finished: &Finished<Node>) -> bool {
    finished.is_empty() && finished.is_closed()
}

impl World {
    /// `calls` whose callees run, of a grain with an activation.
    fn new(
        silo: &SiloHandle<Node>,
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
            by_name: false,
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
            closes: false,
            cut_short: false,
        });
        let mut world = Self {
            silo: silo.clone(),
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
            claim: None,
            closed: silo.network().is_none(),
            left: false,
            outlasted: false,
            drains: drains.collect(),
            wrong: None,
        };
        let _caller = world.resolve(Need::Needed);
        while !world.mail.is_empty() {
            world.turn();
        }
        world.woken = 0;
        world
    }

    /// Ask the activator where a message goes, and start what it starts.
    fn resolve(&mut self, need: Need) -> Answer {
        let (reply, answer) = Wires::channel(Capacity::ONE);
        let resolve = Resolve {
            key: GRAIN,
            reply,
            trust: Trust::Remembered,
            crosses: false,
            foreign: None,
            from: None,
            need,
        };
        let plan = self.activator.decide(&self.silo, resolve);
        self.act(plan);
        answer
    }

    /// Do what a turn of the activator does with its plan. The directory, if
    /// there is one, serves its requests in the order they are made.
    fn act(&mut self, plan: Plan<ModelApi, Node, u32>) {
        match plan {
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
                    .started(&self.silo, GRAIN, active, &replies, None);
            }
            Plan::Done => {}
            _ if self.silo.network().is_none() => {
                self.wrong = Some("the activator asked a directory");
            }
            Plan::Claim(_, claim) => {
                let settlement = if self.left {
                    Settlement::Failed
                } else {
                    self.claim = Some(claim);
                    Settlement::Claimed
                };
                let question = Question::Claim(claim);
                self.mail.push_back(Mail::Settled(question, settlement));
            }
            Plan::Locate(_, question) => self.locate(question),
            Plan::Release(_, claim) => self.release(claim),
            Plan::Hand(_, claim, question) => {
                self.release(claim);
                self.locate(question);
            }
            Plan::StartEach(..) | Plan::Seek(..) => unreachable!("the grain is not stateless"),
        }
    }

    fn release(&mut self, upto: ClaimNumber) {
        self.claim = self.claim.filter(|claim| *claim > upto);
    }

    /// Have the directory say that this silo, which drains, is the only one.
    fn locate(&mut self, question: Question) {
        let settlement = match self.claim {
            Some(_) => Settlement::Placed,
            None => Settlement::Draining,
        };
        self.mail.push_back(Mail::Settled(question, settlement));
    }

    fn hear(&mut self) {
        self.activator.turned_away.clear();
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
            Mail::Drain(drain) => {
                self.outlasted |= drain.until.is_some() && self.activator.oldest().is_some();
                self.activator.decide(&self.silo, drain)
            }
            Mail::Overdue(overdue) => {
                self.outlasted |= self.activator.oldest().is_some();
                self.activator.decide(&self.silo, overdue)
            }
            Mail::Resolve(call) => {
                self.calls[call] = Call::Told(self.resolve(Need::Outcome));
                Plan::Done
            }
            Mail::Settled(question, settlement) => {
                let settled = Settled {
                    key: GRAIN,
                    settlement,
                    question,
                };
                self.activator.decide(&self.silo, settled)
            }
            Mail::Retired(generation) => {
                let (offer, _) = Wires::channel(Capacity::ONE);
                let retired = Retired {
                    key: GRAIN,
                    generation,
                    offer,
                };
                self.activator.decide(&self.silo, retired)
            }
        };
        self.act(plan);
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
            Some(Resolved::Draining) => {
                self.mail.push_back(Mail::Resolve(call));
                Call::Asks
            }
            Some(_) | None => Call::Lost,
        };
    }

    /// Have the activations retire, for a drain, the activators hearing that
    /// the lease ends if it `closes`.
    fn retire(&mut self, at: usize, closes: bool) -> Finished<Node> {
        let (done, finished) = Wires::channel(Capacity::ONE);
        let until = (closes && self.drains[at].time.passed()).then_some(NOW);
        let last = closes;
        self.mail
            .push_back(Mail::Drain(Drain { done, until, last }));
        self.closed |= closes;
        self.drains[at].closes |= closes;
        finished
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
            Phase::Retires(finished) | Phase::Closes(finished) => {
                over(finished) || drain.time.passed()
            }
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
            Phase::Retires(finished) if is_over(&finished) => self.retired(at),
            Phase::Closes(finished) if is_over(&finished) => self.closed(at),
            Phase::Retires(_) | Phase::Closes(_) => {
                self.drains[at].cut_short = true;
                let (done, finished) = Wires::channel(Capacity::ONE);
                let until = NOW;
                self.mail.push_back(Mail::Overdue(Overdue { done, until }));
                Phase::Overdue(finished)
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
                let (silo, asker) = (self.silo.clone(), self.asker.clone());
                let woke = self.asking(async {
                    let woke = first.woke(&silo, &asker).await;
                    (woke, first)
                });
                self.drains[at].first = Some(woke.1);
                self.drains[at].seen = self.woken;
                let closed = self.silo.network().is_none() || self.drains[at].closes;
                if closed && !woke.0 {
                    self.leave();
                    self.drains[at].phase = Phase::Looks;
                    return;
                }
                let last = self.drains[at].time.passed();
                if last {
                    self.drains[at].time = Time::LastRound;
                }
                let finished = self.retire(at, !closed && (last || !woke.0));
                if woke.0 {
                    Phase::Retires(finished)
                } else {
                    Phase::Closes(finished)
                }
            }
            Phase::Looks => {
                let left = |call: &Call| matches!(call, Call::Runs | Call::Asks | Call::Told(_));
                let unclean = !self.those(left).is_empty() || self.lost() > self.drains[at].lost;
                self.drains[at].cut_short |= unclean;
                Phase::LooksAgain
            }
            Phase::LooksAgain => {
                let first = self.drains[at].first.take();
                let (silo, asker) = (self.silo.clone(), self.asker.clone());
                let drained = self.asking(look(&silo, asker, first, NOW));
                self.drains[at].cut_short |= !drained.is_clean();
                self.check(at);
                Phase::Over
            }
        };
    }

    fn retired(&mut self, at: usize) -> Phase {
        if self.drains[at].time == Time::LastRound {
            self.drains[at].cut_short = true;
            self.leave();
            return Phase::Looks;
        }
        Phase::Waits(self.those(|call| matches!(call, Call::Runs)))
    }

    /// The activators heard that no outcome wakes an activation any more, none
    /// having done so before.
    fn closed(&mut self, at: usize) -> Phase {
        if self.drains[at].time == Time::LastRound {
            let woke = self.woken > self.drains[at].seen;
            self.drains[at].cut_short |= woke;
            self.leave();
            return Phase::Looks;
        }
        Phase::Asks
    }

    /// End the lease, unless an activation outlasted a drain.
    fn leave(&mut self) {
        if self.silo.network().is_none() || self.outlasted {
            return;
        }
        if self.lives.iter().any(|life| life.held.is_some()) {
            self.wrong = Some("the lease ends under an activation");
        }
        self.left = true;
        self.claim = None;
    }

    /// Whether a drain that returns says the truth.
    fn check(&mut self, at: usize) {
        let heard = |call: &Call| matches!(call, Call::Heard);
        if self.drains[at].cut_short {
            let closed = |drain: &Draining| drain.closes;
            let others = self.drains.iter().filter(|drain| closed(drain)).count() > 1;
            if !others && !self.drains.iter().any(|drain| drain.time.passed()) {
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
                let (silo, asker) = (self.silo.clone(), self.asker.clone());
                let first = self.asking(async { Glance::at(&silo, &asker).await });
                self.drains[at].first = Some(first);
                self.drains[at].seen = self.woken;
                self.drains[at].lost = self.lost();
                self.drains[at].phase = Phase::Retires(self.retire(at, false));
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
                Call::Told(answer) if !answer.is_empty() || answer.is_closed() => {
                    events.push(Event::Delivers(at));
                }
                Call::Told(_) | Call::Asks | Call::Queued | Call::Heard | Call::Lost => {}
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
                | Phase::Closes(_)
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
        if self.left && self.claim.is_some() {
            return Some("the silo claimed a grain after its lease ended");
        }
        if quiet {
            if self.claim.is_some() {
                return Some("a claim stands in the end");
            }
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

    /// What the activator is still to hear, a call standing for its `place`.
    fn mail_state(&self, place: impl Fn(&usize) -> Option<usize>) -> Vec<String> {
        let activator = &self.activator;
        let past = |generation: u64| activator.generations - generation;
        let asked_in = |question: Question| {
            let claims = matches!(question, Question::Claim(_));
            let hands = matches!(question, Question::Handed(_));
            (claims, hands, activator.questions - question.number())
        };
        self.mail
            .iter()
            .map(|mail| match mail {
                Mail::Drain(drain) => {
                    let flags = (drain.last, drain.until.is_some());
                    format!("drain {} {flags:?}", drain.done.is_closed())
                }
                Mail::Overdue(_) => String::from("overdue"),
                Mail::Settled(question, settlement) => {
                    format!("{:?} {settlement:?}", asked_in(*question))
                }
                Mail::Resolve(call) => format!("resolve {:?}", place(call)),
                Mail::Retired(generation) => format!("retired {}", past(*generation)),
            })
            .collect()
    }

    /// Everything the rest of an order depends on. What was heard or lost and
    /// the activations that ended are left out, and numbers count back from the
    /// last one.
    fn state(&mut self) -> String {
        let open = self.those(|call| !matches!(call, Call::Heard | Call::Lost));
        let place = |call: &usize| open.binary_search(call).ok();
        let calls: Vec<_> = open
            .iter()
            .map(|call| match &self.calls[*call] {
                Call::Told(answer) => (2, answer.len(), answer.is_closed()),
                Call::Runs => (0, 0, false),
                Call::Asks => (1, 0, false),
                Call::Queued | Call::Heard | Call::Lost => (3, 0, false),
            })
            .collect();
        let activator = &self.activator;
        let past = |generation: u64| activator.generations - generation;
        let asked = |number: u64| activator.questions - number;
        let asked_in = |question: Question| {
            let claims = matches!(question, Question::Claim(_));
            let hands = matches!(question, Question::Handed(_));
            (claims, hands, asked(question.number()))
        };
        let lives: Vec<_> = self
            .lives
            .iter_mut()
            .filter(|life| life.held.is_some() || !life.inbox.is_empty())
            .map(|life| {
                let stops = life.held.as_ref().map(|(_, stop)| stop.len());
                let waits = life.after.as_mut().is_some_and(|after| !over(after));
                let flags = (life.closed, waits);
                let queued = (life.inbox.len(), life.drains.len());
                (past(life.generation), stops, flags, queued)
            })
            .collect();
        let mail = self.mail_state(place);
        let lost = self.lost();
        let woken = self.woken;
        let drains: Vec<_> = self
            .drains
            .iter()
            .map(|drain| {
                let waits = |calls: &[usize]| calls.iter().filter_map(place).collect::<Vec<_>>();
                let phase = match &drain.phase {
                    Phase::Idle | Phase::Over => return String::from(drain.phase.name()),
                    Phase::Waits(calls) | Phase::Carries(calls) => waits(calls),
                    Phase::Retires(_)
                    | Phase::Closes(_)
                    | Phase::Overdue(_)
                    | Phase::Asks
                    | Phase::Looks
                    | Phase::LooksAgain => Vec::new(),
                };
                let flags = (drain.cut_short, drain.rounds > 0, drain.closes);
                let since = (woken > drain.seen, lost > drain.lost);
                format!(
                    "{} {phase:?} {:?} {flags:?} {since:?}",
                    drain.phase.name(),
                    drain.time
                )
            })
            .collect();
        let waited: Vec<_> = activator
            .drains
            .iter()
            .map(|drain| (past(drain.asked), drain.done.is_closed()))
            .collect();
        let slot = activator.slots.get(&GRAIN).map(|slot| match slot {
            Slot::Pending {
                question,
                parked,
                claim,
                ..
            } => (Some(asked_in(*question)), parked.len(), *claim),
            Slot::Active(active) => (None, active.waiting.len(), active.claim),
            Slot::Elsewhere { .. } => (None, 0, None),
        });
        let slot = slot
            .map(|(question, parked, claim)| (question, parked, claim.map(|claim| asked(claim.0))));
        let claims = [self.claim, activator.claimed].map(|it| it.map(|claim| asked(claim.0)));
        let oldest = activator.oldest().map(past);
        let flags = (
            self.closed,
            self.left,
            self.outlasted,
            activator.closed,
            activator.stage,
        );
        let budget = (self.more, self.idles);
        format!(
            "{calls:?} {lives:?} {mail:?} {drains:?} {waited:?} {slot:?} {claims:?} {oldest:?} {flags:?} {budget:?}"
        )
    }
}

/// Of each of the cases, every order of the events ends with every drain
/// over, and with a report that holds.
#[rstest]
#[case::a_call_and_two_drains(alone(), (1, 0, 1), &[Time::Unbounded, Time::Bounded])]
#[case::two_calls(alone(), (2, 0, 0), &[Time::Bounded])]
#[case::two_calls_in_a_chain(alone(), (1, 1, 1), &[Time::Unbounded])]
#[case::two_calls_in_a_chain_and_two_drains(alone(), (1, 1, 0), &[Time::Unbounded, Time::Unbounded])]
#[case::on_a_last_silo(node(), (2, 0, 0), &[Time::Bounded])]
#[case::on_a_last_silo_in_a_chain(node(), (1, 1, 1), &[Time::Unbounded])]
#[case::on_a_last_silo_with_two_drains(node(), (1, 0, 0), &[Time::Unbounded, Time::Bounded])]
fn drains_hand_over_every_outcome_or_say_that_they_did_not(
    #[case] silo: SiloHandle<Node>,
    #[case] budget: (usize, usize, usize),
    #[case] times: &[Time],
) {
    let mut seen = HashSet::new();
    let mut first = World::new(&silo, budget, times);
    seen.insert(first.state());
    let mut orders = VecDeque::from([(Vec::new(), first)]);
    while let Some((order, mut world)) = orders.pop_front() {
        let next = world.events();
        if let Some(wrong) = world.wrong(next.is_empty()) {
            panic!("{wrong} after{}", listed(&order));
        }
        let mut world = Some(world);
        for event in next {
            let mut following = world.take().unwrap_or_else(|| {
                let mut again = World::new(&silo, budget, times);
                for event in &order {
                    again.step(*event);
                }
                again
            });
            following.step(event);
            if following.wrong.is_some() || seen.insert(following.state()) {
                let mut longer = order.clone();
                longer.push(event);
                orders.push_back((longer, following));
            }
        }
    }
    std::eprintln!("{} states", seen.len());
}
