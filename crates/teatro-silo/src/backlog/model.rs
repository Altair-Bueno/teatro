//! The tasks that carry outcomes against the spawner, the executor and the
//! drains, in every order of a few events: how each outcome ends, and which of
//! them a drain waits for, holds after each.
//!
//! The [`Host`], the [`Backlog`] and the [`Underway`] are the real ones. The
//! turn of the spawner is written out here: it takes a task, offers it to the
//! executor, and takes no other until that has room or is gone.
//!
//! Left out:
//!
//! - a pinned grain that takes its outcome without a task, as the lane refuses
//!   it: that outcome counts as lost here;
//! - a channel of the drains without room;
//! - what wakes the spawner: it hears a drain, or that a task ended, at any
//!   time after it happened; [`wakes`] has that.

extern crate std;

use alloc::collections::VecDeque;
use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;
use core::mem::take;
use core::task::Context;
use core::task::Poll;
use core::task::Waker;

use hashbrown::HashMap;
use hashbrown::HashSet;
use rstest::rstest;
use teatro::Message;
use teatro::SiloOnly;
use teatro::system::Wanted;

use super::Backlog;
use super::Queue;
use super::Ticket;
use crate::activator::model::Node;
use crate::activator::model::node;
use crate::binding::Capacity;
use crate::binding::Channels;
use crate::host::Ask;
use crate::host::Asker;
use crate::host::ChannelsOf;
use crate::host::Envelope;
use crate::host::Finished;
use crate::host::Host;
use crate::host::Lanes;
use crate::host::Mailbox;
use crate::spawner::Underway;

mod wakes;

type Wires = ChannelsOf<Node>;

#[teatro::interface(
    name = "model.spawner",
    version = 1,
    key = (),
    placement = SiloOnly,
    lane,
)]
trait LaneApi {
    #[accepts]
    #[silo_only]
    fn run(_: Run);
}

/// A task: one that carries an outcome, or another.
struct Run {
    task: usize,
    underway: Option<Underway<Node>>,
    ends: <Wires as Channels>::Sender<usize>,
}

impl Message for Run {
    const NAME: &'static str = "model.spawner.run";
    type Reply = ();
}

impl Drop for Run {
    fn drop(&mut self) {
        let _model_gone = Wires::try_send(&self.ends, self.task);
    }
}

/// The ways to the spawner.
const MAILBOX: usize = 0;
const LANE: usize = 1;

#[derive(Debug, Clone, Copy)]
enum Event {
    /// A turn ends that led to an outcome.
    Outcome,
    /// A grain starts a task that carries none.
    Spawns,
    /// The spawner, whose turn is free, takes the next task.
    Takes,
    /// The executor has room for the task it is offered.
    Runs,
    /// The task at this place among those that run ends, its outcome taken or
    /// given up.
    Ends { at: usize, left: bool },
    /// A drain asks to hear of the tasks that carry outcomes.
    Drains,
    /// The spawner hears the drains, also while it offers a task.
    Hears,
    /// A drain looks at what is left.
    Looks,
    /// The executor is gone, and what it ran.
    Stops,
    /// The spawner is gone too.
    Goes,
}

/// How often each event that nothing else brings about may happen, and how
/// much there is room for.
#[derive(Debug, Clone, Copy, Default)]
struct Budget {
    mailbox: usize,
    /// The lane's bound, on a binding that bounds unbounded channels too.
    lane: Option<usize>,
    outcomes: usize,
    spawns: usize,
    drains: usize,
    looks: usize,
    stops: bool,
}

struct Drain {
    finished: Finished<Node>,
    /// The outcomes under way as it asked.
    asked: Vec<usize>,
    /// Those under way as the spawner heard it, once it did.
    heard: Option<Vec<usize>>,
}

struct World {
    silo: &'static Node,
    host: Host<LaneApi, Node>,
    mailbox: Mailbox<LaneApi, Node>,
    /// `None` once the spawner is gone.
    spawner: Option<Backlog<LaneApi, Node, LaneApiRequest>>,
    asker: Asker<Node>,
    /// The task the spawner offers.
    offered: Option<(Ticket, Run)>,
    running: Vec<Run>,
    ends: (
        <Wires as Channels>::Sender<usize>,
        <Wires as Channels>::Receiver<usize>,
    ),
    /// The tasks each way holds, in the order they came.
    ways: [VecDeque<usize>; 2],
    /// How often in a row each way was passed over for the other.
    passed: [usize; 2],
    drains: Vec<Drain>,
    /// Whether something happened that the spawner did not hear of.
    news: bool,
    built: usize,
    outcomes: Vec<usize>,
    lost: Vec<usize>,
    ended: Vec<usize>,
    left: Vec<usize>,
    gone: bool,
    budget: Budget,
    wrong: Option<&'static str>,
}

fn context() -> Context<'static> {
    Context::from_waker(Waker::noop())
}

fn over(finished: &mut Finished<Node>) -> bool {
    loop {
        match Wires::poll_recv(finished, &mut context()) {
            Poll::Ready(Some(())) => {}
            Poll::Ready(None) => return true,
            Poll::Pending => return false,
        }
    }
}

impl World {
    fn new(silo: &'static Node, budget: Budget) -> Self {
        let (asker, asks) = Wires::channel(Capacity::Unbounded);
        let room = Capacity::from_const(budget.mailbox);
        let (mailbox, mut lane, mut backlog) =
            Backlog::<LaneApi, Node, LaneApiRequest>::open(room, asks);
        if let Some(bound) = budget.lane {
            let bound = Capacity::from_const(bound);
            let (sender, inbox) = Wires::channel(bound);
            backlog.lane = Some(Queue::new(inbox, bound));
            lane = Some(sender);
        }
        let lanes = Lanes {
            any: lane,
            ..Lanes::default()
        };
        Self {
            silo,
            host: Host::pinned(HashMap::new(), Some(mailbox.clone())).with_lanes(lanes),
            mailbox,
            spawner: Some(backlog),
            asker,
            offered: None,
            running: Vec::new(),
            ends: Wires::channel(Capacity::Unbounded),
            ways: [VecDeque::new(), VecDeque::new()],
            passed: [0; 2],
            drains: Vec::new(),
            news: false,
            built: 0,
            outcomes: Vec::new(),
            lost: Vec::new(),
            ended: Vec::new(),
            left: Vec::new(),
            gone: false,
            budget,
            wrong: None,
        }
    }

    /// The outcomes whose task was taken in and did not end.
    fn under_way(&self) -> Vec<usize> {
        let over = |task: &&usize| !self.lost.contains(task) && !self.ended.contains(task);
        self.outcomes.iter().filter(over).copied().collect()
    }

    fn outcome(&mut self) {
        let task = self.built;
        self.built += 1;
        self.outcomes.push(task);
        let way = match Wires::room(&self.mailbox) {
            Some(1..) => MAILBOX,
            Some(0) | None => LANE,
        };
        let (silo, ends) = (self.silo, self.ends.0.clone());
        let sent = self.host.try_deliver_beside(silo, (), task, |key, task| {
            let (underway, ended) = Underway::new(silo, Wanted::Reply);
            let run = Run {
                task,
                underway: Some(underway),
                ends,
            };
            Envelope::internal(key, run.into()).outlasted_by(ended)
        });
        match sent {
            Ok(()) => self.ways[way].push_back(task),
            Err(task) => {
                let full = self.budget.lane == Some(self.ways[LANE].len());
                if self.spawner.is_some() && !(way == LANE && full) {
                    self.wrong = Some("an outcome was lost although the lane has room");
                }
                self.lost.push(task);
            }
        }
    }

    fn spawns(&mut self) {
        let task = self.built;
        self.built += 1;
        let ends = self.ends.0.clone();
        let sent = self.host.try_deliver(self.silo, (), task, |key, task| {
            let run = Run {
                task,
                underway: None,
                ends,
            };
            Envelope::internal(key, run.into())
        });
        if sent.is_ok() {
            self.ways[MAILBOX].push_back(task);
        }
    }

    fn takes(&mut self) {
        self.hears();
        let Some(spawner) = &mut self.spawner else {
            return;
        };
        let Poll::Ready(Some((ticket, envelope))) = spawner.poll_next(&mut context()) else {
            self.wrong = Some("the spawner found nothing although a way holds a task");
            return;
        };
        let LaneApiRequest::Run(run) = envelope.request;
        let first = |way: &VecDeque<usize>| way.front() == Some(&run.task);
        let Some(way) = self.ways.iter().position(first) else {
            self.wrong = Some("a task overtook another that came the same way");
            return;
        };
        self.ways[way].pop_front();
        let other = 1 - way;
        self.passed[way] = 0;
        self.passed[other] = if self.ways[other].is_empty() {
            0
        } else {
            self.passed[other] + 1
        };
        self.offered = Some((ticket, run));
    }

    /// The executor takes the task it is offered, or drops it as it is gone.
    fn runs(&mut self) {
        let Some((ticket, run)) = self.offered.take() else {
            return;
        };
        if self.gone {
            drop(run);
            self.news = true;
        } else {
            self.running.push(run);
        }
        if let Some(spawner) = &mut self.spawner {
            spawner.finish(ticket);
        }
    }

    fn hears(&mut self) {
        let under_way = self.under_way();
        let Some(spawner) = &mut self.spawner else {
            return;
        };
        spawner.hear(&mut context());
        self.news = false;
        for drain in &mut self.drains {
            drain.heard.get_or_insert_with(|| under_way.clone());
        }
    }

    fn looks(&mut self) {
        let (told, mut answer) = Wires::channel(Capacity::ONE);
        let _heard = Wires::try_send(&self.asker, Ask::Look(told));
        self.hears();
        let Some(sight) = Wires::try_recv(&mut answer) else {
            self.wrong = Some("the spawner did not say what it has left");
            return;
        };
        if sight.unfinished != self.under_way().len() {
            self.wrong = Some("a drain did not count what is left");
        }
        let gave_up = self
            .outcomes
            .iter()
            .any(|task| self.ended.contains(task) && !self.left.contains(task));
        if sight.gave_up.is_some() != gave_up {
            self.wrong = Some("a drain was told wrongly whether an outcome was given up");
        }
    }

    fn step(&mut self, event: Event) {
        match event {
            Event::Outcome => {
                self.budget.outcomes -= 1;
                self.outcome();
            }
            Event::Spawns => {
                self.budget.spawns -= 1;
                self.spawns();
            }
            Event::Takes => self.takes(),
            Event::Runs => self.runs(),
            Event::Ends { at, left } => {
                let mut run = self.running.remove(at);
                if let Some(underway) = run.underway.take_if(|_| left) {
                    underway.left();
                    self.left.push(run.task);
                }
                self.news = true;
            }
            Event::Drains => {
                self.budget.drains -= 1;
                let (told, finished) = Wires::channel(Capacity::Unbounded);
                let _heard = Wires::try_send(&self.asker, Ask::Carried(told));
                self.drains.push(Drain {
                    finished,
                    asked: self.under_way(),
                    heard: None,
                });
                self.news = true;
            }
            Event::Hears => self.hears(),
            Event::Looks => {
                self.budget.looks -= 1;
                self.looks();
            }
            Event::Stops => {
                self.gone = true;
                self.running.clear();
                self.news = true;
            }
            Event::Goes => {
                self.spawner = None;
                self.offered = None;
                take(&mut self.ways);
            }
        }
        while let Some(task) = Wires::try_recv(&mut self.ends.1) {
            self.ended.push(task);
        }
    }

    /// What may happen next.
    fn events(&self) -> Vec<Event> {
        let mut events = Vec::new();
        if self.budget.outcomes > 0 {
            events.push(Event::Outcome);
        }
        if self.budget.spawns > 0 {
            events.push(Event::Spawns);
        }
        for (at, run) in self.running.iter().enumerate() {
            events.push(Event::Ends { at, left: true });
            if run.underway.is_some() {
                events.push(Event::Ends { at, left: false });
            }
        }
        if self.spawner.is_none() {
            return events;
        }
        if self.offered.is_some() {
            events.push(Event::Runs);
        } else if self.ways.iter().any(|way| !way.is_empty()) {
            events.push(Event::Takes);
        }
        if self.budget.drains > 0 {
            events.push(Event::Drains);
        }
        if self.news {
            events.push(Event::Hears);
        }
        if self.budget.looks > 0 {
            events.push(Event::Looks);
        }
        if self.gone {
            events.push(Event::Goes);
        } else if self.budget.stops {
            events.push(Event::Stops);
        }
        events
    }

    /// What is wrong now, or, when `quiet`, for ever.
    fn wrong(&mut self, quiet: bool) -> Option<&'static str> {
        if self.wrong.is_some() {
            return self.wrong;
        }
        let ends = |task: &usize| {
            let all = self.lost.iter().chain(&self.ended);
            all.filter(|ended| *ended == task).count()
        };
        if self.outcomes.iter().any(|task| ends(task) > 1) {
            return Some("an outcome ended twice");
        }
        if quiet && self.outcomes.iter().any(|task| ends(task) == 0) {
            return Some("an outcome never ended");
        }
        if self.passed.iter().any(|passed| *passed > 1) {
            return Some("one way starves the other");
        }
        let ended = |tasks: &[usize]| tasks.iter().all(|task| self.ended.contains(task));
        for drain in &mut self.drains {
            let over = over(&mut drain.finished);
            if over && !ended(&drain.asked) {
                return Some("a drain did not wait for a task from before it asked");
            }
            let heard = drain.heard.as_deref();
            if !over && !self.news && heard.is_some_and(ended) {
                return Some("a drain waits for tasks that came after it");
            }
            if !over && quiet {
                return Some("a drain never ends");
            }
        }
        None
    }

    /// Everything the rest of an order depends on.
    fn state(&mut self) -> String {
        let under_way = self.under_way();
        let drains: Vec<_> = self
            .drains
            .iter_mut()
            .map(|drain| {
                let open = |tasks: &Vec<usize>| {
                    let mut open = tasks.clone();
                    open.retain(|task| under_way.contains(task));
                    open
                };
                let heard = drain.heard.as_ref().map(open);
                (over(&mut drain.finished), open(&drain.asked), heard)
            })
            .collect();
        let spawner = self.spawner.as_ref().map(|spawner| {
            let queued = [Some(&spawner.mailbox), spawner.lane.as_ref()]
                .map(|queue| queue.map(|queue| queue.queued.len()));
            let tasks: Vec<_> = spawner
                .tasks
                .endings
                .iter()
                .map(|(heard, _)| *heard)
                .collect();
            (spawner.first, queued, tasks, spawner.gave_up.is_some())
        });
        let gave_up = self
            .ended
            .iter()
            .any(|task| self.outcomes.contains(task) && !self.left.contains(task));
        let running: Vec<_> = self.running.iter().map(|run| run.task).collect();
        let offered = self.offered.as_ref().map(|(_, run)| run.task);
        let budget = &self.budget;
        let world = (&self.ways, self.passed, running, offered, self.built);
        let rest = (under_way, self.news, self.gone, gave_up);
        format!("{drains:?}{spawner:?}{world:?}{rest:?}{budget:?}")
    }
}

#[rstest]
#[case::more_than_the_mailbox_holds(Budget {
    mailbox: 1, outcomes: 3, drains: 1, looks: 1, ..Budget::default()
})]
#[case::beside_other_tasks(Budget {
    mailbox: 1, outcomes: 3, spawns: 2, ..Budget::default()
})]
#[case::two_drains(Budget {
    mailbox: 1, outcomes: 3, drains: 2, ..Budget::default()
})]
#[case::a_lane_with_a_bound(Budget {
    mailbox: 1, lane: Some(1), outcomes: 3, drains: 1, looks: 1, ..Budget::default()
})]
#[case::the_executor_and_the_spawner_go(Budget {
    mailbox: 1, outcomes: 3, drains: 1, looks: 1, stops: true, ..Budget::default()
})]
fn every_outcome_ends_once_and_drains_wait_for_it(#[case] budget: Budget) {
    let silo = node();
    let mut seen = HashSet::new();
    let mut orders = alloc::vec![Vec::new()];
    while let Some(order) = orders.pop() {
        let mut world = World::new(silo, budget);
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
