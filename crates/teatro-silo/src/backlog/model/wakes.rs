//! What a grain started against the drains, with a waker that counts: what
//! ends wakes the grain once when a drain waits for it, and not otherwise, in
//! every order of a few events. The grain runs only when it was woken, so a
//! wake that is missing leaves a drain waiting for ever.
//!
//! The [`Backlog`] is the real one. The loop of the grain is written out here,
//! in the order in which `run_pinned` takes its steps. Its turn starts what a
//! request asks for and then waits, as for room at the spawner.
//!
//! A drain that gave up counts as one that waits: nobody tells the grain.

use alloc::sync::Arc;
use alloc::task::Wake;
use std::sync::mpsc;

use super::*;
use crate::host::Done;

/// Tells each wake of the grain.
struct Bell(mpsc::Sender<()>);

impl Wake for Bell {
    fn wake(self: Arc<Self>) {
        let _model_gone = self.0.send(());
    }
}

/// What a grain starts and does not run itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    /// An activator, the activation of a stateless grain.
    Activation,
    /// The spawner, a task that carries an outcome.
    Outcome,
}

/// Ends as it is dropped.
enum Started {
    Activation { _done: Done<Node> },
    Outcome { _underway: Underway<Node> },
}

#[derive(Debug, Clone, Copy)]
enum Step {
    /// The grain is asked to start one more.
    Asks,
    /// The grain, which was woken, runs.
    Runs,
    /// The turn of the grain has what it waited for.
    Room,
    /// The one at this place among those that run ends.
    Ends(usize),
    Drains,
    /// The drain at this place gives up, its window over.
    GivesUp(usize),
    /// A drain looks at what is left.
    Looks,
}

#[derive(Debug, Clone, Copy)]
struct Most {
    asks: usize,
    drains: usize,
    looks: usize,
}

struct Waits {
    /// `None` once it gave up.
    finished: Option<Finished<Node>>,
    /// What ran as the grain heard of the drain, once it did.
    heard: Option<Vec<usize>>,
}

struct Grain {
    kind: Kind,
    silo: SiloHandle<Node>,
    left: Most,
    backlog: Backlog<LaneApi, Node, LaneApiRequest>,
    mailbox: Mailbox<LaneApi, Node>,
    asker: Asker<Node>,
    own: Asker<Node>,
    /// Hears that the requests are gone, which nothing here needs.
    ends: <Wires as Channels>::Sender<usize>,
    waker: Waker,
    wakes: mpsc::Receiver<()>,
    woken: bool,
    turn: Option<Ticket>,
    built: usize,
    /// How many requests the grain took.
    taken: usize,
    running: Vec<(usize, Started)>,
    /// The most that ever ran at once.
    peak: usize,
    drains: Vec<Waits>,
    /// What each run of the grain found, on which all it holds depends.
    found: String,
}

impl Grain {
    fn new(silo: &SiloHandle<Node>, kind: Kind, left: Most) -> Self {
        let (asker, asks) = Wires::channel(Capacity::Unbounded);
        let (own, started) = Wires::channel(Capacity::Unbounded);
        let room = Capacity::from_const(8);
        let (mailbox, inbox) = Wires::channel(room);
        let (bell, wakes) = mpsc::channel();
        Self {
            kind,
            silo: silo.clone(),
            left,
            backlog: Backlog::new(inbox, asks, room).hearing(Some(started)),
            mailbox,
            asker,
            own,
            ends: Wires::channel(Capacity::ONE).0,
            waker: Waker::from(Arc::new(Bell(bell))),
            wakes,
            woken: true,
            turn: None,
            built: 0,
            taken: 0,
            running: Vec::new(),
            peak: 0,
            drains: Vec::new(),
            found: String::new(),
        }
    }

    fn runs(&mut self, started: Started) {
        self.running.push((self.built, started));
        self.built += 1;
        self.peak = self.peak.max(self.running.len());
    }

    fn asks(&mut self) {
        let run = Run {
            task: 0,
            underway: None,
            part_of: None,
            sharing: None,
            ends: self.ends.clone(),
        };
        let mut envelope = Envelope::internal((), run.into());
        if self.kind == Kind::Outcome {
            let (underway, ended) = Underway::new(&self.silo, Wanted::Reply);
            envelope = envelope.outlasted_by(ended);
            self.runs(Started::Outcome {
                _underway: underway,
            });
        }
        assert!(Wires::try_send(&self.mailbox, envelope).is_ok());
    }

    /// Run the task of the grain once, whose turn goes on if there is `room`.
    fn poll(&mut self, room: bool) {
        self.found = format!("{};{room}", self.state());
        let waker = self.waker.clone();
        let mut cx = Context::from_waker(&waker);
        self.woken = false;
        if self.turn.is_some() {
            self.backlog.hear(&mut cx);
        }
        if let Some(ticket) = self.turn.take_if(|_| room) {
            self.backlog.finish(ticket);
        }
        let mut begins = false;
        if self.turn.is_none()
            && let Poll::Ready(Some((ticket, _))) = self.backlog.poll_next(&mut cx)
        {
            self.turn = Some(ticket);
            self.backlog.hear(&mut cx);
            begins = true;
            self.taken += 1;
        }
        let running: Vec<_> = self.running.iter().map(|(id, _)| *id).collect();
        for drain in &mut self.drains {
            drain.heard.get_or_insert_with(|| running.clone());
        }
        if begins && self.kind == Kind::Activation {
            self.rung();
            let (done, ending) = Wires::channel(Capacity::ONE);
            assert!(Wires::try_send(&self.own, Ask::Started(ending)).is_ok());
            assert_eq!(self.rung(), 0, "the grain woke itself");
            self.runs(Started::Activation { _done: done });
        }
    }

    /// How often the grain was woken since this was last asked.
    fn rung(&mut self) -> usize {
        let rung = self.wakes.try_iter().count();
        self.woken |= rung > 0;
        rung
    }

    fn step(&mut self, step: Step) {
        match step {
            Step::Asks => {
                self.left.asks -= 1;
                self.asks();
            }
            Step::Runs => self.poll(false),
            Step::Room => self.poll(true),
            Step::Ends(at) => {
                self.rung();
                let (id, held) = self.running.remove(at);
                drop(held);
                let mut heard = self.drains.iter().filter_map(|drain| drain.heard.as_ref());
                let awaited = heard.any(|heard| heard.contains(&id));
                assert_eq!(self.rung(), usize::from(awaited), "wakes as one ended");
            }
            Step::Drains => {
                self.left.drains -= 1;
                let (told, finished) = Wires::channel(Capacity::Unbounded);
                let ask = match self.kind {
                    Kind::Activation => Ask::Wait(told),
                    Kind::Outcome => Ask::Carried(told),
                };
                assert!(Wires::try_send(&self.asker, ask).is_ok());
                self.drains.push(Waits {
                    finished: Some(finished),
                    heard: None,
                });
            }
            Step::GivesUp(at) => self.drains[at].finished = None,
            Step::Looks => {
                self.left.looks -= 1;
                let (told, mut answer) = Wires::channel(Capacity::ONE);
                assert!(Wires::try_send(&self.asker, Ask::Look(told)).is_ok());
                let running = self.running.len();
                self.poll(false);
                let sight = Wires::try_recv(&mut answer).expect("the grain did not answer");
                assert_eq!(sight.unfinished, running, "what a drain sees left");
            }
        }
        self.rung();
        let kept = self.backlog.started.len() + self.backlog.tasks.len();
        assert!(kept <= 2 * self.peak.max(1), "ends pile up");
    }

    /// What the grain found so far, and would find now.
    fn state(&self) -> String {
        let running = self.running.iter().map(|(id, _)| *id);
        let running: Vec<_> = running.collect();
        let waiting: Vec<_> = self.waiting().collect();
        let (left, woken) = (self.left, self.woken);
        format!("{}{running:?}{waiting:?}{left:?}{woken}", self.found)
    }

    /// What may happen next.
    fn steps(&self) -> Vec<Step> {
        let running = self.running.iter().enumerate();
        let begun = running.filter(|(_, (id, _))| *id < self.taken);
        let mut steps: Vec<_> = begun.map(|(at, _)| Step::Ends(at)).collect();
        let given = [
            (self.left.asks > 0, Step::Asks),
            (self.woken, Step::Runs),
            (self.turn.is_some(), Step::Room),
            (self.left.drains > 0, Step::Drains),
            (self.left.looks > 0, Step::Looks),
        ];
        steps.extend(given.iter().filter(|(may, _)| *may).map(|(_, step)| *step));
        steps
    }

    /// The drains that wait still.
    fn waiting(&self) -> impl Iterator<Item = usize> {
        let drains = self.drains.iter().enumerate();
        drains.filter_map(|(at, drain)| drain.finished.is_some().then_some(at))
    }

    fn check(&mut self, quiet: bool) {
        let running: Vec<_> = self.running.iter().map(|(id, _)| *id).collect();
        for drain in &mut self.drains {
            let Some(finished) = &mut drain.finished else {
                continue;
            };
            let over = over(finished);
            assert!(over || !quiet, "a drain never ends");
            let mut heard = drain.heard.iter().flatten();
            let ended = heard.all(|id| !running.contains(id));
            assert!(!over || ended, "a drain did not wait for one that runs");
        }
    }
}

#[rstest]
#[case::no_drain(Most { asks: 4, drains: 0, looks: 0 })]
#[case::one_drain(Most { asks: 2, drains: 1, looks: 0 })]
#[case::two_drains(Most { asks: 2, drains: 2, looks: 0 })]
#[case::a_look(Most { asks: 2, drains: 1, looks: 1 })]
fn what_ends_wakes_its_grain_only_for_a_drain(
    #[values(Kind::Activation, Kind::Outcome)] kind: Kind,
    #[case] most: Most,
) {
    let silo = &node();
    let mut orders = alloc::vec![Vec::new()];
    let mut seen = HashSet::new();
    while let Some(order) = orders.pop() {
        let mut grain = Grain::new(silo, kind, most);
        for step in &order {
            grain.step(*step);
        }
        let steps = grain.steps();
        grain.check(steps.is_empty());
        if !seen.insert(grain.state()) {
            continue;
        }
        let gives_up = grain.waiting().map(Step::GivesUp);
        for step in steps.into_iter().chain(gives_up) {
            let mut longer = order.clone();
            longer.push(step);
            orders.push(longer);
        }
    }
}
