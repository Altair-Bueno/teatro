//! The two sides in every order of what can happen to them, for a few runs and
//! frames: each use of the shared memory is a step of its own, and between any
//! two of them the other core may act, a silo may drain, a run may be dropped
//! or a core lose its power, and somebody may tell of that or never do.
//!
//! After each step:
//!
//! - a frame reached only the run it was for, and once;
//! - it was settled at most once: as the silo said, as never run only if it
//!   reached no silo, and as out of time only if it never left;
//! - its fate was called unknown only if a run it was for did not end cleanly,
//!   or its own run ended, which no reply suffers;
//! - every leave found room.
//!
//! Once nothing can happen but time, or what somebody decides, every frame of a
//! run that goes on is settled, every end is over and both cores know each
//! other, if they run. Excepted is what waits for a grain that waits for a
//! reply that never comes, and for a run that lost its power while nobody
//! tells.
//!
//! What it does not see: the channels and wakers of the task, which the tests
//! of `tests/embassy/cores.rs` run; the order in which the task looks for work;
//! a frame whose time runs out in the ring; frames that the link takes once its
//! silo drained, but for the one test below that needs no search; a word that a
//! run is gone which still goes on; and more runs, frames or places than its
//! worlds have.

extern crate std;

use alloc::collections::VecDeque;
use alloc::vec::Vec;
use core::hash::BuildHasher as _;
use std::collections::HashSet;
use std::hash::RandomState;

use teatro::system::Fate;
use teatro_silo::Declined;

use super::Arrival;
use super::Door;
use super::Entry;
use super::Greeting;
use super::Hello;
use super::LEAVES;
use super::Leave;
use super::NEVER_RAN;
use super::Phase;
use super::Receipt;
use super::Side;
use super::Step;
use super::Wires;

/// What one core writes and the other one reads.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
struct Direction {
    hello: Option<Hello>,
    leaves: VecDeque<Leave>,
    entries: VecDeque<Entry<usize>>,
    receipts: VecDeque<Receipt>,
}

impl Door for Direction {
    fn retract(&mut self) -> Option<Hello> {
        self.hello.take()
    }

    fn greet(&mut self, hello: Hello) {
        assert_eq!(self.hello.replace(hello), None, "no room to greet");
    }

    fn leave(&mut self, leave: Leave) {
        self.leaves.push_back(leave);
        assert!(self.leaves.len() <= LEAVES, "no room to leave");
    }
}

/// What a frame is to the silos. The other one declines each second frame that
/// it answers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Sort {
    /// The other silo answers for it at some time.
    Plain,
    /// It is for a grain that has no room before a reply reached its silo.
    Held,
    /// Its time runs out once the clock moves.
    Brief,
    Reply,
}

/// What became of a frame.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Record {
    sort: Sort,
    from: u64,
    to: u64,
    sent: bool,
    arrived: bool,
    answer: Option<Result<(), Declined>>,
    fate: Option<Fate>,
    /// Taken once its silo drained.
    after: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
struct Core {
    side: Option<Side<usize>>,
    /// The run was dropped, and is yet to leave.
    dropped: bool,
    /// The dropped run took its greeting back.
    retracted: bool,
    /// The frames that the silo has not answered yet.
    asked: Vec<(Arrival, usize)>,
    /// Whether a reply reached this run.
    replied: bool,
    /// The run started last, and the one that frames were last sent to.
    run: u64,
    peer: Option<u64>,
    /// Runs of this core that lost their power, of which the other was not
    /// told.
    untold: Vec<u64>,
    starts: usize,
    /// The frames that its silo is yet to send.
    frames: &'static [Sort],
}

/// What the wires check frames against.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
struct Log {
    records: Vec<Record>,
    /// Runs that were dropped or lost their power.
    unclean: Vec<u64>,
    /// Runs whose silo drained.
    drained: Vec<u64>,
    /// Whether the clock moved.
    late: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct World {
    places: usize,
    /// How many more runs may be dropped or lose their power.
    crashes: usize,
    cores: [Core; 2],
    written: [Direction; 2],
    log: Log,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Event {
    Start,
    Drain,
    /// The task is dropped, and its guard has yet to act.
    Drop,
    /// The core loses its power.
    Reset,
    /// Somebody tells this core that a run of the other one is gone.
    Told,
    /// The silo hands its link a frame.
    Take,
    Tick,
    /// The silo answers the first or the last frame that it can.
    Answer {
        last: bool,
    },
    /// The guard of a dropped task does its next step.
    Quit,
    Expire,
    GoOn,
    Hello,
    Left,
    Receipt,
    Entry,
    Give,
    Send,
    WindUp,
}

/// What nobody may count on.
const DECIDED: [Event; 7] = [
    Event::Start,
    Event::Drain,
    Event::Drop,
    Event::Reset,
    Event::Told,
    Event::Take,
    Event::Tick,
];

/// What happens sooner or later if it can.
const DUE: [Event; 12] = [
    Event::GoOn,
    Event::Quit,
    Event::Hello,
    Event::Left,
    Event::Receipt,
    Event::Entry,
    Event::Give,
    Event::Send,
    Event::WindUp,
    Event::Expire,
    Event::Answer { last: false },
    Event::Answer { last: true },
];

/// The memory and the silo of one core, as its side sees them.
struct Seen<'a> {
    places: usize,
    own: &'a mut Direction,
    other: &'a mut Direction,
    log: &'a mut Log,
    asked: &'a mut Vec<(Arrival, usize)>,
    replied: &'a mut bool,
}

impl Wires for Seen<'_> {
    type Kept = usize;
    type Sent = usize;

    fn hello(&mut self) -> Option<Hello> {
        self.other.hello.take()
    }

    fn left(&mut self) -> Option<Leave> {
        self.other.leaves.pop_front()
    }

    fn entry(&mut self) -> Option<Entry<usize>> {
        self.other.entries.pop_front()
    }

    fn receipt(&mut self) -> Option<Receipt> {
        self.other.receipts.pop_front()
    }

    fn give(&mut self, receipt: Receipt) -> bool {
        let room = self.own.receipts.len() < self.places;
        if room {
            self.own.receipts.push_back(receipt);
        }
        room
    }

    fn has_room(&mut self) -> bool {
        self.own.entries.len() < self.places
    }

    fn send(&mut self, entry: Entry<usize>) {
        self.log.records[entry.frame].sent = true;
        self.own.entries.push_back(entry);
        assert!(self.own.entries.len() <= self.places, "no room to send");
    }

    fn door(&mut self) -> &mut impl Door {
        &mut *self.own
    }

    fn replies(&self, kept: &usize) -> bool {
        self.log.records[*kept].sort == Sort::Reply
    }

    fn late(&self, kept: &usize) -> bool {
        self.log.late && self.log.records[*kept].sort == Sort::Brief
    }

    fn depart(&self, kept: &usize) -> Option<usize> {
        (!self.late(kept)).then_some(*kept)
    }

    fn settle(&mut self, to: u64, kept: usize, fate: Fate) {
        let Log {
            records,
            unclean,
            drained,
            late,
        } = self.log;
        let record = &mut records[kept];
        assert_eq!(record.fate, None, "settled twice");
        assert_eq!(record.to, to, "settled for another run");
        let ended_itself =
            drained.contains(&record.from) && (record.sort != Sort::Reply || record.after);
        match fate {
            Fate::Arrived => assert_eq!(record.answer, Some(Ok(()))),
            Fate::Declined => assert_eq!(record.answer, Some(Err(Declined::Busy))),
            Fate::Unreachable => assert!(*late && record.sort == Sort::Brief && !record.sent),
            Fate::Unknown => assert!(
                unclean.contains(&to) || ended_itself,
                "the fate of a frame was known"
            ),
            Fate::Fenced(_) | Fate::Full | Fate::Gone => {
                assert_eq!(fate, NEVER_RAN);
                assert!(
                    !record.arrived,
                    "a frame that arrived was told as never run"
                );
                assert!(
                    unclean.contains(&to) || drained.contains(&to) || ended_itself,
                    "a frame came back while both sides went on"
                );
            }
        }
        record.fate = Some(fate);
    }

    fn arrive(&mut self, arrival: Arrival, frame: usize) {
        let record = &mut self.log.records[frame];
        assert!(!record.arrived, "a frame arrived twice");
        assert_ne!(record.fate, Some(NEVER_RAN), "a frame ran after all");
        assert_eq!(record.from, arrival.from);
        record.arrived = true;
        *self.replied |= record.sort == Sort::Reply;
        self.asked.push((arrival, frame));
    }
}

impl World {
    fn new(
        places: usize,
        crashes: usize,
        starts: [usize; 2],
        frames: [&'static [Sort]; 2],
    ) -> Self {
        let core = |at: usize| Core {
            // The runs of one core have odd numbers and those of the other
            // even ones, so none is taken for one of the other's.
            run: u64::try_from(at).unwrap(),
            starts: starts[at],
            frames: frames[at],
            ..Core::default()
        };
        Self {
            places,
            crashes,
            cores: [core(0), core(1)],
            written: [Direction::default(), Direction::default()],
            log: Log::default(),
        }
    }

    /// Calls `act` with the side of core `at` and what it sees, if it runs.
    fn with<R>(
        &mut self,
        at: usize,
        act: impl FnOnce(&mut Side<usize>, &mut Seen<'_>) -> R,
    ) -> Option<R> {
        let [first, second] = &mut self.written;
        let (own, other) = if at == 0 {
            (first, second)
        } else {
            (second, first)
        };
        let core = &mut self.cores[at];
        let mut seen = Seen {
            places: self.places,
            own,
            other,
            log: &mut self.log,
            asked: &mut core.asked,
            replied: &mut core.replied,
        };
        Some(act(core.side.as_mut()?, &mut seen))
    }

    /// Lets `event` happen to core `at`, and tells whether it could.
    fn play(&mut self, at: usize, event: Event) -> bool {
        let core = &mut self.cores[at];
        let Some(side) = &mut core.side else {
            return event == Event::Start && self.start(at);
        };
        if core.dropped && !matches!(event, Event::Quit | Event::Reset) {
            return false;
        }
        // The task does what it began before it looks at anything else.
        let busy = !side.script.is_empty();
        let happened = match event {
            _ if busy
                && !matches!(
                    event,
                    Event::GoOn | Event::Reset | Event::Quit | Event::Tick
                ) =>
            {
                false
            }
            Event::Start => false,
            Event::Drain => {
                let carrying = side.phase == Phase::Carrying;
                if carrying {
                    side.stop();
                    self.log.drained.push(core.run);
                }
                carrying
            }
            Event::Drop | Event::Reset if self.crashes == 0 => false,
            Event::Drop => {
                self.crashes -= 1;
                core.dropped = true;
                core.asked.clear();
                self.log.unclean.push(core.run);
                true
            }
            Event::Reset => {
                self.crashes -= 1;
                core.untold.push(core.run);
                self.log.unclean.push(core.run);
                self.end(at);
                true
            }
            Event::Quit => self.quit(at),
            Event::Told => match self.cores[1 - at].untold.pop() {
                Some(run) => self.with(at, |side, _| side.gone(run)).is_some(),
                None => false,
            },
            Event::Take => side.phase == Phase::Carrying && self.take(at),
            Event::Tick => {
                let mut records = self.log.records.iter();
                let brief = records.any(|it| it.sort == Sort::Brief && it.fate.is_none());
                brief && !core::mem::replace(&mut self.log.late, true)
            }
            Event::Answer { last } => self.answer(at, last),
            Event::Expire => self.with(at, |side, w| side.expire(w)) == Some(true),
            Event::GoOn => self.with(at, |side, w| side.go_on(w)) == Some(true),
            Event::Hello => self.with(at, |side, w| side.hello(w)) == Some(true),
            Event::Left => self.with(at, |side, w| side.left(w)) == Some(true),
            Event::Receipt => self.with(at, |side, w| side.receipt(w)) == Some(true),
            Event::Entry => self.with(at, |side, w| side.entry(w)) == Some(true),
            Event::Give => self.with(at, |side, w| side.give(w)) == Some(true),
            Event::Send => self.with(at, |side, w| side.send(w)) == Some(true),
            Event::WindUp => self.with(at, |side, w| side.wind_up(w)) == Some(true),
        };
        // Steps that use no shared memory: the other core sees no difference.
        while self.with(at, |side, w| {
            let own = match side.script.front() {
                Some(Step::Heard(_) | Step::Left(_) | Step::Over { .. } | Step::Ended) => true,
                Some(Step::Retract) => w.own.hello.is_none(),
                Some(Step::Leave) => side.greeting != Greeting::Noticed,
                _ => false,
            };
            own && side.go_on(w)
        }) == Some(true)
        {}
        let core = &mut self.cores[at];
        if core.side.as_ref().is_some_and(Side::has_ended) {
            self.end(at);
        } else if let Some(peer) = core.side.as_ref().and_then(Side::peer) {
            core.peer = Some(peer);
        }
        self.forget();
        happened
    }

    /// Forgets what no check looks at any more, so that fewer worlds differ.
    fn forget(&mut self) {
        let Log {
            records,
            unclean,
            drained,
            ..
        } = &mut self.log;
        for record in records.iter_mut() {
            if record.fate.is_some() && (record.arrived || !record.sent) {
                // Should it arrive all the same, that is still noticed.
                record.fate = Some(NEVER_RAN);
                record.arrived = true;
                record.answer = None;
            }
        }
        for runs in [unclean, drained] {
            runs.sort_unstable();
        }
    }

    fn start(&mut self, at: usize) -> bool {
        let core = &mut self.cores[at];
        if core.starts == 0 {
            return false;
        }
        core.starts -= 1;
        core.run += 2;
        core.side = Some(Side::new(core.run));
        true
    }

    /// Nothing is left of the run of core `at` but what it wrote.
    fn end(&mut self, at: usize) {
        let core = &mut self.cores[at];
        core.side = None;
        core.dropped = false;
        core.retracted = false;
        core.replied = false;
        core.peer = None;
        core.asked.clear();
    }

    /// What the guard of a dropped task does, in two steps.
    fn quit(&mut self, at: usize) -> bool {
        if !self.cores[at].dropped {
            return false;
        }
        if self.cores[at].retracted {
            self.with(at, |side, w| side.leave(w.door(), false));
            self.end(at);
        } else {
            self.with(at, |side, w| side.retract(w.door()));
            self.cores[at].retracted = true;
        }
        true
    }

    /// The silo hands its link a frame, for the run it heard of last, which
    /// may be over by now.
    fn take(&mut self, at: usize) -> bool {
        let core = &mut self.cores[at];
        let carrying = core
            .side
            .as_ref()
            .is_some_and(|side| side.phase == Phase::Carrying);
        let (Some(to), [sort, rest @ ..]) = (core.peer, core.frames) else {
            return false;
        };
        core.frames = rest;
        let frame = self.log.records.len();
        self.log.records.push(Record {
            sort: *sort,
            from: core.run,
            to,
            sent: false,
            arrived: false,
            answer: None,
            fate: None,
            after: !carrying,
        });
        self.with(at, |side, w| side.take(w, to, frame));
        true
    }

    fn answer(&mut self, at: usize, last: bool) -> bool {
        let core = &mut self.cores[at];
        let has_room = |frame: usize| core.replied || self.log.records[frame].sort != Sort::Held;
        let mut can = (0..core.asked.len()).filter(|which| has_room(core.asked[*which].1));
        let first = can.next();
        let Some(which) = (if last { can.next_back() } else { first }) else {
            return false;
        };
        let (arrival, frame) = core.asked.remove(which);
        let taken = if frame % 2 == 0 {
            Ok(())
        } else {
            Err(Declined::Busy)
        };
        self.log.records[frame].answer = Some(taken);
        self.with(at, |side, _| side.answered(arrival, taken));
        true
    }

    /// Lets everything happen that is due, but for answers of the silos.
    fn rest(&mut self) {
        let is_answer = |event: &Event| matches!(event, Event::Answer { .. });
        while (0..2).any(|at| {
            let mut due = DUE.into_iter().filter(|event| !is_answer(event));
            due.any(|event| self.play(at, event))
        }) {}
    }

    /// What holds once nothing is due.
    fn assert_settled(&self) {
        // They wait for a reply that never came.
        let held = self.cores.iter().any(|core| !core.asked.is_empty());
        for (at, core) in self.cores.iter().enumerate() {
            let Some(side) = &core.side else { continue };
            let other = &self.cores[1 - at];
            if let Some(there) = &other.side {
                assert_eq!(side.peer(), Some(there.me), "a side waits for ever");
            }
            let reads = matches!(side.phase, Phase::Carrying | Phase::Replies(_));
            for record in &self.log.records {
                assert!(
                    !reads
                        || record.sort != Sort::Reply
                        || record.to != side.me
                        || record.arrived
                        || record.fate.is_some()
                        || self.log.unclean.contains(&record.from),
                    "a reply waits behind what waits for it: {record:?}"
                );
            }
            let untold = side.heard.is_some_and(|run| other.untold.contains(&run));
            if held || untold {
                continue;
            }
            assert_eq!(side.phase, Phase::Carrying, "an end waits for ever");
            assert!(side.waiting.is_empty() && side.open.is_empty());
            assert!(side.held.is_empty() && side.owed.is_empty());
            for record in &self.log.records {
                assert!(
                    record.from != side.me || record.fate.is_some(),
                    "never settled: {record:?}"
                );
                assert!(
                    record.to != side.me || record.arrived || !record.sent,
                    "lost on its way: {record:?}"
                );
            }
            let read = &self.written[1 - at];
            assert!(read.entries.is_empty() && read.receipts.is_empty());
        }
        for record in &self.log.records {
            assert!(
                record.fate.is_some()
                    || self
                        .cores
                        .iter()
                        .any(|core| core.run == record.from && core.side.is_some())
                    || self.log.unclean.contains(&record.from),
                "never settled by a run that left: {record:?}"
            );
        }
    }
}

struct Search {
    seen: HashSet<u64>,
    hasher: RandomState,
    path: Vec<(usize, Event)>,
}

/// Prints how a failed assertion came about.
struct Told<'a>(&'a [(usize, Event)]);

impl Drop for Told<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            std::eprintln!("after {:?}", self.0);
        }
    }
}

impl Search {
    /// Tries `event` in `world` and all that can follow, and tells whether it
    /// could happen. `spare` keeps a copy that nothing happened to.
    fn attempt(
        &mut self,
        world: &World,
        spare: &mut Option<World>,
        at: usize,
        event: Event,
    ) -> bool {
        let mut next = spare.take().unwrap_or_else(|| world.clone());
        self.path.push((at, event));
        let happened = {
            let _told = Told(&self.path);
            next.play(at, event)
        };
        if !happened {
            *spare = Some(next);
        } else if self.seen.insert(self.hasher.hash_one(&next)) {
            self.explore(&next);
        }
        self.path.pop();
        happened
    }

    fn explore(&mut self, world: &World) {
        let mut idle = true;
        let mut spare = None;
        for at in 0..2 {
            for event in DUE {
                idle &= !self.attempt(world, &mut spare, at, event);
            }
            for event in DECIDED {
                self.attempt(world, &mut spare, at, event);
            }
        }
        if idle {
            let _told = Told(&self.path);
            world.assert_settled();
        }
    }
}

/// Tries every order, where each ring has `places`, core `at` starts
/// `starts[at]` times and its silo sends `frames[at]`, and `crashes` runs at
/// most are dropped or lose their power.
fn explore(places: usize, crashes: usize, starts: [usize; 2], frames: [&'static [Sort]; 2]) {
    let searching = std::thread::Builder::new()
        // Each step of the longest order takes a frame of the stack.
        .stack_size(1 << 30)
        .spawn(move || {
            let mut search = Search {
                seen: HashSet::new(),
                hasher: RandomState::new(),
                path: Vec::new(),
            };
            search.explore(&World::new(places, crashes, starts, frames));
            search.seen.len()
        });
    let seen = searching.unwrap().join().unwrap();
    std::eprintln!("{seen} states");
    assert!(seen > 1_000, "the world hardly moved");
}

#[test]
fn a_core_that_starts_twice() {
    explore(1, 1, [1, 2], [&[Sort::Plain], &[]]);
}

#[test]
fn a_core_that_starts_twice_and_never_crashes() {
    explore(1, 0, [1, 2], [&[Sort::Plain, Sort::Plain], &[]]);
}

#[test]
fn both_cores_crash() {
    explore(1, 2, [1, 1], [&[Sort::Plain], &[]]);
}

#[test]
fn frames_both_ways() {
    explore(1, 0, [1, 1], [&[Sort::Plain, Sort::Plain], &[Sort::Plain]]);
}

#[test]
fn rings_of_two_places() {
    explore(
        2,
        1,
        [1, 1],
        [&[Sort::Plain, Sort::Plain, Sort::Plain], &[]],
    );
}

#[test]
fn a_core_that_starts_three_times() {
    explore(1, 0, [1, 3], [&[Sort::Plain], &[]]);
}

#[test]
fn both_cores_start_twice() {
    explore(1, 0, [2, 2], [&[Sort::Plain], &[]]);
}

#[test]
fn replies_of_both_sides_as_both_end() {
    explore(1, 1, [1, 1], [&[Sort::Reply, Sort::Reply], &[Sort::Reply]]);
}

/// The grain is on the second core, and the reply it waits for comes behind
/// the request that it has no room for, or never.
#[test]
fn a_full_grain_that_waits_for_a_reply() {
    explore(1, 1, [1, 1], [&[Sort::Held, Sort::Reply], &[Sort::Held]]);
}

#[test]
fn frames_whose_time_runs_out() {
    explore(1, 1, [1, 1], [&[Sort::Brief, Sort::Brief], &[]]);
}

/// A drained silo still serves some calls, so while the other core goes on
/// calling there is always a reply without a receipt.
#[test]
fn replies_taken_after_the_drain_do_not_hold_up_the_end() {
    let mut world = World::new(2, 0, [1, 1], [&[Sort::Reply, Sort::Reply], &[]]);
    assert!(world.play(0, Event::Start) && world.play(1, Event::Start));
    world.rest();
    assert!(world.play(0, Event::Take));
    world.rest();
    assert!(world.play(0, Event::Drain) && world.take(0));
    world.rest();
    assert!(world.cores[0].side.is_some(), "it left a reply behind");
    assert!(world.play(1, Event::Answer { last: false }));
    world.rest();
    assert!(world.cores[0].side.is_none(), "it waits for a later reply");
}
