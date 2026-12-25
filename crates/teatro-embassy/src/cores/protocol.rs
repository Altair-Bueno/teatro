//! What the two sides of a [link between cores](super) tell each other, apart
//! from the channels they do it over.
//!
//! A [`Side`] only changes its own state and calls the [`Wires`] it is given.
//! Each of its methods uses the memory the cores share once at most, but that
//! [one](Side::send) asks for room first, which no other core takes. So the
//! other core may do anything between two calls, or this one may lose its
//! power. That is what the model in `protocol/model.rs` tries out.
//!
//! # Greeting
//!
//! Each run greets once it starts, and greets again whenever it hears a run for
//! the first time, naming it. So a run knows that the other one heard it, and
//! sends only then. Frames and receipts name the run they are for, so what
//! earlier runs left in the rings counts for nobody.
//!
//! A greeting replaces the one before it that nobody read. A run that ends
//! takes its own back, and leaves only if somebody read one of them. So two
//! places are enough for leaves, however often a core starts while the other
//! one sleeps: whoever reads a greeting reads the leaves before it reads
//! another greeting. A leave is dealt with before a greeting that came after
//! it, or messages that never ran would be reported as lost.
//!
//! # Ending
//!
//! A run whose silo drained goes through [`Phase`]s: the replies it took until
//! then get their receipts, then the frames it read get theirs, and then it
//! leaves. Such a leave is clean: a frame without a receipt was never read. A
//! run that is dropped before that leaves too, and then such a frame may have
//! run.
#![expect(
    clippy::redundant_pub_crate,
    reason = "rustc's unreachable_pub asks for pub(crate) on crate-internal items"
)]

use alloc::collections::VecDeque;
use alloc::vec::Vec;
use core::time::Duration;

use teatro::system::Fate;
use teatro_silo::Declined;

#[cfg(test)]
mod model;

/// How many leaves nobody read yet there can be.
pub(crate) const LEAVES: usize = 2;

/// The run `from` is up, and heard the run `heard` of the other core.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct Hello {
    from: u64,
    heard: Option<u64>,
}

/// The run `from` ended. If that was `clean`, every frame it read has its
/// receipt.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct Leave {
    from: u64,
    clean: bool,
}

/// A frame of the run `from` for the run `to`, with a number that `from` uses
/// once.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct Entry<W> {
    from: u64,
    to: u64,
    number: u64,
    frame: W,
}

/// Whether the other silo took the frame `number` of the run `to`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct Receipt {
    to: u64,
    number: u64,
    taken: Result<(), Declined>,
}

/// Which frame a receipt is owed for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct Arrival {
    pub(crate) from: u64,
    number: u64,
}

/// Where a side says that it comes and goes. Each method uses the shared
/// memory once.
pub(crate) trait Door {
    /// Take back the greeting of this core that nobody read.
    fn retract(&mut self) -> Option<Hello>;
    /// Greet, where a greeting was just taken back.
    fn greet(&mut self, hello: Hello);
    /// Leave, which always finds room.
    fn leave(&mut self, leave: Leave);
}

/// What a [`Side`] acts on. The first methods each use the shared memory once,
/// without waiting: those that read answer `None` when there is nothing.
pub(crate) trait Wires {
    /// A frame as this side keeps it until it is settled.
    type Kept;
    /// A frame as it crosses.
    type Sent;

    /// Read a greeting.
    fn hello(&mut self) -> Option<Hello>;
    /// Read a leave.
    fn left(&mut self) -> Option<Leave>;
    /// Read a frame.
    fn entry(&mut self) -> Option<Entry<Self::Sent>>;
    /// Read a receipt.
    fn receipt(&mut self) -> Option<Receipt>;
    /// Give a receipt, and say whether it had room.
    fn give(&mut self, receipt: Receipt) -> bool;
    /// Whether a frame can be sent, which stays so until one is.
    fn has_room(&mut self) -> bool;
    /// Send a frame, for which there is room.
    fn send(&mut self, entry: Entry<Self::Sent>);

    /// Where this side greets and leaves.
    fn door(&mut self) -> &mut impl Door;
    /// Whether a kept frame carries the reply to a call, or tells that there is
    /// none.
    fn replies(&self, kept: &Self::Kept) -> bool;
    /// Whether the time of a kept frame ran out.
    fn late(&self, kept: &Self::Kept) -> bool;
    /// A kept frame as it crosses now, or `None` once its time ran out.
    fn depart(&self, kept: &Self::Kept) -> Option<Self::Sent>;
    /// Tell the silo how a frame for the run `to` fared.
    fn settle(&mut self, to: u64, kept: Self::Kept, fate: Fate);
    /// Hand the silo a frame; [`Side::answered`] is to hear what it said.
    fn arrive(&mut self, arrival: Arrival, frame: Self::Sent);
}

/// The fate of a frame that certainly never ran, and that is to wait for the
/// next run as it waits out a drain.
const NEVER_RAN: Fate = Fate::Fenced(Duration::ZERO);

const fn fate(taken: Result<(), Declined>) -> Fate {
    match taken {
        Ok(()) => Fate::Arrived,
        Err(Declined::Busy) => Fate::Declined,
        Err(Declined::Full) => Fate::Full,
        Err(Declined::Fenced(lapse_in)) => Fate::Fenced(lapse_in),
        Err(Declined::Unknown) => Fate::Unknown,
    }
}

/// One thing a side does before anything else.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Step {
    /// Read the leaves there are, which are for earlier runs of this core.
    ForgetLeaves,
    /// Read the leaves from before a greeting, and keep that of the run that
    /// greeted.
    LeavesBefore(Hello, Option<Leave>),
    Heard(Hello),
    Left(Leave),
    /// Look for a greeting, then for leaves, before the run is taken for gone:
    /// all it wrote is there to be read.
    HelloBeforeGone(u64),
    LeavesBeforeGone(u64),
    Receipts,
    /// The run heard last is over, or this one is. Frames without a receipt
    /// were certainly never read if the end was clean.
    Over {
        clean: bool,
    },
    Retract,
    Greet(Option<u64>),
    Leave,
    Ended,
}

/// Whether the other core can know of this run, which leaves only then.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Greeting {
    /// None was written, or the other core can not have read it.
    Unwritten,
    Written,
    /// Somebody read one.
    Noticed,
}

/// How far a run is with its end.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Phase {
    /// The silo did not drain yet.
    Carrying,
    /// Goes on as before until its replies up to this number have their
    /// receipts. The other run may be here too, waiting for the receipts of
    /// this one. Later replies are not waited for: a drained silo still serves
    /// some calls, and a peer that goes on calling would never let it end.
    Replies(u64),
    /// Reads no more frames, until those it read have their receipts.
    Answers,
    /// The steps that leave are laid out.
    Leaving,
    Ended,
}

/// One core's side of the link, for one run of its silo.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct Side<F> {
    me: u64,
    /// The run of the other core that was heard last and is not over.
    heard: Option<u64>,
    /// Whether that run heard this one, so that frames may be sent to it.
    up: bool,
    greeting: Greeting,
    phase: Phase,
    script: VecDeque<Step>,
    /// Frames that wait for a place in the ring, by their number.
    waiting: VecDeque<(u64, F)>,
    /// Frames sent, by their number, whose receipt is out.
    open: VecDeque<(u64, F)>,
    /// The number of the last frame taken.
    last: u64,
    /// Frames of the run heard last that the silo has not answered yet.
    held: Vec<u64>,
    /// Receipts for that run that wait for a place in the ring.
    owed: VecDeque<Receipt>,
}

impl<F> Side<F> {
    /// The side of run `me`. It greets as it [goes on](Self::go_on).
    pub(crate) fn new(me: u64) -> Self {
        Self {
            me,
            heard: None,
            up: false,
            greeting: Greeting::Unwritten,
            phase: Phase::Carrying,
            script: [Step::ForgetLeaves, Step::Retract, Step::Greet(None)].into(),
            waiting: VecDeque::new(),
            open: VecDeque::new(),
            last: 0,
            held: Vec::new(),
            owed: VecDeque::new(),
        }
    }

    /// The run that frames can be sent to.
    pub(crate) const fn peer(&self) -> Option<u64> {
        if self.up { self.heard } else { None }
    }

    /// Whether this run left, after which it does nothing.
    pub(crate) const fn has_ended(&self) -> bool {
        matches!(self.phase, Phase::Ended)
    }

    /// The frames that wait for a place in the ring.
    pub(crate) fn waiting(&self) -> impl Iterator<Item = &F> {
        self.waiting.iter().map(|(_, kept)| kept)
    }

    fn first<const K: usize>(&mut self, steps: [Step; K]) {
        for step in steps.into_iter().rev() {
            self.script.push_front(step);
        }
    }

    /// The silo drained: leave, once what is under way is done.
    pub(crate) const fn stop(&mut self) {
        self.phase = Phase::Replies(self.last);
    }

    /// Somebody says that `run` of the other core ended without leaving.
    pub(crate) fn gone(&mut self, run: u64) {
        if !self.has_ended() {
            self.script.push_back(Step::HelloBeforeGone(run));
        }
    }

    /// Take a frame for the run `to`, which is settled from now on.
    pub(crate) fn take<W: Wires<Kept = F>>(&mut self, w: &mut W, to: u64, kept: F) {
        if self.peer() == Some(to) {
            self.last += 1;
            self.waiting.push_back((self.last, kept));
        } else {
            w.settle(to, kept, NEVER_RAN);
        }
    }

    /// The silo said whether it took the frame of `arrival`.
    pub(crate) fn answered(&mut self, arrival: Arrival, taken: Result<(), Declined>) {
        let Arrival { from, number } = arrival;
        if self.heard == Some(from)
            && let Some(at) = self.held.iter().position(|held| *held == number)
        {
            let _answered = self.held.swap_remove(at);
            self.owed.push_back(Receipt {
                to: from,
                number,
                taken,
            });
        }
    }

    /// Give up the frames that wait and whose time ran out, and answer whether
    /// there was one.
    pub(crate) fn expire<W: Wires<Kept = F>>(&mut self, w: &mut W) -> bool {
        let Some(to) = self.heard else { return false };
        let before = self.waiting.len();
        while let Some(at) = self.waiting.iter().position(|(_, kept)| w.late(kept))
            && let Some((_, kept)) = self.waiting.remove(at)
        {
            w.settle(to, kept, Fate::Unreachable);
        }
        self.waiting.len() < before
    }

    /// Do one thing that there is to do, and answer whether there was any.
    pub(crate) fn step<W: Wires<Kept = F>>(&mut self, w: &mut W) -> bool {
        self.go_on(w)
            || !self.has_ended()
                && (self.hello(w)
                    || self.left(w)
                    || self.receipt(w)
                    || self.entry(w)
                    || self.give(w)
                    || self.send(w)
                    || self.wind_up(w))
    }

    /// Do the next step of what was begun. Until this answers `false`, call
    /// none of the methods below.
    fn go_on<W: Wires<Kept = F>>(&mut self, w: &mut W) -> bool {
        let Some(step) = self.script.pop_front() else {
            return false;
        };
        match step {
            Step::ForgetLeaves => {
                if w.left().is_some() {
                    self.first([step]);
                }
            }
            Step::LeavesBefore(hello, own) => match w.left() {
                Some(leave) if leave.from == hello.from => {
                    self.first([Step::LeavesBefore(hello, Some(leave))]);
                }
                Some(leave) => self.first([Step::Left(leave), step]),
                None => {
                    if let Some(leave) = own {
                        self.first([Step::Left(leave)]);
                    }
                    self.first([Step::Heard(hello)]);
                }
            },
            Step::Heard(hello) => {
                if self.heard != Some(hello.from) {
                    self.first([
                        Step::Receipts,
                        Step::Over { clean: false },
                        Step::Retract,
                        Step::Greet(Some(hello.from)),
                        step,
                    ]);
                } else if hello.heard == Some(self.me) {
                    self.up = true;
                }
            }
            Step::Left(Leave { from, clean }) => {
                if self.heard == Some(from) {
                    self.first([Step::Receipts, Step::Over { clean }]);
                }
            }
            Step::HelloBeforeGone(run) => match w.hello() {
                Some(hello) => self.first([Step::LeavesBefore(hello, None), step]),
                None => self.first([Step::LeavesBeforeGone(run)]),
            },
            Step::LeavesBeforeGone(run) => match w.left() {
                Some(leave) => self.first([Step::Left(leave), step]),
                None if self.heard == Some(run) => {
                    self.first([Step::Receipts, Step::Over { clean: false }]);
                }
                None => {}
            },
            Step::Receipts => {
                if self.receipt(w) {
                    self.first([step]);
                }
            }
            Step::Over { clean } => self.over(w, clean),
            Step::Retract => self.retract(w.door()),
            Step::Greet(heard) => {
                self.heard = heard;
                if self.greeting == Greeting::Unwritten {
                    self.greeting = Greeting::Written;
                }
                w.door().greet(Hello {
                    from: self.me,
                    heard,
                });
            }
            Step::Leave => self.leave(w.door(), true),
            Step::Ended => {
                self.phase = Phase::Ended;
                self.script.clear();
            }
        }
        true
    }

    /// Take back the greeting of this core. Only this side writes them, so one
    /// of this run that is not there any more was read.
    pub(crate) fn retract(&mut self, door: &mut impl Door) {
        let unread = door.retract().is_some();
        if self.greeting == Greeting::Written {
            self.greeting = if unread {
                Greeting::Unwritten
            } else {
                Greeting::Noticed
            };
        }
    }

    /// Leave, if the other core knows of this run and it did not leave yet.
    /// The greeting was just taken back.
    pub(crate) fn leave(&mut self, door: &mut impl Door, clean: bool) {
        if self.greeting == Greeting::Noticed {
            self.greeting = Greeting::Unwritten;
            door.leave(Leave {
                from: self.me,
                clean,
            });
        }
    }

    /// The run heard last is over, as is what waited for it.
    fn over<W: Wires<Kept = F>>(&mut self, w: &mut W, clean: bool) {
        self.up = false;
        let Some(run) = self.heard.take() else {
            return;
        };
        let unread = if clean { NEVER_RAN } else { Fate::Unknown };
        for (_, kept) in self.open.drain(..) {
            w.settle(run, kept, unread);
        }
        for (_, kept) in self.waiting.drain(..) {
            w.settle(run, kept, NEVER_RAN);
        }
        self.held.clear();
        self.owed.clear();
    }

    /// Read a greeting.
    fn hello<W: Wires<Kept = F>>(&mut self, w: &mut W) -> bool {
        let Some(hello) = w.hello() else { return false };
        self.first([Step::LeavesBefore(hello, None)]);
        true
    }

    /// Read a leave.
    fn left<W: Wires<Kept = F>>(&mut self, w: &mut W) -> bool {
        let Some(leave) = w.left() else { return false };
        self.first([Step::Left(leave)]);
        true
    }

    /// Read a receipt. One for an earlier run, or for a frame that was settled
    /// already, counts for nothing.
    fn receipt<W: Wires<Kept = F>>(&mut self, w: &mut W) -> bool {
        let Some(receipt) = w.receipt() else {
            return false;
        };
        if receipt.to == self.me
            && let Some(run) = self.heard
            && let Some(at) = self.open.iter().position(|(n, _)| *n == receipt.number)
            && let Some((_, kept)) = self.open.remove(at)
        {
            w.settle(run, kept, fate(receipt.taken));
        }
        true
    }

    /// Read a frame. One for an earlier run is dropped: the side that sent it
    /// settles it as it hears of this run or of the end of that one. One of an
    /// earlier run for this one is handed over, and nobody waits for its
    /// receipt.
    fn entry<W: Wires<Kept = F>>(&mut self, w: &mut W) -> bool {
        if !matches!(self.phase, Phase::Carrying | Phase::Replies(_)) {
            return false;
        }
        let Some(entry) = w.entry() else {
            return false;
        };
        let Entry {
            from,
            to,
            number,
            frame,
        } = entry;
        if to == self.me {
            if self.heard == Some(from) {
                self.held.push(number);
            }
            w.arrive(Arrival { from, number }, frame);
        }
        true
    }

    /// Give a receipt, and answer whether one was given.
    fn give<W: Wires<Kept = F>>(&mut self, w: &mut W) -> bool {
        let given = self.owed.pop_front_if(|receipt| w.give(*receipt));
        given.is_some()
    }

    /// Send a frame that waits, and answer whether one left the queue.
    fn send<W: Wires<Kept = F>>(&mut self, w: &mut W) -> bool {
        let Some(to) = self.peer() else { return false };
        // Asked first, as a frame that finds no room was copied in vain.
        if self.waiting.is_empty() || !w.has_room() {
            return false;
        }
        let Some((number, kept)) = self.waiting.pop_front() else {
            return false;
        };
        let Some(frame) = w.depart(&kept) else {
            w.settle(to, kept, Fate::Unreachable);
            return true;
        };
        w.send(Entry {
            from: self.me,
            to,
            number,
            frame,
        });
        self.open.push_back((number, kept));
        true
    }

    /// Begin the next phase of the end once this one is done. Once the other
    /// run is over nothing is left of either.
    fn wind_up<W: Wires<Kept = F>>(&mut self, w: &mut W) -> bool {
        match self.phase {
            Phase::Replies(until) => {
                let mut kept = self.open.iter().chain(&self.waiting);
                if kept.any(|(number, kept)| *number <= until && w.replies(kept)) {
                    return false;
                }
                self.phase = Phase::Answers;
            }
            Phase::Answers => {
                if !self.held.is_empty() || !self.owed.is_empty() {
                    return false;
                }
                self.phase = Phase::Leaving;
                self.first([
                    Step::Receipts,
                    Step::Retract,
                    Step::Leave,
                    Step::Over { clean: false },
                    Step::Ended,
                ]);
            }
            Phase::Carrying | Phase::Leaving | Phase::Ended => return false,
        }
        true
    }
}
