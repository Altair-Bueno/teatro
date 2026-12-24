//! An item, two silos and the server, in every order of the events that can
//! reach them.
//!
//! The server gives the item to one silo at a time, and to another once it is
//! given back or its ack wait passed. Time moves in thirds of the ack wait. A
//! message to the server arrives, late or in time, or is lost, and so may be
//! the confirmation of an acknowledgement. A silo may die. The server may die
//! and forget that the item was settled, as one without replicas does.
//!
//! As seen on nats-server 2.14.11, a late acknowledgement settles the item, and
//! a late negative one has it handed out again while another silo works on it.
//! So a silo sends a negative one only while, as far as it knows, its ack wait
//! has not passed. It counts from when it looked at the item: one that hung
//! while the item waited in its connection may still send a late one, which
//! repeats the item.
//!
//! Left out: a silo that is given an item it still works on, a progress that
//! arrives later than in the step it is sent in, two negative acknowledgements
//! under way at once, and an acknowledgement that arrives after its silo
//! stopped waiting for it or died. So is an operator who deletes the item or
//! its consumer: a silo sees that as a server that confirms nothing.

use core::iter;
use core::time::Duration;
use std::collections::HashSet;

use teatro_silo::HandedOut;

use super::Event;
use super::Item;
use super::Send;
use super::heard_of;
use super::left_to_give_back;

const SILOS: usize = 2;
/// The ack wait, in the steps in which time moves.
const WAIT: u8 = 3;
/// One such step, and the ack wait, on the clock of a silo.
const STEP: Duration = Duration::from_secs(1);
const ACK_WAIT: Duration = Duration::from_secs(3);
/// What that clock shows at every step: the model counts back from there.
const NOW: Duration = Duration::from_secs(100);

/// What becomes of an acknowledgement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fate {
    Confirmed,
    /// It arrives, but its confirmation is lost.
    Unheard,
    Lost,
}

#[derive(Debug, Clone, Copy)]
enum Step {
    Pull {
        silo: usize,
    },
    /// A silo that shuts down gets the item, as it was on its way there, and
    /// gives it back without a word to its subscribers. One that began the
    /// item goes on as if it did not shut down.
    Refuse {
        arrives: bool,
    },
    /// A silo ends handing the item out. If what it sends does not arrive now,
    /// it does at a later [`Step::Return`], or never.
    End {
        silo: usize,
        ended: HandedOut,
        arrives: bool,
    },
    Answer {
        silo: usize,
        fate: Fate,
    },
    /// A third of the ack wait passes, and a progress sent then arrives or not.
    Third {
        arrives: bool,
    },
    /// A negative acknowledgement arrives late.
    Return,
    /// The server dies and forgets that the item was settled.
    Forget,
    /// A silo dies, and another takes its place.
    Crash {
        silo: usize,
    },
}

/// The item as the server has it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Kept {
    Waiting,
    /// Given to the silo `by`, or to one that refuses it, and last heard of so
    /// many thirds of the ack wait ago.
    Held {
        by: Option<usize>,
        thirds: u8,
    },
    Settled,
}

/// Whether the item may be given to a silo.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Giving {
    /// It may: no silo had it, or the last one refused it.
    Free,
    /// It may not: a silo had it and nothing went wrong.
    Given,
    /// It may again and again: a silo died with it, the server forgot it, or a
    /// message about it was lost or late.
    Faulted,
}

/// The work of one silo on the item.
#[derive(Clone, PartialEq, Eq, Hash)]
struct Work {
    item: Item,
    /// How handing out ended, or `None` while it is under way.
    ended: Option<HandedOut>,
    /// Whether an acknowledgement is on its way.
    asked: bool,
    /// How many thirds of the ack wait ago the server last heard of the item,
    /// as far as the silo knows: no more than all of them.
    silent: u8,
    /// Whether the ack wait passed while the server counted on the silo, which
    /// cannot see it.
    expired: bool,
}

impl Work {
    fn heard(&self) -> Duration {
        NOW.saturating_sub(STEP * self.silent.into())
    }

    /// A sign of progress sent now is confirmed at once.
    fn confirmed(&mut self) {
        if heard_of(self.heard(), NOW, NOW, ACK_WAIT) == NOW {
            self.silent = 0;
        }
    }

    fn may_give_back(&self) -> bool {
        !left_to_give_back(self.heard(), NOW, ACK_WAIT).is_zero()
    }
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct Stored {
    kept: Kept,
    works: [Option<Work>; SILOS],
    giving: Giving,
    /// Whether a negative acknowledgement may still arrive.
    returning: bool,
}

impl Stored {
    fn new() -> Self {
        Self {
            kept: Kept::Waiting,
            works: [None, None],
            giving: Giving::Free,
            returning: false,
        }
    }

    fn steps(&self) -> Vec<Step> {
        let mut steps = vec![];
        for silo in 0..SILOS {
            if self.works[silo].is_some() {
                steps.push(Step::Crash { silo });
            } else if self.kept == Kept::Waiting {
                steps.push(Step::Pull { silo });
            }
            if self.works_on(silo) {
                let ends = [
                    (HandedOut::Done, true),
                    (HandedOut::Again, true),
                    (HandedOut::Again, false),
                ];
                steps.extend(ends.map(|(ended, arrives)| Step::End {
                    silo,
                    ended,
                    arrives,
                }));
            }
            if self.asked(silo) {
                let fates = [Fate::Confirmed, Fate::Unheard, Fate::Lost];
                steps.extend(fates.map(|fate| Step::Answer { silo, fate }));
            }
        }
        steps.extend([true, false].map(|arrives| Step::Third { arrives }));
        if self.kept == Kept::Waiting {
            steps.extend([true, false].map(|arrives| Step::Refuse { arrives }));
        }
        if self.returning {
            steps.push(Step::Return);
        }
        if self.kept == Kept::Settled {
            steps.push(Step::Forget);
        }
        steps
    }

    fn after(&self, step: Step) -> Result<Self, Wrong> {
        let mut next = self.clone();
        match step {
            Step::Pull { silo } => next.pull(silo)?,
            Step::Refuse { arrives } => {
                next.kept = Kept::Held {
                    by: None,
                    thirds: 0,
                };
                if arrives {
                    next.hand_out_again();
                } else {
                    next.giving = Giving::Faulted;
                    next.returning = true;
                }
            }
            Step::End {
                silo,
                ended,
                arrives,
            } => next.tell(silo, Event::Ended(ended), arrives)?,
            Step::Answer { silo, fate } => next.answer(silo, fate)?,
            Step::Third { arrives } => next.third(arrives)?,
            Step::Return => {
                next.returning = false;
                next.hand_out_again();
            }
            Step::Forget => {
                next.giving = Giving::Faulted;
                next.kept = Kept::Waiting;
            }
            Step::Crash { silo } => {
                next.works[silo] = None;
                next.giving = Giving::Faulted;
            }
        }
        Ok(next)
    }

    fn pull(&mut self, silo: usize) -> Result<(), Wrong> {
        ensure(
            self.giving != Giving::Given,
            "handed out twice without a fault",
        )?;
        if self.giving == Giving::Free {
            self.giving = Giving::Given;
        }
        self.kept = Kept::Held {
            by: Some(silo),
            thirds: 0,
        };
        self.works[silo] = Some(Work {
            item: Item::new(),
            ended: None,
            asked: false,
            silent: 0,
            expired: false,
        });
        Ok(())
    }

    /// Tell the item of a silo what happened, and do what it says.
    fn tell(&mut self, silo: usize, event: Event, arrives: bool) -> Result<(), Wrong> {
        let Some(work) = &mut self.works[silo] else {
            return Ok(());
        };
        if let Event::Ended(ended) = event {
            work.ended = Some(ended);
            if ended == HandedOut::Again && self.giving == Giving::Given {
                self.giving = Giving::Free;
            }
        }
        let send = work.item.on(event);
        match send {
            Send::Nothing => return Ok(()),
            Send::Progress => {
                if !arrives {
                    self.giving = Giving::Faulted;
                    return Ok(());
                }
                // The server confirms it whoever has the item now.
                work.confirmed();
                if let Kept::Held { thirds, .. } = &mut self.kept {
                    *thirds = 0;
                }
                return Ok(());
            }
            Send::Acknowledge => {
                work.asked = true;
                let done = work.ended == Some(HandedOut::Done);
                return ensure(done, "acknowledged what was not handed out");
            }
            Send::GiveBack | Send::Leave => {}
        }
        let gives_back = send == Send::GiveBack && work.may_give_back();
        let Work {
            item,
            ended,
            expired,
            ..
        } = work.clone();
        self.works[silo] = None;
        ensure(ended.is_some(), "stopped handing out before the end")?;
        ensure(
            (send == Send::GiveBack) == (ended == Some(HandedOut::Again)),
            "gave back the wrong item, or not the right one",
        )?;
        if gives_back {
            ensure(!expired, "gave back what another silo may have")?;
            if arrives {
                self.hand_out_again();
            } else {
                self.giving = Giving::Faulted;
                self.returning = true;
            }
        }
        stays_over(&item)
    }

    /// The server takes a negative acknowledgement, whoever has the item now.
    fn hand_out_again(&mut self) {
        if matches!(self.kept, Kept::Held { .. }) {
            self.kept = Kept::Waiting;
        }
    }

    /// The acknowledgement of a silo meets its fate.
    fn answer(&mut self, silo: usize, fate: Fate) -> Result<(), Wrong> {
        if let Some(work) = &mut self.works[silo] {
            work.asked = false;
        }
        if fate != Fate::Lost {
            self.kept = Kept::Settled;
        }
        if fate == Fate::Confirmed {
            self.tell(silo, Event::Confirmed, true)?;
            return ensure(self.works[silo].is_none(), "kept after it was confirmed");
        }
        self.giving = Giving::Faulted;
        self.tell(silo, Event::Unconfirmed, true)
    }

    fn third(&mut self, arrives: bool) -> Result<(), Wrong> {
        if let Kept::Held { thirds, .. } = &mut self.kept {
            *thirds += 1;
        }
        for work in self.works.iter_mut().flatten() {
            work.silent = WAIT.min(work.silent + 1);
        }
        for silo in 0..SILOS {
            if self.asked(silo) {
                self.giving = Giving::Faulted;
            }
            self.tell(silo, Event::Due, arrives)?;
        }
        if let Kept::Held { by, thirds: WAIT } = self.kept {
            self.kept = Kept::Waiting;
            if let Some(work) = by.and_then(|silo| self.works[silo].as_mut()) {
                work.expired = true;
            }
        }
        Ok(())
    }

    fn asked(&self, silo: usize) -> bool {
        self.works[silo].as_ref().is_some_and(|work| work.asked)
    }

    fn works_on(&self, silo: usize) -> bool {
        self.works[silo]
            .as_ref()
            .is_some_and(|work| work.ended.is_none())
    }

    /// Every silo hands the item out to the end, and then the server answers
    /// nothing, or each acknowledgement is `lost` and the silo told so: once
    /// the ack wait passed, no silo has the item and another may get it.
    fn comes_to_an_end(mut self, lost: bool) -> Result<(), Wrong> {
        for silo in 0..SILOS {
            if self.works_on(silo) {
                self.tell(silo, Event::Ended(HandedOut::Done), true)?;
            }
        }
        for _ in 0..WAIT {
            for silo in 0..SILOS {
                if lost && self.asked(silo) {
                    self.answer(silo, Fate::Lost)?;
                }
            }
            self.third(true)?;
        }
        ensure(self.works.iter().all(Option::is_none), "never ended")?;
        ensure(!matches!(self.kept, Kept::Held { .. }), "stuck")
    }

    /// What holds whatever happened so far.
    fn check(&self) -> Result<(), Wrong> {
        self.clone().comes_to_an_end(false)?;
        self.clone().comes_to_an_end(true)
    }
}

/// What was done with an item that must not be.
type Wrong = &'static str;

fn ensure(holds: bool, wrong: Wrong) -> Result<(), Wrong> {
    if holds { Ok(()) } else { Err(wrong) }
}

fn stays_over(item: &Item) -> Result<(), Wrong> {
    let events = [
        Event::Due,
        Event::Ended(HandedOut::Done),
        Event::Ended(HandedOut::Again),
        Event::Confirmed,
        Event::Unconfirmed,
    ];
    let quiet = events
        .into_iter()
        .all(|event| item.clone().on(event) == Send::Nothing);
    ensure(quiet, "went on after it was over")
}

/// What became of the item, and the step that first led there from an earlier
/// one.
type Found = (Stored, Option<(usize, Step)>);

fn path(found: &[Found], last: usize) -> Vec<Step> {
    let back = iter::successors(found[last].1, |(from, _)| found[*from].1);
    let mut steps: Vec<Step> = back.map(|(_, step)| step).collect();
    steps.reverse();
    steps
}

/// Breaking [`Item`], or what a silo counts with, shows as:
///
/// - "acknowledged what was not handed out": it acknowledges while still at
///   work, or takes `Again` for `Done`;
/// - "handed out twice without a fault": it sends no progress, or no
///   acknowledgement of an item that is done;
/// - "stopped handing out before the end": it leaves or gives back an item at
///   work;
/// - "gave back the wrong item, or not the right one": it leaves after `Again`,
///   or gives back an item that is done;
/// - "gave back what another silo may have": [`heard_of`] counts a confirmation
///   that came too late, or [`left_to_give_back`] allows too long;
/// - "kept after it was confirmed" and "went on after it was over": as they
///   say;
/// - "never ended": it waits for a server that does not answer, or counts the
///   ack wait anew with each acknowledgement;
/// - "stuck": it sends progress while it waits for a confirmation, which keeps
///   the item from other silos although the acknowledgement was lost.
#[test]
fn no_order_of_events_loses_an_item_or_repeats_it_without_a_fault() {
    let first = Stored::new();
    let mut seen = HashSet::from([first.clone()]);
    let mut found: Vec<Found> = vec![(first, None)];
    let mut at = 0;
    while let Some((stored, _)) = found.get(at) {
        let mut new = vec![];
        for step in stored.steps() {
            let next = stored.after(step).and_then(|next| {
                let unseen = seen.insert(next.clone());
                if unseen {
                    next.check()?;
                }
                Ok(unseen.then_some((next, Some((at, step)))))
            });
            match next {
                Ok(next) => new.extend(next),
                Err(wrong) => panic!("{wrong}: {step:?} after {:?}", path(&found, at)),
            }
        }
        found.extend(new);
        at += 1;
    }
    assert!(seen.len() > 100, "only {} states", seen.len());
}

/// Catches an acknowledgement that is not sent again, and an item left before
/// its ack wait passed, which the model lets pass.
#[test]
fn an_acknowledgement_is_repeated_until_the_ack_wait_passed() {
    let mut item = Item::new();
    let events = [
        Event::Ended(HandedOut::Done),
        Event::Unconfirmed,
        Event::Due,
        Event::Unconfirmed,
        Event::Due,
        Event::Unconfirmed,
        Event::Due,
    ];
    let expected = [
        Send::Acknowledge,
        Send::Acknowledge,
        Send::Nothing,
        Send::Acknowledge,
        Send::Nothing,
        Send::Acknowledge,
        Send::Leave,
    ];
    assert_eq!(events.map(|event| item.on(event)), expected);
}
