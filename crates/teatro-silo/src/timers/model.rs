//! One timer of a reminder grain in every order of the events that can reach
//! it: what [`Reminders`] promises of a message that expires holds after
//! each.
//!
//! Time moves in steps, and a [`Due`](super::Due) may come at any of them,
//! early, late or twice. A firing leaves or does not, and its outcome comes
//! at any later step, in any order, or never; at most two are still to come
//! at once. The table may be copied, as by
//! a store that a new activation reads, and the timer started again once, or
//! stopped.
//!
//! Left out: a table of several timers, which
//! `the_kept_deadline_is_the_earliest_of_the_table` looks at, and a silo that
//! does not know the time.

extern crate std;

use alloc::vec;
use alloc::vec::Vec;
use core::time::Duration;
use std::collections::HashSet;

use rstest::rstest;
use teatro::CallError;
use teatro::runtime::Acknowledgement;
use teatro::system::ReminderName;
use teatro::system::Schedule;

use super::Entry;
use super::Fired;
use super::Firing;
use super::Reminders;
use super::Request;
use super::Table;
use super::TableTime;
use super::Timing;
use crate::binding::Capacity;
use crate::config::FiringConfig;
use crate::config::Pacing;

#[teatro::interface(
    name = "model.timed",
    version = 1,
    key = u32,
    placement = teatro::Anywhere,
    derive(Debug, Clone, Copy, PartialEq, Eq),
    mailbox(derive(Debug, Clone)),
)]
trait TimedApi {
    fn tick();
}

const NAME: ReminderName = ReminderName::new("modelled");
/// The last step of time, late enough for every timer to retry past the
/// longest time to live.
const LAST: u64 = 10;
const RETRY: u64 = 2;
const ACK_WAIT: u64 = 4;
const PERIOD: u64 = 4;
/// How far the binding's monotonic clock is ahead of the table's.
const CLOCK: u64 = 1_000;

const fn ms(steps: u64) -> Duration {
    Duration::from_millis(steps)
}

const fn at(step: u64) -> TableTime {
    TableTime::at(ms(step))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    OneShot,
    Periodic(Pacing),
}

/// What does not change while a timer is modelled.
#[derive(Debug, Clone, Copy)]
struct Setting {
    kind: Kind,
    ttl: Option<u64>,
    attempts: Capacity,
    outlives_silo: bool,
    decodes: bool,
}

impl Setting {
    fn timing(&self) -> Timing {
        let firings = FiringConfig::builder()
            .retry_every(ms(RETRY))
            .retry_max(ms(RETRY * 2))
            .ack_wait(ms(ACK_WAIT))
            .attempts(self.attempts)
            .build();
        let (schedule, pacing) = match self.kind {
            Kind::OneShot => (Schedule::once(ms(1)), Pacing::FixedRate),
            Kind::Periodic(pacing) => (Schedule::every(ms(PERIOD)).starting_after(ms(1)), pacing),
        };
        (schedule, self.ttl.map(ms), pacing, firings)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Event {
    Tick,
    /// A `Due`, and whether what it fires leaves.
    Due {
        leaves: bool,
    },
    /// The outcome of the firing sent at this place of [`World::flying`].
    Outcome(usize, Result<Acknowledgement, CallError>),
    Copy,
    StartAgain,
    Stop,
}

/// A firing whose outcome has not come yet.
#[derive(Debug, Clone, Copy)]
struct Flying {
    firing: Firing,
    sent: u64,
}

/// How a one-shot ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum End {
    Handled,
    GivenUp,
    Stopped,
}

struct World {
    setting: Setting,
    now: u64,
    reminders: Reminders<TimedApi, ()>,
    flying: Vec<Flying>,
    /// When what the last firing delivers expires; a periodic timer's before
    /// it first fired never does.
    expires: Option<u64>,
    /// Whether some firing of this start may have run, as far as anybody
    /// could tell the reminder grain.
    may_have_run: bool,
    ended: Option<End>,
    again: bool,
    events: Vec<Event>,
}

impl World {
    fn new(setting: Setting) -> Self {
        let mut world = Self {
            setting,
            now: 0,
            reminders: Reminders::default(),
            flying: vec![],
            expires: None,
            may_have_run: false,
            ended: None,
            again: false,
            events: vec![],
        };
        world.start();
        world
    }

    fn start(&mut self) {
        let armed = self.reminders.number(at(self.now));
        let timing = self.setting.timing();
        let request = Request::Typed(());
        let entry = Entry::started(armed, at(self.now), timing, request);
        self.reminders.table.insert(NAME, entry);
        self.expires = match self.setting.kind {
            Kind::OneShot => self.setting.ttl.map(|ttl| self.now + 1 + ttl),
            Kind::Periodic(_) => None,
        };
        self.may_have_run = false;
        self.ended = None;
    }

    /// This world as it is, unlike a copy of its table that a store keeps.
    fn same(&self) -> Self {
        let Reminders {
            table,
            numbered,
            told,
            interface,
        } = &self.reminders;
        Self {
            reminders: Reminders {
                table: Table {
                    entries: table.entries.clone(),
                    earliest: table.earliest,
                },
                numbered: *numbered,
                told: *told,
                interface: *interface,
            },
            flying: self.flying.clone(),
            events: self.events.clone(),
            ..*self
        }
    }

    fn entry(&self) -> Option<&Entry<()>> {
        self.reminders.table.entries.get(&NAME)
    }

    /// What tells two worlds apart: firings by whether they are the one the
    /// table waits for, as their numbers only have to differ.
    fn key(&self) -> impl Eq + core::hash::Hash + use<> {
        let entry = self.entry().map(|entry| {
            let nanos = |time: Option<TableTime>| time.map(TableTime::nanos);
            (
                [entry.due, entry.expires, entry.again, entry.counted].map(nanos),
                nanos(entry.flight.map(|flight| flight.until)),
                (entry.attempts, entry.ran, entry.failures),
            )
        });
        let current = self.entry().map(|entry| (entry.armed, entry.flight));
        let flying: Vec<_> = self
            .flying
            .iter()
            .map(|flying| {
                let ours = current.is_some_and(|(armed, _)| armed == flying.firing.armed);
                let awaited = current
                    .and_then(|(_, flight)| flight)
                    .is_some_and(|flight| flight.firing == flying.firing.number);
                (flying.sent, ours, awaited)
            })
            .collect();
        let model = (self.expires, self.may_have_run, self.ended);
        (self.now, entry, flying, model, self.again)
    }

    fn events(&self) -> Vec<Event> {
        let mut events = vec![Event::Due { leaves: true }, Event::Due { leaves: false }];
        if self.now < LAST {
            events.push(Event::Tick);
        }
        if self.setting.outlives_silo {
            events.push(Event::Copy);
        }
        if !self.again {
            events.extend([Event::StartAgain, Event::Stop]);
        }
        for place in 0..self.flying.len() {
            events.extend(
                [
                    Ok(Acknowledgement::Handled),
                    Ok(Acknowledgement::Failed),
                    Err(CallError::Refused),
                    Err(CallError::NoReply),
                ]
                .map(|outcome| Event::Outcome(place, outcome)),
            );
        }
        events
    }

    fn after(&self, event: Event) -> Result<Self, Wrong> {
        let mut next = self.same();
        next.events.push(event);
        match event {
            Event::Tick => next.now += 1,
            Event::Due { leaves } => next.due(leaves)?,
            Event::Outcome(place, outcome) => next.hear(place, outcome),
            Event::Copy => next.copy(),
            Event::StartAgain => {
                next.start();
                next.again = true;
            }
            Event::Stop => {
                next.reminders.table.remove(NAME);
                next.ended = next.ended.or(Some(End::Stopped));
                next.again = true;
            }
        }
        next.check()?;
        Ok(next)
    }

    /// Go on with a copy, for which a firing only counted may have been sent.
    fn copy(&mut self) {
        let counted = self.entry().and_then(|entry| {
            let flight = entry.flight.filter(|_| entry.counted.is_some())?;
            let firing = Firing {
                name: NAME,
                armed: entry.armed,
                number: flight.firing,
            };
            let sent = flight.until.nanos() / 1_000_000 - ACK_WAIT;
            Some(Flying { firing, sent })
        });
        self.flies(counted);
        self.reminders = self.reminders.clone();
    }

    /// Take in a firing whose outcome is still to come. That of all but the
    /// last two never does.
    fn flies(&mut self, firing: Option<Flying>) {
        self.flying.extend(firing);
        if self.flying.len() > 2 {
            let Flying { firing, sent } = self.flying[0];
            let ours = self.ours().any(|flying| flying.firing == firing);
            self.may_have_run |= ours && sent + ACK_WAIT <= self.now;
            self.flying.remove(0);
        }
    }

    /// The firings of the start the table knows, or knew last.
    fn ours(&self) -> impl Iterator<Item = &Flying> {
        let armed = self.entry().map(|entry| entry.armed);
        self.flying
            .iter()
            .filter(move |flying| armed == Some(flying.firing.armed))
    }

    /// The period that a firing now stands for, if one is due: the last one
    /// that passed, found one by one, or the one due with a fixed delay.
    fn period_due(&self) -> Option<u64> {
        let due = self.entry()?.due?.nanos() / 1_000_000;
        let Kind::Periodic(pacing) = self.setting.kind else {
            return None;
        };
        let passed = (due..=self.now).step_by(usize::try_from(PERIOD).unwrap());
        match pacing {
            Pacing::FixedRate => passed.last(),
            Pacing::FixedDelay => passed.take(1).last(),
        }
    }

    fn due(&mut self, leaves: bool) -> Result<(), Wrong> {
        if let Some(period) = self.period_due() {
            self.expires = self.setting.ttl.map(|ttl| period + ttl);
        }
        let expired = self.expires.is_some_and(|expires| expires <= self.now);
        let overdue = self.ours().any(|flying| flying.sent + ACK_WAIT <= self.now);
        let awaited = self.ours().any(|flying| flying.sent + ACK_WAIT > self.now);
        let limit = self.setting.attempts.limit();
        let kept = self.entry().is_some();
        let fires = self.entry().is_some_and(|entry| {
            let ripe = [entry.due, entry.again].into_iter().flatten();
            entry.flight.is_none()
                && ripe.min().is_some_and(|ripe| ripe <= at(self.now))
                && limit.is_none_or(|limit| entry.period.is_some() || entry.attempts < limit)
        });
        self.may_have_run |= overdue;
        let decodes = self.setting.decodes;
        let fire = self.reminders.fire(
            at(self.now),
            ms(CLOCK + self.now),
            self.setting.outlives_silo,
            |_: &Request<()>| decodes.then_some(()),
        );
        ensure(
            kept || fire.firings.is_empty(),
            "a timer that is gone fired",
        )?;
        ensure(kept || fire.given_up.is_empty(), "given up again")?;
        ensure(expired || fire.skipped.is_empty(), "skipped in time")?;
        let counted = self.entry().is_some_and(|entry| entry.counted.is_some());
        ensure(
            !fires || expired || !decodes || counted || !fire.firings.is_empty(),
            "not sent although it is due and worth it",
        )?;
        for timer in &fire.given_up {
            let spent = limit.is_some_and(|limit| timer.attempts >= limit);
            ensure(self.setting.kind == Kind::OneShot, "a periodic one ended")?;
            ensure(expired || spent, "given up too early")?;
            ensure(!awaited, "given up while a firing may still be handled")?;
            ensure(
                timer.ran || !self.may_have_run,
                "told as refused, although it may have run",
            )?;
            ensure(
                !timer.ran || self.may_have_run,
                "told as lost, although nothing can have run",
            )?;
            self.ended = Some(End::GivenUp);
        }
        for sending in fire.firings {
            ensure(decodes, "a message nobody can decode was sent")?;
            ensure(!expired, "sent although it expired")?;
            let left = self.expires.map(|expires| ms(CLOCK + expires));
            ensure(sending.deadline == left, "sent with another deadline")?;
            ensure(
                left.is_none_or(|left| sending.until <= left),
                "waits to leave for longer than it is worth",
            )?;
            if leaves {
                self.flies(Some(Flying {
                    firing: sending.firing,
                    sent: self.now,
                }));
            } else {
                self.reminders.unsent(sending.firing, at(self.now));
            }
        }
        let wake = self
            .entry()
            .filter(|entry| entry.counted.is_none())
            .and_then(Entry::wake);
        ensure(
            wake.is_none_or(|wake| wake > at(self.now)),
            "woken again at once",
        )
    }

    fn hear(&mut self, place: usize, outcome: Result<Acknowledgement, CallError>) {
        let Flying { firing, .. } = self.flying.remove(place);
        let ours = self
            .entry()
            .is_some_and(|entry| entry.armed == firing.armed);
        self.reminders
            .fired(Fired { firing, outcome }, Some(at(self.now)));
        if !ours {
            return;
        }
        match outcome {
            Ok(Acknowledgement::Handled) if self.setting.kind == Kind::OneShot => {
                self.ended = Some(End::Handled);
            }
            Ok(_) | Err(CallError::NoReply) => self.may_have_run = true,
            Err(CallError::Refused) => {}
        }
    }

    /// What holds between any two events.
    fn check(&self) -> Result<(), Wrong> {
        let Some(entry) = self.entry() else {
            return ensure(self.ended.is_some(), "a timer went without a word");
        };
        ensure(self.ended.is_none(), "a timer that ended is kept")?;
        let waits = entry.flight.is_none() && self.setting.kind == Kind::OneShot;
        let Some(expires) = self.expires.filter(|_| waits) else {
            return Ok(());
        };
        ensure(
            entry.wake().is_some_and(|wake| wake <= at(expires)),
            "not looked at when it expires",
        )
    }

    /// Let the clock wake the timer whenever it asks, nothing else happening,
    /// until long after it expired.
    fn settle(mut self) -> Result<(), Wrong> {
        for _ in 0..40 {
            let Some(wake) = self.entry().and_then(Entry::wake) else {
                break;
            };
            self.now = self.now.max(wake.nanos() / 1_000_000);
            self.due(true)?;
            self.check()?;
        }
        let limited = self.setting.decodes && self.setting.attempts.limit().is_some();
        let ends = self.setting.kind == Kind::OneShot && (self.setting.ttl.is_some() || limited);
        ensure(!ends || self.ended.is_some(), "a one-shot is left over")
    }
}

/// What a world did that it must not.
type Wrong = &'static str;

fn ensure(holds: bool, wrong: Wrong) -> Result<(), Wrong> {
    if holds { Ok(()) } else { Err(wrong) }
}

fn explore(setting: Setting) {
    let mut seen = HashSet::new();
    let mut worlds = vec![World::new(setting)];
    while let Some(world) = worlds.pop() {
        for event in world.events() {
            let next = world.after(event).and_then(|next| {
                let new = seen.insert(next.key());
                if new {
                    next.same().settle()?;
                }
                Ok(new.then_some(next))
            });
            match next {
                Ok(next) => worlds.extend(next),
                Err(wrong) => panic!("{wrong}: {setting:?}, {event:?} after {:?}", world.events),
            }
        }
    }
    assert!(seen.len() > 100, "only {} worlds: {setting:?}", seen.len());
}

#[rstest]
fn no_order_of_events_delivers_an_expired_message_or_loses_a_timer(
    #[values(
        Kind::OneShot,
        Kind::Periodic(Pacing::FixedRate),
        Kind::Periodic(Pacing::FixedDelay)
    )]
    kind: Kind,
    #[values(None, Some(0), Some(3), Some(6))] ttl: Option<u64>,
    #[values(Capacity::Unbounded, Capacity::from_const(2))] attempts: Capacity,
    #[values(false, true)] outlives_silo: bool,
    #[values(false, true)] decodes: bool,
) {
    explore(Setting {
        kind,
        ttl,
        attempts,
        outlives_silo,
        decodes,
    });
}
