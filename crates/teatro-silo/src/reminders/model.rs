//! One reminder of a reminder grain in every order of the events that can reach
//! it: what [`Reminders`] promises of a message that expires holds after
//! each.
//!
//! Time moves in steps, and a [`Due`](super::Due) may come at any of them,
//! early, late or twice. A firing leaves or does not, and its outcome comes
//! at any later step, in any order, or never; at most two are still to come
//! at once. A store that outlives the silo keeps the table when a turn has it
//! saved, and otherwise at any time or not at all; it may refuse a save, and a
//! new activation may go on, once, with what it kept last. The reminder may be
//! started again once, or stopped.
//!
//! What the reminder is to do is worked out here from its schedule, so that the
//! code is not compared with itself.
//!
//! Left out: a table of several reminders, which
//! `the_kept_deadline_is_the_earliest_of_the_table` looks at, a start or stop
//! whose save is refused, and a silo that does not know the time.

extern crate std;

use alloc::vec;
use alloc::vec::Vec;
use core::time::Duration;
use std::collections::HashSet;

use rstest::rstest;
use teatro::CallError;
use teatro::Refusal;
use teatro::runtime::Acknowledgement;
use teatro::system::ReminderName;
use teatro::system::Schedule;

use super::Change;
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
/// The last step of time, late enough for every reminder to retry past the
/// longest time to live.
const LAST: u64 = 9;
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

/// What does not change while a reminder is modelled.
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
    /// The store keeps the table, as once the host defers its save no longer.
    Save,
    /// A new activation goes on with what the store kept, as after a crash.
    Load,
    StartAgain,
    Stop,
}

/// How a one-shot ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum End {
    Handled,
    GivenUp,
    Stopped,
}

/// What the table is to do next, worked out from the schedule alone.
#[derive(Debug, Clone, Copy)]
struct Plan {
    /// When a periodic reminder's next period is due, or by when a one-shot is
    /// to be sent, at the latest.
    next: u64,
    /// When a periodic reminder's firing that did not leave is sent again.
    again: Option<u64>,
    /// When what the last firing delivers expires; a periodic reminder's before
    /// it first fired never does.
    expires: Option<u64>,
    /// The number of the firing whose outcome is waited for, and until when.
    awaits: Option<(u64, u64)>,
    /// Whether that firing is only counted, and still to be sent.
    counted: bool,
    /// How many firings were counted or sent.
    attempts: usize,
    /// Whether the wait for an outcome ever ended without one.
    overdue: bool,
}

impl Plan {
    fn started(setting: &Setting, now: u64) -> Self {
        let next = now + 1;
        let expires = setting.ttl.filter(|_| setting.kind == Kind::OneShot);
        Self {
            next,
            again: None,
            expires: expires.map(|ttl| next + ttl),
            awaits: None,
            counted: false,
            attempts: 0,
            overdue: false,
        }
    }

    /// Take the period that a firing `now` stands for, if one is due: the last
    /// one that passed, found one by one, or the one due with a fixed delay.
    fn take_period(&mut self, setting: &Setting, now: u64) {
        let Kind::Periodic(pacing) = setting.kind else {
            return;
        };
        if self.next > now {
            return;
        }
        let mut period = self.next;
        self.next = now + PERIOD;
        if pacing == Pacing::FixedRate {
            let missed = period + PERIOD <= now;
            if !missed {
                self.next = period + PERIOD;
            }
            while period + PERIOD <= now {
                period += PERIOD;
            }
        }
        self.expires = setting.ttl.map(|ttl| period + ttl);
    }

    fn expired(&self, now: u64) -> bool {
        self.expires.is_some_and(|expires| expires <= now)
    }
}

struct World {
    setting: Setting,
    now: u64,
    reminders: Reminders<TimedApi, ()>,
    plan: Plan,
    /// What the store kept last.
    saved: (Reminders<TimedApi, ()>, Plan),
    /// The firings whose outcome has not come yet.
    flying: Vec<Firing>,
    /// Whether some firing of this start that is no longer flying may have
    /// run, as far as anybody could tell the reminder grain.
    may_have_run: bool,
    ended: Option<End>,
    again: bool,
    /// Whether an activation went on with what the store kept, as one does at
    /// most once.
    loaded: bool,
    /// What the last event changed in the table.
    change: Change,
    events: Vec<(Event, bool)>,
}

impl World {
    fn new(setting: Setting) -> Self {
        let plan = Plan::started(&setting, 0);
        let mut world = Self {
            setting,
            now: 0,
            reminders: Reminders::default(),
            plan,
            saved: (Reminders::default(), plan),
            flying: vec![],
            may_have_run: false,
            ended: None,
            again: false,
            loaded: false,
            change: Change::Nothing,
            events: vec![],
        };
        world.start();
        world.save();
        world
    }

    fn start(&mut self) {
        let armed = self.reminders.number(at(self.now));
        let timing = self.setting.timing();
        let request = Request::Typed(());
        let entry = Entry::started(armed, at(self.now), timing, request);
        self.reminders.table.insert(NAME, entry);
        self.plan = Plan::started(&self.setting, self.now);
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
            saved: self.saved.clone(),
            flying: self.flying.clone(),
            events: self.events.clone(),
            ..*self
        }
    }

    fn entry(&self) -> Option<&Entry<()>> {
        self.reminders.table.entries.get(&NAME)
    }

    /// What tells two worlds apart: firings by whether they are the one a
    /// table waits for, as their numbers only have to differ.
    fn key(&self) -> impl Eq + core::hash::Hash + use<> {
        let tables = [
            (&self.reminders, &self.plan),
            (&self.saved.0, &self.saved.1),
        ];
        let entries = tables.map(|(reminders, _)| reminders.table.entries.get(&NAME));
        let kept = entries.map(|entry| {
            let nanos = |time: Option<TableTime>| time.map(TableTime::nanos);
            entry.map(|entry| {
                (
                    [entry.due, entry.expires, entry.again, entry.counted].map(nanos),
                    nanos(entry.flight.map(|flight| flight.until)),
                    (entry.attempts, entry.ran, entry.failures),
                )
            })
        });
        let plans = tables.map(|(_, plan)| {
            let until = plan.awaits.map(|(_, until)| until);
            let times = (plan.next, plan.again, plan.expires, until);
            (times, plan.counted, plan.attempts, plan.overdue)
        });
        let flying: Vec<_> = self
            .flying
            .iter()
            .map(|firing| {
                entries.map(|entry| {
                    let ours = entry.filter(|entry| entry.armed == firing.armed)?;
                    Some(
                        ours.flight
                            .is_some_and(|flight| flight.firing == firing.number),
                    )
                })
            })
            .collect();
        let model = (self.may_have_run, self.ended, self.again, self.loaded);
        (self.now, kept, plans, flying, model)
    }

    fn events(&self) -> Vec<Event> {
        let mut events = vec![Event::Due { leaves: true }, Event::Due { leaves: false }];
        if self.now < LAST {
            events.push(Event::Tick);
        }
        if self.setting.outlives_silo && !self.loaded {
            events.extend([Event::Save, Event::Load]);
        }
        if !self.again {
            events.extend([Event::StartAgain, Event::Stop]);
        }
        for place in 0..self.flying.len() {
            events.extend(
                [
                    Ok(Acknowledgement::Handled),
                    Ok(Acknowledgement::Failed),
                    Err(CallError::Refused(Refusal::Other)),
                    Err(CallError::NoReply),
                ]
                .map(|outcome| Event::Outcome(place, outcome)),
            );
        }
        events
    }

    /// The world after `event`, and whether the store took the save that its
    /// turn asked for: one it refuses ends the activation.
    fn after(&self, event: Event, takes: bool) -> Result<Self, Wrong> {
        let mut next = self.same();
        next.events.push((event, takes));
        next.change = Change::Nothing;
        match event {
            Event::Tick => next.now += 1,
            Event::Due { leaves } => next.due(leaves)?,
            Event::Outcome(place, outcome) => next.hear(place, outcome),
            Event::Save => next.save(),
            Event::Load => next.load(),
            Event::StartAgain => {
                next.start();
                next.again = true;
                next.change = Change::Reminders;
            }
            Event::Stop => {
                next.reminders.table.remove(NAME);
                next.ended = next.ended.or(Some(End::Stopped));
                next.again = true;
                next.change = Change::Reminders;
            }
        }
        if next.setting.outlives_silo && next.change == Change::Reminders {
            if takes || next.loaded || matches!(event, Event::StartAgain | Event::Stop) {
                next.save();
            } else {
                next.load();
            }
        }
        if next.loaded {
            // Nothing goes on with it any more, so it tells no worlds apart.
            next.saved = (next.reminders.clone(), next.plan);
        }
        next.check()?;
        Ok(next)
    }

    fn save(&mut self) {
        let lasts = self.setting.kind == Kind::OneShot;
        let plan = Plan {
            awaits: self.plan.awaits.filter(|_| lasts),
            counted: false,
            ..self.plan
        };
        self.saved = (self.reminders.clone(), plan);
    }

    /// Go on with what the store kept. What ran, and what is flying, stays so.
    fn load(&mut self) {
        (self.reminders, self.plan) = self.saved.clone();
        self.loaded = true;
        if self.entry().is_some() {
            self.ended = None;
        }
    }

    /// Whether a firing of the start the table knows is still flying.
    fn flies(&self) -> bool {
        let armed = self.entry().map(|entry| entry.armed);
        let mut flying = self.flying.iter();
        flying.any(|flying| armed == Some(flying.armed))
    }

    fn due(&mut self, leaves: bool) -> Result<(), Wrong> {
        let Setting { kind, decodes, .. } = self.setting;
        let (now, one_shot) = (self.now, kind == Kind::OneShot);
        let kept = self.entry().is_some();
        let first = self.plan.next <= now;
        let again = self.plan.again.take_if(|again| *again <= now).is_some();
        if first {
            self.plan.again = None;
        }
        self.plan.take_period(&self.setting, now);
        let expired = self.plan.expired(now);
        let counted = core::mem::take(&mut self.plan.counted);
        let sends = counted && decodes && !expired;
        if counted && (decodes || expired) {
            self.plan.awaits = None;
        }
        let mut due = first || again;
        if let Some((_, until)) = self.plan.awaits.take_if(|(_, until)| *until <= now) {
            self.plan.overdue = true;
            if one_shot {
                self.plan.next = until + RETRY * 2;
                due = self.plan.next <= now;
            }
        }
        let limit = self.setting.attempts.limit().filter(|_| one_shot);
        let spent = limit.is_some_and(|limit| self.plan.attempts >= limit);
        let fires = kept && (sends || (due && !spent && self.plan.awaits.is_none()));
        let may_have_run = self.may_have_run || self.plan.overdue || self.flies();

        let fire = self.reminders.fire(
            at(now),
            ms(CLOCK + now),
            self.setting.outlives_silo,
            |_: &Request<()>| decodes.then_some(()),
        );
        self.change = fire.change;
        ensure(
            kept || fire.firings.is_empty(),
            "a reminder that is gone fired",
        )?;
        ensure(kept || fire.given_up.is_empty(), "given up again")?;
        ensure(expired || fire.skipped.is_empty(), "skipped in time")?;
        let counted = self.entry().filter(|entry| entry.counted.is_some());
        let counted = counted.and_then(|entry| entry.flight);
        if let Some(flight) = counted {
            self.plan.counted = true;
            self.plan.awaits = Some((flight.firing, now + ACK_WAIT));
            self.plan.attempts += 1;
        }
        ensure(
            !fires || expired || !decodes || counted.is_some() || !fire.firings.is_empty(),
            "not sent although it is due and worth it",
        )?;
        for reminder in &fire.given_up {
            ensure(one_shot, "a periodic one ended")?;
            ensure(expired || spent, "given up too early")?;
            ensure(
                self.plan.awaits.is_none(),
                "given up while its outcome is awaited",
            )?;
            ensure(
                reminder.ran || !may_have_run,
                "told as refused, although it may have run",
            )?;
            ensure(
                !reminder.ran || may_have_run,
                "told as lost, although nothing can have run",
            )?;
            self.ended = Some(End::GivenUp);
        }
        for sending in fire.firings {
            ensure(decodes, "a message nobody can decode was sent")?;
            ensure(!expired, "sent although it expired")?;
            ensure(self.plan.awaits.is_none(), "sent while one is on its way")?;
            ensure(one_shot || fires, "sent although no period is due")?;
            let left = self.plan.expires.map(|expires| ms(CLOCK + expires));
            ensure(sending.deadline == left, "sent with another deadline")?;
            ensure(
                left.is_none_or(|left| sending.until <= left),
                "waits to leave for longer than it is worth",
            )?;
            self.plan.attempts += usize::from(!sends);
            if leaves {
                self.plan.awaits = Some((sending.firing.number, now + ACK_WAIT));
                self.fly(sending.firing);
            } else {
                self.reminders.unsent(sending.firing, at(now));
                if one_shot {
                    self.plan.next = now + RETRY;
                } else {
                    self.plan.again = Some(now + RETRY);
                }
            }
        }
        let wake = self
            .entry()
            .filter(|entry| entry.counted.is_none())
            .and_then(Entry::wake);
        ensure(
            wake.is_none_or(|wake| wake > at(now)),
            "woken again at once",
        )
    }

    /// Take in a firing whose outcome is still to come. That of all but the
    /// last two never does.
    fn fly(&mut self, firing: Firing) {
        self.flying.push(firing);
        if self.flying.len() > 2 {
            let gone = self.flying.remove(0).armed;
            self.may_have_run |= self.entry().is_some_and(|entry| entry.armed == gone);
        }
    }

    fn hear(&mut self, place: usize, outcome: Result<Acknowledgement, CallError>) {
        let firing = self.flying.remove(place);
        let ours = self
            .entry()
            .is_some_and(|entry| entry.armed == firing.armed);
        let fired = Fired { firing, outcome };
        self.change = self.reminders.fired(fired, Some(at(self.now)));
        if !ours {
            return;
        }
        self.may_have_run |= !outcome.is_err_and(CallError::never_ran);
        if outcome == Err(CallError::NoReply) {
            return;
        }
        let one_shot = self.setting.kind == Kind::OneShot;
        if one_shot && outcome == Ok(Acknowledgement::Handled) {
            self.ended = Some(End::Handled);
        }
        let awaits = &mut self.plan.awaits;
        let awaited = awaits.take_if(|(number, _)| *number == firing.number);
        if awaited.is_some() && one_shot {
            self.plan.next = self.now + RETRY * 2;
        }
    }

    /// What holds between any two events.
    fn check(&self) -> Result<(), Wrong> {
        let Some(entry) = self.entry() else {
            return ensure(self.ended.is_some(), "a reminder went without a word");
        };
        ensure(self.ended.is_none(), "a reminder that ended is kept")?;
        let waits = self.plan.awaits.is_none() && self.setting.kind == Kind::OneShot;
        let Some(expires) = self.plan.expires.filter(|_| waits) else {
            return Ok(());
        };
        ensure(
            entry.wake().is_some_and(|wake| wake <= at(expires)),
            "not looked at when it expires",
        )
    }

    /// Let the clock wake the reminder whenever it asks, nothing else
    /// happening, until long after it expired.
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
        let events = world.events().into_iter();
        for (event, takes) in events.flat_map(|event| [(event, true), (event, false)]) {
            let next = world.after(event, takes).and_then(|next| {
                let new = seen.insert(next.key());
                if new {
                    next.same().settle()?;
                }
                Ok(new.then_some(next))
            });
            match next {
                Ok(next) => worlds.extend(next),
                Err(wrong) => panic!(
                    "{wrong}: {setting:?}, {event:?} (saved: {takes}) after {:?}",
                    world.events
                ),
            }
        }
    }
    assert!(seen.len() > 100, "only {} worlds: {setting:?}", seen.len());
}

#[rstest]
fn no_order_of_events_delivers_an_expired_message_or_loses_a_reminder(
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
