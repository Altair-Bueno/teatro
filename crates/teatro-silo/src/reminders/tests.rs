use core::time::Duration;

use rstest::rstest;
use siphasher::sip::SipHasher24;
use teatro::Anywhere;
use teatro::CallError;
use teatro::Refusal;
use teatro::runtime::Acknowledgement;
#[cfg(feature = "serde")]
use teatro::runtime::Fingerprint;
use teatro::system::ReminderName;
use teatro::system::Schedule;

use super::Entry;
use super::Fired;
use super::Firing;
#[cfg(feature = "serde")]
use super::Flight;
use super::Reminders;
use super::Request;
use super::TableTime;
use crate::binding::Capacity;
use crate::config::FiringConfig;
use crate::config::Pacing;

#[teatro::interface(
    name = "test.timed",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Debug, Clone, Copy, PartialEq, Eq),
    mailbox(derive(Debug, Clone)),
)]
trait TimedApi {
    fn tick();
}

type Timed = Reminders<TimedApi, ()>;

/// Numbers that differ from step to step and not from run to run.
struct Dice {
    hasher: SipHasher24,
    thrown: u64,
}

impl Dice {
    fn below(&mut self, sides: u64) -> u64 {
        self.thrown += 1;
        self.hasher.hash(&self.thrown.to_le_bytes()) % sides
    }

    fn millis(&mut self, most: u64) -> Duration {
        Duration::from_millis(1 + self.below(most))
    }

    fn name(&mut self) -> ReminderName {
        ReminderName::new(&alloc::format!("reminder-{}", self.below(12)))
    }

    fn entry(&mut self, armed: u64, now: TableTime) -> Entry<()> {
        let firings = FiringConfig::builder()
            .retry_every(self.millis(20))
            .ack_wait(self.millis(40))
            .attempts(match self.below(3) {
                0 => Capacity::Unbounded,
                1 => Capacity::ONE,
                _ => Capacity::from_const(3),
            })
            .build();
        Entry {
            due: (self.below(8) > 0).then(|| now.saturating_after(self.millis(60))),
            expires: None,
            ttl: None,
            period: (self.below(2) > 0).then(|| self.millis(30)),
            pacing: Pacing::FixedRate,
            firings,
            request: Request::Typed(()),
            again: None,
            armed,
            flight: None,
            counted: None,
            attempts: 0,
            ran: false,
            failures: 0,
        }
    }
}

/// What the reminders of these tests deliver, which any silo knows.
fn typed(request: &Request<()>) -> Option<()> {
    matches!(request, Request::Typed(())).then_some(())
}

fn check(reminders: &mut Timed, step: usize, done: &str) {
    let scanned = reminders.table.entries.values();
    let scanned = scanned.filter_map(Entry::wake).min();
    assert_eq!(
        reminders.table.earliest(),
        scanned,
        "the kept deadline is not the earliest after step {step}, {done}"
    );
}

#[cfg(feature = "serde")]
#[test]
fn a_table_is_encoded_in_the_order_of_its_names() {
    let table = |names: [u64; 9]| {
        let mut reminders = Timed::default();
        for hash in names {
            reminders
                .table
                .insert(ReminderName::from(hash), kept(hash, None));
        }
        postcard::to_allocvec(&reminders).unwrap()
    };
    assert_eq!(
        table([5, 9, 1, 7, 3, 8, 2, 6, 4]),
        table([1, 2, 3, 4, 5, 6, 7, 8, 9])
    );
}

/// The bytes a store keeps a table as, which a silo of another version of
/// teatro must read: a one-shot reminder with its firing on its way, and a
/// periodic one whose flight is not kept.
#[cfg(feature = "serde")]
#[test]
fn a_stored_table_keeps_its_encoding() {
    let flight = Flight {
        firing: 9,
        until: TableTime::at(Duration::new(1_700_000_030, 0)),
    };
    let mut reminders = Timed::default();
    for (name, period) in [(1, None), (2, Some(Duration::from_secs(60)))] {
        let entry = Entry {
            flight: Some(flight),
            ..kept(name, period)
        };
        reminders.table.insert(ReminderName::from(name), entry);
    }
    reminders.numbered = 9;
    let encoded = postcard::to_allocvec(&reminders).unwrap();
    assert_eq!(encoded, STORED);
    let read: Timed = postcard::from_bytes(STORED).unwrap();
    assert_eq!(postcard::to_allocvec(&read).unwrap(), STORED);
}

#[cfg(feature = "serde")]
const STORED: &[u8] = &[
    2, 1, 1, 128, 226, 207, 170, 6, 5, 1, 138, 226, 207, 170, 6, 5, 1, 10, 0, 0, 0, 1, 0, 172, 2,
    0, 30, 0, 0, 3, 239, 155, 175, 205, 248, 172, 209, 145, 1, 8, 1, 0, 0, 0, 0, 0, 0, 0, 0, 1, 1,
    9, 158, 226, 207, 170, 6, 0, 1, 1, 0, 2, 1, 128, 226, 207, 170, 6, 5, 1, 138, 226, 207, 170, 6,
    5, 1, 10, 0, 1, 60, 0, 0, 1, 0, 172, 2, 0, 30, 0, 0, 3, 239, 155, 175, 205, 248, 172, 209, 145,
    1, 8, 2, 0, 0, 0, 0, 0, 0, 0, 0, 2, 0, 1, 1, 0, 9,
];

/// The entry of the reminder `name` as a store keeps it.
#[cfg(feature = "serde")]
fn kept(name: u64, period: Option<Duration>) -> Entry<()> {
    let firings = FiringConfig::builder()
        .retry_every(Duration::from_secs(1))
        .retry_max(Duration::from_secs(300))
        .ack_wait(Duration::from_secs(30))
        .attempts(Capacity::from_const(3))
        .build();
    Entry {
        due: Some(TableTime::at(Duration::new(1_700_000_000, 5))),
        expires: Some(TableTime::at(Duration::new(1_700_000_010, 5))),
        ttl: Some(Duration::from_secs(10)),
        period,
        pacing: Pacing::FixedRate,
        firings,
        request: Request::Encoded(
            Fingerprint::from(0x0123_4567_89ab_cdef),
            name.to_le_bytes().to_vec(),
        ),
        again: None,
        armed: name,
        flight: None,
        counted: None,
        attempts: 1,
        ran: true,
        failures: 0,
    }
}

#[test]
fn the_kept_deadline_is_the_earliest_of_the_table() {
    let mut dice = Dice {
        hasher: SipHasher24::new(),
        thrown: 0,
    };
    let mut reminders = Timed::default();
    let mut sent: alloc::vec::Vec<Firing> = alloc::vec![];
    let mut given_up = 0;
    let mut now = TableTime::at(Duration::ZERO);
    for step in 0..20_000 {
        now = now.saturating_after(Duration::from_millis(dice.below(8)));
        let done = match dice.below(10) {
            0..=2 => {
                let armed = reminders.number(now);
                let entry = dice.entry(armed, now);
                reminders.table.insert(dice.name(), entry);
                "a start"
            }
            3 => {
                let name = dice.name();
                let entry = dice.entry(reminders.numbered, now);
                let before = reminders.table.insert(name, entry);
                check(&mut reminders, step, "a start still to be refused");
                reminders.restore(name, before);
                "a refused start"
            }
            4 => {
                reminders.table.remove(dice.name());
                "a stop"
            }
            5 | 6 => {
                let outlives_silo = dice.below(2) > 0;
                let fire = reminders.fire(now, Duration::ZERO, outlives_silo, typed);
                given_up += fire.given_up.len();
                check(&mut reminders, step, "a firing");
                for sending in fire.firings {
                    if dice.below(3) == 0 {
                        reminders.unsent(sending.firing, now);
                    } else {
                        sent.push(sending.firing);
                    }
                }
                "firings that could not leave"
            }
            7 | 8 if !sent.is_empty() => {
                let firing = sent.swap_remove(usize::try_from(dice.below(8)).unwrap() % sent.len());
                let outcome = match dice.below(4) {
                    0 => Ok(Acknowledgement::Handled),
                    1 => Ok(Acknowledgement::Failed),
                    2 => Err(CallError::Refused(Refusal::Other)),
                    _ => Err(CallError::NoReply),
                };
                reminders.fired(Fired { firing, outcome }, Some(now));
                "an outcome"
            }
            _ => {
                reminders = reminders.clone();
                "a copy"
            }
        };
        check(&mut reminders, step, done);
    }
    assert!(given_up > 0, "no one-shot was given up");
}

/// A one-shot due at once that waits ten milliseconds to be sent again
/// and a hundred for its outcome.
fn due_at_once() -> Timed {
    let ms = Duration::from_millis;
    let mut dice = Dice {
        hasher: SipHasher24::new(),
        thrown: 0,
    };
    let mut reminders = Timed::default();
    let entry = Entry {
        due: Some(TableTime::at(Duration::ZERO)),
        period: None,
        firings: FiringConfig::builder()
            .retry_every(ms(10))
            .ack_wait(ms(100))
            .build(),
        ..dice.entry(0, TableTime::at(Duration::ZERO))
    };
    reminders.table.insert(dice.name(), entry);
    reminders
}

#[test]
fn a_one_shot_that_may_still_run_is_not_sent_again_before_its_ack_wait() {
    let at = |ms| TableTime::at(Duration::from_millis(ms));
    for (outcome, again) in [
        (Err(CallError::Refused(Refusal::Other)), 11),
        (Ok(Acknowledgement::Failed), 11),
        (Err(CallError::NoReply), 110),
    ] {
        let mut reminders = due_at_once();
        let [sent] = &reminders.fire(at(0), Duration::ZERO, true, typed).firings[..] else {
            unreachable!("the reminder is due");
        };
        let firing = sent.firing;
        reminders.fired(Fired { firing, outcome }, Some(at(1)));
        let mut now = at(1);
        while reminders
            .fire(now, Duration::ZERO, true, typed)
            .firings
            .is_empty()
        {
            now = reminders.table.earliest().unwrap();
        }
        assert_eq!(now, at(again), "{outcome:?}");
    }
}

#[test]
fn a_firing_that_may_still_run_ends_its_one_shot_once_handled() {
    let at = |ms| TableTime::at(Duration::from_millis(ms));
    let mut reminders = due_at_once();
    let [sent] = &reminders.fire(at(0), Duration::ZERO, true, typed).firings[..] else {
        unreachable!("the reminder is due");
    };
    let firing = sent.firing;
    for outcome in [Err(CallError::NoReply), Ok(Acknowledgement::Handled)] {
        reminders.fired(Fired { firing, outcome }, Some(at(1)));
    }
    assert!(reminders.table.entries.is_empty(), "the reminder goes on");
}

/// A reminder set at `set`, whose message is worth `ttl` milliseconds.
fn expiring(set: u64, schedule: Schedule, ttl: u64, pacing: Pacing) -> Timed {
    let ms = Duration::from_millis;
    let now = TableTime::at(ms(set));
    let mut reminders = Timed::default();
    let armed = reminders.number(now);
    let timing = (schedule, Some(ms(ttl)), pacing, FiringConfig::default());
    let entry = Entry::started(armed, now, timing, Request::Typed(()));
    reminders.table.insert(ReminderName::new("expiring"), entry);
    reminders
}

/// How long what `reminders` fires `at` this time is still worth, by the
/// deadline it leaves with; `None` when nothing leaves.
fn left(reminders: &mut Timed, at: u64) -> Option<u64> {
    const CLOCK: Duration = Duration::from_secs(9);
    let now = TableTime::at(Duration::from_millis(at));
    let fire = reminders.fire(now, CLOCK, false, typed);
    let sending = fire.firings.first()?;
    let left = sending.deadline.unwrap().checked_sub(CLOCK).unwrap();
    Some(u64::try_from(left.as_millis()).unwrap())
}

#[rstest]
#[case::the_latest_missed_period(Pacing::FixedRate, 160, 30, Some(20))]
#[case::a_period_missed_just_now(Pacing::FixedRate, 150, 30, Some(30))]
#[case::none_of_the_periods_missed(Pacing::FixedRate, 180, 30, None)]
#[case::the_only_one_due(Pacing::FixedDelay, 160, 30, None)]
#[case::the_only_one_due_in_time(Pacing::FixedDelay, 160, 120, Some(10))]
fn a_late_periodic_firing_expires_by_the_period_it_stands_for(
    #[case] pacing: Pacing,
    #[case] now: u64,
    #[case] ttl: u64,
    #[case] worth: Option<u64>,
) {
    let schedule = Schedule::every(Duration::from_millis(50));
    let mut reminders = expiring(0, schedule, ttl, pacing);
    assert_eq!(left(&mut reminders, now), worth);
}

#[rstest]
#[case::in_time(5_000, Some(100))]
#[case::behind(4_990, None)]
#[case::ahead_by_less_than_it_is_worth(5_060, Some(40))]
#[case::ahead_by_more(5_100, None)]
fn a_silo_judges_a_message_by_its_own_clock(#[case] now: u64, #[case] worth: Option<u64>) {
    let schedule = Schedule::once(Duration::from_secs(4));
    let mut reminders = expiring(1_000, schedule, 100, Pacing::FixedRate).clone();
    assert_eq!(left(&mut reminders, now), worth);
    let given_up = now >= 5_100;
    assert_eq!(reminders.table.entries.is_empty(), given_up);
}

#[test]
fn a_message_that_expires_too_far_away_never_does() {
    let schedule = Schedule::once(Duration::ZERO);
    let mut reminders = expiring(1, schedule, 0, Pacing::FixedRate);
    let ttl = Some(Duration::MAX);
    let timing = (schedule, ttl, Pacing::FixedRate, FiringConfig::default());
    let now = TableTime::at(Duration::from_millis(1));
    let entry = Entry::started(2, now, timing, Request::Typed(()));
    reminders.table.insert(ReminderName::new("expiring"), entry);
    let later = TableTime::at(Duration::from_secs(1 << 40));
    let fire = reminders.fire(later, Duration::ZERO, false, typed);
    assert_eq!(fire.firings[0].deadline, None);
}

#[test]
fn a_copy_saved_before_a_firing_does_not_give_its_number_again() {
    let at = |ms| TableTime::at(Duration::from_millis(ms));
    let mut reminders = due_at_once();
    let mut saved = reminders.clone();
    let sent = reminders.fire(at(1), Duration::ZERO, true, typed).firings;
    let later = saved.fire(at(2), Duration::ZERO, true, typed).firings;
    let ([sent], [later]) = (&sent[..], &later[..]) else {
        unreachable!("the reminder is due");
    };
    assert_ne!(sent.firing.number, later.firing.number);
}

#[test]
fn only_firings_lost_or_failed_make_a_one_shot_wait_longer() {
    let ms = Duration::from_millis;
    let mut dice = Dice {
        hasher: SipHasher24::new(),
        thrown: 0,
    };
    let mut reminders = Timed::default();
    let name = dice.name();
    let entry = Entry {
        due: Some(TableTime::at(Duration::ZERO)),
        period: None,
        firings: FiringConfig::builder()
            .retry_every(ms(10))
            .retry_max(ms(50))
            .ack_wait(ms(100))
            .build(),
        ..dice.entry(0, TableTime::at(Duration::ZERO))
    };
    reminders.table.insert(name, entry);
    let mut now = TableTime::at(Duration::ZERO);
    let mut waits = alloc::vec![];
    for step in ["failed", "unsent", "silent", "unsent", "failed", "silent"] {
        let [sending] = &reminders.fire(now, Duration::ZERO, true, typed).firings[..] else {
            unreachable!("the reminder is due");
        };
        let firing = sending.firing;
        let outcome = Ok(Acknowledgement::Failed);
        match step {
            "failed" => {
                reminders.fired(Fired { firing, outcome }, Some(now));
            }
            "unsent" => reminders.unsent(firing, now),
            _ => {
                now = now.saturating_after(ms(100));
                assert!(
                    reminders
                        .fire(now, Duration::ZERO, true, typed)
                        .firings
                        .is_empty(),
                    "fired at once"
                );
                let late = Fired { firing, outcome };
                reminders.fired(late, Some(now));
            }
        }
        reminders = reminders.clone();
        let due = reminders.table.earliest().unwrap();
        waits.push(due.since(now));
        now = due;
    }
    assert_eq!(waits, [10, 10, 20, 10, 40, 50].map(ms));
}
