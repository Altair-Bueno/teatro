//! The schedule driven by hand, one promise at a time, and by random events
//! against a log and grains simulated here.

extern crate std;

use alloc::collections::BTreeMap;
use alloc::collections::BTreeSet;
use alloc::collections::VecDeque;
use alloc::vec::Vec;
use core::mem;
use core::num::NonZeroUsize;
use core::time::Duration;
use std::panic::catch_unwind;

use rstest::rstest;
use teatro::system::Held;
use teatro::system::Progress;
use teatro::system::Unrunnable;

use super::Full;
use super::Logged;
use super::Ran;
use super::Schedule;
use super::Step;
use super::Work;
use crate::binding::Capacity;
use crate::config::ReplayConfig;
use crate::seed::Domain;
use crate::seed::Draws;
use crate::seed::Seed;

type Line = &'static str;

const A: Line = "a";
const B: Line = "b";
const PAUSE: Duration = Duration::from_secs(1);
const LONGEST: Duration = Duration::from_secs(8);

const fn at(seconds: u64) -> Duration {
    Duration::from_secs(seconds)
}

fn rules() -> ReplayConfig {
    ReplayConfig {
        entries: NonZeroUsize::new(3).unwrap(),
        under_way: Capacity::Unbounded,
        line: Capacity::Unbounded,
        room: Capacity::Unbounded,
        retry_every: PAUSE,
        retry_max: LONGEST,
        retry_jitter: false,
        ..ReplayConfig::default()
    }
}

fn draws(seed: u128) -> Draws {
    Seed::from_bytes(seed.to_le_bytes()).draws(Domain::Pace)
}

fn schedule() -> Schedule<Line> {
    Schedule::new(rules(), draws(7), None)
}

/// The schedule of a log that gave out the positions up to `newest` before.
fn after(newest: u64) -> Schedule<Line> {
    Schedule::new(rules(), draws(7), Some(newest))
}

fn settled(position: u64) -> Progress {
    Progress {
        settled: Some(position),
        ..Progress::default()
    }
}

const fn held(position: u64) -> Held {
    Held {
        position,
        why: Unrunnable::Undecodable,
    }
}

fn holding(position: u64) -> Progress {
    Progress {
        held: Some(held(position)),
        ..Progress::default()
    }
}

/// Entries that did not expire.
fn alive(positions: &[u64]) -> Vec<Logged> {
    let logged = positions.iter().map(|&position| Logged {
        position,
        expired: false,
    });
    logged.collect()
}

const fn expired(position: u64) -> Logged {
    Logged {
        position,
        expired: true,
    }
}

/// Have the log answer step `number` with `positions`: those to attempt.
fn read(schedule: &mut Schedule<Line>, line: Line, number: u64, positions: &[u64]) -> Vec<u64> {
    let sorted = schedule.read(&line, number, &alive(positions), at(0));
    assert_eq!(sorted.expired, []);
    sorted.carried
}

/// Store entries of `line` at `positions`.
fn store(schedule: &mut Schedule<Line>, line: Line, positions: &[u64]) {
    for &position in positions {
        schedule.reserve(&line).unwrap();
        schedule.stored(&line, position, at(0));
    }
}

/// The next step, which must be a read: its line, number, where it starts and
/// how many entries it asks for.
#[track_caller]
fn reads(schedule: &mut Schedule<Line>, now: Duration) -> (Line, u64, u64, usize) {
    let step = schedule.next(now).expect("a step is due");
    match step.work {
        Work::Read { from, entries } => (step.line, step.number, from, entries.get()),
        Work::Forget(positions) => panic!("a read is due, not to forget {positions:?}"),
    }
}

/// Begin the attempt that is due, which carries `positions`, and return its
/// number.
#[track_caller]
fn begin(schedule: &mut Schedule<Line>, now: Duration, line: Line, positions: &[u64]) -> u64 {
    let (due, number, from, entries) = reads(schedule, now);
    assert_eq!(due, line);
    assert!(positions.iter().all(|&position| position >= from));
    assert!(positions.len() <= entries, "at most {entries}");
    let sorted = schedule.read(&line, number, &alive(positions), now);
    assert_eq!((&*sorted.carried, &*sorted.expired), (positions, &[][..]));
    number
}

/// Do the step that is due, which is to forget the entries of `line` up to
/// `last`.
#[track_caller]
fn forget(schedule: &mut Schedule<Line>, now: Duration, line: Line, last: u64) {
    let step = schedule.next(now).expect("a step is due");
    let Work::Forget(positions) = step.work else {
        panic!("something is to be forgotten");
    };
    assert_eq!((step.line, *positions.end()), (line, last));
    schedule.forgotten(&line, step.number, now);
}

/// The attempt that is due carries `positions` and settles them all.
#[track_caller]
fn succeed(schedule: &mut Schedule<Line>, now: Duration, line: Line, positions: &[u64]) {
    let number = begin(schedule, now, line, positions);
    let last = *positions.last().unwrap();
    assert_eq!(
        schedule.answered(&line, number, &settled(last), now).held,
        None
    );
    forget(schedule, now, line, last);
}

/// Nothing is due before `then`, and something is from then on.
#[track_caller]
fn pauses_until(schedule: &mut Schedule<Line>, then: Duration) {
    assert_eq!(schedule.wake_at(), Some(then));
    let before = then.checked_sub(Duration::from_nanos(1)).unwrap();
    assert_eq!(schedule.next(before), None);
}

#[test]
fn a_line_has_one_attempt_at_a_time_and_others_do_not_wait() {
    let mut schedule = schedule();
    store(&mut schedule, A, &[1]);
    store(&mut schedule, B, &[2]);
    let first = begin(&mut schedule, at(0), A, &[1]);
    store(&mut schedule, A, &[3]);
    begin(&mut schedule, at(0), B, &[2]);
    assert_eq!(schedule.next(at(100)), None, "both have an attempt");
    assert_eq!(schedule.wake_at(), None);
    schedule.answered(&A, first, &settled(1), at(1));
    forget(&mut schedule, at(1), A, 1);
    begin(&mut schedule, at(1), A, &[3]);
}

#[test]
fn an_attempt_takes_the_oldest_waiting_entries_across_gaps() {
    let mut schedule = schedule();
    store(&mut schedule, A, &[2, 5, 9, 14]);
    let (_, number, from, entries) = reads(&mut schedule, at(0));
    assert_eq!((from, entries), (0, 3));
    // The limit in bytes let through two of them.
    assert_eq!(read(&mut schedule, A, number, &[2, 5]), [2, 5]);
    schedule.answered(&A, number, &settled(5), at(0));
    forget(&mut schedule, at(0), A, 5);
    let (_, _, from, entries) = reads(&mut schedule, at(0));
    assert_eq!((from, entries), (6, 3));
}

#[test]
fn what_a_failed_attempt_carried_goes_one_at_a_time_until_all_of_it_is_over() {
    let mut schedule = schedule();
    store(&mut schedule, A, &[1, 2, 3, 4, 5]);
    let number = begin(&mut schedule, at(0), A, &[1, 2, 3]);
    schedule.failed(&A, number, at(10));
    pauses_until(&mut schedule, at(11));
    for position in [1, 2, 3] {
        assert_eq!(schedule.lines[&A].size(rules().entries).get(), 1);
        succeed(&mut schedule, at(11), A, &[position]);
    }
    succeed(&mut schedule, at(11), A, &[4, 5]);
    assert!(schedule.is_empty());
}

#[test]
fn deleted_and_expired_entries_of_a_failed_attempt_are_over_too() {
    let mut schedule = schedule();
    store(&mut schedule, A, &[1, 2, 3, 4, 5]);
    let number = begin(&mut schedule, at(0), A, &[1, 2, 3]);
    schedule.failed(&A, number, at(0));
    succeed(&mut schedule, at(1), A, &[1]);
    schedule.deleted(&A, 2, at(1));
    forget(&mut schedule, at(1), A, 2);
    let (_, number, ..) = reads(&mut schedule, at(1));
    let sorted = schedule.read(&A, number, &[expired(3)], at(1));
    assert_eq!(sorted.carried, []);
    assert_eq!(sorted.expired, [(3, Ran::Perhaps)]);
    forget(&mut schedule, at(1), A, 3);
    begin(&mut schedule, at(1), A, &[4, 5]);
}

#[test]
fn pauses_grow_up_to_the_longest() {
    let mut schedule = schedule();
    store(&mut schedule, A, &[1]);
    let mut now = at(0);
    for pause in [1.0_f64, 2.0, 4.0, 8.0, 8.0] {
        let number = begin(&mut schedule, now, A, &[1]);
        schedule.failed(&A, number, now);
        let then = schedule.wake_at().unwrap();
        assert!((then.abs_diff(now).as_secs_f64() - pause).abs() < 0.001);
        now = then;
    }
}

#[test]
fn an_answer_that_settled_something_starts_the_pauses_over() {
    let mut schedule = schedule();
    store(&mut schedule, A, &[1, 2, 3]);
    let number = begin(&mut schedule, at(0), A, &[1, 2, 3]);
    schedule.answered(&A, number, &Progress::default(), at(0));
    let number = begin(&mut schedule, at(1), A, &[1]);
    schedule.answered(&A, number, &Progress::default(), at(10));
    assert!(schedule.wake_at().unwrap() > at(11), "the second is longer");
    succeed(&mut schedule, at(20), A, &[1]);
    let number = begin(&mut schedule, at(20), A, &[2]);
    schedule.answered(&A, number, &settled(1), at(20));
    pauses_until(&mut schedule, at(21));
}

#[test]
fn an_attempt_that_settled_a_part_is_followed_by_the_shortest_pause() {
    let mut schedule = schedule();
    store(&mut schedule, A, &[1, 2, 3]);
    let number = begin(&mut schedule, at(0), A, &[1, 2, 3]);
    schedule.answered(&A, number, &settled(1), at(5));
    forget(&mut schedule, at(5), A, 1);
    pauses_until(&mut schedule, at(6));
    succeed(&mut schedule, at(6), A, &[2]);
    succeed(&mut schedule, at(6), A, &[3]);
}

#[test]
fn jitter_spreads_lines_that_failed_together() {
    let jitter = ReplayConfig {
        retry_jitter: true,
        ..rules()
    };
    let mut schedule = Schedule::new(jitter, draws(7), None);
    store(&mut schedule, A, &[1]);
    store(&mut schedule, B, &[2]);
    let first = begin(&mut schedule, at(0), A, &[1]);
    let second = begin(&mut schedule, at(0), B, &[2]);
    schedule.failed(&A, first, at(0));
    schedule.failed(&B, second, at(0));
    let pauses: Vec<_> = schedule.attempts.due.keys().map(|slot| slot.0).collect();
    assert!(pauses[0] >= PAUSE && pauses[0] < pauses[1] && pauses[1] < PAUSE * 2);

    for _ in 0..2 {
        let (line, number, ..) = reads(&mut schedule, pauses[1]);
        let position = if line == A { 1 } else { 2 };
        assert_eq!(read(&mut schedule, line, number, &[position]), [position]);
        schedule.answered(&line, number, &holding(position), at(10));
    }
    let pauses: Vec<_> = schedule.attempts.due.keys().map(|slot| slot.0).collect();
    assert!(pauses[0] >= at(18) && pauses[0] < pauses[1] && pauses[1] < at(26));
}

#[test]
fn a_line_found_at_the_start_goes_one_at_a_time_for_as_many_as_an_attempt_carries() {
    let mut schedule = after(12);
    schedule.found(&A, NonZeroUsize::new(6).unwrap(), at(0));
    assert_eq!(schedule.entries(), 6);
    for position in [3, 7, 8] {
        assert_eq!(schedule.lines[&A].size(rules().entries).get(), 1);
        succeed(&mut schedule, at(0), A, &[position]);
    }
    assert_eq!(schedule.entries(), 3);
    succeed(&mut schedule, at(0), A, &[10, 11, 12]);
    assert!(schedule.is_empty());
}

#[test]
fn entries_found_that_the_grain_had_settled_are_counted_until_a_read_passes_them() {
    let mut schedule = after(8);
    schedule.found(&A, NonZeroUsize::new(3).unwrap(), at(0));
    store(&mut schedule, A, &[9]);
    let number = begin(&mut schedule, at(0), A, &[3]);
    schedule.answered(&A, number, &settled(5), at(0));
    forget(&mut schedule, at(0), A, 5);
    assert_eq!(schedule.entries(), 3, "two may be left, and the new one");
    let number = begin(&mut schedule, at(0), A, &[9]);
    assert_eq!(schedule.entries(), 1);
    schedule.answered(&A, number, &settled(9), at(0));
    forget(&mut schedule, at(0), A, 9);
    assert!(schedule.is_empty());
}

#[test]
fn a_held_entry_is_tried_at_the_longest_pause_and_told_once() {
    let mut schedule = schedule();
    store(&mut schedule, A, &[1, 2]);
    let number = begin(&mut schedule, at(0), A, &[1, 2]);
    let news = schedule.answered(&A, number, &holding(1), at(0)).held;
    assert_eq!(news, Some(held(1)));
    pauses_until(&mut schedule, LONGEST);
    store(&mut schedule, A, &[3]);
    pauses_until(&mut schedule, LONGEST);

    let number = begin(&mut schedule, LONGEST, A, &[1]);
    let news = schedule.answered(&A, number, &holding(1), LONGEST).held;
    assert_eq!(news, None);
    pauses_until(&mut schedule, LONGEST * 2);
    let number = begin(&mut schedule, LONGEST * 2, A, &[1]);
    schedule.failed(&A, number, LONGEST * 2);
    pauses_until(&mut schedule, LONGEST * 3);

    assert!(schedule.deleted(&A, 1, at(17)));
    forget(&mut schedule, at(17), A, 1);
    let number = begin(&mut schedule, at(17), A, &[2]);
    let news = schedule.answered(&A, number, &holding(2), at(17)).held;
    assert_eq!(news, Some(held(2)), "another entry is told as well");
}

/// What becomes of the oldest entry of a line.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fate {
    /// The attempt with it found no silo that hosts the grain.
    Unhosted,
    /// The attempt with it got no answer.
    Unknown,
    Settled,
    /// The attempt with it is answered that it cannot run.
    Held,
    /// It is deleted while the line waits.
    Deleted,
}

/// Every order of what may become of the entries of a line: that no silo hosts
/// their grain is told only once the pause before it was the longest, once for
/// each entry, and never makes an entry one that may have run. What settles or
/// deletes the oldest starts the pauses over, and another line goes on
/// meanwhile, with room for one attempt at a time.
#[test]
fn an_unhosted_entry_is_held_only_after_the_longest_pause() {
    const FATES: [Fate; 5] = [
        Fate::Unhosted,
        Fate::Unknown,
        Fate::Settled,
        Fate::Held,
        Fate::Deleted,
    ];
    const DEPTH: u32 = 6;
    let longest = PAUSE * 4;
    let rules = ReplayConfig {
        retry_max: longest,
        under_way: Capacity::ONE,
        ..rules()
    };
    let unhosted = |position| Held {
        position,
        why: Unrunnable::Unhosted,
    };
    for code in 0..FATES.len().pow(DEPTH) {
        let order: Vec<_> = (0..DEPTH)
            .map(|at| FATES[code / FATES.len().pow(at) % FATES.len()])
            .collect();
        let mut schedule = Schedule::new(rules, draws(7), None);
        store(&mut schedule, A, &[1, 2, 3, 4, 5, 6, 7]);
        let (mut now, mut oldest) = (at(0), 1);
        // The last pause since they started over, and what is known of the
        // oldest entry.
        let (mut last, mut told, mut ran) = (Duration::ZERO, false, false);
        for (step, &fate) in (100..).zip(&order) {
            if fate == Fate::Deleted {
                assert!(schedule.deleted(&A, oldest, now), "{order:?}");
            } else {
                let number = begin(&mut schedule, now, A, &[oldest]);
                let mut answer = |progress| schedule.answered(&A, number, &progress, now).held;
                let (heard, expected) = match fate {
                    Fate::Unhosted => {
                        let held = unhosted(oldest);
                        let progress = Progress {
                            held: Some(held),
                            ..Progress::default()
                        };
                        let due = !told && last == longest;
                        told |= due;
                        (answer(progress), due.then_some(held))
                    }
                    Fate::Held => {
                        let first = !mem::replace(&mut told, true);
                        (answer(holding(oldest)), first.then_some(held(oldest)))
                    }
                    Fate::Settled => (answer(settled(oldest)), None),
                    Fate::Unknown => {
                        schedule.failed(&A, number, now);
                        ran = true;
                        (None, None)
                    }
                    Fate::Deleted => unreachable!("no attempt carries it"),
                };
                assert_eq!(heard, expected, "{order:?} at {step}");
            }
            if matches!(fate, Fate::Settled | Fate::Deleted) {
                forget(&mut schedule, now, A, oldest);
                oldest += 1;
                (last, told, ran) = (Duration::ZERO, false, false);
                assert!(schedule.wake_at().unwrap() <= now, "{order:?} at {step}");
                continue;
            }
            let pause = if told {
                last = Duration::ZERO;
                longest
            } else {
                last = (last * 2).clamp(PAUSE, longest);
                last
            };
            store(&mut schedule, B, &[step]);
            succeed(&mut schedule, now, B, &[step]);
            let then = schedule.wake_at().unwrap();
            let off = then.abs_diff(now + pause);
            assert!(off < Duration::from_millis(1), "{order:?} at {step}");
            now = then;
        }
        let (_, number, ..) = reads(&mut schedule, now);
        let sorted = schedule.read(&A, number, &[expired(oldest)], now);
        let expected = if ran { Ran::Perhaps } else { Ran::Never };
        assert_eq!(sorted.expired, [(oldest, expected)], "{order:?}");
    }
}

#[test]
fn entries_before_a_held_one_are_tried_after_an_ordinary_pause() {
    let mut schedule = schedule();
    store(&mut schedule, A, &[1, 2, 3]);
    let number = begin(&mut schedule, at(0), A, &[1, 2, 3]);
    let news = schedule.answered(&A, number, &holding(3), at(0)).held;
    assert_eq!(news, Some(held(3)));
    pauses_until(&mut schedule, at(1));
    succeed(&mut schedule, at(1), A, &[1]);
    succeed(&mut schedule, at(1), A, &[2]);
    let number = begin(&mut schedule, at(1), A, &[3]);
    let news = schedule.answered(&A, number, &holding(3), at(1)).held;
    assert_eq!(news, None);
    pauses_until(&mut schedule, at(9));
}

#[test]
fn a_late_answer_settles_what_it_names_and_ends_no_newer_attempt() {
    let mut schedule = schedule();
    store(&mut schedule, A, &[1, 2, 3, 4]);
    let old = begin(&mut schedule, at(0), A, &[1, 2, 3]);
    schedule.failed(&A, old, at(0));
    let new = begin(&mut schedule, at(1), A, &[1]);
    schedule.answered(&A, old, &settled(2), at(1));
    assert_eq!(schedule.entries(), 2);
    assert_eq!(schedule.next(at(100)), None, "the newer one is under way");

    // It names a position above the one the attempt carried.
    schedule.answered(&A, new, &settled(3), at(2));
    forget(&mut schedule, at(2), A, 3);
    let number = begin(&mut schedule, at(2), A, &[4]);
    schedule.answered(&A, old, &settled(1), at(2));
    assert_eq!(schedule.entries(), 1, "nothing settled is lowered");
    schedule.answered(&A, number, &settled(4), at(2));
    forget(&mut schedule, at(2), A, 4);
    assert!(schedule.is_empty());
    schedule.answered(&A, old, &settled(4), at(2));
    assert!(schedule.is_empty(), "nor does it bring a line back");
}

#[test]
fn a_late_answer_that_settled_something_ends_the_pause() {
    let mut schedule = schedule();
    store(&mut schedule, A, &[1, 2, 3]);
    let number = begin(&mut schedule, at(0), A, &[1, 2, 3]);
    schedule.failed(&A, number, at(0));
    schedule.answered(&A, number, &Progress::default(), at(0));
    pauses_until(&mut schedule, at(1));
    schedule.answered(&A, number, &settled(2), at(0));
    forget(&mut schedule, at(0), A, 2);
    begin(&mut schedule, at(0), A, &[3]);
}

#[test]
fn an_expired_entry_is_told_once_and_those_around_it_go_on() {
    let mut schedule = schedule();
    store(&mut schedule, A, &[1, 2, 3]);
    let (_, number, ..) = reads(&mut schedule, at(0));
    let logged = [alive(&[1]), [expired(2)].into(), alive(&[3])].concat();
    let sorted = schedule.read(&A, number, &logged, at(0));
    assert_eq!(sorted.carried, [1, 3]);
    assert_eq!(sorted.expired, [(2, Ran::Never)]);
    assert_eq!(schedule.entries(), 2);
    assert!(!schedule.deleted(&A, 2, at(0)), "it was told");
    schedule.answered(&A, number, &settled(3), at(0));
    forget(&mut schedule, at(0), A, 3);
    assert!(schedule.is_empty());
}

#[test]
fn an_entry_expired_at_its_grain_first_waits_for_the_pauses() {
    let mut schedule = schedule();
    store(&mut schedule, A, &[1, 2]);
    let number = begin(&mut schedule, at(0), A, &[1, 2]);
    schedule.answered(&A, number, &settled(1), at(0));
    forget(&mut schedule, at(0), A, 1);
    pauses_until(&mut schedule, at(1));
    // The clock of the channel is still behind.
    let number = begin(&mut schedule, at(1), A, &[2]);
    schedule.answered(&A, number, &settled(1), at(1));
    pauses_until(&mut schedule, at(3));
    let (_, number, ..) = reads(&mut schedule, at(3));
    let sorted = schedule.read(&A, number, &[expired(2)], at(3));
    assert_eq!(sorted.expired, [(2, Ran::Never)]);
    forget(&mut schedule, at(3), A, 2);
    assert!(schedule.is_empty());
}

#[test]
fn a_found_entry_may_have_run_also_once_a_read_returned_it() {
    let mut schedule = after(4);
    schedule.found(&A, NonZeroUsize::MIN, at(0));
    let (_, number, ..) = reads(&mut schedule, at(0));
    let sorted = schedule.read(&A, number, &[expired(4)], at(0));
    assert_eq!(sorted.expired, [(4, Ran::Perhaps)]);
}

#[test]
fn an_entry_deleted_behind_others_is_forgotten_by_itself() {
    let mut schedule = schedule();
    store(&mut schedule, A, &[1, 2, 3]);
    let (_, number, ..) = reads(&mut schedule, at(0));
    schedule.deleted(&A, 2, at(0));
    // The read began before, so it still returns it.
    assert_eq!(read(&mut schedule, A, number, &[1, 2, 3]), [1, 3]);
    schedule.failed(&A, number, at(0));
    let step = schedule.next(at(0)).unwrap();
    assert_eq!(
        step.work,
        Work::Forget(2..=2),
        "it does not wait for the pause"
    );
    schedule.forgotten(&A, step.number, at(0));
    pauses_until(&mut schedule, at(1));
}

#[test]
fn an_entry_is_forgotten_again_until_the_log_did() {
    let mut schedule = schedule();
    store(&mut schedule, A, &[1, 2]);
    let number = begin(&mut schedule, at(0), A, &[1, 2]);
    schedule.answered(&A, number, &settled(2), at(0));
    assert_eq!(schedule.entries(), 0);
    let first = schedule.next(at(0)).unwrap();
    assert_eq!(first.work, Work::Forget(0..=2));
    schedule.failed(&A, first.number, at(0));
    pauses_until(&mut schedule, at(1));
    assert!(!schedule.is_empty());
    let second = schedule.next(at(1)).unwrap();
    assert_eq!(second.work, Work::Forget(0..=2));
    schedule.forgotten(&A, first.number, at(1));
    assert!(
        !schedule.is_empty(),
        "an answer to another step does not count"
    );
    schedule.forgotten(&A, second.number, at(1));
    assert!(schedule.is_empty());
}

#[test]
fn a_read_that_failed_is_repeated_after_a_pause_and_keeps_entries_together() {
    let mut schedule = schedule();
    store(&mut schedule, A, &[1, 2]);
    let (_, number, ..) = reads(&mut schedule, at(0));
    schedule.failed(&A, number, at(0));
    pauses_until(&mut schedule, at(1));
    let (_, second, _, entries) = reads(&mut schedule, at(1));
    assert_eq!(entries, 3);
    assert_eq!(read(&mut schedule, A, number, &[1, 2]), []);
    assert_eq!(read(&mut schedule, A, second, &[1, 2]), [1, 2]);
}

#[test]
fn a_line_takes_as_many_entries_as_it_has_room_for() {
    let mut schedule = Schedule::new(
        ReplayConfig {
            line: Capacity::from_const(2),
            room: Capacity::from_const(3),
            ..rules()
        },
        draws(7),
        None,
    );
    schedule.reserve(&A).unwrap();
    schedule.reserve(&A).unwrap();
    assert_eq!(
        schedule.reserve(&A),
        Err(Full),
        "counted before it is stored"
    );
    schedule.reserve(&B).unwrap();
    assert_eq!(schedule.reserve(&B), Err(Full), "the channel is full");
    assert_eq!(schedule.reserve(&"c"), Err(Full));
    assert_eq!(schedule.lines.len(), 2, "a refusal leaves no line");

    schedule.withdrawn(&B, at(0));
    assert_eq!(schedule.lines.len(), 1);
    schedule.stored(&A, 1, at(0));
    schedule.stored(&A, 2, at(0));
    assert_eq!(schedule.reserve(&A), Err(Full));
    succeed(&mut schedule, at(0), A, &[1, 2]);
    schedule.reserve(&A).unwrap();
    assert_eq!(schedule.reserve(&A), Ok(()));
}

#[test]
fn an_append_that_stored_nothing_gives_its_room_back_while_its_line_is_held() {
    let mut schedule = Schedule::new(
        ReplayConfig {
            line: Capacity::from_const(2),
            room: Capacity::from_const(2),
            ..rules()
        },
        draws(7),
        None,
    );
    store(&mut schedule, A, &[1]);
    let number = begin(&mut schedule, at(0), A, &[1]);
    schedule.answered(&A, number, &holding(1), at(0));
    schedule.reserve(&A).unwrap();
    assert_eq!(schedule.reserve(&A), Err(Full));
    schedule.withdrawn(&A, at(0));
    assert_eq!(schedule.entries(), 1);
    assert_eq!(schedule.reserve(&A), Ok(()));
    pauses_until(&mut schedule, LONGEST);
}

#[test]
fn an_entry_read_before_its_append_was_answered_counts_once() {
    let mut schedule = schedule();
    store(&mut schedule, A, &[1]);
    let (_, number, ..) = reads(&mut schedule, at(0));
    schedule.reserve(&A).unwrap();
    assert_eq!(read(&mut schedule, A, number, &[1, 2]), [1]);
    schedule.stored(&A, 2, at(0));
    assert_eq!((schedule.entries(), schedule.asked), (2, 0));
}

#[test]
fn nothing_found_is_left_once_the_grain_settled_up_to_the_newest() {
    let mut schedule = after(8);
    schedule.found(&A, NonZeroUsize::new(3).unwrap(), at(0));
    let number = begin(&mut schedule, at(0), A, &[3]);
    schedule.answered(&A, number, &settled(8), at(0));
    assert_eq!(schedule.entries(), 0);
    forget(&mut schedule, at(0), A, 8);
    assert!(schedule.is_empty());
}

#[test]
fn an_answer_tells_whether_it_settled_what_was_not_over() {
    let mut schedule = schedule();
    store(&mut schedule, A, &[1, 2, 3, 4]);
    let (_, number, ..) = reads(&mut schedule, at(0));
    let logged = [alive(&[1]), [expired(2)].into(), alive(&[3])].concat();
    let sorted = schedule.read(&A, number, &logged, at(0));
    assert_eq!(sorted.carried, [1, 3]);
    schedule.failed(&A, number, at(0));
    let mut answer = |progress| schedule.answered(&A, number, &progress, at(0));
    let news = answer(holding(1));
    assert_eq!((news.held, news.settled), (Some(held(1)), false));
    assert!(answer(settled(1)).settled);
    assert!(!answer(settled(1)).settled, "no news");
    assert!(!answer(settled(2)).settled, "it had expired");
    schedule.deleted(&A, 3, at(0));
    let news = schedule.answered(&A, number, &settled(3), at(0));
    assert!(!news.settled, "it was deleted");
}

#[test]
fn a_late_answer_that_tells_of_a_held_entry_leaves_the_pause_that_runs() {
    let mut schedule = schedule();
    store(&mut schedule, A, &[1, 2]);
    let late = begin(&mut schedule, at(0), A, &[1, 2]);
    schedule.failed(&A, late, at(0));
    let news = schedule.answered(&A, late, &holding(1), at(0));
    assert_eq!(news.held, Some(held(1)));
    pauses_until(&mut schedule, at(1));
    let number = begin(&mut schedule, at(1), A, &[1]);
    schedule.failed(&A, number, at(1));
    pauses_until(&mut schedule, at(9));
}

#[test]
fn an_append_in_doubt_is_not_deleted_while_entries_found_are_left() {
    let mut schedule = after(3);
    schedule.found(&A, NonZeroUsize::MIN, at(0));
    schedule.reserve(&A).unwrap();
    // The log stored it at 4, and its answer was lost.
    assert!(!schedule.deleted(&A, 4, at(0)));
    schedule.stored(&A, 4, at(0));
    assert_eq!((schedule.entries(), schedule.asked), (2, 0));
    succeed(&mut schedule, at(0), A, &[3]);
    succeed(&mut schedule, at(0), A, &[4]);
    assert!(schedule.is_empty());
}

#[test]
fn an_append_in_doubt_does_not_expire_while_entries_found_are_left() {
    let mut schedule = after(8);
    schedule.found(&A, NonZeroUsize::new(8).unwrap(), at(0));
    let number = begin(&mut schedule, at(0), A, &[1]);
    schedule.answered(&A, number, &settled(5), at(0));
    forget(&mut schedule, at(0), A, 5);
    succeed(&mut schedule, at(0), A, &[6]);
    succeed(&mut schedule, at(0), A, &[7]);
    schedule.reserve(&A).unwrap();
    let (_, number, from, entries) = reads(&mut schedule, at(0));
    assert_eq!((from, entries), (8, 3));
    let logged = [alive(&[8]), [expired(9)].into()].concat();
    let sorted = schedule.read(&A, number, &logged, at(0));
    assert_eq!((&*sorted.carried, &*sorted.expired), (&[8][..], &[][..]));
    schedule.answered(&A, number, &settled(8), at(0));
    forget(&mut schedule, at(0), A, 8);
    assert_eq!(schedule.next(at(100)), None, "nobody told of 9 yet");

    schedule.stored(&A, 9, at(0));
    assert_eq!((schedule.entries(), schedule.asked), (1, 0));
    let (_, number, ..) = reads(&mut schedule, at(0));
    let sorted = schedule.read(&A, number, &[expired(9)], at(0));
    assert_eq!(sorted.expired, [(9, Ran::Never)]);
    forget(&mut schedule, at(0), A, 9);
    assert!(schedule.is_empty());
}

#[test]
fn a_failed_attempt_is_followed_by_a_pause_also_when_an_append_ended_meanwhile() {
    // The entry at 4 is of another line.
    let mut schedule = after(4);
    schedule.found(&A, NonZeroUsize::new(3).unwrap(), at(0));
    // The grain had settled all of them before the silo started.
    let number = begin(&mut schedule, at(0), A, &[1]);
    schedule.reserve(&A).unwrap();
    schedule.answered(&A, number, &settled(3), at(0));
    forget(&mut schedule, at(0), A, 3);
    let (_, number, ..) = reads(&mut schedule, at(0));
    assert_eq!(read(&mut schedule, A, number, &[5]), []);
    schedule.stored(&A, 5, at(0));
    let number = begin(&mut schedule, at(0), A, &[5]);
    schedule.answered(&A, number, &holding(5), at(0));
    pauses_until(&mut schedule, LONGEST);
    store(&mut schedule, A, &[6]);
    let (_, _, from, entries) = reads(&mut schedule, LONGEST);
    assert_eq!((from, entries), (4, 1));
}

#[test]
fn an_entry_found_and_deleted_unread_is_told_once() {
    let mut schedule = after(9);
    schedule.found(&A, NonZeroUsize::new(3).unwrap(), at(0));
    assert!(schedule.deleted(&A, 7, at(0)));
    let step = schedule.next(at(0)).unwrap();
    assert_eq!(step.work, Work::Forget(7..=7));
    schedule.forgotten(&A, step.number, at(0));
    assert!(!schedule.deleted(&A, 7, at(0)));
    assert!(schedule.deleted(&A, 9, at(0)));
}

#[test]
fn an_entry_that_expired_among_those_found_is_not_deleted_again() {
    let mut schedule = after(9);
    schedule.found(&A, NonZeroUsize::new(6).unwrap(), at(0));
    succeed(&mut schedule, at(0), A, &[1]);
    succeed(&mut schedule, at(0), A, &[2]);
    succeed(&mut schedule, at(0), A, &[3]);
    let (_, number, ..) = reads(&mut schedule, at(0));
    let logged = [alive(&[5]), [expired(7)].into()].concat();
    let sorted = schedule.read(&A, number, &logged, at(0));
    assert_eq!(sorted.expired, [(7, Ran::Perhaps)]);
    schedule.failed(&A, number, at(0));
    let step = schedule.next(at(0)).unwrap();
    assert_eq!(step.work, Work::Forget(7..=7));
    schedule.forgotten(&A, step.number, at(0));
    assert!(!schedule.deleted(&A, 7, at(0)), "it was told");
    assert!(!schedule.deleted(&A, 6, at(0)), "no read returned it");
}

#[test]
fn a_position_not_given_out_yet_is_not_deleted() {
    let mut schedule = after(3);
    schedule.found(&A, NonZeroUsize::MIN, at(0));
    assert!(!schedule.deleted(&A, 4, at(0)));
    store(&mut schedule, A, &[4]);
    assert_eq!(schedule.entries(), 2);
    succeed(&mut schedule, at(0), A, &[3]);
    succeed(&mut schedule, at(0), A, &[4]);
    assert!(schedule.is_empty());
}

#[test]
fn deleting_an_entry_stored_since_the_start_keeps_those_found() {
    let mut schedule = after(4);
    schedule.found(&A, NonZeroUsize::new(2).unwrap(), at(0));
    store(&mut schedule, A, &[9]);
    assert!(schedule.deleted(&A, 9, at(0)));
    assert_eq!(schedule.entries(), 2);
    let step = schedule.next(at(0)).unwrap();
    assert_eq!(step.work, Work::Forget(9..=9));
    schedule.forgotten(&A, step.number, at(0));
    succeed(&mut schedule, at(0), A, &[3]);
    succeed(&mut schedule, at(0), A, &[4]);
    assert!(schedule.is_empty());
}

#[test]
fn deleting_an_entry_nobody_has_changes_nothing() {
    let mut schedule = schedule();
    assert!(!schedule.deleted(&A, 4, at(0)));
    assert!(schedule.is_empty());
    store(&mut schedule, A, &[1, 3]);
    assert!(!schedule.deleted(&A, 2, at(0)));
    assert!(!schedule.deleted(&A, u64::MAX, at(0)));
    begin(&mut schedule, at(0), A, &[1, 3]);
}

#[test]
fn a_log_that_returns_nothing_of_what_it_stored_is_asked_after_a_pause() {
    let mut schedule = schedule();
    store(&mut schedule, A, &[1]);
    let (_, number, ..) = reads(&mut schedule, at(0));
    assert_eq!(read(&mut schedule, A, number, &[]), []);
    pauses_until(&mut schedule, at(1));
}

/// A schedule that has two attempts under way at most.
fn narrow() -> Schedule<Line> {
    Schedule::new(
        ReplayConfig {
            under_way: Capacity::from_const(2),
            ..rules()
        },
        draws(7),
        None,
    )
}

#[test]
fn as_many_lines_are_under_way_as_the_rules_allow_and_none_starves() {
    let mut schedule = narrow();
    for (line, position) in [(A, 1), (B, 2), ("c", 3), ("d", 4)] {
        store(&mut schedule, line, &[position]);
    }
    let first = begin(&mut schedule, at(0), A, &[1]);
    let second = begin(&mut schedule, at(0), B, &[2]);
    assert_eq!(schedule.next(at(5)), None);
    assert_eq!(schedule.wake_at(), None, "only the end of one makes room");

    // Those that failed queue up behind those that did not have a turn.
    schedule.failed(&A, first, at(0));
    let third = begin(&mut schedule, at(5), "c", &[3]);
    assert_eq!(schedule.wake_at(), None);
    schedule.failed(&B, second, at(5));
    schedule.failed(&"c", third, at(5));
    begin(&mut schedule, at(9), "d", &[4]);
    begin(&mut schedule, at(9), A, &[1]);
    assert_eq!(schedule.next(at(9)), None);
}

#[test]
fn stuck_attempts_do_not_keep_lines_from_forgetting() {
    let mut schedule = narrow();
    for (line, position) in [(A, 1), (B, 2), ("c", 3)] {
        store(&mut schedule, line, &[position]);
    }
    begin(&mut schedule, at(0), A, &[1]);
    begin(&mut schedule, at(0), B, &[2]);
    schedule.deleted(&"c", 3, at(0));
    assert_eq!(schedule.wake_at(), Some(at(0)));
    forget(&mut schedule, at(0), "c", 3);
    assert_eq!(schedule.next(at(0)), None);
}

#[test]
fn lines_that_are_due_take_turns() {
    let mut schedule = schedule();
    store(&mut schedule, A, &[1, 2, 3, 4]);
    store(&mut schedule, B, &[5]);
    let number = begin(&mut schedule, at(0), A, &[1, 2, 3]);
    schedule.answered(&A, number, &settled(3), at(0));
    forget(&mut schedule, at(0), A, 3);
    begin(&mut schedule, at(0), B, &[5]);
    begin(&mut schedule, at(0), A, &[4]);
}

/// An answer on its way to the schedule, or an attempt on its way to its grain.
#[derive(Debug)]
enum Way {
    /// The log served a read.
    Read(Vec<u64>),
    /// The log forgot.
    Forgot,
    /// An attempt waits in the mailbox of its grain.
    Queued(Vec<u64>),
    /// A grain ran an attempt.
    Answer(Progress),
}

#[derive(Debug)]
struct Pending {
    line: usize,
    number: u64,
    way: Way,
}

/// An entry in the log.
#[derive(Debug, Clone, Copy)]
struct Entry {
    line: usize,
    expires: Option<Duration>,
}

const LINES: usize = 4;
const UNDER_WAY: usize = 2;
const ROOM: usize = 8;
const CHANNEL: usize = 20;
/// How far the clock of the channel is behind that of the grains.
const BEHIND: Duration = Duration::from_millis(400);

/// What the channel knows of a line, kept apart from what the schedule does.
#[derive(Debug, Default)]
struct Known {
    /// The position of each entry there was at the start.
    found: Vec<u64>,
    /// Those of them that a read returned, and what was stored since.
    seen: BTreeSet<u64>,
    /// How many of these an answer settled.
    settled: usize,
    /// How far the schedule heard that the grain settled.
    heard: u64,
    /// The step under way, and whether it is to forget.
    step: Option<(u64, bool)>,
    /// What the attempt under way carries.
    carried: Vec<u64>,
    /// Entries below it go one at a time, as an attempt with them failed.
    alone: u64,
    /// Whether it still has what was found.
    trial: bool,
    /// No read begins before.
    rest: Duration,
    /// No step begins before.
    log_rest: Duration,
}

/// A log, its grains and a channel around a schedule. The log acts as soon as
/// it is asked. Attempts run, and all answers arrive, in any order, also once
/// the channel gave them up, or they are lost.
struct World {
    schedule: Schedule<usize>,
    draws: Draws,
    now: Duration,
    log: BTreeMap<u64, Entry>,
    /// The position of every entry there ever was.
    stored: Vec<u64>,
    last: u64,
    /// The newest position at the start.
    newest: u64,
    /// What each grain settled.
    settled: [u64; LINES],
    known: [Known; LINES],
    pending: Vec<Pending>,
    /// The lines whose appended message the schedule was not told of yet, and
    /// the position of the first, if the append stored them.
    append: Option<(VecDeque<usize>, Option<u64>)>,
    /// Entries that the operator read, and deletes later.
    deletes: Vec<(usize, u64)>,
    /// The entries whose turn began.
    ran: BTreeSet<u64>,
    /// The entries deleted or expired, and what was told of them.
    over: BTreeMap<u64, Ran>,
    held: BTreeSet<u64>,
    /// Entries that no grain can run until failures stop.
    stuck: BTreeSet<u64>,
    failures: bool,
}

impl World {
    /// A world whose log is empty, unless it holds what was `found`.
    fn new(seed: u128, found: bool) -> Self {
        let rules = ReplayConfig {
            under_way: Capacity::from_const(UNDER_WAY),
            line: Capacity::from_const(ROOM),
            room: Capacity::from_const(CHANNEL),
            retry_jitter: true,
            ..rules()
        };
        let mut world = Self {
            schedule: Schedule::new(rules, draws(seed), None),
            draws: draws(!seed),
            now: at(0),
            log: BTreeMap::new(),
            stored: Vec::new(),
            last: 0,
            newest: 0,
            settled: [0; LINES],
            known: Default::default(),
            pending: Vec::new(),
            append: None,
            deletes: Vec::new(),
            ran: BTreeSet::new(),
            over: BTreeMap::new(),
            held: BTreeSet::new(),
            stuck: BTreeSet::new(),
            failures: true,
        };
        if found {
            world.restart();
            world.schedule = Schedule::new(rules, draws(seed), Some(world.newest));
            for (line, known) in world.known.iter().enumerate() {
                if let Some(entries) = NonZeroUsize::new(known.found.len()) {
                    world.schedule.found(&line, entries, world.now);
                }
            }
        }
        world
    }

    /// The log holds entries from an earlier life, of which the grains ran and
    /// settled some.
    fn restart(&mut self) {
        for _ in 0..self.draw(CHANNEL) {
            let line = self.draw(LINES);
            self.store(line);
        }
        // The newest may have been forgotten.
        self.last += u64::try_from(self.draw(3)).unwrap();
        self.newest = self.last;
        for line in 0..LINES {
            let positions = self.of(line);
            let settled = self.draw(positions.len() + 1);
            self.settled[line] = settled.checked_sub(1).map_or(0, |last| positions[last]);
            self.ran.extend(&positions[..settled]);
            self.known[line].trial = !positions.is_empty();
            self.known[line].found = positions;
        }
    }

    fn draw(&mut self, below: usize) -> usize {
        let below = u64::try_from(below).unwrap();
        usize::try_from(self.draws.draw() % below).unwrap()
    }

    fn fails(&mut self, one_in: usize) -> bool {
        self.failures && self.draw(one_in) == 0
    }

    /// The positions of a line in the log.
    fn of(&self, line: usize) -> Vec<u64> {
        let entries = self.log.iter().filter(|(_, entry)| entry.line == line);
        entries.map(|(&position, _)| position).collect()
    }

    /// Whether the schedule was told how the append of `position` ended.
    fn is_told(&self, position: u64) -> bool {
        !matches!(self.append, Some((_, Some(next))) if position >= next)
    }

    /// Whether the channel knows that the entry of `line` is over.
    fn is_done(&self, line: usize, position: u64) -> bool {
        position <= self.known[line].heard || self.over.contains_key(&position)
    }

    /// The entries of `line` that the schedule has to have, in order.
    fn left(&self, line: usize) -> Vec<u64> {
        let mut left = self.of(line);
        left.retain(|&position| self.is_told(position) && !self.is_done(line, position));
        left
    }

    fn store(&mut self, line: usize) {
        self.last += 1;
        let expires = (self.draw(3) == 0)
            .then(|| self.now + Duration::from_millis(self.draws.draw() % 8_000));
        self.log.insert(self.last, Entry { line, expires });
        self.stored.push(self.last);
        if self.fails(12) {
            self.stuck.insert(self.last);
        }
    }

    fn append(&mut self) {
        if self.append.is_some() {
            return;
        }
        let mut lines = VecDeque::new();
        for _ in 0..=self.draw(4) {
            let line = self.draw(LINES);
            let before = (self.schedule.entries, self.schedule.asked);
            match self.schedule.reserve(&line) {
                Ok(()) => lines.push_back(line),
                Err(Full) => {
                    assert_eq!(before, (self.schedule.entries, self.schedule.asked));
                }
            }
        }
        let stored = !self.fails(4);
        // Positions that nothing was stored at leave gaps.
        self.last += u64::try_from(self.draw(3)).unwrap();
        let first = self.last + 1;
        if stored {
            for &line in &lines {
                self.store(line);
            }
        }
        self.append = Some((lines, stored.then_some(first)));
    }

    /// The channel tells whether the append stored the next of its messages.
    fn append_ends(&mut self) {
        let Some((mut lines, next)) = self.append.take() else {
            return;
        };
        let Some(line) = lines.pop_front() else {
            return;
        };
        match next {
            Some(position) => {
                self.schedule.stored(&line, position, self.now);
                self.known[line].seen.insert(position);
            }
            None => self.schedule.withdrawn(&line, self.now),
        }
        if !lines.is_empty() {
            self.append = Some((lines, next.map(|position| position + 1)));
        }
    }

    /// How many lines forget, or have an attempt.
    fn under_way(&self, forgets: bool) -> usize {
        let steps = self.known.iter().filter_map(|known| known.step);
        steps.filter(|(_, forget)| *forget == forgets).count()
    }

    fn step(&mut self) {
        let Some(Step { line, number, work }) = self.schedule.next(self.now) else {
            let wake = self.schedule.wake_at();
            assert!(wake.is_none_or(|at| at > self.now), "nothing is due");
            return;
        };
        let known = &mut self.known[line];
        assert_eq!(known.step, None, "one step of a line at a time");
        assert!(self.now >= known.log_rest, "the log has a pause");
        let forgets = matches!(work, Work::Forget(_));
        known.step = Some((number, forgets));
        assert!(self.under_way(forgets) <= UNDER_WAY);
        let way = match work {
            Work::Forget(positions) => {
                let mut all = true;
                let named = self.of(line).into_iter();
                for position in named.filter(|position| positions.contains(position)) {
                    assert!(self.is_done(line, position), "{position} is not over");
                    if self.fails(4) {
                        all = false;
                    } else {
                        self.log.remove(&position);
                    }
                }
                if !all || self.fails(4) {
                    return;
                }
                Way::Forgot
            }
            Work::Read { from, entries } => {
                self.check_read(line, entries.get());
                let bytes = 1 + self.draw(entries.get());
                let mut positions = self.of(line);
                positions.retain(|&position| position >= from);
                positions.truncate(bytes);
                Way::Read(positions)
            }
        };
        self.pending.push(Pending { line, number, way });
    }

    /// An attempt with at most `entries` entries of `line` begins.
    fn check_read(&self, line: usize, entries: usize) {
        let known = &self.known[line];
        assert!(self.now >= known.rest, "the line has a pause");
        let failed = self.left(line).first().is_some_and(|&at| at < known.alone);
        let attempt = rules().entries.get();
        let seen = known.seen.iter();
        let over = seen.filter(|&&position| self.is_done(line, position));
        if failed || known.trial && over.count() < attempt {
            assert_eq!(entries, 1, "one at a time");
        } else if !known.trial || known.settled >= attempt {
            assert_eq!(entries, attempt, "no longer one at a time");
        }
    }

    /// The grain of `line` runs an attempt with `positions`.
    fn run(&mut self, line: usize, positions: &[u64]) -> Progress {
        let mut progress = Progress::default();
        let mut last = self.settled[line];
        let mut ran = Vec::new();
        for &position in positions {
            if position <= last {
                continue;
            }
            for passed in self.of(line) {
                let over = passed <= last || passed >= position || self.is_done(line, passed);
                assert!(over, "{passed} is passed over for {position}");
            }
            let expires = self.log.get(&position).and_then(|entry| entry.expires);
            if self.fails(10) || expires.is_some_and(|expires| self.now + BEHIND >= expires) {
                break;
            }
            if self.failures && self.stuck.contains(&position) {
                progress.held = Some(held(position));
                break;
            }
            let told = self.over.get(&position);
            assert_ne!(told, Some(&Ran::Never), "{position} runs after all");
            self.ran.insert(position);
            ran.push(position);
            last = position;
        }
        // The store may refuse a save, after it took one of a part.
        if !ran.is_empty() && self.fails(4) {
            progress.unsaved = Some(last);
            let saved = self.draw(ran.len());
            ran.truncate(saved);
        }
        if let Some(&saved) = ran.last() {
            self.settled[line] = saved;
        }
        progress.settled = (self.settled[line] > 0).then_some(self.settled[line]);
        progress
    }

    /// The channel tells that an entry is over without being settled.
    fn tell(&mut self, position: u64, ran: Ran) {
        if ran == Ran::Never {
            assert!(!self.ran.contains(&position), "{position} did run");
        }
        assert_eq!(
            self.over.insert(position, ran),
            None,
            "{position} told twice"
        );
    }

    /// The log answers the read of step `number`, which is the one under way if
    /// it is `current`.
    fn read(&mut self, line: usize, number: u64, positions: &[u64], current: bool) {
        let logged = positions.iter().map(|&position| {
            let expires = self.log.get(&position).and_then(|entry| entry.expires);
            Logged {
                position,
                expired: expires.is_some_and(|expires| self.now >= expires),
            }
        });
        let logged: Vec<_> = logged.collect();
        let mut expired = Vec::new();
        let mut carried = Vec::new();
        for entry in &logged {
            if current && self.is_told(entry.position) && !self.is_done(line, entry.position) {
                let due = if entry.expired {
                    &mut expired
                } else {
                    &mut carried
                };
                due.push(entry.position);
            }
        }
        let sorted = self.schedule.read(&line, number, &logged, self.now);
        assert_eq!(sorted.carried, carried);
        let told = sorted.expired.iter().map(|&(position, _)| position);
        assert_eq!(told.collect::<Vec<_>>(), expired);

        let returned = expired.into_iter().chain(carried);
        let found = returned.filter(|&position| position <= self.newest);
        self.known[line].seen.extend(found);
        for (position, ran) in sorted.expired {
            self.tell(position, ran);
        }
        if sorted.carried.is_empty() {
            if current {
                self.known[line].step = None;
            }
        } else {
            self.known[line].carried.clone_from(&sorted.carried);
            let way = Way::Queued(sorted.carried);
            self.pending.push(Pending { line, number, way });
        }
    }

    /// The channel hears how far the grain got.
    fn answered(&mut self, line: usize, number: u64, progress: &Progress, current: bool) {
        let settled = progress.settled.unwrap_or(0);
        let left = self.left(line).into_iter();
        let settles = left
            .filter(|position| *position <= settled && self.known[line].seen.contains(position));
        let settles = settles.count();
        let news = self.schedule.answered(&line, number, progress, self.now);
        assert_eq!(news.settled, settles > 0);
        if let Some(held) = news.held {
            assert!(self.held.insert(held.position), "{held:?} told twice");
        }
        let known = &mut self.known[line];
        known.heard = known.heard.max(settled);
        known.settled += settles;
        if settles > 0 {
            known.rest = Duration::ZERO;
        }
        if current {
            self.attempt_ends(line);
        }
    }

    /// The attempt of `line` ended, and is followed by a pause if something it
    /// carried is left.
    fn attempt_ends(&mut self, line: usize) {
        let first = self.left(line).first().copied();
        let known = &mut self.known[line];
        known.step = None;
        let last = *known.carried.last().unwrap();
        known.carried.clear();
        known.rest = match first.filter(|&first| first <= last) {
            Some(first) => {
                known.alone = known.alone.max(last + 1);
                let held = self.held.contains(&first);
                self.now + if held { LONGEST } else { PAUSE }
            }
            None => Duration::ZERO,
        };
    }

    fn arrive(&mut self) {
        if self.pending.is_empty() {
            return;
        }
        let nth = self.draw(self.pending.len());
        let Pending { line, number, way } = self.pending.swap_remove(nth);
        let step = self.known[line].step;
        let current = step.is_some_and(|(current, _)| current == number);
        match way {
            Way::Forgot => {
                self.schedule.forgotten(&line, number, self.now);
                if current {
                    self.known[line].step = None;
                }
            }
            Way::Read(positions) => self.read(line, number, &positions, current),
            Way::Queued(positions) => {
                let way = Way::Answer(self.run(line, &positions));
                if !self.fails(6) {
                    self.pending.push(Pending { line, number, way });
                }
            }
            Way::Answer(progress) => {
                self.answered(line, number, &progress, current);
                if self.fails(4) {
                    let way = Way::Answer(progress);
                    self.pending.push(Pending { line, number, way });
                }
            }
        }
    }

    fn give_up(&mut self, line: usize) {
        let Some((number, _)) = self.known[line].step else {
            return;
        };
        self.schedule.failed(&line, number, self.now);
        if self.known[line].carried.is_empty() {
            self.known[line].step = None;
            self.known[line].log_rest = self.now + PAUSE;
        } else {
            self.attempt_ends(line);
        }
    }

    /// The operator reads an entry to delete, deletes one read before, or names
    /// any position given out since the start, or not yet.
    fn delete(&mut self) {
        let (line, position) = match self.draw(3) {
            0 => {
                let nth = self.draw(self.log.len() + 1);
                let entry = self.log.iter().nth(nth);
                self.deletes
                    .extend(entry.map(|(&position, entry)| (entry.line, position)));
                return;
            }
            1 if !self.deletes.is_empty() => {
                // It stays, so that it is deleted twice at times.
                let nth = self.draw(self.deletes.len());
                self.deletes[nth]
            }
            _ => {
                let since = usize::try_from(self.last - self.newest).unwrap();
                let nth = u64::try_from(self.draw(since + 4)).unwrap();
                (self.draw(LINES), self.newest + 1 + nth)
            }
        };
        let left = self.left(line);
        let deleted = self.schedule.deleted(&line, position, self.now);
        assert_eq!(deleted, left.contains(&position), "{position}");
        if deleted {
            // The channel tells so too, as an attempt may still run it.
            self.tell(position, Ran::Perhaps);
            if left.first() == Some(&position) {
                self.known[line].rest = Duration::ZERO;
            }
        }
    }

    fn check(&mut self) {
        let mut entries = 0;
        for line in 0..LINES {
            let Some(state) = self.schedule.lines.get(&line) else {
                assert_eq!(self.left(line), []);
                self.known[line].trial = false;
                continue;
            };
            let known = &self.known[line];
            // Those that were over before a read returned them still count.
            let unseen = known.found.iter().filter(|&&position| {
                self.is_done(line, position) && !known.seen.contains(&position)
            });
            let unseen = if state.unread == 0 { 0 } else { unseen.count() };
            assert_eq!(state.entries(), self.left(line).len() + unseen);
            assert!(state.unread == 0 || known.heard < self.newest);
            assert!(!known.found.is_empty() || state.entries() + state.asked <= ROOM);
            entries += state.entries();
        }
        assert_eq!(self.schedule.entries(), entries);
        assert!(entries + self.schedule.asked <= CHANNEL);
        assert_eq!(
            self.schedule.asked,
            self.append.as_ref().map_or(0, |(lines, _)| lines.len())
        );
        assert_eq!(self.schedule.attempts.under_way, self.under_way(false));
        assert_eq!(self.schedule.forgets.under_way, self.under_way(true));
    }

    fn event(&mut self) {
        match self.draw(20) {
            0..2 => self.append(),
            2..6 => self.append_ends(),
            6..11 => self.step(),
            11..17 => self.arrive(),
            17 => {
                let line = self.draw(LINES);
                self.give_up(line);
            }
            18 => self.now += Duration::from_millis(self.draws.draw() % 3_000),
            _ => self.delete(),
        }
        self.check();
    }

    /// Failures stop, and everything that waits gets done.
    fn finish(&mut self) {
        self.failures = false;
        while self.append.is_some() {
            self.append_ends();
            self.check();
        }
        for _ in 0..2_000 {
            if self.schedule.is_empty() {
                break;
            }
            while !self.pending.is_empty() {
                self.arrive();
                self.check();
            }
            for line in 0..LINES {
                self.give_up(line);
            }
            if let Some(then) = self.schedule.wake_at() {
                self.now = self.now.max(then);
            }
            self.step();
            self.check();
        }
        assert!(self.schedule.is_empty(), "{:?}", self.schedule);
        assert_eq!((self.schedule.entries, self.schedule.asked), (0, 0));
        assert!(self.schedule.attempts.due.is_empty() && self.schedule.forgets.due.is_empty());
        assert!(self.log.is_empty(), "{:?} are left", self.log);
        for position in &self.stored {
            let seen = self.over.contains_key(position) || self.ran.contains(position);
            assert!(seen, "{position} vanished unseen");
        }
    }
}

#[rstest]
#[case::with_entries_found_at_the_start(true, 2_000, 150)]
#[case::with_an_empty_log_at_the_start(false, 100, 1_500)]
fn random_events_skip_nothing_and_every_line_gets_done(
    #[case] found: bool,
    #[case] seeds: u128,
    #[case] events: usize,
) {
    for seed in 0..seeds {
        let run = catch_unwind(|| {
            let mut world = World::new(seed, found);
            for _ in 0..events {
                world.event();
            }
            world.finish();
        });
        assert!(run.is_ok(), "failed with seed {seed}");
    }
}
