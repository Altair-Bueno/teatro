//! Scenarios for the log of a persistent channel: what [`LogApi`] promises
//! while every turn is answered, driven turn by turn as a silo's runtime would.
//! That a failed [`Append`] stores nothing, and that [`Identify`] counts one
//! that failed or was dropped, needs faults that only the tests of each log can
//! cause.
//!
//! No silo and no clock of the suite is involved, so a log that talks to a
//! server takes as long as it needs.
//!
//! Each scenario is given `open`, which opens the log under test. Its first
//! call opens a log that nothing was ever appended to. A later call, made only
//! once the log of the call before was dropped, opens the same log again.
//! Whatever opening needs to do, it does inside `open`, which panics if it
//! cannot.
//!
//! [`LogApi`] has no request that gives a log a new identity, so the scenario
//! of that is also given `renew`, which has the log under test draw one and
//! panics if it cannot.
//!
//! [`log_tests!`](crate::log_tests) makes a test of each scenario.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "scenarios are tests: they panic when a log breaks a rule"
)]

use alloc::vec::Vec;
use core::num::NonZeroUsize;
use core::ops::RangeInclusive;
use core::time::Duration;

use teatro::grain::GrainInterface;
use teatro::grain::Message;
use teatro::persistence::ChannelId;
use teatro::runtime::LocalDispatch;
use teatro::system::log::Append;
use teatro::system::log::ForgetEntries;
use teatro::system::log::Identify;
use teatro::system::log::Identity;
use teatro::system::log::Line;
use teatro::system::log::LinePage;
use teatro::system::log::Lines;
use teatro::system::log::LogApi;
use teatro::system::log::Logged;
use teatro::system::log::Read;
use teatro::system::log::Unsettled;
use teatro::system::log::Waiting;
use teatro::wire::Fingerprint;
use teatro_test::Slot;

/// Expand to a test of every scenario of [`log`](crate::log).
///
/// `$test` is the attribute that runs an async test, and `$open` an expression
/// for the `open` of one scenario, evaluated anew in each test, inside it, so
/// it may `.await`. Each evaluation is of a log of its own. `$renew` is one for
/// the `renew` of the scenario that needs it.
///
/// ```ignore
/// teatro_conformance::log_tests!(
///     tokio::test,
///     a_fresh_log().await,
///     async |log: &mut MyLog| log.renew_identity().await.unwrap(),
/// );
/// ```
#[macro_export]
macro_rules! log_tests {
    ($test:meta, $open:expr, $renew:expr $(,)?) => {
        $crate::log_tests!(
            @each $test, ($open);
            entries_are_read_back_as_they_were_appended,
            an_append_of_nothing_stores_nothing,
            a_read_stops_at_its_limits_but_reads_the_first_entry_however_large,
            forgetting_drops_the_positions_of_one_line_and_repeats_harmlessly,
            entries_that_were_not_forgotten_are_there_after_a_reopening,
            pages_of_lines_miss_none_when_their_last_one_is_forgotten,
            no_position_is_used_twice_after_all_were_forgotten_and_the_log_reopened,
            the_newest_position_outlives_its_entry_and_a_reopening,
            the_identity_stays_over_a_reopening,
        );
        $crate::log_tests!(
            @each $test, ($open, $renew);
            a_renewed_log_fails_everything_until_it_is_asked_which_it_is,
        );
    };
    (@each $test:meta, $given:tt; $($scenario:ident),* $(,)?) => {
        $(
            #[$test]
            async fn $scenario() {
                $crate::log::$scenario $given.await;
            }
        )*
    };
}

type Request = <LogApi as GrainInterface>::Request;

/// One turn of the log: `None` if it failed or did not answer.
async fn ask<L, M>(log: &mut L, msg: M) -> Option<M::Reply>
where
    L: LocalDispatch<(), Slot>,
    L::Mailbox: From<Request>,
    M: Message<Reply: Send>,
    Request: From<M>,
{
    let mut slot = Slot::default();
    let request = Request::from(msg).into();
    log.dispatch(request, &mut (), &mut slot).await.ok()?;
    slot.take()
}

#[teatro::interface(name = "kit.log.target", version = 1, key = u32, placement = teatro::Anywhere)]
trait TargetApi {}

fn line(key: &[u8]) -> Line {
    Line {
        interface: Fingerprint::interface::<TargetApi>(),
        key: key.to_vec(),
    }
}

/// A line of another interface than those of [`line`].
fn other_line(key: &[u8]) -> Line {
    Line {
        interface: Fingerprint::interface::<LogApi>(),
        key: key.to_vec(),
    }
}

fn message(line: &Line, payload: &[u8]) -> Unsettled {
    Unsettled {
        line: line.clone(),
        message: Fingerprint::message::<Identify>(),
        payload: payload.to_vec(),
        expires: None,
    }
}

async fn append<L>(log: &mut L, messages: Vec<Unsettled>) -> Option<u64>
where
    L: LocalDispatch<(), Slot>,
    L::Mailbox: From<Request>,
{
    ask(log, Append { messages }).await.expect("append")
}

/// Up to `entries` entries and `bytes` bytes of `line` from `from` on.
async fn read_some<L>(
    log: &mut L,
    line: &Line,
    from: u64,
    entries: usize,
    bytes: usize,
) -> Vec<Logged>
where
    L: LocalDispatch<(), Slot>,
    L::Mailbox: From<Request>,
{
    let read = Read {
        line: line.clone(),
        from,
        entries: NonZeroUsize::new(entries).unwrap(),
        bytes,
    };
    ask(log, read).await.expect("read")
}

/// Position and payload of every entry of `line`.
async fn read_all<L>(log: &mut L, line: &Line) -> Vec<(u64, Vec<u8>)>
where
    L: LocalDispatch<(), Slot>,
    L::Mailbox: From<Request>,
{
    read_some(log, line, 0, 1000, usize::MAX)
        .await
        .into_iter()
        .map(|entry| (entry.position, entry.payload))
        .collect()
}

async fn forget<L>(log: &mut L, line: &Line, positions: RangeInclusive<u64>)
where
    L: LocalDispatch<(), Slot>,
    L::Mailbox: From<Request>,
{
    let forget = ForgetEntries {
        line: line.clone(),
        positions,
    };
    ask(log, forget).await.expect("forget");
}

async fn page<L>(log: &mut L, after: Option<Line>, limit: usize) -> LinePage
where
    L: LocalDispatch<(), Slot>,
    L::Mailbox: From<Request>,
{
    let limit = NonZeroUsize::new(limit).unwrap();
    ask(log, Lines { after, limit }).await.expect("lines")
}

/// Follow the pages of lines from the first to the last, none of which may
/// exceed `limit`, forgetting the entries of the last line of each before the
/// next is asked for, if `forgetting`. A line may be named more than once.
async fn listing<L>(log: &mut L, limit: usize, forgetting: bool) -> Vec<Waiting>
where
    L: LocalDispatch<(), Slot>,
    L::Mailbox: From<Request>,
{
    // Far more pages than the few lines of a scenario need, empty ones
    // included: a listing that takes more never ends.
    let most = 1000;
    let mut found = Vec::new();
    let mut after = None;
    for _ in 0..most {
        let read = page(log, after, limit).await;
        assert!(read.lines.len() <= limit, "{read:?}");
        if let Some(last) = read.lines.last().filter(|_| forgetting) {
            forget(log, &last.line, 0..=u64::MAX).await;
        }
        found.extend(read.lines);
        after = read.next;
        if after.is_none() {
            return found;
        }
    }
    panic!("no end after {most} pages: {found:?}");
}

/// Assert that `found` names every one of `lines`, and no other.
fn assert_names(found: &[Waiting], lines: &[Line]) {
    assert!(
        lines
            .iter()
            .all(|line| found.iter().any(|w| w.line == *line)),
        "a line is missing: {found:?}"
    );
    assert!(
        found.iter().all(|w| lines.contains(&w.line)),
        "a line too many: {found:?}"
    );
}

/// The entry that keeps `message` at `position`.
fn logged(position: u64, message: &Unsettled) -> Logged {
    Logged {
        position,
        message: message.message,
        payload: message.payload.clone(),
        expires: message.expires,
    }
}

/// Every entry of `line`, whole.
async fn entries_of<L>(log: &mut L, line: &Line) -> Vec<Logged>
where
    L: LocalDispatch<(), Slot>,
    L::Mailbox: From<Request>,
{
    read_some(log, line, 0, 1000, usize::MAX).await
}

async fn identify<L>(log: &mut L) -> Identity
where
    L: LocalDispatch<(), Slot>,
    L::Mailbox: From<Request>,
{
    ask(log, Identify).await.expect("identify")
}

/// Entries come back with their line, fingerprint, payload and time they
/// expire, those of each line in order.
pub async fn entries_are_read_back_as_they_were_appended<L>(mut open: impl AsyncFnMut() -> L)
where
    L: LocalDispatch<(), Slot>,
    L::Mailbox: From<Request>,
{
    let mut log = open().await;
    // A key may be any bytes, also ones that mean something where a log may
    // write them.
    let (lamp, door) = (line(b""), line(b"a.b *>\0\xff"));
    let on = message(&lamp, b"on");
    let dated = Unsettled {
        expires: Some(Duration::new(u64::from(u32::MAX) * 7, 999_999_999)),
        ..message(&door, b"open")
    };
    let other = Unsettled {
        message: Fingerprint::message::<Append>(),
        ..message(&lamp, b"")
    };
    let shut = message(&door, b"shut");
    let first = append(
        &mut log,
        alloc::vec![on.clone(), dated.clone(), other.clone()],
    )
    .await
    .unwrap();
    let fourth = append(&mut log, alloc::vec![shut.clone()]).await.unwrap();
    assert!(fourth > first + 2, "{fourth} after {first}");

    assert_eq!(
        entries_of(&mut log, &lamp).await,
        [logged(first, &on), logged(first + 2, &other)]
    );
    assert_eq!(
        entries_of(&mut log, &door).await,
        [logged(first + 1, &dated), logged(fourth, &shut)]
    );
    assert_eq!(entries_of(&mut log, &other_line(b"")).await, []);
}

/// An append without messages answers `None` and stores nothing.
pub async fn an_append_of_nothing_stores_nothing<L>(mut open: impl AsyncFnMut() -> L)
where
    L: LocalDispatch<(), Slot>,
    L::Mailbox: From<Request>,
{
    let mut log = open().await;
    assert_eq!(append(&mut log, Vec::new()).await, None);
    assert_eq!(listing(&mut log, 10, false).await, []);
    assert_eq!(identify(&mut log).await.newest, None);
}

/// A read stops at its limit of entries or of bytes, except that the first
/// entry is read however large it is.
pub async fn a_read_stops_at_its_limits_but_reads_the_first_entry_however_large<L>(
    mut open: impl AsyncFnMut() -> L,
) where
    L: LocalDispatch<(), Slot>,
    L::Mailbox: From<Request>,
{
    let mut log = open().await;
    let lamp = line(b"lamp");
    let payloads: [&[u8]; 4] = [&[1; 10], &[2; 4], &[3; 4], &[4; 1]];
    let messages = payloads.map(|p| message(&lamp, p)).to_vec();
    let first = append(&mut log, messages).await.unwrap();
    let mut positions = async |from, entries, bytes| {
        read_some(&mut log, &lamp, from, entries, bytes)
            .await
            .into_iter()
            .map(|entry| entry.position - first)
            .collect::<Vec<_>>()
    };
    assert_eq!(positions(0, 2, usize::MAX).await, [0, 1]);
    assert_eq!(positions(0, 9, 3).await, [0]);
    assert_eq!(positions(0, 9, 0).await, [0]);
    assert_eq!(positions(first + 1, 9, 8).await, [1, 2]);
    assert_eq!(positions(first + 1, 9, 7).await, [1]);
    assert_eq!(positions(first + 1, 9, 9).await, [1, 2, 3]);
    assert_eq!(positions(first + 4, 9, 100).await, [0_u64; 0]);
    assert_eq!(positions(u64::MAX, 9, 100).await, [0_u64; 0]);
    // A read that stopped early leaves the log free to write.
    let next = append(&mut log, alloc::vec![message(&lamp, b"x")])
        .await
        .unwrap();
    assert!(next > first + 3, "{next} after {first}");
}

/// Forgetting positions drops those of one line only, and may be repeated.
pub async fn forgetting_drops_the_positions_of_one_line_and_repeats_harmlessly<L>(
    mut open: impl AsyncFnMut() -> L,
) where
    L: LocalDispatch<(), Slot>,
    L::Mailbox: From<Request>,
{
    let mut log = open().await;
    let (lamp, door) = (line(b"lamp"), line(b"door"));
    let messages = alloc::vec![
        message(&lamp, b"1"),
        message(&door, b"2"),
        message(&lamp, b"3"),
        message(&lamp, b"4"),
    ];
    let first = append(&mut log, messages).await.unwrap();
    let left = [(first + 3, b"4".to_vec())];

    forget(&mut log, &lamp, first + 3..=first).await;
    assert_eq!(read_all(&mut log, &lamp).await.len(), 3);
    forget(&mut log, &lamp, first..=first + 2).await;
    assert_eq!(read_all(&mut log, &lamp).await, left);
    forget(&mut log, &lamp, first..=first + 2).await;
    assert_eq!(read_all(&mut log, &lamp).await, left);
    assert_eq!(
        read_all(&mut log, &door).await,
        [(first + 1, b"2".to_vec())]
    );
    forget(&mut log, &lamp, u64::MAX..=u64::MAX).await;
    assert_eq!(read_all(&mut log, &lamp).await, left);
    forget(&mut log, &lamp, 0..=u64::MAX).await;
    assert_eq!(read_all(&mut log, &lamp).await, []);
}

/// What was not forgotten is there once the log is opened again, and what was
/// forgotten is not.
pub async fn entries_that_were_not_forgotten_are_there_after_a_reopening<L>(
    mut open: impl AsyncFnMut() -> L,
) where
    L: LocalDispatch<(), Slot>,
    L::Mailbox: From<Request>,
{
    let mut log = open().await;
    let (lamp, door) = (line(b"lamp"), line(b"door"));
    let messages = [
        message(&lamp, b"1"),
        message(&door, b"2"),
        Unsettled {
            message: Fingerprint::message::<Append>(),
            expires: Some(Duration::new(7, 1)),
            ..message(&lamp, b"3")
        },
    ];
    let first = append(&mut log, messages.to_vec()).await.unwrap();
    forget(&mut log, &lamp, first..=first).await;
    drop(log);
    let mut log = open().await;

    assert_eq!(
        entries_of(&mut log, &lamp).await,
        [logged(first + 2, &messages[2])]
    );
    assert_eq!(
        entries_of(&mut log, &door).await,
        [logged(first + 1, &messages[1])]
    );
    let found = listing(&mut log, 10, false).await;
    assert_names(&found, &[lamp.clone(), door]);
    for waiting in &found {
        let at = if waiting.line == lamp {
            first + 2
        } else {
            first + 1
        };
        assert_eq!((waiting.entries, waiting.first), (1, at), "{waiting:?}");
    }
}

/// Following the pages of lines misses none, also when the last line of each
/// page is forgotten before the next one is asked for.
pub async fn pages_of_lines_miss_none_when_their_last_one_is_forgotten<L>(
    mut open: impl AsyncFnMut() -> L,
) where
    L: LocalDispatch<(), Slot>,
    L::Mailbox: From<Request>,
{
    let mut log = open().await;
    let lines = [
        line(b""),
        line(b"a"),
        line(b"ab"),
        line(b"b"),
        other_line(b"a"),
    ];
    let messages = lines.iter().chain([&lines[2]]).map(|l| message(l, b"x"));
    let first = append(&mut log, messages.collect()).await.unwrap();

    let whole = listing(&mut log, 10, false).await;
    assert_names(&whole, &lines);
    for (at, line) in (first..).zip(&lines) {
        let entries = if *line == lines[2] { 2 } else { 1 };
        for found in whole.iter().filter(|w| w.line == *line) {
            assert_eq!((found.entries, found.first), (entries, at), "{line:?}");
        }
    }

    for limit in 1..=lines.len() + 1 {
        assert_names(&listing(&mut log, limit, false).await, &lines);
    }

    assert_names(&listing(&mut log, 2, true).await, &lines);
}

/// No position is given out twice, not after all entries were forgotten and
/// the log was opened again.
pub async fn no_position_is_used_twice_after_all_were_forgotten_and_the_log_reopened<L>(
    mut open: impl AsyncFnMut() -> L,
) where
    L: LocalDispatch<(), Slot>,
    L::Mailbox: From<Request>,
{
    let lamp = line(b"lamp");
    let mut log = open().await;
    let messages = alloc::vec![message(&lamp, b"1"), message(&lamp, b"2")];
    let first = append(&mut log, messages).await.unwrap();
    forget(&mut log, &lamp, 0..=u64::MAX).await;
    drop(log);
    let mut log = open().await;
    let next = append(&mut log, alloc::vec![message(&lamp, b"3")])
        .await
        .unwrap();
    assert!(next > first + 1, "{next} after {first}");
    forget(&mut log, &lamp, next..=next).await;
    let last = append(&mut log, alloc::vec![message(&lamp, b"4")])
        .await
        .unwrap();
    assert!(last > next, "{last} after {next}");
}

/// The newest position stays when its entry is forgotten and when the log is
/// opened again.
pub async fn the_newest_position_outlives_its_entry_and_a_reopening<L>(
    mut open: impl AsyncFnMut() -> L,
) where
    L: LocalDispatch<(), Slot>,
    L::Mailbox: From<Request>,
{
    let lamp = line(b"lamp");
    let mut log = open().await;
    assert_eq!(identify(&mut log).await.newest, None);
    let messages = alloc::vec![message(&lamp, b"1"), message(&lamp, b"2")];
    let first = append(&mut log, messages).await.unwrap();
    let newest = Some(first + 1);
    assert_eq!(identify(&mut log).await.newest, newest);
    append(&mut log, Vec::new()).await;
    assert_eq!(identify(&mut log).await.newest, newest);
    forget(&mut log, &lamp, 0..=u64::MAX).await;
    assert_eq!(identify(&mut log).await.newest, newest);
    drop(log);
    let mut log = open().await;
    assert_eq!(identify(&mut log).await.newest, newest);
}

/// The log answers one identity for as long as its positions go on, also once
/// opened again.
pub async fn the_identity_stays_over_a_reopening<L>(mut open: impl AsyncFnMut() -> L)
where
    L: LocalDispatch<(), Slot>,
    L::Mailbox: From<Request>,
{
    let mut log = open().await;
    let drawn: ChannelId = identify(&mut log).await.channel;
    append(&mut log, alloc::vec![message(&line(b"lamp"), b"1")]).await;
    assert_eq!(identify(&mut log).await.channel, drawn);
    drop(log);
    let mut log = open().await;
    assert_eq!(identify(&mut log).await.channel, drawn);
}

/// Once a log has a new identity, whatever was sent to the log before fails and
/// changes nothing, until somebody asked which log this is.
pub async fn a_renewed_log_fails_everything_until_it_is_asked_which_it_is<L>(
    mut open: impl AsyncFnMut() -> L,
    mut renew: impl AsyncFnMut(&mut L),
) where
    L: LocalDispatch<(), Slot>,
    L::Mailbox: From<Request>,
{
    let (lamp, door) = (line(b"lamp"), line(b"door"));
    let mut log = open().await;
    let messages = alloc::vec![
        message(&lamp, b"1"),
        message(&door, b"2"),
        message(&lamp, b"3"),
    ];
    append(&mut log, messages).await;
    let before = identify(&mut log).await;
    let kept = (
        entries_of(&mut log, &lamp).await,
        entries_of(&mut log, &door).await,
    );
    renew(&mut log).await;

    let late = Append {
        messages: alloc::vec![message(&lamp, b"late")],
    };
    assert_eq!(ask(&mut log, late).await, None, "an append was served");
    let lines = Lines {
        after: None,
        limit: NonZeroUsize::MIN,
    };
    assert_eq!(ask(&mut log, lines).await, None, "lines were served");
    let read = Read {
        line: lamp.clone(),
        from: 0,
        entries: NonZeroUsize::MIN,
        bytes: usize::MAX,
    };
    assert_eq!(ask(&mut log, read).await, None, "a read was served");
    let late = ForgetEntries {
        line: lamp.clone(),
        positions: 0..=u64::MAX,
    };
    assert_eq!(ask(&mut log, late).await, None, "a forgetting was served");

    let after = identify(&mut log).await;
    assert_ne!(after.channel, before.channel);
    assert_eq!(after.newest, before.newest);
    assert_names(
        &listing(&mut log, 1, false).await,
        &[lamp.clone(), door.clone()],
    );
    assert_eq!(entries_of(&mut log, &lamp).await, kept.0);
    assert_eq!(entries_of(&mut log, &door).await, kept.1);
    let next = append(&mut log, alloc::vec![message(&door, b"4")]).await;
    assert!(next > before.newest, "{next:?} after {before:?}");
    forget(&mut log, &lamp, 0..=u64::MAX).await;
    assert_eq!(entries_of(&mut log, &lamp).await, []);
    assert_eq!(identify(&mut log).await.channel, after.channel);
}
