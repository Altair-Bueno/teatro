//! Scenarios for the log of a persistent channel, what every implementation of
//! [`LogApi`] promises, driven turn by turn as a silo's runtime would.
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
//! [`log_tests!`](crate::log_tests) makes a test of each scenario.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "scenarios are tests: they panic when a log breaks a rule"
)]

use alloc::vec::Vec;
use core::num::NonZeroUsize;
use core::ops::RangeInclusive;
use core::time::Duration;

use teatro::ChannelId;
use teatro::GrainInterface;
use teatro::Message;
use teatro::runtime::Fingerprint;
use teatro::runtime::LocalDispatch;
use teatro::system::Append;
use teatro::system::ForgetEntries;
use teatro::system::Identify;
use teatro::system::Identity;
use teatro::system::Line;
use teatro::system::LinePage;
use teatro::system::Lines;
use teatro::system::LogApi;
use teatro::system::Logged;
use teatro::system::Read;
use teatro::system::Unsettled;
use teatro::testing::Slot;

/// Expand to a test of every scenario of [`log`](crate::log).
///
/// `$test` is the attribute that runs an async test, and `$open` an expression
/// for the `open` of one scenario, evaluated anew in each test, inside it, so
/// it may `.await`. Each evaluation is of a log of its own.
///
/// ```ignore
/// teatro_conformance::log_tests!(tokio::test, a_fresh_log().await);
/// ```
#[macro_export]
macro_rules! log_tests {
    ($test:meta, $open:expr) => {
        $crate::log_tests!(
            @each $test, $open;
            entries_are_read_back_as_they_were_appended,
            an_append_of_nothing_stores_nothing,
            a_read_stops_at_its_limits_but_reads_the_first_entry_however_large,
            forgetting_drops_the_positions_of_one_line_and_repeats_harmlessly,
            pages_of_lines_miss_none_when_their_last_one_is_forgotten,
            no_position_is_used_twice_after_all_were_forgotten_and_the_log_reopened,
            the_newest_position_outlives_its_entry_and_a_reopening,
            the_identity_stays_over_a_reopening,
        );
    };
    (@each $test:meta, $open:expr; $($scenario:ident),* $(,)?) => {
        $(
            #[$test]
            async fn $scenario() {
                $crate::log::$scenario($open).await;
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
    let (lamp, door) = (line(b"lamp"), line(b""));
    let dated = Unsettled {
        expires: Some(Duration::new(u64::from(u32::MAX) * 7, 999_999_999)),
        ..message(&door, b"open")
    };
    let first = append(
        &mut log,
        alloc::vec![message(&lamp, b"on"), dated.clone(), message(&lamp, b"")],
    )
    .await
    .unwrap();
    let fourth = append(&mut log, alloc::vec![message(&door, b"shut")])
        .await
        .unwrap();
    assert!(fourth > first + 2, "{fourth} after {first}");

    assert_eq!(
        read_all(&mut log, &lamp).await,
        [(first, b"on".to_vec()), (first + 2, Vec::new())]
    );
    let of_the_door = read_some(&mut log, &door, 0, 10, 100).await;
    assert_eq!(
        of_the_door,
        [
            Logged {
                position: first + 1,
                message: dated.message,
                payload: dated.payload,
                expires: dated.expires,
            },
            Logged {
                position: fourth,
                message: Fingerprint::message::<Identify>(),
                payload: b"shut".to_vec(),
                expires: None,
            },
        ]
    );
    assert_eq!(read_all(&mut log, &other_line(b"lamp")).await, []);
}

/// An append without messages answers `None` and stores nothing.
pub async fn an_append_of_nothing_stores_nothing<L>(mut open: impl AsyncFnMut() -> L)
where
    L: LocalDispatch<(), Slot>,
    L::Mailbox: From<Request>,
{
    let mut log = open().await;
    assert_eq!(append(&mut log, Vec::new()).await, None);
    assert_eq!(page(&mut log, None, 10).await.lines, []);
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

    let whole = page(&mut log, None, 10).await;
    assert_eq!(whole.lines.len(), lines.len());
    for (at, line) in (first..).zip(&lines) {
        let found = whole.lines.iter().find(|w| w.line == *line).unwrap();
        let entries = if *line == lines[2] { 2 } else { 1 };
        assert_eq!((found.entries, found.first), (entries, at), "{line:?}");
    }

    for limit in 1..=lines.len() + 1 {
        let mut found = Vec::new();
        let mut after = None;
        loop {
            let read = page(&mut log, after, limit).await;
            assert!(read.lines.len() <= limit, "{read:?}");
            found.extend(read.lines.into_iter().map(|w| w.line));
            after = read.next;
            if after.is_none() {
                break;
            }
        }
        assert_eq!(found.len(), lines.len(), "pages of {limit}: {found:?}");
        assert!(lines.iter().all(|line| found.contains(line)), "{found:?}");
    }

    let mut found = Vec::new();
    let mut after = None;
    loop {
        let read = page(&mut log, after, 2).await;
        if let Some(last) = read.lines.last() {
            forget(&mut log, &last.line, 0..=u64::MAX).await;
        }
        found.extend(read.lines.into_iter().map(|w| w.line));
        after = read.next;
        if after.is_none() {
            break;
        }
    }
    assert!(lines.iter().all(|line| found.contains(line)), "{found:?}");
    assert_eq!(found.len(), lines.len(), "{found:?}");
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
