//! The log of a persistent channel in a database file, driven turn by turn as
//! a silo's runtime would, and once by a silo that dies.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "test fixtures fail loudly"
)]

use core::future::Future as _;
use core::num::NonZeroUsize;
use core::ops::RangeInclusive;
use core::pin::pin;
use core::task::Context;
use core::task::Poll;
use core::task::Waker;
use core::time::Duration;

use teatro::ChannelId;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Message;
use teatro::NoReply;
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
use teatro::system::SpawnApi;
use teatro::system::Unsettled;
use teatro::testing::Slot;
use teatro_fixtures::Scratch;
use teatro_fixtures::ScratchSetup;
use teatro_fixtures::part;
use teatro_fixtures::rerun;
use teatro_fixtures::tell;
use teatro_silo::Boot;
use teatro_silo::Client;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::SendTask;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::shared;
use teatro_tokio::Tokio;
use teatro_turso::LogConfig;
use teatro_turso::MessageLog;

type Request = <LogApi as GrainInterface>::Request;

/// One turn of the log.
async fn ask<M>(log: &mut MessageLog, msg: M) -> Result<M::Reply, NoReply>
where
    M: Message<Reply: Send>,
    Request: From<M>,
{
    let mut slot = Slot::default();
    LocalDispatch::<(), Slot>::dispatch(log, msg.into(), &mut (), &mut slot)
        .await
        .map_err(|_| NoReply)?;
    slot.take().ok_or(NoReply)
}

async fn memory() -> MessageLog {
    MessageLog::memory(&LogConfig::default()).await.unwrap()
}

fn files() -> Scratch {
    Scratch::new("turso-log", &ScratchSetup::default()).unwrap()
}

fn path(files: &Scratch, name: &str) -> String {
    files.path().join(name).to_str().unwrap().to_owned()
}

async fn open(path: &str) -> MessageLog {
    MessageLog::open(path, &LogConfig::default()).await.unwrap()
}

#[teatro::interface(name = "turso.log.target", version = 1, key = u32, placement = teatro::Anywhere)]
trait TargetApi {}

fn line(key: &[u8]) -> Line {
    Line {
        interface: Fingerprint::interface::<TargetApi>(),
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

async fn append(log: &mut MessageLog, messages: Vec<Unsettled>) -> Option<u64> {
    ask(log, Append { messages }).await.unwrap()
}

/// Up to `entries` entries and `bytes` bytes of `line` from `from` on.
async fn read_some(
    log: &mut MessageLog,
    line: &Line,
    from: u64,
    entries: usize,
    bytes: usize,
) -> Vec<Logged> {
    let read = Read {
        line: line.clone(),
        from,
        entries: NonZeroUsize::new(entries).unwrap(),
        bytes,
    };
    ask(log, read).await.unwrap()
}

/// Position and payload of every entry of `line`.
async fn read_all(log: &mut MessageLog, line: &Line) -> Vec<(u64, Vec<u8>)> {
    read_some(log, line, 0, 1000, usize::MAX)
        .await
        .into_iter()
        .map(|entry| (entry.position, entry.payload))
        .collect()
}

async fn forget(log: &mut MessageLog, line: &Line, positions: RangeInclusive<u64>) {
    let forget = ForgetEntries {
        line: line.clone(),
        positions,
    };
    ask(log, forget).await.unwrap();
}

async fn page(log: &mut MessageLog, after: Option<Line>, limit: usize) -> LinePage {
    let limit = NonZeroUsize::new(limit).unwrap();
    ask(log, Lines { after, limit }).await.unwrap()
}

async fn identity(log: &mut MessageLog) -> ChannelId {
    ask(log, Identify).await.unwrap().channel
}

async fn newest(log: &mut MessageLog) -> Option<u64> {
    ask(log, Identify).await.unwrap().newest
}

#[tokio::test]
async fn entries_are_read_back_as_they_were_appended_each_line_in_order() {
    let mut log = memory().await;
    let (lamp, door) = (line(b"lamp"), line(b""));
    let dated = Unsettled {
        expires: Some(Duration::new(u64::from(u32::MAX) * 7, 999_999_999)),
        ..message(&door, b"open")
    };
    let first = append(
        &mut log,
        vec![message(&lamp, b"on"), dated.clone(), message(&lamp, b"")],
    )
    .await
    .unwrap();
    let fourth = append(&mut log, vec![message(&door, b"shut")]).await;
    assert_eq!(fourth, Some(first + 3));

    assert_eq!(
        read_all(&mut log, &lamp).await,
        [(first, b"on".to_vec()), (first + 2, Vec::new())]
    );
    let of_the_door = read_some(&mut log, &door, 0, 10, 100).await;
    assert_eq!(
        of_the_door.first(),
        Some(&Logged {
            position: first + 1,
            message: dated.message,
            payload: dated.payload,
            expires: dated.expires,
        })
    );
    assert_eq!(of_the_door.len(), 2);
    assert_eq!(of_the_door[1].expires, None);
    let elsewhere = Line {
        interface: Fingerprint::interface::<LogApi>(),
        ..lamp
    };
    assert_eq!(read_all(&mut log, &elsewhere).await, []);
}

#[tokio::test]
async fn an_append_of_nothing_stores_nothing() {
    let mut log = memory().await;
    assert_eq!(append(&mut log, Vec::new()).await, None);
    assert_eq!(page(&mut log, None, 10).await.lines, []);
}

#[tokio::test]
async fn a_read_stops_at_its_limits_but_reads_the_first_entry_however_large() {
    let mut log = memory().await;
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
    assert_eq!(
        append(&mut log, vec![message(&lamp, b"x")]).await,
        Some(first + 4)
    );
}

#[tokio::test]
async fn forgetting_drops_the_positions_of_one_line_and_repeats_harmlessly() {
    let mut log = memory().await;
    let (lamp, door) = (line(b"lamp"), line(b"door"));
    let messages = vec![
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

#[tokio::test]
async fn pages_of_lines_miss_none_when_their_last_one_is_forgotten() {
    let mut log = memory().await;
    let other = Line {
        interface: Fingerprint::interface::<LogApi>(),
        key: b"a".to_vec(),
    };
    let lines = [line(b""), line(b"a"), line(b"ab"), line(b"b"), other];
    let messages = lines.iter().chain([&lines[2]]).map(|l| message(l, b"x"));
    let first = append(&mut log, messages.collect()).await.unwrap();

    let whole = page(&mut log, None, 10).await;
    assert_eq!(whole.next, None);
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

#[tokio::test]
async fn no_position_is_used_twice_after_all_were_forgotten_and_the_file_reopened() {
    let files = files();
    let file = path(&files, "log.db");
    let lamp = line(b"lamp");
    let mut log = open(&file).await;
    let messages = vec![message(&lamp, b"1"), message(&lamp, b"2")];
    let first = append(&mut log, messages).await.unwrap();
    forget(&mut log, &lamp, 0..=u64::MAX).await;
    drop(log);
    let mut log = open(&file).await;
    let next = append(&mut log, vec![message(&lamp, b"3")]).await.unwrap();
    assert!(next > first + 1, "{next} after {first}");
    forget(&mut log, &lamp, next..=next).await;
    let last = append(&mut log, vec![message(&lamp, b"4")]).await.unwrap();
    assert!(last > next, "{last} after {next}");
}

#[tokio::test]
async fn the_newest_position_outlives_its_entry_the_file_and_the_identity() {
    let files = files();
    let file = path(&files, "log.db");
    let lamp = line(b"lamp");
    let mut log = open(&file).await;
    let Identity {
        channel,
        newest: at,
    } = ask(&mut log, Identify).await.unwrap();
    assert_eq!(at, None);
    let messages = vec![message(&lamp, b"1"), message(&lamp, b"2")];
    let first = append(&mut log, messages).await.unwrap();
    assert_eq!(newest(&mut log).await, Some(first + 1));
    append(&mut log, Vec::new()).await;
    assert_eq!(newest(&mut log).await, Some(first + 1));
    forget(&mut log, &lamp, 0..=u64::MAX).await;
    assert_eq!(newest(&mut log).await, Some(first + 1));
    drop(log);
    let mut log = open(&file).await;
    assert_eq!(
        ask(&mut log, Identify).await.unwrap(),
        Identity {
            channel,
            newest: Some(first + 1),
        }
    );
    log.renew_identity().await.unwrap();
    assert_eq!(newest(&mut log).await, Some(first + 1));
}

/// A turn that is over at its first poll cannot be dropped half way, so no
/// append is stored after a later turn said it was not. The large batch makes
/// the database checkpoint.
#[tokio::test]
async fn an_append_is_over_at_the_first_poll_of_its_turn() {
    let files = files();
    let mut log = open(&path(&files, "log.db")).await;
    let lamp = line(b"lamp");
    let mut at = 0;
    for count in [1, 20_000, 1] {
        let messages = (0..count).map(|_| message(&lamp, &[0; 100])).collect();
        let polled =
            pin!(ask(&mut log, Append { messages })).poll(&mut Context::from_waker(Waker::noop()));
        assert!(
            matches!(polled, Poll::Ready(Ok(Some(_)))),
            "{count}: {polled:?}"
        );
        at += count;
        assert_eq!(newest(&mut log).await, Some(at));
    }
}

#[tokio::test]
async fn the_identity_is_kept_in_the_file_until_it_is_renewed() {
    let files = files();
    let (one, two) = (path(&files, "one.db"), path(&files, "two.db"));
    let mut log = open(&one).await;
    let drawn = identity(&mut log).await;
    assert_eq!(identity(&mut log).await, drawn);
    drop(log);
    let mut log = open(&one).await;
    assert_eq!(identity(&mut log).await, drawn);
    assert_ne!(identity(&mut open(&two).await).await, drawn);

    let renewed = log.renew_identity().await.unwrap();
    assert_ne!(renewed, drawn);
    assert_eq!(identity(&mut log).await, renewed);
    drop(log);
    assert_eq!(identity(&mut open(&one).await).await, renewed);
}

/// As a process leaves the file that died after creating the table of the
/// identity, before it drew one.
#[tokio::test]
async fn an_identity_is_drawn_for_a_table_left_without_one() {
    let database = turso::Builder::new_local(":memory:").build().await.unwrap();
    let raw = database.connect().unwrap();
    let config = LogConfig::default();
    MessageLog::new(&database, &config).await.unwrap();
    raw.execute("DELETE FROM teatro_log_identity", ())
        .await
        .unwrap();
    let mut log = MessageLog::new(&database, &config).await.unwrap();
    let drawn = identity(&mut log).await;
    let mut again = MessageLog::new(&database, &config).await.unwrap();
    assert_eq!(identity(&mut again).await, drawn);
}

#[tokio::test]
async fn two_logs_of_one_database_keep_their_own_tables() {
    let database = turso::Builder::new_local(":memory:").build().await.unwrap();
    let lamp = line(b"lamp");
    let named = |name: &'static str| LogConfig::builder().table(name).build();
    let mut one = MessageLog::new(&database, &named("A Log")).await.unwrap();
    let mut two = MessageLog::new(&database, &named("another")).await.unwrap();
    let first = append(&mut one, vec![message(&lamp, b"1")]).await;
    assert_eq!(newest(&mut one).await, first);
    assert_eq!(newest(&mut two).await, None);
    assert_eq!(read_all(&mut two, &lamp).await, []);
    assert_eq!(read_all(&mut one, &lamp).await.len(), 1);
    assert_ne!(identity(&mut one).await, identity(&mut two).await);
}

/// The second message of the batch breaks an index that only this test adds.
#[tokio::test]
async fn an_append_that_fails_half_way_stores_nothing() {
    let database = turso::Builder::new_local(":memory:").build().await.unwrap();
    let mut log = MessageLog::new(&database, &LogConfig::default())
        .await
        .unwrap();
    let raw = database.connect().unwrap();
    raw.execute("CREATE UNIQUE INDEX once ON teatro_log (payload)", ())
        .await
        .unwrap();
    let lamp = line(b"lamp");
    let before = append(&mut log, vec![message(&lamp, b"0")]).await;
    let messages = vec![
        message(&lamp, b"1"),
        message(&lamp, b"2"),
        message(&lamp, b"1"),
        message(&lamp, b"3"),
    ];
    assert_eq!(ask(&mut log, Append { messages }).await, Err(NoReply));
    assert_eq!(newest(&mut log).await, before);
    assert_eq!(read_all(&mut log, &lamp).await.len(), 1);
    let next = append(&mut log, vec![message(&lamp, b"1")]).await.unwrap();
    assert_eq!(newest(&mut log).await, Some(next));
    assert_eq!(read_all(&mut log, &lamp).await[1], (next, b"1".to_vec()));
}

/// Far more parameters than the 32766 SQLite allows a statement.
#[tokio::test]
async fn a_batch_of_thousands_of_messages_is_one_append() {
    let mut log = memory().await;
    let lamp = line(b"lamp");
    let messages = (0..10_000_u32)
        .map(|n| message(&lamp, &n.to_be_bytes()))
        .collect();
    let first = append(&mut log, messages).await.unwrap();
    let last = read_some(&mut log, &lamp, first + 9_999, 2, 100).await;
    assert_eq!(last.len(), 1);
    assert_eq!(last[0].payload, 9_999_u32.to_be_bytes());
}

/// How long a child process may take, on a busy machine.
const WITHIN: Duration = Duration::from_secs(60);

/// A silo that hosts a log.
struct Keeper {
    binding: Tokio,
    config: SiloConfig,
    spawner: Host<SpawnApi<SendTask>, Self>,
    logs: Host<LogApi, Self>,
}

impl Silo for Keeper {
    type Binding = Tokio;
    type Cluster = teatro_silo::Standalone;

    fn binding(&self) -> &Tokio {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }
}

teatro_silo::routes!(Keeper {
    SpawnApi<SendTask> => spawner,
    LogApi => logs,
});

/// Append to the log in `file` through a silo, and abort once answered.
async fn append_and_die(file: &str) {
    let log = open(file).await;
    let mut boot = Boot::new();
    let silo: &'static Keeper = Box::leak(Box::new(Keeper {
        binding: Tokio::current().unwrap(),
        config: SiloConfig::default(),
        spawner: shared::spawner(&mut boot, HostConfig::default()),
        logs: shared::pin_all(&mut boot, HostConfig::default(), log),
    }));
    assert!(boot.start(silo).is_ok(), "the binding refused a grain");
    let lamp = line(b"lamp");
    let messages = vec![message(&lamp, b"on"), message(&lamp, b"off")];
    let log = GrainId::<LogApi>::new(());
    let sent = Client::new(silo).request(&log, Append { messages }).await;
    let first = sent.map_err(|_| NoReply).expect("delivered").reply().await;
    tell(format_args!("{}", first.ok().flatten().expect("appended")));
    std::process::abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn entries_survive_the_end_of_the_silo() {
    if let Some(file) = part() {
        return append_and_die(&file).await;
    }
    let files = files();
    let file = path(&files, "log.db");
    let drawn = identity(&mut open(&file).await).await;
    let test = concat!(module_path!(), "::entries_survive_the_end_of_the_silo");
    let ended = rerun(test, &file, WITHIN);
    let [first] = ended.told()[..] else {
        panic!("{ended:#?}");
    };
    assert!(ended.aborted(), "{ended:#?}");
    let first: u64 = first.parse().unwrap();
    let mut log = open(&file).await;
    assert_eq!(identity(&mut log).await, drawn);
    assert_eq!(
        read_all(&mut log, &line(b"lamp")).await,
        [(first, b"on".to_vec()), (first + 1, b"off".to_vec())]
    );
}
