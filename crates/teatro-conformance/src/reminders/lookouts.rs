//! Scenarios for the [`Lookout`](teatro_silo::Lookout) of a silo: it finds
//! the reminders that no clock wakes, as the silo that armed them crashed.

use alloc::vec::Vec;
use core::fmt;
use core::future::Future;
use core::future::pending;
use core::future::ready;
use core::marker::PhantomData;
use core::num::NonZeroUsize;
use core::ops::Range;
use core::time::Duration;

use derive_where::derive_where;
use futures_util::FutureExt as _;
use futures_util::future::join;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Handle;
use teatro::NoReply;
use teatro::Pinned;
use teatro::Query;
use teatro::Virtual;
use teatro::runtime::Fingerprint;
use teatro::system::Clear;
use teatro::system::Conflict;
use teatro::system::ETag;
use teatro::system::Load;
use teatro::system::Save;
use teatro::system::Saved;
use teatro::system::Scan;
use teatro::system::ScanApi;
use teatro::system::ScanCursor;
use teatro::system::ScanPage;
use teatro::system::Spawn;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro_silo::Binding;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::ClockConfig;
use teatro_silo::ClusterConfig;
use teatro_silo::Cx;
use teatro_silo::DrainConfig;
use teatro_silo::Drained;
use teatro_silo::HostConfig;
use teatro_silo::Local;
use teatro_silo::LocalTask;
use teatro_silo::Look;
use teatro_silo::LookoutApi;
use teatro_silo::RemindersApi;
use teatro_silo::RemindersConfig;
use teatro_silo::Route;
use teatro_silo::Running;
use teatro_silo::ScanConfig;
use teatro_silo::Scans;
use teatro_silo::SiloConfig;
use teatro_silo::SpawnLocal;
use teatro_silo::Stores;
use teatro_silo::Told;
use teatro_silo::WakeAt;

use super::BELL;
use super::BellReminders;
use super::Elsewhere;
use super::Hosts;
use super::PERIOD;
use super::ReminderHarness;
use super::SETTLED;
use super::Tower;
use super::let_go;
use crate::CounterReminders;
use crate::Kit;
use crate::KitStore;
use crate::Mishap;
use crate::RESPONSE_TIMEOUT;
use crate::Role;
use crate::Steer;
use crate::Tuning;
use crate::adding;
use crate::advertised;
use crate::clock_slots;
use crate::count;
use crate::ended_within;
use crate::eventually;
use crate::gated_lone_silo;
use crate::reminders_held;
use crate::reminders_stored;
use crate::time;
use crate::tuned_cluster;

/// The keys a [`KitScanner`] looks at, which is all a scenario with a scan
/// uses.
const SCANNED: Range<u32> = 0..300;

/// The [`ScanApi`] grain of the suite: it reads the tables from the store
/// its silo routes, key by key, as the suite's stores cannot be walked.
#[derive_where(Debug, Default)]
#[derive(Dispatch)]
pub struct KitScanner<G>(PhantomData<fn() -> G>);

impl<G: Virtual> Grain for KitScanner<G> {
    type Interface = ScanApi<G>;
    type Error = NoReply;
}

impl<G: Virtual> Pinned for KitScanner<G> {}

impl<G, S> Handle<Scan<G>, Cx<S, ScanApi<G>>> for KitScanner<G>
where
    G: Virtual<Interface: GrainInterface<Key = u32>> + Send,
    S: Route<StoreApi<G>>,
{
    async fn handle(
        &mut self,
        scan: Scan<G>,
        cx: &mut Cx<S, ScanApi<G>>,
    ) -> Result<ScanPage<G::Interface>, NoReply> {
        let mut page = ScanPage {
            ids: Vec::new(),
            next: None,
        };
        let mut read = 0;
        for key in start(&scan)..SCANNED.end {
            if read == scan.limit().get() {
                page.next = Some(ScanCursor::new(key.to_be_bytes().to_vec()));
                break;
            }
            let id = GrainId::<StoreApi<G>>::new(GrainId::new(key));
            let loaded = Client::new(cx.share_silo())
                .request_local(&id, Load::new())
                .await;
            let loaded = loaded.map_err(|_undelivered| NoReply)?.reply().await;
            // A store leaves out what it cannot read.
            if let Ok(Some((grain, _))) = loaded {
                read += 1;
                if scan.matches(&grain) {
                    page.ids.push(GrainId::new(key));
                }
            }
        }
        Ok(page)
    }
}

/// The first key the page `scan` asks for may hold.
fn start<G>(scan: &Scan<G>) -> u32 {
    let cursor = scan.cursor().map(ScanCursor::as_bytes);
    let key = cursor.and_then(|bytes| bytes.try_into().ok());
    key.map_or(SCANNED.start, u32::from_be_bytes)
}

/// From which key on a page waits, and over what the test is sent what lets it
/// go.
type Held<B> = (
    u32,
    <<B as Binding>::Channels as Channels>::Sender<super::Release<B>>,
);

/// A page a [`ToldScanner`] was asked for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Asked {
    /// The first key it may hold.
    from: u32,
    limit: usize,
    /// When, on the binding's clock.
    at: Duration,
}

/// A [`KitScanner`] that tells the test of each page before it reads it, and
/// fails those the test says.
#[derive(Dispatch)]
pub struct ToldScanner<B: Binding> {
    scanner: KitScanner<BellReminders>,
    asked: <B::Channels as Channels>::Sender<Asked>,
    /// From which key on pages fail, and how many more of them do.
    failing: (u32, u32),
    held: Option<Held<B>>,
}

impl<B: Binding> fmt::Debug for ToldScanner<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ToldScanner")
            .field("failing", &self.failing)
            .finish_non_exhaustive()
    }
}

impl<B: Binding> Grain for ToldScanner<B> {
    type Interface = ScanApi<BellReminders>;
    type Error = NoReply;
}

impl<B: Binding> Pinned for ToldScanner<B> {}

impl<B: Binding> Handle<Scan<BellReminders>, Cx<Tower<B>, ScanApi<BellReminders>>>
    for ToldScanner<B>
{
    async fn handle(
        &mut self,
        scan: Scan<BellReminders>,
        cx: &mut Cx<Tower<B>, ScanApi<BellReminders>>,
    ) -> Result<ScanPage<RemindersApi<super::BellApi, super::BellMail>>, NoReply> {
        let from = start(&scan);
        let asked = Asked {
            from,
            limit: scan.limit().get(),
            at: cx.silo().binding.now(),
        };
        let _test_gone = B::Channels::try_send(&self.asked, asked);
        if let Some((_, held)) = self.held.as_ref().filter(|(key, _)| from >= *key) {
            let (release, mut released) = B::Channels::channel(Capacity::ONE);
            let _test_gone = B::Channels::try_send(held, release);
            let _released_or_gone: Option<()> = B::Channels::recv(&mut released).await;
        }
        let (key, times) = self.failing;
        if from >= key && times > 0 {
            self.failing.1 -= 1;
            return Err(NoReply);
        }
        self.scanner.handle(scan, cx).await
    }
}

/// Hands out a store that holds what a silo that crashed left in it, and its
/// [`ToldScanner`].
pub(super) struct LeftBehind<B: Binding> {
    tables: Vec<(u32, BellReminders)>,
    asked: <B::Channels as Channels>::Sender<Asked>,
    failing: (u32, u32),
    held: Option<Held<B>>,
    outlives_silo: bool,
}

/// What the test hears of the pages its silo asks for.
pub(super) type Pages<B> = <<B as Binding>::Channels as Channels>::Receiver<Asked>;

impl<B: Binding> LeftBehind<B> {
    pub(super) fn new(tables: Vec<(u32, BellReminders)>) -> (Self, Pages<B>) {
        let (asked, pages) = B::Channels::channel(Capacity::Unbounded);
        let left = Self {
            tables,
            asked,
            failing: (0, 0),
            held: None,
            outlives_silo: true,
        };
        (left, pages)
    }
}

impl<B: Binding> Stores<BellReminders> for LeftBehind<B> {
    type Grain = KitStore<BellReminders>;

    fn grain(&self) -> KitStore<BellReminders> {
        let grains = self.tables.iter().cloned();
        KitStore {
            grains: grains.map(|(key, table)| (key, (table, ETag(1)))).collect(),
            issued: 1,
            ..KitStore::default()
        }
    }

    fn outlives_silo(&self) -> bool {
        self.outlives_silo
    }
}

impl<B: Binding> Scans<BellReminders> for LeftBehind<B> {
    type Scanner = ToldScanner<B>;

    fn scanner(&self) -> ToldScanner<B> {
        ToldScanner {
            scanner: KitScanner::default(),
            asked: self.asked.clone(),
            failing: self.failing,
            held: self.held.clone(),
        }
    }
}

/// Reminders that look every `every`, two tables at a time, and ask again
/// [`PERIOD`] after a page failed.
pub(super) fn looking(every: Duration) -> RemindersConfig {
    let scan = ScanConfig::builder()
        .every(Some(every))
        .page(TWO)
        .retry_every(PERIOD)
        .build();
    RemindersConfig::builder().scan(scan).build()
}

const TWO: NonZeroUsize = NonZeroUsize::MIN.saturating_add(1);

/// Longer than any scenario takes: a silo with this period looks once.
const ONCE: Duration = Duration::from_secs(36_000);

/// The tables of `bells`, each with a one-shot due after its duration, as a
/// silo that is gone saved them.
async fn left<B: Binding + SpawnLocal + Clone>(
    binding: &B,
    bells: impl IntoIterator<Item = (u32, Duration)>,
) -> Vec<(u32, BellReminders)> {
    let saver = Tower::start_with(
        binding.clone(),
        None,
        &super::unscanned(),
        ClockConfig::default(),
    );
    let mut tables = Vec::new();
    for (bell, due) in bells {
        saver.once(bell, "once", due, 1).await;
        tables.push((bell, saver.table(bell).await));
    }
    tables
}

/// Far enough ahead that the saver's own clock does not fire it before its
/// table is read, and over once [`SETTLED`] is.
const NEAR: Duration = SETTLED;

fn tower<B: Binding + SpawnLocal>(
    binding: B,
    reminders: &RemindersConfig,
    clock: ClockConfig,
    stores: LeftBehind<B>,
) -> (&'static Tower<B>, Running<Tower<B>>) {
    let config = SiloConfig::builder()
        .response_timeout(RESPONSE_TIMEOUT)
        .build();
    Tower::draining(
        binding,
        HostConfig::default(),
        reminders,
        clock,
        config,
        stores,
    )
}

/// The next page the silo asks for.
pub(super) async fn next<B: Binding>(pages: &mut Pages<B>) -> Asked {
    let asked = B::Channels::recv(pages).await;
    assert!(asked.is_some(), "the scanner is gone");
    asked.unwrap_or(Asked {
        from: u32::MAX,
        limit: 0,
        at: Duration::ZERO,
    })
}

/// A silo that starts over the store of one that crashed fires its reminders,
/// overdue or not, no earlier than they are due, reading that store page by
/// page: nothing touches their reminder grains.
pub async fn reminders_of_a_crashed_silo_fire_untouched<H: ReminderHarness>(binding: H::Binding) {
    let due = binding.now() + NEAR;
    let bells = [(1, NEAR), (2, NEAR), (3, NEAR * 4), (4, NEAR), (5, NEAR)];
    let tables = left(&binding, bells).await;
    binding
        .sleep((due + PERIOD).saturating_sub(binding.now()))
        .await;
    let (stores, mut pages) = LeftBehind::new(tables);
    let (silo, _running) = tower(binding, &looking(ONCE), ClockConfig::default(), stores);
    for (bell, _) in bells {
        silo.reaches(bell, 1).await;
    }
    let struck = silo.ask(3, super::StruckAt).await;
    assert!(
        struck.is_ok_and(|struck| struck >= Some(due + NEAR * 3)),
        "a reminder fired early"
    );
    for from in [0, 3, 5] {
        let asked = next::<H::Binding>(&mut pages).await;
        assert_eq!((asked.from, asked.limit), (from, 2));
    }
    for (bell, _) in bells {
        assert_eq!(silo.silent(bell).await, 1, "bell {bell} was struck twice");
    }
}

/// A periodic reminder that missed many periods while no silo ran fires once
/// for all of them, and then again a full period later.
pub async fn periodic_reminders_of_a_crashed_silo_catch_up_once<H: ReminderHarness>(
    binding: H::Binding,
) {
    let period = Duration::from_secs(1000);
    let saver = Tower::start_with(
        binding.clone(),
        None,
        &super::unscanned(),
        ClockConfig::default(),
    );
    saver.every(BELL, "beat", period, 1).await;
    let tables = [(BELL, saver.table(BELL).await)].to_vec();
    let later = Elsewhere {
        later: period * 13 / 2,
        ..Elsewhere::new(binding.clone(), Duration::ZERO)
    };
    let (stores, _pages) = LeftBehind::new(tables);
    let (silo, _running) = tower(later, &looking(ONCE), ClockConfig::default(), stores);
    silo.reaches(BELL, 1).await;
    assert_eq!(
        silo.silent(BELL).await,
        1,
        "a missed period was made up for"
    );
    if H::EXACT_CLOCK {
        silo.binding.sleep(period / 2).await;
        assert_eq!(silo.total(BELL).await, 1, "the next period was cut short");
        silo.binding.sleep(period / 2).await;
        assert_eq!(silo.total(BELL).await, 2, "the reminder did not go on");
    }
}

/// A page the store fails is asked for again from where it starts, after a
/// wait that grows, and the look goes on behind it.
pub async fn pages_the_store_fails_are_asked_for_again<H: ReminderHarness>(binding: H::Binding) {
    let bells = [1, 2, 3, 4, 5].map(|bell| (bell, NEAR));
    let tables = left(&binding, bells).await;
    let (mut stores, mut pages) = LeftBehind::new(tables);
    stores.failing = (3, 3);
    let (silo, _running) = tower(binding, &looking(ONCE), ClockConfig::default(), stores);
    let mut asked = Vec::new();
    for _ in 0..6 {
        asked.push(next::<H::Binding>(&mut pages).await);
    }
    let from: Vec<_> = asked.iter().map(|asked| asked.from).collect();
    assert_eq!(from, [0, 3, 3, 3, 3, 5]);
    for (failed, wait) in [(1, PERIOD), (2, PERIOD * 2), (3, PERIOD * 4)] {
        let waited = asked[failed + 1].at.saturating_sub(asked[failed].at);
        assert!(waited >= wait, "asked again after {waited:?}");
    }
    for (bell, _) in bells {
        silo.reaches(bell, 1).await;
    }
}

/// A silo wakes only what is due before its next look, which finds the rest.
pub async fn later_looks_find_what_is_due_by_then<H: ReminderHarness>(binding: H::Binding) {
    let every = SETTLED / 2;
    let due = binding.now() + every * 6;
    let tables = left(&binding, [(BELL, every * 6)]).await;
    let (stores, mut pages) = LeftBehind::new(tables);
    let (silo, _running) = tower(binding, &looking(every), ClockConfig::default(), stores);
    let first = next::<H::Binding>(&mut pages).await;
    let second = next::<H::Binding>(&mut pages).await;
    let third = next::<H::Binding>(&mut pages).await;
    assert!(second.at > first.at, "both looks at once");
    assert!(second.at <= first.at + every || !H::EXACT_CLOCK);
    assert!(third.at == second.at + every || !H::EXACT_CLOCK);
    silo.reaches(BELL, 1).await;
    assert!(silo.binding.now() >= due, "the reminder fired early");
    assert_eq!(silo.silent(BELL).await, 1);
}

/// A reminder grain that could not have its clock wake it, as that was full,
/// is found again by the next look.
pub async fn reminders_a_full_clock_refused_are_found_again<H: ReminderHarness>(
    binding: H::Binding,
) {
    let tables = left(&binding, [(1, NEAR * 2), (2, NEAR * 3)]).await;
    let (stores, _pages) = LeftBehind::new(tables);
    // One entry is the lookout's own.
    let clock = ClockConfig::builder()
        .entries(Capacity::Bounded(TWO))
        .build();
    let (silo, _running) = tower(binding, &looking(NEAR * 4), clock, stores);
    for bell in [1, 2] {
        silo.reaches(bell, 1).await;
        assert_eq!(silo.silent(bell).await, 1);
    }
}

/// A silo whose clock is full as it starts, so that it can wake nobody, looks
/// through its store all the same, again and again, and finds what became due
/// since its first look.
pub async fn silos_whose_clock_is_full_as_they_start_go_on_looking<H: ReminderHarness>(
    binding: H::Binding,
) {
    let tables = left(&binding, [(BELL, SETTLED * 2)]).await;
    let (stores, mut pages) = LeftBehind::new(tables);
    let clock = ClockConfig::builder().entries(Capacity::ONE).build();
    let (silo, _running) = tower(binding, &looking(SETTLED / 2), clock, stores);
    // Asked before the silo's first turn, and so ahead of the lookout.
    let _asked = super::scripted(silo, 1).await;
    next::<H::Binding>(&mut pages).await;
    silo.reaches(BELL, 1).await;
    assert_eq!(silo.slots().await, 1, "the clock took another entry");
    let forget = WakeAt::<Local> {
        at: None,
        wake: super::namesake::<H::Binding>(1),
    };
    assert_eq!(super::ask_clock(silo, forget).await, Ok(Ok(())));
    silo.slots_reach(1).await;
}

/// Silos that do not scan, and those whose store ends with them, ask for no
/// page and have their clock wake nothing.
pub async fn silos_that_do_not_look_cost_nothing<H: ReminderHarness>(binding: H::Binding) {
    let tables = left(&binding, [(BELL, NEAR)]).await;
    for (reminders, outlives_silo) in [(super::unscanned(), true), (looking(PERIOD), false)] {
        let (mut stores, mut pages) = LeftBehind::new(tables.clone());
        stores.outlives_silo = outlives_silo;
        let (silo, _running) = tower(binding.clone(), &reminders, ClockConfig::default(), stores);
        silo.settle().await;
        assert_eq!(silo.slots().await, 0);
        assert_eq!(
            <H::Binding as Binding>::Channels::try_recv(&mut pages),
            None
        );
        assert_eq!(silo.total(BELL).await, 0);
    }
}

/// A silo that drains as it looks through its store reads the page it asked
/// for, and no other.
pub async fn draining_silos_stop_looking<H: ReminderHarness>(binding: H::Binding) {
    let bells = [1, 2, 3, 4, 5, 6, 7].map(|bell| (bell, ONCE * 2));
    let tables = left(&binding, bells).await;
    let (mut stores, mut pages) = LeftBehind::new(tables);
    let (held, mut holds) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    stores.held = Some((3, held));
    let (silo, running) = tower(binding, &looking(ONCE), ClockConfig::default(), stores);
    let page = <H::Binding as Binding>::Channels::recv(&mut holds).await;
    assert_eq!(silo.slots().await, 1, "only the lookout has an entry");
    let drain = running.drain(DrainConfig::default());
    let drain = ended_within(&silo.binding, RESPONSE_TIMEOUT * 10, drain);
    let release = async {
        while silo.slots().await > 0 {
            silo.binding.sleep(Duration::from_millis(1)).await;
        }
        let_go::<H::Binding>(page);
    };
    let (drained, ()) = join(drain, release).await;
    assert_eq!(drained, Some(Drained::default()));
    let mut asked = Vec::new();
    while let Some(page) = <H::Binding as Binding>::Channels::try_recv(&mut pages) {
        asked.push(page.from);
    }
    assert_eq!(asked, [0, 3], "the draining silo went on looking");
}

/// A binding that hands the test the first task a silo starts, that of its
/// spawner, which then takes nothing until the test [runs](Self::release) it.
#[derive(Clone)]
struct Withheld<B: Binding> {
    inner: B,
    first: <B::Channels as Channels>::Sender<LocalTask>,
}

impl<B: Binding> fmt::Debug for Withheld<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Withheld")
    }
}

impl<B: Binding> Binding for Withheld<B> {
    type Channels = B::Channels;
    type Sleep = B::Sleep;

    fn now(&self) -> Duration {
        self.inner.now()
    }

    fn sleep(&self, duration: Duration) -> B::Sleep {
        self.inner.sleep(duration)
    }

    fn since_epoch(&self) -> Option<Duration> {
        self.inner.since_epoch()
    }

    /// The task the test took is the test's to run or drop.
    fn end(&self) -> impl Future<Output = ()> {
        self.inner.end()
    }
}

impl<B: SpawnLocal> SpawnLocal for Withheld<B> {
    fn spawn_local(&self, task: LocalTask) -> Result<(), LocalTask> {
        // Refused once it holds a task, or the test took one and wants no more.
        B::Channels::try_send(&self.first, task).or_else(|task| self.inner.spawn_local(task))
    }

    fn offer_local(&self, task: LocalTask) -> impl Future<Output = Result<(), LocalTask>> {
        self.inner.offer_local(task)
    }
}

/// A silo that runs, and the task of its spawner, which does not yet.
type Crammed<B> = (
    &'static Tower<Withheld<B>>,
    Running<Tower<Withheld<B>>>,
    LocalTask,
);

/// A silo whose spawner is full from before its first turn, and makes room
/// once its task runs.
fn crammed<B: Binding + SpawnLocal>(
    binding: B,
    reminders: &RemindersConfig,
    clock: ClockConfig,
    stores: LeftBehind<Withheld<B>>,
) -> Crammed<B> {
    let (first, mut withheld) = B::Channels::channel(Capacity::ONE);
    let binding = Withheld {
        inner: binding,
        first,
    };
    let hosts = Hosts {
        spawner: HostConfig::builder().mailbox(Capacity::ONE).build(),
        bells: HostConfig::default(),
    };
    let config = SiloConfig::builder()
        .response_timeout(RESPONSE_TIMEOUT)
        .build();
    let (silo, running) = Tower::hearing(binding, hosts, reminders, clock, config, stores, None);
    let Some(spawner) = B::Channels::try_recv(&mut withheld) else {
        unreachable!("the silo started no task");
    };
    let hand = || {
        let idle: LocalTask = alloc::boxed::Box::pin(ready(()));
        let spawner = GrainId::<SpawnApi<LocalTask>>::new(());
        let client = Client::new(silo);
        let handing = client.post_local(&spawner, Spawn(idle));
        handing.now_or_never().is_some_and(|handed| handed.is_ok())
    };
    assert!(hand(), "the spawner had no room for a task");
    assert!(!hand(), "the spawner has room left");
    (silo, running, spawner)
}

/// Have the lookout of `silo` look, and wait until it did, whatever it
/// answers.
async fn looked<B: Binding + SpawnLocal>(silo: &'static Tower<B>) {
    let lookout = GrainId::<LookoutApi<super::BellApi, super::BellMail>>::new(());
    let looking = Client::new(silo).request_local(&lookout, Look).await;
    assert!(looking.is_ok(), "the silo has no lookout");
    if let Ok(looking) = looking {
        let _armed_or_not = looking.reply().await;
    }
}

/// A silo whose spawner has no room at its first look, neither for the task
/// that reads a page nor for the sleeper of its clock, looks again once there
/// is some, although nothing else asks its clock for anything.
pub async fn silos_whose_spawner_is_full_at_their_first_look_look_again<H: ReminderHarness>(
    binding: H::Binding,
) {
    let tables = left(&binding, [(BELL, NEAR)]).await;
    let (stores, _pages) = LeftBehind::new(tables);
    let clock = ClockConfig::default();
    let (silo, _running, spawner) = crammed(binding, &looking(SETTLED / 2), clock, stores);
    looked(silo).await;
    let room = silo.binding.inner.spawn_local(spawner);
    assert!(room.is_ok(), "the binding took no task");
    silo.reaches(BELL, 1).await;
}

/// The drain of a silo whose spawner had no room at its first look, neither to
/// read a page nor to have its clock wake it, does not wait until it would look
/// again.
pub async fn looks_refused_by_a_full_spawner_hold_up_no_drain<H: ReminderHarness>(
    binding: H::Binding,
) {
    let tables = left(&binding, [(BELL, ONCE * 2)]).await;
    let (stores, mut pages) = LeftBehind::new(tables);
    let mut reminders = looking(ONCE);
    reminders.scan.retry_every = ONCE;
    reminders.scan.retry_max = ONCE;
    let clock = ClockConfig::default();
    let (silo, running, spawner) = crammed(binding, &reminders, clock, stores);
    looked(silo).await;
    let room = silo.binding.inner.spawn_local(spawner);
    assert!(room.is_ok(), "the binding took no task");
    let drain = running.drain(DrainConfig::default());
    let drained = ended_within(&silo.binding, RESPONSE_TIMEOUT * 10, drain).await;
    assert_eq!(
        drained,
        Some(Drained::default()),
        "a look held up the drain"
    );
    assert_eq!(
        <H::Binding as Binding>::Channels::try_recv(&mut pages),
        None
    );
}

/// A silo whose clock never had room for its lookout reads the page it asked
/// for as it drains, and no other.
pub async fn draining_silos_whose_clock_is_full_stop_looking<H: ReminderHarness>(
    binding: H::Binding,
) {
    let bells = [1, 2, 3, 4, 5, 6, 7].map(|bell| (bell, ONCE * 2));
    let tables = left(&binding, bells).await;
    let (mut stores, mut pages) = LeftBehind::new(tables);
    let (held, mut holds) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    stores.held = Some((3, held));
    let clock = ClockConfig::builder().entries(Capacity::ONE).build();
    let (silo, running) = tower(binding, &looking(ONCE), clock, stores);
    // Asked before the silo's first turn, and so ahead of the lookout.
    let mut asked = super::scripted(silo, 1).await;
    let page = <H::Binding as Binding>::Channels::recv(&mut holds).await;
    let drain = running.drain(DrainConfig::default());
    let drain = ended_within(&silo.binding, RESPONSE_TIMEOUT * 10, drain);
    let release = async {
        // Asked as the clock is flushed, when the drain runs already.
        super::answer::<H::Binding>(&mut asked, Told::Answered).await;
        let_go::<H::Binding>(page);
    };
    let (drained, ()) = join(drain, release).await;
    let mut asked = Vec::new();
    while let Some(page) = <H::Binding as Binding>::Channels::try_recv(&mut pages) {
        asked.push(page.from);
    }
    assert_eq!(asked, [0, 3], "the draining silo went on looking");
    assert_eq!(drained, Some(Drained::default()));
}

/// The reminder grains' store and its scanner of a silo whose reminder grain
/// of bell `BELL` never loads its table, and so never answers. Both read
/// what an earlier silo left, whatever is saved since.
#[derive(Debug, Clone, Dispatch)]
#[dispatch(reads)]
pub struct StuckStore {
    tables: Vec<(u32, BellReminders)>,
}

impl Grain for StuckStore {
    type Interface = StoreApi<BellReminders>;
    type Error = NoReply;
}

impl Pinned for StuckStore {}

impl<C: teatro::Activation<Interface = StoreApi<BellReminders>>> Query<Load<BellReminders>, C>
    for StuckStore
{
    async fn query(
        &self,
        _: Load<BellReminders>,
        cx: &mut C,
    ) -> Result<Option<(BellReminders, ETag)>, NoReply> {
        let bell = *cx.id().key().key();
        if bell == BELL {
            pending::<()>().await;
        }
        let mut tables = self.tables.iter();
        let found = tables.find(|(key, _)| *key == bell);
        Ok(found.map(|(_, table)| (table.clone(), ETag(1))))
    }
}

impl<C> Query<Clear<BellReminders>, C> for StuckStore {
    fn query(
        &self,
        _: Clear<BellReminders>,
        _: &mut C,
    ) -> impl Future<Output = Result<Result<(), Conflict>, NoReply>> {
        ready(Ok(Ok(())))
    }
}

impl<C> Query<Save<BellReminders>, C> for StuckStore {
    fn query(
        &self,
        Save { grain, .. }: Save<BellReminders>,
        _: &mut C,
    ) -> impl Future<Output = Result<Saved<BellReminders>, NoReply>> {
        ready(Ok(Saved {
            grain,
            outcome: Ok(ETag(1)),
        }))
    }
}

/// The scanner of a [`StuckStore`], whose cursor counts tables.
#[derive(Dispatch)]
pub struct StuckScanner(StuckStore);

impl fmt::Debug for StuckScanner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("StuckScanner")
    }
}

impl Grain for StuckScanner {
    type Interface = ScanApi<BellReminders>;
    type Error = NoReply;
}

impl Pinned for StuckScanner {}

impl<C> Handle<Scan<BellReminders>, C> for StuckScanner {
    fn handle(
        &mut self,
        scan: Scan<BellReminders>,
        _: &mut C,
    ) -> impl Future<Output = Result<ScanPage<RemindersApi<super::BellApi, super::BellMail>>, NoReply>>
    {
        let from = usize::try_from(start(&scan)).unwrap_or(usize::MAX);
        let until = from.saturating_add(scan.limit().get());
        let read = self.0.tables.iter().skip(from).take(scan.limit().get());
        let found = read.filter(|(_, table)| scan.matches(table));
        let cursor = u32::try_from(until).ok();
        let cursor = cursor.filter(|_| until < self.0.tables.len());
        ready(Ok(ScanPage {
            ids: found.map(|(key, _)| GrainId::new(*key)).collect(),
            next: cursor.map(|next| ScanCursor::new(next.to_be_bytes().to_vec())),
        }))
    }
}

impl Stores<BellReminders> for StuckStore {
    type Grain = Self;

    fn grain(&self) -> Self {
        self.clone()
    }
}

impl Scans<BellReminders> for StuckStore {
    type Scanner = StuckScanner;

    fn scanner(&self) -> StuckScanner {
        StuckScanner(self.clone())
    }
}

/// A reminder grain that does not answer, however long it may take to, does
/// not keep the reminders behind it from firing.
pub async fn grains_that_do_not_answer_hold_up_no_look<H: ReminderHarness>(binding: H::Binding) {
    let bells = [BELL, 2, 3, 4, 5].map(|bell| (bell, NEAR));
    let stores = StuckStore {
        tables: left(&binding, bells).await,
    };
    let mut reminders = looking(ONCE);
    reminders.scan.patience = PERIOD;
    let config = SiloConfig::builder().response_timeout(ONCE).build();
    let (silo, _running) = Tower::draining(
        binding,
        HostConfig::default(),
        &reminders,
        ClockConfig::default(),
        config,
        stores,
    );
    for bell in [2, 3, 4, 5] {
        silo.reaches(bell, 1).await;
    }
}

/// Two silos that keep looking through the store they share do no harm to a
/// reminder of it: before it is due its reminder grain only has its clock wake
/// it, in one place, and it fires once.
pub async fn silos_looking_through_one_store_fire_a_reminder_once<H: ReminderHarness>(
    binding: H::Binding,
) {
    let tuning = Tuning {
        scan: Some(PERIOD * 2),
        ..Tuning::LOOSE
    };
    let roles = (Role::Host, Role::Host);
    let config = ClusterConfig::default();
    let (left, right, _running) =
        tuned_cluster::<H>(binding.clone(), roles, None, config, tuning, None, None);
    let (left, right) = (&Client::new(left), &Client::new(right));
    advertised(&binding, left).await;
    let due = SETTLED * 4;
    let armed = binding.now();
    for key in 280..284 {
        time(left, key, "once", adding(due, None, 1)).await;
    }
    while binding.now() + PERIOD < armed + due {
        assert_eq!(count(left, 280).await, Ok(0), "the reminder fired early");
        binding.sleep(PERIOD).await;
    }
    for key in 280..284 {
        let fired = eventually(&binding, || async { count(left, key).await == Ok(1) });
        assert!(fired.await, "the reminder of counter {key} did not fire");
    }
    binding.sleep(SETTLED * 2).await;
    for key in 280..284 {
        assert_eq!(
            count(right, key).await,
            Ok(1),
            "counter {key} was told twice"
        );
        assert!(!reminders_stored(left, key).await, "a table was left");
        let gone = eventually(&binding, || async {
            reminders_held(left, key).await.is_none()
        });
        assert!(gone.await, "a reminder grain was left");
    }
}

/// A silo that only reaches the reminders' grains on others does not look: its
/// clock has nothing to wake.
pub async fn silos_that_cannot_host_the_grains_do_not_look<H: ReminderHarness>(
    binding: H::Binding,
) {
    let tuning = Tuning {
        scan: Some(PERIOD * 2),
        ..Tuning::LOOSE
    };
    let roles = (Role::Remote, Role::Host);
    let config = ClusterConfig::default();
    let (left, right, _running) =
        tuned_cluster::<H>(binding.clone(), roles, None, config, tuning, None, None);
    let (left, right) = (&Client::new(left), &Client::new(right));
    advertised(&binding, left).await;
    let looks = eventually(&binding, || async { clock_slots(right).await == Ok(1) });
    assert!(looks.await, "the silo that hosts the grains does not look");
    assert_eq!(clock_slots(left).await, Ok(0), "the other one does");
}

/// A silo drains without waiting for the reminder grains its last look woke
/// on another silo, although those do not answer.
pub async fn drains_do_not_wait_for_the_grains_a_look_woke<H: ReminderHarness>(
    binding: H::Binding,
) {
    let (plan, plans) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (seen, mut asked) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let steer = Steer {
        interface: Fingerprint::interface::<CounterReminders>(),
        unfollowed: false,
        plans,
        seen,
    };
    // Each silo looks once, as it starts, for what is due long after.
    let tuning = Tuning {
        scan: Some(ONCE),
        response_timeout: RESPONSE_TIMEOUT * 100,
        ..Tuning::LOOSE
    };
    let config = ClusterConfig::default();
    let gates = (None, None, None, None, None);
    let (ref right, _right_running, late) =
        gated_lone_silo::<H>(binding.clone(), tuning, config, gates, Some(steer));
    advertised(&binding, right).await;
    time(right, 285, "beat", adding(ONCE / 2, None, 1)).await;
    let planned = <H::Binding as Binding>::Channels::try_send(&plan, Mishap::Keep);
    assert!(planned.is_ok(), "the other silo reads no frames");
    let running = late.boot.start(late.silo);
    assert!(running.is_ok(), "the binding refused a suite grain");
    Kit::read(late.silo, late.frames, None);
    let woken = <H::Binding as Binding>::Channels::recv(&mut asked).await;
    assert!(woken.is_some(), "the look woke nobody");
    if let Ok(running) = running {
        let drain = running.drain(DrainConfig::default());
        let drained = ended_within(&binding, RESPONSE_TIMEOUT * 10, drain).await;
        assert_eq!(drained, Some(Drained::default()));
    }
}
