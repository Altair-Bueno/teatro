//! Scenarios for a persistent channel: the one-way messages it stores run once
//! in effect and in order, also after a refused save, a crash or a restart of
//! their silo.

use alloc::boxed::Box;
use alloc::collections::BTreeMap;
use alloc::vec::Vec;
use core::fmt;
use core::future::Future;
use core::future::pending;
use core::future::ready;
use core::num::NonZeroUsize;
use core::pin::pin;
use core::time::Duration;

use derive_where::derive_where;
use futures_util::future::join;
use futures_util::future::select;
use teatro::CallError;
use teatro::ChannelId;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface as _;
use teatro::Handle;
use teatro::Message;
use teatro::Pinned;
use teatro::Refusal;
use teatro::runtime::Fingerprint;
use teatro::system::Append;
use teatro::system::Attempt;
use teatro::system::DEFAULT_FRAME_LIMIT;
use teatro::system::ForgetEntries;
use teatro::system::Identify;
use teatro::system::Identity;
use teatro::system::Kind;
use teatro::system::Line;
use teatro::system::LinePage;
use teatro::system::Lines;
use teatro::system::Locate;
use teatro::system::Located;
use teatro::system::LogApi;
use teatro::system::Logged;
use teatro::system::Progress;
use teatro::system::Read;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro::system::Unrunnable;
use teatro::system::Unsettled;
use teatro::system::Waiting;
use teatro_silo::Binding;
use teatro_silo::Boot;
use teatro_silo::Capacity;
use teatro_silo::ChannelApi;
use teatro_silo::Channels as _;
use teatro_silo::Client;
use teatro_silo::DrainConfig;
use teatro_silo::Drained;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Joining;
use teatro_silo::LocalDriver;
use teatro_silo::LocalTask;
use teatro_silo::Loss;
use teatro_silo::MemoryStores;
use teatro_silo::Network;
use teatro_silo::NotStarted;
use teatro_silo::ReplayConfig;
use teatro_silo::Running;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::SiloHandle;
use teatro_silo::SpawnLocal;
use teatro_silo::Stored;
use teatro_silo::StoredConfig;
use teatro_silo::Undeliverable;
use teatro_silo::local;

use super::Enter;
use super::Event;
use super::FLEETING;
use super::Fleeting;
use super::Glance;
use super::How;
use super::KEY;
use super::Ledger;
use super::LedgerApi;
use super::List;
use super::OTHER;
use super::OTHER_LOG;
use super::Order;
use super::PATIENCE;
use super::Reading;
use super::Receiver;
use super::Relief;
use super::Sender;
use super::Slate;
use super::SlateApi;
use super::Vault;
use super::Witness;
use super::attempt;
use super::enter;
use super::expired;
use super::held;
use super::in_time_for;
use super::settled;
use super::tell_test;
use crate::Harness;
use crate::KitClaims;
use crate::KitClaimsApi;
use crate::KitCluster;
use crate::KitCodec;
use crate::KitDirectory;
use crate::KitFrames;
use crate::KitInbox;
use crate::KitLink;
use crate::KitPeer;
use crate::KitStore;
use crate::LEFT;
use crate::RIGHT;
use crate::UNSAVABLE;
use crate::Version;

/// The binding of a silo that ends with everything it runs when the test drops
/// what keeps it alive, as a process that crashes does.
pub struct Mortal<B: Binding> {
    binding: B,
    driver: LocalDriver<B::Channels>,
    /// Full while the silo's executor has no room for another task.
    open: Sender<B, ()>,
    /// Hears of each task that waits for room.
    waits: Sender<B, ()>,
    /// The wall clock as the binding's own clock began, if the silo has one.
    wall: Option<Duration>,
}

impl<B: Binding> fmt::Debug for Mortal<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Mortal")
    }
}

impl<B: Binding> Binding for Mortal<B> {
    type Channels = B::Channels;
    type Handles = B::Handles;
    type Sleep = B::Sleep;

    fn now(&self) -> Duration {
        self.binding.now()
    }

    fn sleep(&self, duration: Duration) -> B::Sleep {
        self.binding.sleep(duration)
    }

    fn since_epoch(&self) -> Option<Duration> {
        self.wall.map(|began| began + self.binding.now())
    }

    fn end(&self) -> impl Future<Output = ()> {
        self.driver.end()
    }
}

impl<B: Binding> SpawnLocal for Mortal<B> {
    fn spawn_local(&self, task: LocalTask) -> Result<(), LocalTask> {
        if B::Channels::try_reserve(&self.open).is_some() {
            self.driver.spawn(task)
        } else {
            Err(task)
        }
    }

    async fn offer_local(&self, task: LocalTask) -> Result<(), LocalTask> {
        if B::Channels::try_reserve(&self.open).is_none() {
            let _nobody_listens = B::Channels::try_send(&self.waits, ());
        }
        if B::Channels::reserve(&self.open).await.is_some() {
            self.driver.offer(task).await
        } else {
            pending().await
        }
    }
}

/// The test's ends of the executor of a silo.
struct Executor<B: Binding> {
    tasks: teatro_silo::LocalTasks<B::Channels>,
    /// Makes room again by receiving.
    room: Receiver<B, ()>,
    /// Hears of each task that waits for room.
    waiting: Receiver<B, ()>,
}

/// What the log does with the next [`Append`]. Without an order, it stores
/// it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Storing {
    /// It fails, and stores nothing.
    Fail,
    /// It stores the messages, but fails before it answers.
    Unheard,
    /// It never answers this, nor anything after it.
    Hang,
}

/// A log in memory, which outlives the silos that use it.
#[derive(teatro::Dispatch)]
#[derive_where(Debug)]
#[derive_where(skip_inner)]
pub struct Journal<B: Binding> {
    channel: ChannelId,
    newest: Option<u64>,
    entries: BTreeMap<u64, Unsettled>,
    /// Each value has a copy with this identity take its place as it is read
    /// next.
    replaced: Receiver<B, ChannelId>,
    /// Nobody asked it yet which log it is since it took the place of another,
    /// and until then it fails everything else.
    unknown: bool,
    orders: Receiver<B, Storing>,
    /// Each value has it never answer the next [`Lines`], nor anything after.
    hushed: Receiver<B, ()>,
}

impl<B: Binding> Grain for Journal<B> {
    type Interface = LogApi;
    type Error = ();
}

impl<B: Binding> Pinned for Journal<B> {}

impl<B: Binding> Journal<B> {
    /// Fails while nobody knows which log this is.
    const fn known(&self) -> Result<(), ()> {
        if self.unknown { Err(()) } else { Ok(()) }
    }
}

/// Where a line comes in the pages.
fn rank(line: &Line) -> (u64, &[u8]) {
    (line.interface.get(), &line.key)
}

impl<B: Binding, C> Handle<Identify, C> for Journal<B> {
    fn handle(&mut self, _: Identify, _: &mut C) -> impl Future<Output = Result<Identity, ()>> {
        self.unknown = false;
        ready(Ok(Identity {
            channel: self.channel,
            newest: self.newest,
        }))
    }
}

impl<B: Binding, C> Handle<Append, C> for Journal<B> {
    async fn handle(&mut self, Append { messages }: Append, _: &mut C) -> Result<Option<u64>, ()> {
        self.known()?;
        let order = B::Channels::try_recv(&mut self.orders);
        match order {
            Some(Storing::Fail) => return Err(()),
            Some(Storing::Hang) => pending().await,
            Some(Storing::Unheard) | None => {}
        }
        let first = self.newest.map_or(1, |newest| newest + 1);
        let stored = !messages.is_empty();
        for (position, message) in (first..).zip(messages) {
            self.entries.insert(position, message);
            self.newest = Some(position);
        }
        match order {
            Some(Storing::Unheard) => Err(()),
            _ => Ok(stored.then_some(first)),
        }
    }
}

impl<B: Binding, C> Handle<Lines, C> for Journal<B> {
    async fn handle(&mut self, Lines { after, limit }: Lines, _: &mut C) -> Result<LinePage, ()> {
        self.known()?;
        if B::Channels::try_recv(&mut self.hushed).is_some() {
            pending::<()>().await;
        }
        let mut lines = BTreeMap::new();
        for (&position, entry) in &self.entries {
            let line = &entry.line;
            if after.as_ref().is_none_or(|after| rank(line) > rank(after)) {
                let waiting = lines.entry(rank(line)).or_insert_with(|| Waiting {
                    line: line.clone(),
                    entries: 0,
                    first: position,
                });
                waiting.entries += 1;
            }
        }
        let more = lines.len() > limit.get();
        let lines: Vec<_> = lines.into_values().take(limit.get()).collect();
        let next = lines.last().filter(|_| more).map(|last| last.line.clone());
        Ok(LinePage { lines, next })
    }
}

impl<B: Binding, C> Handle<Read, C> for Journal<B> {
    fn handle(&mut self, read: Read, _: &mut C) -> impl Future<Output = Result<Vec<Logged>, ()>> {
        if let Some(copy) = B::Channels::try_recv(&mut self.replaced) {
            self.channel = copy;
            self.unknown = true;
        }
        let mut bytes = read.bytes;
        let mut logged: Vec<Logged> = Vec::new();
        let entries = self.entries.range(read.from..);
        for (&position, entry) in entries.filter(|(_, entry)| entry.line == read.line) {
            let fits = bytes.checked_sub(entry.payload.len());
            if logged.len() == read.entries.get() || (fits.is_none() && !logged.is_empty()) {
                break;
            }
            bytes = fits.unwrap_or(0);
            logged.push(Logged {
                position,
                message: entry.message,
                payload: entry.payload.clone(),
                expires: entry.expires,
            });
        }
        ready(self.known().map(|()| logged))
    }
}

impl<B: Binding, C> Handle<ForgetEntries, C> for Journal<B> {
    fn handle(
        &mut self,
        ForgetEntries { line, positions }: ForgetEntries,
        _: &mut C,
    ) -> impl Future<Output = Result<(), ()>> {
        let known = self.known();
        if known.is_ok() {
            self.entries
                .retain(|position, entry| entry.line != line || !positions.contains(position));
        }
        ready(known)
    }
}

/// A silo that sends to ledgers through a persistent channel.
pub struct Office<B: Binding> {
    binding: Mortal<B>,
    config: SiloConfig,
    spawner: Host<SpawnApi<LocalTask>, Self>,
    ledgers: Host<LedgerApi, Self>,
    vault: Host<StoreApi<Ledger>, Self>,
    slates: Stored<Slate, Self>,
    outbox: Host<ChannelApi<Self>, Self>,
    log: Host<LogApi, Self>,
    claims: Host<KitClaimsApi, Self>,
    network: Option<Network<Self>>,
    codec: Option<KitCodec>,
    events: Sender<B, (u32, Event)>,
    paused: Sender<B, Relief<B>>,
}

impl<B: Binding> fmt::Debug for Office<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Office")
    }
}

impl<B: Binding> Witness for Office<B> {
    fn tell(&self, key: u32, event: Event) {
        tell_test::<B, _>(&self.events, (key, event));
    }

    async fn pause(&self) {
        let (release, mut released) = B::Channels::channel(Capacity::ONE);
        tell_test::<B, _>(&self.paused, release);
        let _released_or_gone: Option<()> = B::Channels::recv(&mut released).await;
    }
}

impl<B: Binding> Silo for Office<B> {
    type Binding = Mortal<B>;
    type Flavor = teatro_silo::binding::Local;
    type Cluster = KitCluster;

    fn binding(&self) -> &Mortal<B> {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }

    fn network(&self) -> Option<&Network<Self>> {
        self.network.as_ref()
    }

    fn codec(&self) -> Option<&KitCodec> {
        self.codec.as_ref()
    }

    fn undelivered(silo: &SiloHandle<Self>, lost: &Undeliverable<KitPeer>) {
        silo.tell(KEY, Event::Lost(lost.loss, lost.position));
    }
}

teatro_silo::routes!(impl<B: Binding> Office<B> {
    SpawnApi<LocalTask> => spawner,
    through outbox: LedgerApi => ledgers,
    StoreApi<Ledger> => vault,
    through outbox: stored SlateApi = Slate => slates,
    ChannelApi<Self> => outbox,
    LogApi => log,
    KitClaimsApi => claims,
});

/// The identities of the log and of a copy.
const JOURNAL: ChannelId = ChannelId::from_bytes([9; 16]);
const COPY: ChannelId = ChannelId::from_bytes([10; 16]);

/// The silos of a scenario after [`LEFT`] is gone.
const NEXT: KitPeer = 5;
const LAST: KitPeer = 6;

/// The time that a scenario waits out: a response timeout or the limit of an
/// attempt.
const BRIEF: Duration = Duration::from_millis(300);

/// The frame limit of a link that carries few messages at once.
const SMALL: usize = 256;

/// What a silo of a scenario has besides its grains.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Setup {
    /// A network, and its codec.
    Networked,
    /// No network, but a codec for its persistent channel.
    Alone,
    /// Neither, and so no way to have a persistent channel.
    Codeless,
}

/// The setups with which a silo that no other one joins keeps messages.
const SINGLE: [Setup; 2] = [Setup::Networked, Setup::Alone];

/// What a silo of a scenario does with ledgers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ledgers {
    Hosted,
    /// It only reaches those of others.
    Reached,
}

/// How a silo of a scenario is set up.
#[derive(Debug, Clone, Copy)]
struct Terms {
    me: KitPeer,
    /// Whether the silo is one of the cluster of all of these, and otherwise a
    /// cluster of its own or in none.
    joins: bool,
    setup: Setup,
    /// Whether it hosts a spawner.
    spawns: bool,
    /// How many persistent channels it hosts.
    channels: usize,
    /// Whether it hosts [`Slate`], which settles nothing.
    slates: bool,
    ledgers: Ledgers,
    replay: ReplayConfig,
    patience: Duration,
    frame_limit: usize,
    /// The mailbox of each ledger on this silo.
    mailbox: Capacity,
    version: Version,
    /// The wall clock as the scenario began.
    wall: Option<Duration>,
}

impl Terms {
    /// The silo `me`, in a cluster of its own.
    fn of(me: KitPeer) -> Self {
        let replay = ReplayConfig::builder()
            .retry_every(Duration::from_millis(10))
            .retry_max(Duration::from_millis(40));
        Self {
            me,
            joins: false,
            setup: Setup::Networked,
            spawns: true,
            channels: 1,
            slates: false,
            ledgers: Ledgers::Hosted,
            replay: replay.build(),
            patience: PATIENCE,
            frame_limit: DEFAULT_FRAME_LIMIT,
            mailbox: HostConfig::default().mailbox,
            version: Version::Current,
            wall: Some(Duration::from_secs(1_000_000)),
        }
    }

    /// These terms, with a silo that waits for [`BRIEF`] at most, for an answer
    /// and for an attempt.
    fn hasty(mut self) -> Self {
        self.patience = BRIEF;
        self.replay.limit = BRIEF;
        self
    }

    /// The silo `me`, which no other one joins, set up as `setup` says.
    fn single(me: KitPeer, setup: Setup) -> Self {
        Self {
            setup,
            ..Self::of(me)
        }
    }

    /// The silo `me` of a cluster of several.
    fn joining(me: KitPeer) -> Self {
        Self {
            joins: true,
            ..Self::of(me)
        }
    }
}

/// A silo of a scenario, which ends once this is dropped.
struct Life<B: Binding> {
    silo: SiloHandle<Office<B>>,
    client: Client<Office<B>>,
    running: Running<Office<B>>,
    /// Each value sent has the silo miss one reply from another silo.
    deaf: Sender<B, ()>,
    alive: Sender<B, ()>,
    /// Makes room in the executor again by receiving.
    room: Receiver<B, ()>,
    /// Hears of each task that waits for room in the executor.
    waiting: Receiver<B, ()>,
    /// Closed once everything the silo ran is gone.
    ended: Receiver<B, ()>,
}

impl<B: Binding> Life<B> {
    /// End the silo without a word, as a crash of its process does.
    async fn crash(mut self) {
        drop(self.alive);
        let ended = B::Channels::recv(&mut self.ended);
        in_time_for(&self.silo.binding.binding, "the crash", ended).await;
    }

    /// Send the ledger `key` a message through the channel.
    async fn send<M>(&self, key: u32, msg: M) -> Result<(), CallError>
    where
        M: Message,
        LedgerApi: teatro::Accepts<M> + teatro::runtime::Decodes<M>,
        KitCodec: teatro::runtime::Encode<M>,
    {
        let ledger = GrainId::<LedgerApi>::new(key);
        let sent = self.client.post_local(&ledger, msg).await;
        sent.map_err(|undelivered| undelivered.error())
    }

    /// Send the ledger [`KEY`] each of `numbers`, saving each.
    async fn enter(&self, numbers: impl IntoIterator<Item = u32>) {
        for n in numbers {
            assert_eq!(self.send(KEY, Enter(n, How::Save)).await, Ok(()));
        }
    }

    /// Delete the message for the ledger `key` at `position`.
    async fn delete(&self, key: u32, position: u64) -> Result<bool, CallError> {
        let ledger = GrainId::<LedgerApi>::new(key);
        self.client.delete_entry_local(&ledger, position).await
    }

    /// What the ledger `key` noted, told by a call.
    async fn numbers(&self, key: u32) -> Result<Vec<u32>, CallError> {
        let ledger = GrainId::<LedgerApi>::new(key);
        let asked = self.client.request_local(&ledger, List).await;
        asked
            .map_err(|undelivered| undelivered.error())?
            .reply()
            .await
    }
}

/// Why a silo gave up a message, and the position a channel told of.
type Given = (Loss, Option<u64>);

/// What the silos of a scenario share, and what the test hears of them.
struct Books<B: Binding> {
    reading: Reading<B>,
    keeper: SiloHandle<Office<B>>,
    /// Keeps the keeper running.
    _kept: Life<B>,
    storing: Sender<B, Storing>,
    replace: Sender<B, ChannelId>,
    hush: Sender<B, ()>,
    events: Sender<B, (u32, Event)>,
    paused: Sender<B, Relief<B>>,
    wires: Vec<super::Wire<B>>,
    inboxes: Vec<(KitPeer, KitInbox<B>)>,
}

/// Run `tasks` until `alive` is dropped, and let go of `ended` after them.
async fn live<B: Binding>(
    tasks: teatro_silo::LocalTasks<B::Channels>,
    mut alive: Receiver<B, ()>,
    ended: Sender<B, ()>,
) {
    {
        let ends = pin!(B::Channels::recv(&mut alive));
        let _ended = select(ends, pin!(tasks.run())).await;
    }
    drop(ended);
}

/// Hand every frame arriving on `frames` to `silo`, but the replies it is to
/// miss.
fn read<B: Binding + SpawnLocal>(
    silo: &SiloHandle<Office<B>>,
    frames: KitInbox<B>,
    mut deaf: Receiver<B, ()>,
) {
    super::read::<B, _>(silo, frames, move |frame| {
        matches!(frame.header.kind, Kind::Reply(_)) && B::Channels::try_recv(&mut deaf).is_some()
    });
}

impl<B: Binding + SpawnLocal + Clone> Books<B> {
    fn open(binding: B) -> Self {
        let (events, heard) = B::Channels::channel(Capacity::Unbounded);
        let (pausing, paused) = B::Channels::channel(Capacity::Unbounded);
        let (orders, ordered) = B::Channels::channel(Capacity::Unbounded);
        let (storing, stores) = B::Channels::channel(Capacity::Unbounded);
        let (replace, replaced) = B::Channels::channel(Capacity::Unbounded);
        let (hush, hushed) = B::Channels::channel(Capacity::Unbounded);
        let (_, asker) = B::Channels::channel(Capacity::ONE);
        let (_, leaving) = B::Channels::channel(Capacity::ONE);
        let (wires, inboxes) = [LEFT, RIGHT, NEXT, LAST]
            .into_iter()
            .map(|peer| {
                let (wire, frames): (KitFrames<B>, _) = B::Channels::channel(Capacity::Unbounded);
                ((peer, wire), (peer, frames))
            })
            .unzip();
        let mut boot = Boot::new();
        let (binding_of, executor) = mortal(&binding, None);
        let vault = Vault::<B> {
            store: KitStore::default(),
            events: events.clone(),
            orders: ordered,
        };
        let journal = Journal::<B> {
            channel: JOURNAL,
            newest: None,
            entries: BTreeMap::new(),
            replaced,
            unknown: false,
            orders: stores,
            hushed,
        };
        let claims = KitClaims::new(super::claiming().renew_every);
        let keeper = Office {
            binding: binding_of,
            config: SiloConfig::default(),
            spawner: Host::nothing(),
            ledgers: Host::nothing(),
            vault: local::pin_all(&mut boot, HostConfig::default(), vault),
            slates: no_slates(),
            outbox: Host::nothing(),
            log: local::pin_all(&mut boot, HostConfig::default(), journal),
            claims: local::pin_all(&mut boot, HostConfig::default(), claims),
            network: None,
            codec: None,
            events: events.clone(),
            paused: pausing.clone(),
        };
        let (deaf, _) = B::Channels::channel(Capacity::ONE);
        let Ok(kept) = begin(&binding, keeper, boot, executor, deaf) else {
            unreachable!("the keeper starts");
        };
        Self {
            reading: Reading {
                asker,
                leaving,
                binding,
                events: heard,
                paused,
                orders,
            },
            keeper: kept.silo.clone(),
            _kept: kept,
            storing,
            replace,
            hush,
            events,
            paused: pausing,
            wires,
            inboxes,
        }
    }

    /// Start a silo as `terms` say.
    fn try_start<H: Harness<Binding = B>>(&mut self, terms: Terms) -> Result<Life<B>, NotStarted> {
        let Terms { me, .. } = terms;
        let mut boot = Boot::new();
        let (binding, executor) = mortal(&self.reading.binding, terms.wall);
        let config = super::claiming();
        let codec = KitCodec(terms.version);
        let shared = self.keeper.claims.share().filter(|_| terms.joins);
        let claims = shared.unwrap_or_else(|| {
            let claims = KitClaims::new(config.renew_every);
            local::pin_all(&mut boot, HostConfig::default(), claims)
        });
        let network = (terms.setup == Setup::Networked).then(|| {
            let link = KitLink::<Mortal<B>>::new(me, self.wires.clone());
            let joining = Joining {
                me,
                codec,
                seed: H::seed().child(u64::from(me)),
                config,
                links: local::pin_all(&mut boot, HostConfig::default(), link),
                directory: local::pin_all(&mut boot, HostConfig::default(), KitDirectory::new(me)),
            };
            local::network(&mut boot, joining)
        });
        let mut outbox = Host::nothing();
        for _ in 0..terms.channels {
            outbox = local::channel(&mut boot, terms.replay);
        }
        let (Some(vault), Some(log)) = (self.keeper.vault.share(), self.keeper.log.share()) else {
            unreachable!("pinned grains can be shared");
        };
        let slates = if terms.slates {
            local::host_stored(&mut boot, StoredConfig::default(), MemoryStores)
        } else {
            no_slates()
        };
        let hosting = HostConfig::builder().mailbox(terms.mailbox).build();
        let ledgers = match terms.ledgers {
            Ledgers::Hosted => local::host_virtual::<Ledger, _>(&mut boot, hosting),
            Ledgers::Reached => local::host_remote::<LedgerApi, _>(&mut boot, hosting),
        };
        let silo = Office {
            binding,
            config: SiloConfig::builder()
                .response_timeout(terms.patience)
                .frame_limit(terms.frame_limit)
                .build(),
            spawner: if terms.spawns {
                local::spawner(&mut boot, HostConfig::default())
            } else {
                Host::nothing()
            },
            ledgers,
            vault,
            slates,
            outbox,
            log,
            claims,
            network,
            codec: (terms.setup != Setup::Codeless).then_some(codec),
            events: self.events.clone(),
            paused: self.paused.clone(),
        };
        let (deaf, misses) = B::Channels::channel(Capacity::ONE);
        let life = begin(&self.reading.binding, silo, boot, executor, deaf)?;
        let mine = self.inboxes.iter().position(|(peer, _)| *peer == me);
        if let Some(mine) = mine {
            read(&life.silo, self.inboxes.swap_remove(mine).1, misses);
        }
        Ok(life)
    }

    fn start<H: Harness<Binding = B>>(&mut self, terms: Terms) -> Life<B> {
        match self.try_start::<H>(terms) {
            Ok(life) => life,
            Err(error) => unreachable!("the silo did not start: {error}"),
        }
    }

    /// How many entries the log holds.
    async fn entries(&self) -> usize {
        let log = GrainId::<LogApi>::new(());
        let lines = Lines {
            after: None,
            limit: NonZeroUsize::MAX,
        };
        let Ok(asked) = Client::new(&self.keeper).request_local(&log, lines).await else {
            unreachable!("the log has room");
        };
        let Ok(page) = asked.reply().await else {
            unreachable!("the log answers");
        };
        page.lines.iter().map(|line| line.entries).sum()
    }

    /// Wait until the log holds `entries` entries.
    async fn holds(&self, entries: usize) {
        let binding = &self.reading.binding;
        let reaching = async {
            while self.entries().await != entries {
                binding.sleep(Duration::from_millis(5)).await;
            }
        };
        in_time_for(binding, "the log", reaching).await;
    }

    /// Wait until the directory of the cluster names a silo for the ledger
    /// [`KEY`].
    async fn hosted(&self) {
        let binding = &self.reading.binding;
        let claims = GrainId::<KitClaimsApi>::new(LEFT);
        let interface = Fingerprint::interface::<LedgerApi>();
        let named = async {
            loop {
                let key = KEY.to_le_bytes().to_vec();
                let locate = Locate::new(interface, LedgerApi::VERSION, key);
                let client = Client::new(&self.keeper);
                let asked = client.request_local(&claims, locate);
                let Ok(asked) = asked.await else {
                    unreachable!("the directory has room");
                };
                if let Ok(Located::At(_)) = asked.reply().await {
                    break;
                }
                binding.sleep(Duration::from_millis(5)).await;
            }
        };
        in_time_for(binding, "the announcement", named).await;
    }

    /// Have the log follow `orders` for the next messages it is to store.
    fn store(&self, orders: impl IntoIterator<Item = Storing>) {
        for order in orders {
            assert!(B::Channels::try_send(&self.storing, order).is_ok());
        }
    }

    /// The numbers the ledgers ran and the losses the silos told of, since the
    /// test last heard of them.
    fn told(&mut self) -> (Vec<u32>, Vec<Given>) {
        let mut told = (Vec::new(), Vec::new());
        while let Some((_, event)) = B::Channels::try_recv(&mut self.reading.events) {
            match event {
                Event::Ran(n) => told.0.push(n),
                Event::Lost(loss, position) => told.1.push((loss, position)),
                Event::Loaded
                | Event::Saved(_)
                | Event::Cleared
                | Event::Refused
                | Event::Waiting => {}
            }
        }
        told
    }

    /// Wait for the next loss a silo tells of.
    async fn loss(&mut self) -> Given {
        loop {
            if let Event::Lost(loss, position) = self.reading.next(KEY).await {
                return (loss, position);
            }
        }
    }
}

fn no_slates<B: Binding>() -> Stored<Slate, Office<B>> {
    Stored {
        grains: Host::nothing(),
        store: Host::nothing(),
    }
}

/// A binding over `binding` that ends with its silo, and what it runs.
fn mortal<B: Binding + Clone>(binding: &B, wall: Option<Duration>) -> (Mortal<B>, Executor<B>) {
    let (driver, tasks) = LocalDriver::new(Capacity::Unbounded);
    let (open, room) = B::Channels::channel(Capacity::ONE);
    let (waits, waiting) = B::Channels::channel(Capacity::Unbounded);
    let binding = Mortal {
        binding: binding.clone(),
        driver,
        open,
        waits,
        wall,
    };
    let executor = Executor {
        tasks,
        room,
        waiting,
    };
    (binding, executor)
}

/// Start `silo`, whose tasks run on `binding` until its life ends.
fn begin<B: Binding + SpawnLocal>(
    binding: &B,
    silo: Office<B>,
    boot: Boot<Office<B>>,
    executor: Executor<B>,
    deaf: Sender<B, ()>,
) -> Result<Life<B>, NotStarted> {
    let running = boot.start(silo)?;
    let (alive, until) = B::Channels::channel(Capacity::ONE);
    let (ending, ended) = B::Channels::channel(Capacity::ONE);
    let living: LocalTask = Box::pin(live::<B>(executor.tasks, until, ending));
    assert!(binding.spawn_local(living).is_ok());
    Ok(Life {
        silo: running.handle(),
        client: running.client(),
        running,
        deaf,
        alive,
        room: executor.room,
        waiting: executor.waiting,
        ended,
    })
}

/// Messages sent through a channel run in the order they were sent in, and the
/// log then forgets them.
pub async fn stored_messages_run_in_order<H: Harness>(binding: H::Binding) {
    for setup in SINGLE {
        let mut books = Books::open(binding.clone());
        let life = books.start::<H>(Terms::single(LEFT, setup));
        life.enter(1..=20).await;
        books.holds(0).await;
        assert_eq!(life.numbers(KEY).await, Ok((1..=20).collect()));
        assert_eq!(books.told(), ((1..=20).collect(), Vec::new()));
    }
}

/// Messages behind a refused save run again without a restart, in order, and
/// none of them takes effect twice.
pub async fn refused_saves_run_stored_messages_again<H: Harness>(binding: H::Binding) {
    for setup in SINGLE {
        let mut books = Books::open(binding.clone());
        let life = books.start::<H>(Terms::single(LEFT, setup));
        books.reading.order([Order::Refuse, Order::Refuse]);
        life.enter(1..=3).await;
        books.holds(0).await;
        assert_eq!(life.numbers(KEY).await, Ok(Vec::from([1, 2, 3])));
        let (ran, lost) = books.told();
        assert!(ran.len() > 3, "a refused save runs nothing again: {ran:?}");
        assert_eq!(lost, []);
    }
}

/// What a silo that crashed did not save runs in its next life, in order.
pub async fn a_next_life_runs_what_a_crash_left<H: Harness>(binding: H::Binding) {
    for setup in SINGLE {
        let mut books = Books::open(binding.clone());
        let life = books.start::<H>(Terms::single(LEFT, setup));
        books.reading.order([Order::Wait]);
        life.enter(1..=4).await;
        while books.reading.next(KEY).await != Event::Waiting {}
        life.crash().await;
        books.reading.order([Order::Refuse]);
        assert_eq!(books.entries().await, 4);

        let life = books.start::<H>(Terms::single(NEXT, setup));
        life.enter([5]).await;
        books.holds(0).await;
        assert_eq!(life.numbers(KEY).await, Ok((1..=5).collect()));
    }
}

/// A message that its grain cannot decode is held, which the silo hears of
/// once. It holds up those behind it for the same grain, but neither a call nor
/// another grain, until it is deleted.
pub async fn a_held_message_waits_until_it_is_deleted<H: Harness>(binding: H::Binding) {
    for setup in SINGLE {
        let mut books = Books::open(binding.clone());
        let life = books.start::<H>(Terms {
            version: Version::Older,
            ..Terms::single(LEFT, setup)
        });
        life.enter([1]).await;
        assert_eq!(life.send(KEY, Glance(2)).await, Ok(()));
        life.enter([3]).await;
        let position = 2;
        assert_eq!(books.loss().await, (Loss::Held, Some(position)));
        assert_eq!(life.send(OTHER, Enter(4, How::Save)).await, Ok(()));
        books.holds(2).await;
        assert_eq!(life.numbers(KEY).await, Ok(Vec::from([1])));
        assert_eq!(life.numbers(OTHER).await, Ok(Vec::from([4])));

        assert_eq!(life.delete(OTHER, position).await, Ok(false));
        assert_eq!(life.delete(KEY, position).await, Ok(true));
        books.holds(0).await;
        assert_eq!(life.delete(KEY, position).await, Ok(false));
        assert_eq!(life.numbers(KEY).await, Ok(Vec::from([1, 3])));
        let (_, lost) = books.told();
        assert_eq!(
            lost,
            [(Loss::Lost, Some(position))],
            "it is told once that it is held"
        );
    }
}

/// What a silo holds that an older version could not decode runs once a silo
/// that knows it starts on the same log.
pub async fn a_newer_silo_runs_what_an_older_one_held<H: Harness>(binding: H::Binding) {
    for setup in SINGLE {
        let mut books = Books::open(binding.clone());
        let older = books.start::<H>(Terms {
            version: Version::Older,
            ..Terms::single(LEFT, setup)
        });
        assert_eq!(older.send(KEY, Glance(1)).await, Ok(()));
        older.enter([2]).await;
        assert_eq!(books.loss().await, (Loss::Held, Some(1)));
        older.crash().await;
        assert_eq!(books.told(), (Vec::new(), Vec::new()));

        let _newer = books.start::<H>(Terms::single(NEXT, setup));
        books.holds(0).await;
        assert_eq!(books.told(), (Vec::from([1, 2]), Vec::new()));
    }
}

/// Turns that deferred their save run again when the silo crashed before it.
pub async fn a_next_life_repeats_deferred_turns<H: Harness>(binding: H::Binding) {
    for setup in SINGLE {
        let mut books = Books::open(binding.clone());
        let life = books.start::<H>(Terms::single(LEFT, setup));
        books.reading.order([Order::Wait]);
        for n in 1..=3 {
            assert_eq!(life.send(KEY, Enter(n, How::Defer)).await, Ok(()));
        }
        while books.reading.next(KEY).await != Event::Waiting {}
        life.crash().await;
        books.reading.order([Order::Refuse]);
        assert_eq!(books.entries().await, 3);
        books.told();

        let life = books.start::<H>(Terms::single(NEXT, setup));
        books.holds(0).await;
        assert_eq!(books.told(), (Vec::from([1, 2, 3]), Vec::new()));
        assert_eq!(life.numbers(KEY).await, Ok(Vec::from([1, 2, 3])));
    }
}

/// A message whose grain saved it does not run again when the answer that says
/// so is lost on its way from another silo.
pub async fn a_lost_answer_repeats_no_message<H: Harness>(binding: H::Binding) {
    let mut books = Books::open(binding);
    let life = books.start::<H>(Terms::joining(LEFT).hasty());
    let other = books.start::<H>(Terms {
        channels: 0,
        ..Terms::joining(RIGHT)
    });
    assert_eq!(other.numbers(KEY).await, Ok(Vec::new()));
    let miss = || <H::Binding as Binding>::Channels::try_send(&life.deaf, ());
    assert!(miss().is_ok());
    life.enter([1]).await;
    books.holds(0).await;
    assert!(miss().is_ok(), "no answer was lost");
    assert_eq!(books.told(), (Vec::from([1]), Vec::new()));
    assert_eq!(other.numbers(KEY).await, Ok(Vec::from([1])));
}

/// A turn that takes longer than an attempt may runs once.
pub async fn a_slow_turn_runs_once<H: Harness>(binding: H::Binding) {
    for setup in SINGLE {
        let mut books = Books::open(binding.clone());
        let life = books.start::<H>(Terms::single(LEFT, setup).hasty());
        assert_eq!(life.send(KEY, Enter(1, How::Pause)).await, Ok(()));
        let relief = books.reading.pausing().await;
        life.enter([2]).await;
        binding.sleep(BRIEF * 4).await;
        drop(relief);
        books.holds(0).await;
        assert_eq!(books.told(), (Vec::from([1, 2]), Vec::new()));
        assert_eq!(life.numbers(KEY).await, Ok(Vec::from([1, 2])));
    }
}

/// A message that its grain can never save stays in the log, and holds up no
/// other grain.
pub async fn a_message_that_is_never_saved_holds_up_its_grain_alone<H: Harness>(
    binding: H::Binding,
) {
    for setup in SINGLE {
        let mut books = Books::open(binding.clone());
        let life = books.start::<H>(Terms::single(LEFT, setup));
        assert_eq!(life.send(UNSAVABLE, Enter(1, How::Save)).await, Ok(()));
        life.enter(2..=9).await;
        books.holds(1).await;
        assert_eq!(life.numbers(KEY).await, Ok((2..=9).collect()));
        assert_eq!(books.told().1, []);
    }
}

/// Messages for a full grain on another silo are stored while it is full, and
/// each runs once in order as soon as it has room.
pub async fn messages_for_a_full_grain_elsewhere_are_stored<H: Harness>(binding: H::Binding) {
    let mut books = Books::open(binding);
    let life = books.start::<H>(Terms::joining(LEFT));
    let other = books.start::<H>(Terms {
        channels: 0,
        mailbox: Capacity::ONE,
        ..Terms::joining(RIGHT)
    });
    let ledger = GrainId::<LedgerApi>::new(KEY);
    let busy = Attempt {
        channel: OTHER_LOG,
        ..attempt([enter(1, How::Pause)])
    };
    let attempting = other.client.attempt_local(&ledger, busy);
    let filling = async {
        let relief = books.reading.pausing().await;
        let Ok(asked) = other.client.request_local(&ledger, List).await else {
            unreachable!("the ledger has room for one request");
        };
        life.enter(2..=4).await;
        assert_eq!(books.entries().await, 3);
        drop(relief);
        assert_eq!(asked.reply().await, Ok(Vec::from([1])));
    };
    let (progress, ()) = join(attempting, filling).await;
    assert_eq!(progress, Some(settled(1)));
    books.holds(0).await;
    assert_eq!(books.told(), (Vec::from([1, 2, 3, 4]), Vec::new()));
}

/// Messages that are too many for one frame reach a grain on another silo in
/// several, none of which has to be sent again.
pub async fn stored_messages_cross_small_frames<H: Harness>(binding: H::Binding) {
    let mut books = Books::open(binding);
    let small = |me| Terms {
        frame_limit: SMALL,
        replay: ReplayConfig::builder()
            .retry_every(PATIENCE * 2)
            .retry_max(PATIENCE * 2)
            .build(),
        ..Terms::joining(me)
    };
    let life = books.start::<H>(small(LEFT));
    let other = books.start::<H>(Terms {
        channels: 0,
        ..small(RIGHT)
    });
    assert_eq!(other.numbers(KEY).await, Ok(Vec::new()));
    assert_eq!(life.send(KEY, Enter(1, How::Pause)).await, Ok(()));
    let relief = books.reading.pausing().await;
    life.enter(2..=30).await;
    drop(relief);
    books.holds(0).await;
    assert_eq!(books.told(), ((1..=30).collect(), Vec::new()));
}

/// A message that fits in no frame any more, as its silo started again with a
/// lower limit while its grain lives on another one, is held. Once it is
/// deleted, those behind it run.
pub async fn a_message_too_large_for_a_frame_is_held<H: Harness>(binding: H::Binding) {
    let mut books = Books::open(binding);
    let limited = |payload, terms| Terms {
        frame_limit: Attempt::<Vec<u8>>::added(1) + payload,
        ..terms
    };
    let life = books.start::<H>(limited(8, Terms::of(LEFT)));
    assert_eq!(life.send(KEY, Enter(1, How::Pause)).await, Ok(()));
    let _relief = books.reading.pausing().await;
    assert_eq!(life.send(KEY, Glance(2)).await, Ok(()));
    life.crash().await;
    assert_eq!(books.told(), (Vec::from([1]), Vec::new()));

    let other = books.start::<H>(Terms {
        channels: 0,
        ..Terms::joining(RIGHT)
    });
    assert_eq!(other.numbers(KEY).await, Ok(Vec::new()));
    let life = books.start::<H>(limited(4, Terms::joining(NEXT)));
    assert_eq!(books.loss().await, (Loss::Held, Some(1)));
    assert_eq!(life.delete(KEY, 1).await, Ok(true));
    books.holds(0).await;
    let lost = Vec::from([(Loss::Lost, Some(1))]);
    assert_eq!(books.told(), (Vec::from([2]), lost));
}

/// A sender hears whether its message is stored also when the log fails: the
/// channel asks it what it holds.
pub async fn a_failing_log_tells_what_it_stored<H: Harness>(binding: H::Binding) {
    for setup in SINGLE {
        let mut books = Books::open(binding.clone());
        let life = books.start::<H>(Terms::single(LEFT, setup));
        books.store([Storing::Fail, Storing::Unheard]);
        let refused = life.send(KEY, Enter(1, How::Save)).await;
        assert_eq!(refused, Err(CallError::Refused(Refusal::Other)));
        life.enter([2, 3]).await;
        books.holds(0).await;
        assert_eq!(books.told(), (Vec::from([2, 3]), Vec::new()));
    }
}

/// A log that another takes the place of as it is read has what the other holds
/// run, although nobody sends anything: the read that failed has the channel
/// ask which log it is.
pub async fn a_log_replaced_as_it_is_read_has_its_messages_run<H: Harness>(binding: H::Binding) {
    for setup in SINGLE {
        let mut books = Books::open(binding.clone());
        let life = books.start::<H>(Terms::single(LEFT, setup));
        assert!(<H::Binding as Binding>::Channels::try_send(&books.replace, COPY).is_ok());
        life.enter([1]).await;
        while books.reading.next(KEY).await != Event::Ran(1) {}
        books.holds(0).await;
        assert_eq!(books.told(), (Vec::new(), Vec::new()));
    }
}

/// A message whose time was over before a silo started again does not run, and
/// the silo tells of it.
pub async fn a_next_life_runs_no_expired_message<H: Harness>(binding: H::Binding) {
    for setup in SINGLE {
        let mut books = Books::open(binding.clone());
        let life = books.start::<H>(Terms::single(LEFT, setup));
        assert_eq!(life.send(KEY, Enter(1, How::Pause)).await, Ok(()));
        let _relief = books.reading.pausing().await;
        assert_eq!(life.send(KEY, Fleeting(2)).await, Ok(()));
        life.enter([3]).await;
        let wall = life.silo.binding.since_epoch();
        life.crash().await;

        let life = books.start::<H>(Terms {
            wall: wall.map(|wall| wall + FLEETING * 2),
            ..Terms::single(NEXT, setup)
        });
        drop(books.reading.pausing().await);
        books.holds(0).await;
        assert_eq!(life.numbers(KEY).await, Ok(Vec::from([1, 3])));
        assert_eq!(books.told().1, [(Loss::Lost, Some(2))]);
    }
}

/// A message whose time ends while its grain is busy with one before it does
/// not run, and the silo tells of it.
pub async fn a_message_that_expires_behind_another_does_not_run<H: Harness>(binding: H::Binding) {
    for setup in SINGLE {
        let mut books = Books::open(binding.clone());
        let life = books.start::<H>(Terms::single(LEFT, setup));
        assert_eq!(life.send(KEY, Enter(1, How::Pause)).await, Ok(()));
        let first = books.reading.pausing().await;
        assert_eq!(life.send(KEY, Enter(2, How::Pause)).await, Ok(()));
        assert_eq!(life.send(KEY, Fleeting(3)).await, Ok(()));
        life.enter([4]).await;
        drop(first);
        let second = books.reading.pausing().await;
        binding.sleep(FLEETING * 2).await;
        drop(second);
        books.holds(0).await;
        assert_eq!(life.numbers(KEY).await, Ok(Vec::from([1, 2, 4])));
        let (ran, lost) = books.told();
        assert_eq!((ran, lost.len()), (Vec::from([1, 2, 4]), 1), "{lost:?}");
    }
}

/// A message whose time ends while the attempt to run it waits for room in the
/// executor does not run, and the silo tells that it never did.
pub async fn a_message_that_expires_as_its_attempt_waits_does_not_run<H: Harness>(
    binding: H::Binding,
) {
    for setup in SINGLE {
        type Fibers<H> = <<H as Harness>::Binding as Binding>::Channels;
        let mut books = Books::open(binding.clone());
        let mut life = books.start::<H>(Terms::single(LEFT, setup));
        life.enter([1]).await;
        books.holds(0).await;

        assert!(Fibers::<H>::try_send(&life.silo.binding.open, ()).is_ok());
        assert_eq!(life.send(KEY, Fleeting(2)).await, Ok(()));
        let waiting = Fibers::<H>::recv(&mut life.waiting);
        let waited = in_time_for(&binding, "the attempt", waiting).await;
        assert_eq!(waited, Some(()), "no attempt waited for room");
        binding.sleep(FLEETING * 2).await;
        assert_eq!(Fibers::<H>::recv(&mut life.room).await, Some(()));

        books.holds(0).await;
        assert_eq!(life.numbers(KEY).await, Ok(Vec::from([1])));
        assert_eq!(
            books.told(),
            (Vec::from([1]), Vec::from([(Loss::Refused, Some(2))]))
        );
    }
}

/// A silo that cannot tell the time stores no message that has to run by a
/// certain one.
pub async fn a_silo_without_a_wall_clock_stores_nothing_that_expires<H: Harness>(
    binding: H::Binding,
) {
    for setup in SINGLE {
        let mut books = Books::open(binding.clone());
        let life = books.start::<H>(Terms {
            wall: None,
            ..Terms::single(LEFT, setup)
        });
        let refused = life.send(KEY, Fleeting(1)).await;
        assert_eq!(refused, Err(CallError::Refused(Refusal::Other)));
        life.enter([2]).await;
        books.holds(0).await;
        assert_eq!(books.told(), (Vec::from([2]), Vec::new()));
    }
}

/// The messages that wait for a grain on a silo that drains run once each, on
/// the silo that the grain moves to.
pub async fn messages_out_of_a_drained_mailbox_run_once<H: Harness>(binding: H::Binding) {
    let mut books = Books::open(binding);
    let life = books.start::<H>(Terms::joining(LEFT));
    let other = books.start::<H>(Terms {
        channels: 0,
        ..Terms::joining(RIGHT)
    });
    assert_eq!(other.numbers(KEY).await, Ok(Vec::new()));
    assert_eq!(life.send(KEY, Enter(1, How::Pause)).await, Ok(()));
    let relief = books.reading.pausing().await;
    life.enter(2..=5).await;
    let drain = other.running.drain(DrainConfig::default());
    let (drained, ()) = join(drain, async { drop(relief) }).await;
    assert_eq!(drained, Drained::default());
    books.holds(0).await;
    assert_eq!(books.told(), ((1..=5).collect(), Vec::new()));
    assert_eq!(life.numbers(KEY).await, Ok((1..=5).collect()));
}

/// The messages that wait for a grain on a silo that is fenced take effect once
/// each, on the silo that the grain moves to.
pub async fn messages_out_of_a_fenced_mailbox_take_effect_once<H: Harness>(binding: H::Binding) {
    let mut books = Books::open(binding.clone());
    let life = books.start::<H>(Terms::joining(LEFT).hasty());
    let other = books.start::<H>(Terms {
        channels: 0,
        ..Terms::joining(RIGHT)
    });
    assert_eq!(other.numbers(KEY).await, Ok(Vec::new()));
    assert_eq!(life.send(KEY, Enter(1, How::Pause)).await, Ok(()));
    let relief = books.reading.pausing().await;
    life.enter(2..=5).await;
    other.running.fencer().fence();
    drop(relief);
    let settling = async {
        while books.entries().await > 0 {
            let paused = &mut books.reading.paused;
            while <H::Binding as Binding>::Channels::try_recv(paused).is_some() {}
            binding.sleep(Duration::from_millis(5)).await;
        }
    };
    in_time_for(&binding, "the log", settling).await;
    assert_eq!(life.numbers(KEY).await, Ok((1..=5).collect()));
}

/// A line of messages that is full refuses the next one for want of room, and
/// holds up no other grain. A channel that is full as a whole refuses one for
/// another grain so too.
pub async fn a_full_line_refuses_the_next_message<H: Harness>(binding: H::Binding) {
    for setup in SINGLE {
        let mut books = Books::open(binding.clone());
        let mut terms = Terms::single(LEFT, setup);
        terms.replay.line = Capacity::ONE;
        let life = books.start::<H>(terms);
        assert_eq!(life.send(KEY, Enter(1, How::Pause)).await, Ok(()));
        let relief = books.reading.pausing().await;
        let refused = life.send(KEY, Enter(2, How::Save)).await;
        assert_eq!(refused, Err(CallError::Refused(Refusal::Full)));
        assert_eq!(life.send(OTHER, Enter(3, How::Save)).await, Ok(()));
        books.holds(1).await;
        drop(relief);
        let again = async {
            while life.send(KEY, Enter(4, How::Save)).await.is_err() {
                binding.sleep(Duration::from_millis(5)).await;
            }
        };
        in_time_for(&binding, "room in the line", again).await;
        books.holds(0).await;
        assert_eq!(books.told(), (Vec::from([1, 3, 4]), Vec::new()));

        let mut books = Books::open(binding.clone());
        let mut terms = Terms::single(LEFT, setup);
        terms.replay.room = Capacity::ONE;
        let life = books.start::<H>(terms);
        assert_eq!(life.send(KEY, Enter(1, How::Pause)).await, Ok(()));
        let relief = books.reading.pausing().await;
        let refused = life.send(OTHER, Enter(2, How::Save)).await;
        assert_eq!(refused, Err(CallError::Refused(Refusal::Full)));
        drop(relief);
        books.holds(0).await;
        assert_eq!(books.told(), (Vec::from([1]), Vec::new()));
    }
}

/// A drain in which nothing went wrong, with `kept` messages left in the log.
fn keeping(kept: usize) -> Drained {
    Drained {
        kept,
        ..Drained::default()
    }
}

/// A silo that drains has what it stored run on another one before it leaves.
/// Only then is its channel idle, which holds up no drain.
pub async fn a_drained_silo_has_its_messages_run_elsewhere<H: Harness>(binding: H::Binding) {
    let mut books = Books::open(binding);
    let life = books.start::<H>(Terms::joining(LEFT));
    let other = books.start::<H>(Terms {
        channels: 0,
        ..Terms::joining(RIGHT)
    });
    assert_eq!(life.send(KEY, Enter(1, How::Pause)).await, Ok(()));
    let relief = books.reading.pausing().await;
    life.enter(2..=4).await;
    let drain = life.running.drain(DrainConfig::default());
    let (drained, ()) = join(drain, async { drop(relief) }).await;
    assert_eq!(drained, keeping(0));
    assert_eq!(other.numbers(KEY).await, Ok((1..=4).collect()));

    let again = life.running.drain(DrainConfig::default()).await;
    assert_eq!(again, keeping(0));
}

/// A drain waits for a message that a grain on another silo is still busy with.
pub async fn a_drain_waits_for_messages_run_elsewhere<H: Harness>(binding: H::Binding) {
    let mut books = Books::open(binding.clone());
    let life = books.start::<H>(Terms::joining(LEFT));
    let other = books.start::<H>(Terms {
        channels: 0,
        ..Terms::joining(RIGHT)
    });
    assert_eq!(other.numbers(KEY).await, Ok(Vec::new()));
    assert_eq!(life.send(KEY, Enter(1, How::Pause)).await, Ok(()));
    let relief = books.reading.pausing().await;
    life.enter([2]).await;
    let drain = life.running.drain(DrainConfig::default());
    let releasing = async {
        binding.sleep(BRIEF).await;
        drop(relief);
    };
    let (drained, ()) = join(drain, releasing).await;
    assert_eq!(drained, keeping(0));
    assert_eq!(other.numbers(KEY).await, Ok(Vec::from([1, 2])));
}

/// What no other silo can run stays in the log when a silo drains, which tells
/// how much that is, and runs once a silo starts on that log again.
pub async fn a_drained_silo_keeps_what_no_other_can_run<H: Harness>(binding: H::Binding) {
    for setup in SINGLE {
        let mut books = Books::open(binding.clone());
        let life = books.start::<H>(Terms {
            patience: BRIEF,
            ..Terms::single(LEFT, setup)
        });
        assert_eq!(life.send(KEY, Enter(1, How::Pause)).await, Ok(()));
        let relief = books.reading.pausing().await;
        life.enter(2..=4).await;
        let drain = life.running.drain(DrainConfig::default());
        let (drained, ()) = join(drain, async { drop(relief) }).await;
        assert!(drained.is_clean(), "{drained:?}");
        assert!((3..=4).contains(&drained.kept), "{drained:?}");
        life.crash().await;
        assert_eq!(books.told().1, [], "its own drain holds nothing");

        let life = books.start::<H>(Terms::single(NEXT, setup));
        books.holds(0).await;
        assert_eq!(life.numbers(KEY).await, Ok((1..=4).collect()));
    }
}

/// A silo that stops while a turn outlasts its window gives up none of the
/// messages in its log: each that is not settled runs once a silo starts on
/// that log again, also the one whose turn was cut off.
pub async fn a_stopped_silo_leaves_its_messages_in_its_log<H: Harness>(binding: H::Binding) {
    let mut books = Books::open(binding);
    let life = books.start::<H>(Terms {
        patience: BRIEF,
        ..Terms::of(LEFT)
    });
    assert_eq!(life.send(KEY, Enter(1, How::Pause)).await, Ok(()));
    let _never_released = books.reading.pausing().await;
    life.enter(2..=4).await;
    let window = DrainConfig::builder().window(Some(BRIEF / 5)).build();
    let drained = life.running.stop(window).await;
    assert!(drained.cut_short, "{drained:?}");
    assert_eq!(books.told(), (Vec::from([1]), Vec::new()));
    assert_eq!(books.entries().await, 4);

    let life = books.start::<H>(Terms::of(NEXT));
    drop(books.reading.pausing().await);
    books.holds(0).await;
    assert_eq!(books.told(), ((1..=4).collect(), Vec::new()));
    assert_eq!(life.numbers(KEY).await, Ok((1..=4).collect()));
}

/// A message that is held leaves a drain the time to end cleanly within its
/// window, however many drains there are.
pub async fn a_held_message_cuts_no_drain_short<H: Harness>(binding: H::Binding) {
    for setup in SINGLE {
        let mut books = Books::open(binding.clone());
        let life = books.start::<H>(Terms {
            version: Version::Older,
            ..Terms::single(LEFT, setup)
        });
        assert_eq!(life.send(KEY, Glance(1)).await, Ok(()));
        life.enter([2]).await;
        assert_eq!(books.loss().await, (Loss::Held, Some(1)));
        let window = DrainConfig::builder().window(Some(PATIENCE / 5)).build();
        let drains = join(life.running.drain(window), life.running.drain(window));
        assert_eq!(drains.await, (keeping(2), keeping(2)));
    }
}

/// What a silo keeps for grains that no silo hosts any more is held once the
/// pauses are at their longest, which the silo hears of once for each grain. It
/// stays in the log, also through a drain, which it leaves clean, until a silo
/// that hosts the grains starts there.
pub async fn messages_for_grains_no_longer_hosted_are_held<H: Harness>(binding: H::Binding) {
    let mut books = Books::open(binding.clone());
    let hosts = books.start::<H>(Terms::single(LEFT, Setup::Alone));
    books.reading.order([Order::Wait]);
    hosts.enter([1, 2]).await;
    while books.reading.next(KEY).await != Event::Waiting {}
    assert_eq!(hosts.send(OTHER, Enter(3, How::Save)).await, Ok(()));
    hosts.crash().await;
    books.reading.order([Order::Refuse]);

    let terms = Terms {
        ledgers: Ledgers::Reached,
        ..Terms::single(NEXT, Setup::Alone)
    };
    let without = books.start::<H>(terms);
    // Either grain may be told of first.
    let mut told = [books.loss().await, books.loss().await];
    told.sort_unstable_by_key(|(_, position)| *position);
    assert_eq!(told, [(Loss::Held, Some(1)), (Loss::Held, Some(3))]);
    binding.sleep(terms.replay.retry_max * 3).await;
    assert_eq!(books.told().1, [], "each is told once that it is held");
    let window = DrainConfig::builder().window(Some(PATIENCE / 5)).build();
    assert_eq!(without.running.drain(window).await, keeping(3));
    without.crash().await;

    let again = books.start::<H>(Terms::single(LAST, Setup::Alone));
    books.holds(0).await;
    assert_eq!(again.numbers(KEY).await, Ok(Vec::from([1, 2])));
    assert_eq!(again.numbers(OTHER).await, Ok(Vec::from([3])));
    assert_eq!(books.told().1, []);
}

/// What a silo keeps for a grain that another one hosted is held once that one
/// left, and runs when a silo that hosts the grain joins.
pub async fn a_message_runs_once_a_silo_hosts_its_grain_again<H: Harness>(binding: H::Binding) {
    let mut books = Books::open(binding);
    let terms = Terms {
        ledgers: Ledgers::Reached,
        ..Terms::joining(LEFT).hasty()
    };
    let hosting = |me| Terms {
        channels: 0,
        ..Terms::joining(me)
    };
    let hosts = books.start::<H>(hosting(RIGHT));
    books.hosted().await;
    let life = books.start::<H>(terms);
    life.enter([1]).await;
    books.holds(0).await;
    let left = hosts.running.drain(DrainConfig::default()).await;
    assert_eq!(left, Drained::default());
    life.enter([2]).await;
    assert_eq!(books.loss().await, (Loss::Held, Some(2)));

    let joined = books.start::<H>(hosting(NEXT));
    books.holds(0).await;
    assert_eq!(joined.numbers(KEY).await, Ok(Vec::from([1, 2])));
    assert_eq!(books.told().1, [], "it is told once that it is held");
}

/// Nothing is told of a message whose grain no silo hosts for a while, when one
/// does before the pauses are at their longest.
pub async fn a_silo_that_hosts_a_grain_in_time_has_nothing_told<H: Harness>(binding: H::Binding) {
    let mut books = Books::open(binding.clone());
    let terms = Terms::joining(LEFT);
    let life = books.start::<H>(Terms {
        ledgers: Ledgers::Reached,
        replay: ReplayConfig {
            // Longer than the scenario may take, however slow the machine is.
            retry_max: PATIENCE * 100,
            ..terms.replay
        },
        ..terms
    });
    life.enter([1]).await;
    binding.sleep(terms.replay.retry_every * 3).await;
    assert_eq!(books.entries().await, 1);

    let hosts = books.start::<H>(Terms {
        channels: 0,
        ..Terms::joining(RIGHT)
    });
    books.holds(0).await;
    assert_eq!(hosts.numbers(KEY).await, Ok(Vec::from([1])));
    assert_eq!(books.told(), (Vec::from([1]), Vec::new()));
}

/// While the only silo that hosts a grain drains, an attempt for it does not
/// say that no silo hosts it: another one may be about to.
pub async fn attempts_during_a_drain_elsewhere_stay_open<H: Harness>(binding: H::Binding) {
    let mut books = Books::open(binding.clone());
    let hosts = books.start::<H>(Terms {
        channels: 0,
        ..Terms::joining(RIGHT)
    });
    let life = books.start::<H>(Terms {
        ledgers: Ledgers::Reached,
        ..Terms::joining(LEFT).hasty()
    });
    assert_eq!(life.send(KEY, Enter(1, How::Pause)).await, Ok(()));
    let relief = books.reading.pausing().await;
    let ask = async |key| {
        let ledger = GrainId::<LedgerApi>::new(key);
        let asked = life
            .client
            .attempt_local(&ledger, attempt([super::unknown(1)]));
        asked.await
    };
    let asking = async {
        let mut keys = OTHER + 1..;
        // Until the drain is known, the silo that hosts them answers.
        let known = async {
            while let Some(progress) = ask(keys.next().unwrap_or(OTHER)).await {
                let why = progress.held.map(|held| held.why);
                assert_ne!(why, Some(Unrunnable::Unhosted));
                binding.sleep(Duration::from_millis(5)).await;
            }
        };
        in_time_for(&binding, "the drain", known).await;
        binding.sleep(BRIEF).await;
        assert_eq!(ask(OTHER).await, None);
        drop(relief);
    };
    let (_drained, ()) = join(hosts.running.drain(DrainConfig::default()), asking).await;
}

/// An attempt for a grain that no silo hosts says so, whether or not the silo
/// knows the message, unless the time to live of its first entry is over.
pub async fn attempts_for_grains_no_longer_hosted_say_so<H: Harness>(binding: H::Binding) {
    for setup in SINGLE {
        let mut books = Books::open(binding.clone());
        let life = books.start::<H>(Terms {
            ledgers: Ledgers::Reached,
            ..Terms::single(LEFT, setup)
        });
        let unhosted = held(None, 1, Unrunnable::Unhosted);
        let cases = [
            (enter(1, How::Save), unhosted),
            (super::unknown(1), unhosted),
            (expired(1), Progress::default()),
        ];
        for (entry, progress) in cases {
            let ledger = GrainId::<LedgerApi>::new(KEY);
            let attempting = life.client.attempt_local(&ledger, attempt([entry]));
            assert_eq!(attempting.await, Some(progress), "{setup:?}");
        }
    }
}

/// A drain ends although the log does not answer any more, and counts the
/// message that may or may not be stored.
pub async fn a_silent_log_holds_up_no_drain<H: Harness>(binding: H::Binding) {
    for setup in SINGLE {
        let mut books = Books::open(binding.clone());
        let life = books.start::<H>(Terms {
            patience: BRIEF,
            ..Terms::single(LEFT, setup)
        });
        books.store([Storing::Hang]);
        let sent = life.send(KEY, Enter(1, How::Save)).await;
        assert_eq!(sent, Err(CallError::from(Loss::Lost)));
        for _ in 0..2 {
            let drained = life.running.drain(DrainConfig::default());
            let drained = in_time_for(&books.reading.binding, "the drain", drained);
            assert_eq!(drained.await, keeping(1));
        }
    }
}

/// A drain is cut short while the log did not say yet what it holds, as nobody
/// knows then whether messages are left.
pub async fn a_drain_does_not_vouch_for_an_unread_log<H: Harness>(binding: H::Binding) {
    for setup in SINGLE {
        let mut books = Books::open(binding.clone());
        let brief = |me| Terms {
            patience: BRIEF,
            ..Terms::single(me, setup)
        };
        let life = books.start::<H>(brief(LEFT));
        assert_eq!(life.send(KEY, Enter(1, How::Pause)).await, Ok(()));
        let _relief = books.reading.pausing().await;
        life.crash().await;

        assert!(<H::Binding as Binding>::Channels::try_send(&books.hush, ()).is_ok());
        let life = books.start::<H>(brief(NEXT));
        for _ in 0..2 {
            let drained = life.running.drain(DrainConfig::default());
            let drained = in_time_for(&books.reading.binding, "the drain", drained);
            let unknown = Drained {
                cut_short: true,
                ..Drained::default()
            };
            assert_eq!(drained.await, unknown);
        }
    }
}

/// A silo whose channel could not keep its promise does not start, and says
/// why. One set up as it should be then does, over the same log.
pub async fn channels_that_cannot_work_start_no_silo<H: Harness>(binding: H::Binding) {
    let mut books = Books::open(binding);
    let mut refusal = |terms| books.try_start::<H>(terms).err();
    let unsettled = refusal(Terms {
        slates: true,
        ..Terms::of(LEFT)
    });
    let interface = "kit.replay.slate";
    assert_eq!(unsettled, Some(NotStarted::Unsettled { interface }));
    let codeless = refusal(Terms::single(LEFT, Setup::Codeless));
    assert_eq!(codeless, Some(NotStarted::NoCodec));
    for setup in SINGLE {
        let twice = refusal(Terms {
            channels: 2,
            ..Terms::single(LEFT, setup)
        });
        assert_eq!(twice, Some(NotStarted::SecondChannel));
        let unspawned = refusal(Terms {
            spawns: false,
            ..Terms::single(LEFT, setup)
        });
        assert_eq!(unspawned, Some(NotStarted::NoSpawner));
    }

    for (setup, n) in SINGLE.into_iter().zip(1..) {
        let life = books.start::<H>(Terms::single(LEFT, setup));
        life.enter([n]).await;
        books.holds(0).await;
        assert_eq!(life.numbers(KEY).await, Ok((1..=n).collect()));
        life.crash().await;
    }
}

/// A silo without a codec starts as long as it has no persistent channel.
pub async fn a_silo_without_a_channel_needs_no_codec<H: Harness>(binding: H::Binding) {
    let mut books = Books::open(binding);
    let life = books.start::<H>(Terms {
        channels: 0,
        ..Terms::single(LEFT, Setup::Codeless)
    });
    assert_eq!(life.numbers(KEY).await, Ok(Vec::new()));
}

/// A message for a grain that its silo neither hosts nor reaches is refused,
/// as it would be without a channel, and not kept for ever.
pub async fn a_message_nothing_here_can_run_is_not_stored<H: Harness>(binding: H::Binding) {
    let mut books = Books::open(binding);
    for (setup, me) in SINGLE.into_iter().zip([LEFT, NEXT]) {
        let life = books.start::<H>(Terms::single(me, setup));
        let slate = GrainId::<SlateApi>::new(KEY);
        let sent = life.client.post_local(&slate, Enter(1, How::Save)).await;
        let refused = sent.map_err(|undelivered| undelivered.error());
        assert_eq!(refused, Err(CallError::Refused(Refusal::Other)));
        assert_eq!(books.entries().await, 0);
    }
}
