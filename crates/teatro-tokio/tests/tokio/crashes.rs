//! A grain that panics ends its process, on the multi-threaded binding: each
//! case runs in a child process, which tells its test what it saw. What is no
//! panic of a grain leaves the process alone.

#![expect(
    clippy::unwrap_used,
    clippy::panic,
    reason = "the grains panic on purpose, and test fixtures fail loudly"
)]

use core::any::Any;
use core::future::Future;
use core::future::pending;
use core::future::ready;
use core::hash::Hasher;
use core::num::NonZeroUsize;
use core::time::Duration;
use std::panic::catch_unwind;

use duplicate::duplicate;
use teatro::Accepts;
use teatro::Anywhere;
use teatro::CallError;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Handle;
use teatro::LocalHandle as _;
use teatro::Message;
use teatro::NoReply;
use teatro::Pinned;
use teatro::Query;
use teatro::Refusal;
use teatro::Stateless;
use teatro::Virtual;
use teatro::Worker;
use teatro::runtime::Fingerprint;
use teatro::system::Clear;
use teatro::system::Conflict;
use teatro::system::ETag;
use teatro::system::Frame;
use teatro::system::Header;
use teatro::system::Kind;
use teatro::system::Load;
use teatro::system::Save;
use teatro::system::Saved;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro::system::Undeliverable;
use teatro_conformance::KitClaims;
use teatro_conformance::KitClaimsApi;
use teatro_conformance::KitDirectory;
use teatro_conformance::KitLink;
use teatro_conformance::KitPeer;
use teatro_fixtures::part;
use teatro_fixtures::rerun;
use teatro_fixtures::tell;
use teatro_postcard::Postcard;
use teatro_silo::Awaits;
use teatro_silo::Binding;
use teatro_silo::Boot;
use teatro_silo::Client;
use teatro_silo::ClockApi;
use teatro_silo::ClockConfig;
use teatro_silo::Cluster;
use teatro_silo::ClusterConfig;
use teatro_silo::DrainConfig;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Joining;
use teatro_silo::Network;
use teatro_silo::PoolConfig;
use teatro_silo::Route;
use teatro_silo::Running;
use teatro_silo::SendTask;
use teatro_silo::Sends;
use teatro_silo::Shared;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::Spawn;
use teatro_silo::Standalone;
use teatro_silo::Told;
use teatro_silo::Wake;
use teatro_silo::WakeAt;
use teatro_silo::shared;
use teatro_tokio::MemoryStore;
use teatro_tokio::Tokio;
use teatro_tokio::TokioChannels;
use tokio::runtime::Builder;
use tokio::runtime::Runtime;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::task::AbortHandle;

/// What the grains here panic with.
const PANIC: &str = "a grain panicked on purpose";

/// What a child tells that goes on after the panic.
const WENT_ON: &str = "went on";

/// The key of every grain here.
const KEY: u32 = 1;

/// How long a child process may take, on a busy machine.
const WITHIN: Duration = Duration::from_secs(60);

/// Count one, and answer how many.
#[derive(Debug, Message)]
#[message(name = "test.crashes.count", reply = u32)]
struct Count;

/// Count one, and panic, in a write turn.
#[derive(Debug, Message)]
#[message(name = "test.crashes.write", reply = u32)]
struct Write;

/// Panic in a read turn.
#[derive(Debug, Message)]
#[message(name = "test.crashes.read", reply = u32)]
struct Read;

/// Count one, and answer how many, after a panic the turn catches itself.
#[derive(Debug, Message)]
#[message(name = "test.crashes.catch", reply = u32)]
struct Catch;

/// Say that the turn began, and never end it. The turn drops what it is
/// given only as it is dropped itself.
#[derive(Debug, Message)]
#[message(name = "test.crashes.hang", reply = u32)]
struct Hang {
    began: oneshot::Sender<()>,
    dropped: oneshot::Sender<()>,
}

duplicate! {
    [
        grain      api           named                    kind;
        [ Kept ]   [ KeptApi ]   [ "test.crashes.kept" ]   [ Virtual ];
        [ Plug ]   [ PlugApi ]   [ "test.crashes.plug" ]   [ Pinned ];
        [ Member ] [ MemberApi ] [ "test.crashes.member" ] [ Pinned ];
    ]
    #[teatro::interface(name = named, version = 1, key = u32, placement = Anywhere)]
    trait api {
        #[accepts]
        fn count(_: Count);
        #[accepts]
        fn write(_: Write);
        #[accepts]
        #[query]
        fn read(_: Read);
        #[accepts]
        fn catch(_: Catch);
        #[accepts]
        fn hang(_: Hang);
    }

    /// Holds how much it counted.
    #[derive(Debug, Default, Clone, Dispatch)]
    struct grain(u32);

    impl Grain for grain {
        type Interface = api;
        type Error = NoReply;
    }

    impl kind for grain {}

    impl<C> Handle<Count, C> for grain {
        fn handle(
            &mut self,
            _: Count,
            _: &mut C,
        ) -> impl Future<Output = Result<u32, NoReply>> + Send {
            self.0 += 1;
            ready(Ok(self.0))
        }
    }

    impl<C: Send> Handle<Write, C> for grain {
        async fn handle(&mut self, _: Write, _: &mut C) -> Result<u32, NoReply> {
            self.0 += 1;
            tokio::task::yield_now().await;
            panic!("{PANIC}");
        }
    }

    impl<C: Send> Query<Read, C> for grain {
        async fn query(&self, _: Read, _: &mut C) -> Result<u32, NoReply> {
            panic!("{PANIC}");
        }
    }

    impl<C> Handle<Catch, C> for grain {
        fn handle(
            &mut self,
            _: Catch,
            _: &mut C,
        ) -> impl Future<Output = Result<u32, NoReply>> + Send {
            let caught = catch_unwind(|| panic!("{PANIC}"));
            assert!(caught.is_err());
            self.0 += 1;
            ready(Ok(self.0))
        }
    }

    impl<C: Send> Handle<Hang, C> for grain {
        async fn handle(&mut self, hang: Hang, _: &mut C) -> Result<u32, NoReply> {
            let Hang { began, dropped } = hang;
            let _held_until_the_turn_is_dropped = dropped;
            let _test_gone = began.send(());
            pending().await
        }
    }
}

#[teatro::interface(name = "test.crashes.spark", version = 1, key = u32, placement = Worker)]
trait SparkApi {
    #[accepts]
    #[query]
    fn read(_: Read);
}

#[derive(Debug, Default, Dispatch)]
struct Spark;

impl Grain for Spark {
    type Interface = SparkApi;
    type Error = NoReply;
}

impl Stateless for Spark {}

impl<C: Send> Query<Read, C> for Spark {
    async fn query(&self, _: Read, _: &mut C) -> Result<u32, NoReply> {
        panic!("{PANIC}");
    }
}

/// Waits in a mailbox, and tells when a panic drops it, as what would answer
/// its caller is dropped then.
#[derive(Debug, Message)]
#[message(name = "test.crashes.behind", reply = u32)]
struct Behind(Witness);

/// See [`Behind`].
#[derive(Debug, Clone)]
struct Witness;

impl Drop for Witness {
    fn drop(&mut self) {
        if std::thread::panicking() {
            tell(format_args!("dropped a waiting message while unwinding"));
        }
    }
}

duplicate! {
    [
        grain          api              named                          kind          placed;
        [ Dud ]        [ DudApi ]       [ "test.crashes.dud" ]         [ Virtual ]   [ Anywhere ];
        [ DudSpark ]   [ DudSparkApi ]  [ "test.crashes.dud_spark" ]   [ Stateless ] [ Worker ];
        [ DudMember ]  [ DudMemberApi ] [ "test.crashes.dud_member" ]  [ Pinned ]    [ Anywhere ];
    ]
    #[teatro::interface(name = named, version = 1, key = u32, placement = placed)]
    trait api {
        #[accepts]
        #[query]
        fn read(_: Read);
        #[accepts]
        #[query]
        fn behind(_: Behind);
    }

    /// Panics before any turn, as it is made.
    #[derive(Debug, Clone, Dispatch)]
    struct grain;

    impl Default for grain {
        fn default() -> Self {
            panic!("{PANIC}");
        }
    }

    impl Grain for grain {
        type Interface = api;
        type Error = NoReply;
    }

    impl kind for grain {}

    impl<C> Query<Read, C> for grain {
        fn query(&self, _: Read, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> + Send {
            ready(Ok(0))
        }
    }

    impl<C> Query<Behind, C> for grain {
        fn query(&self, _: Behind, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> + Send {
            ready(Ok(0))
        }
    }
}

/// Tells when a panic got past the turn: the grain is held outside of it, as
/// what answers the caller is.
impl Drop for Plug {
    fn drop(&mut self) {
        if std::thread::panicking() {
            tell(format_args!("unwound past the turn"));
        }
    }
}

/// A [`MemoryStore`] that tells what it is asked to save.
#[derive(Dispatch)]
struct Ledger(MemoryStore<Kept>);

impl Grain for Ledger {
    type Interface = StoreApi<Kept>;
    type Error = NoReply;
}

impl Pinned for Ledger {}

impl<C> Handle<Load<Kept>, C> for Ledger
where
    C: teatro::Activation<Interface = StoreApi<Kept>> + Send,
{
    async fn handle(
        &mut self,
        load: Load<Kept>,
        cx: &mut C,
    ) -> Result<Option<(Kept, ETag)>, NoReply> {
        self.0.handle(load, cx).await.map_err(|_| NoReply)
    }
}

impl<C> Handle<Save<Kept>, C> for Ledger
where
    C: teatro::Activation<Interface = StoreApi<Kept>> + Send,
{
    async fn handle(&mut self, save: Save<Kept>, cx: &mut C) -> Result<Saved<Kept>, NoReply> {
        tell(format_args!("saved {}", save.grain.0));
        self.0.handle(save, cx).await.map_err(|_| NoReply)
    }
}

impl<C> Handle<Clear<Kept>, C> for Ledger
where
    C: teatro::Activation<Interface = StoreApi<Kept>> + Send,
{
    async fn handle(
        &mut self,
        clear: Clear<Kept>,
        cx: &mut C,
    ) -> Result<Result<(), Conflict>, NoReply> {
        self.0.handle(clear, cx).await.map_err(|_| NoReply)
    }
}

/// [`Tokio`], telling `tasks` how to drop each activation it runs, if anybody
/// asked.
struct Dropping {
    tokio: Tokio,
    tasks: Option<mpsc::UnboundedSender<AbortHandle>>,
}

impl Binding for Dropping {
    type Channels = TokioChannels;
    type Sleep = <Tokio as Binding>::Sleep;

    fn now(&self) -> Duration {
        self.tokio.now()
    }

    fn since_epoch(&self) -> Option<Duration> {
        self.tokio.since_epoch()
    }

    fn sleep(&self, duration: Duration) -> Self::Sleep {
        self.tokio.sleep(duration)
    }

    /// The tasks it tells the test of are the test's to drop.
    fn end(&self) -> impl Future<Output = ()> {
        self.tokio.end()
    }
}

impl Spawn for Dropping {
    fn spawn(&self, task: SendTask) -> Result<(), SendTask> {
        let Some(tasks) = &self.tasks else {
            return Spawn::spawn(&self.tokio, task);
        };
        let _test_gone = tasks.send(self.tokio.spawn(task).abort_handle());
        Ok(())
    }

    fn offer(&self, task: SendTask) -> impl Future<Output = Result<(), SendTask>> + Send {
        ready(Spawn::spawn(self, task))
    }
}

struct Node {
    binding: Dropping,
    config: SiloConfig,
    spawner: Host<SpawnApi<SendTask>, Self>,
    kept: Host<KeptApi, Self>,
    ledger: Host<StoreApi<Kept>, Self>,
    plugs: Host<PlugApi, Self>,
    pool: Host<MemberApi, Self>,
    sparks: Host<SparkApi, Self>,
    duds: Host<DudApi, Self>,
    dud_store: Host<StoreApi<Dud>, Self>,
    dud_sparks: Host<DudSparkApi, Self>,
    dud_pool: Host<DudMemberApi, Self>,
    clock: Host<ClockApi<Shared>, Self>,
}

impl Silo for Node {
    type Binding = Dropping;
    type Flavor = Shared;
    type Cluster = Standalone;

    fn binding(&self) -> &Dropping {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }
}

teatro_silo::routes!(Node {
    SpawnApi<SendTask> => spawner,
    KeptApi => kept,
    StoreApi<Kept> => ledger,
    PlugApi => plugs,
    MemberApi => pool,
    SparkApi => sparks,
    DudApi => duds,
    StoreApi<Dud> => dud_store,
    DudSparkApi => dud_sparks,
    DudMemberApi => dud_pool,
    ClockApi<Shared> => clock,
});
teatro_silo::tasks!(Node {
    virtual Kept,
    pinned Ledger,
    pinned Plug,
    pool Member,
    stateless Spark,
    virtual Dud,
    stateless DudSpark,
    pool DudMember,
});

/// Start a silo on the runtime of the current context.
fn node(tasks: Option<mpsc::UnboundedSender<AbortHandle>>) -> Client<Node> {
    Client::new(started(tasks).0)
}

/// [`node`], with what drains it.
fn started(tasks: Option<mpsc::UnboundedSender<AbortHandle>>) -> (&'static Node, Running<Node>) {
    let mut boot = Boot::new();
    let config = HostConfig::default;
    let members = || PoolConfig::builder().members(NonZeroUsize::MIN).build();
    let silo: &'static Node = Box::leak(Box::new(Node {
        binding: Dropping {
            tokio: Tokio::current().unwrap(),
            tasks,
        },
        config: SiloConfig::default(),
        spawner: shared::spawner(&mut boot, config()),
        kept: shared::host_virtual::<Kept, _>(&mut boot, config()),
        ledger: shared::pin_all(&mut boot, config(), Ledger(MemoryStore::default())),
        plugs: shared::pin(&mut boot, config(), [(KEY, Plug::default())]),
        pool: shared::pool::<Member, _>(&mut boot, members(), [KEY]),
        sparks: shared::host_stateless::<Spark, _>(&mut boot, config()),
        duds: shared::host_virtual::<Dud, _>(&mut boot, config()),
        dud_store: shared::pin_all(&mut boot, config(), MemoryStore::<Dud>::default()),
        dud_sparks: shared::host_stateless::<DudSpark, _>(&mut boot, config()),
        dud_pool: shared::pool::<DudMember, _>(&mut boot, members(), [KEY]),
        clock: shared::clock(&mut boot, ClockConfig::default()),
    }));
    (silo, boot.start(silo).unwrap())
}

async fn ask<I, M>(client: Client<Node>, msg: M) -> Result<M::Reply, CallError>
where
    Node: Route<I>,
    I: Accepts<M> + GrainInterface<Key = u32>,
    I::Placement: Sends<Node, I, M> + Awaits<Node, I, M>,
    M: Message<Reply: Send>,
{
    match client.request_local(&GrainId::<I>::new(KEY), msg).await {
        Ok(awaiting) => awaiting.reply().await,
        Err(_undelivered) => Err(CallError::Refused(Refusal::Other)),
    }
}

/// What the network of a [`Hooked`] silo carries.
enum HookedCluster {}

impl Cluster for HookedCluster {
    type Codec = Postcard;
    type Buffer = Vec<u8>;
    type Peer = KitPeer;
}

/// A silo of a cluster, whose undelivered hook panics.
struct Hooked {
    binding: Tokio,
    config: SiloConfig,
    spawner: Host<SpawnApi<SendTask>, Self>,
    claims: Host<KitClaimsApi, Self>,
    network: Network<Self>,
}

impl Silo for Hooked {
    type Binding = Tokio;
    type Flavor = Shared;
    type Cluster = HookedCluster;

    fn binding(&self) -> &Tokio {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }

    fn network(&self) -> Option<&Network<Self>> {
        Some(&self.network)
    }

    fn undelivered(&'static self, _: &Undeliverable<KitPeer>) {
        panic!("{PANIC}");
    }
}

teatro_silo::routes!(Hooked {
    SpawnApi<SendTask> => spawner,
    KitClaimsApi => claims,
});
teatro_silo::tasks!(Hooked {
    pinned KitClaims,
    pinned KitLink<Tokio>,
    pinned KitDirectory,
});

/// Start a silo of a cluster whose undelivered hook panics.
fn hooked() -> Client<Hooked> {
    const ME: KitPeer = 1;
    let mut boot = Boot::new();
    let config = HostConfig::default;
    let claims = shared::pin_all(&mut boot, config(), KitClaims::default());
    let joining = Joining {
        me: ME,
        codec: Postcard,
        seed: teatro_tokio::seed().unwrap(),
        config: ClusterConfig::default(),
        links: shared::pin_all(&mut boot, config(), KitLink::<Tokio>::new(ME, Vec::new())),
        directory: shared::pin_all(&mut boot, config(), KitDirectory::new(ME)),
    };
    let network = shared::network(&mut boot, joining);
    let silo: &'static Hooked = Box::leak(Box::new(Hooked {
        binding: Tokio::current().unwrap(),
        config: SiloConfig::default(),
        spawner: shared::spawner(&mut boot, config()),
        claims,
        network,
    }));
    assert!(boot.start(silo).is_ok(), "the binding refused a grain");
    Client::new(silo)
}

/// The header of a message to a grain that no silo here hosts.
fn unhosted() -> Header {
    Header {
        interface: Fingerprint::interface::<PlugApi>(),
        version: 1,
        message: Fingerprint::message::<Count>(),
        kind: Kind::Send,
        ttl: None,
        waits: None,
        leave: None,
        hops: 0,
        trace: None,
    }
}

/// Hand the silo a call to a grain that no silo here hosts, which its ingress
/// refuses, calling the hook once the caller yields.
fn lose() {
    let frame = Frame {
        header: Header {
            kind: Kind::Call(1),
            ..unhosted()
        },
        key: Vec::new(),
        payload: Vec::new(),
        continuation: None,
        peer: None,
        id: None,
    };
    tokio::spawn(hooked().receive(2, frame));
}

/// Hand the silo a message it cannot send on, so that the task relaying it
/// calls the hook.
async fn relay() {
    let frame = Frame {
        header: unhosted(),
        key: Vec::new(),
        payload: Vec::new(),
        continuation: None,
        peer: None,
        id: None,
    };
    let _the_hook_panics_first = hooked().receive(2, frame).await;
}

/// A wake-up whose task panics, as one does whose grain's key cannot be hashed
/// or encoded on the way to that grain.
struct Bomb;

impl Wake<Shared> for Bomb {
    fn due(&self, _: Duration) -> SendTask {
        Box::pin(async { panic!("{PANIC}") })
    }

    fn tell(&self) -> core::pin::Pin<Box<dyn Future<Output = Told> + Send>> {
        Box::pin(async { panic!("{PANIC}") })
    }

    fn another(&self) -> Box<dyn Wake<Shared> + Send + Sync> {
        Box::new(Self)
    }

    fn hash_into(&self, state: &mut dyn Hasher) {
        state.write_u8(0);
    }

    fn same(&self, other: &dyn Any) -> bool {
        other.is::<Self>()
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Ask the clock of a silo to wake a [`Bomb`] at once.
async fn wake() {
    let wake = WakeAt::<Shared> {
        at: Some(Duration::ZERO),
        wake: Box::new(Bomb),
    };
    let client = node(None);
    let asked = client
        .request_local(&GrainId::<ClockApi<Shared>>::new(()), wake)
        .await;
    assert!(asked.is_ok(), "the clock took no message");
}

/// Drain a silo whose clock keeps a [`Bomb`], which a task of the drain
/// tells.
async fn drain() {
    let wake = WakeAt::<Shared> {
        at: Some(Duration::from_secs(3600)),
        wake: Box::new(Bomb),
    };
    let (silo, running) = started(None);
    let asked = Client::new(silo)
        .request_local(&GrainId::<ClockApi<Shared>>::new(()), wake)
        .await;
    let Ok(kept) = asked else {
        panic!("the clock took no message")
    };
    assert_eq!(kept.reply().await, Ok(Ok(())));
    let report = running.drain(DrainConfig::default()).await;
    tell(format_args!("drained, clean: {}", report.is_clean()));
}

/// Every way here to make a grain panic, by the name the child is given.
const PARTS: [&str; 12] = [
    "virtual write",
    "pinned write",
    "pinned read",
    "pool member",
    "stateless",
    "virtual default",
    "stateless default",
    "pool member default",
    "undelivered hook",
    "undelivered hook in a task",
    "clock sleeper",
    "clock drain",
];

/// Have the grain of `part` panic, in the child process.
async fn play(part: &str) {
    let answer = match part {
        "virtual write" => {
            let client = node(None);
            let counted = ask::<KeptApi, _>(client, Count).await;
            tell(format_args!("counted {counted:?}"));
            ask::<KeptApi, _>(client, Write).await
        }
        "pinned write" => ask::<PlugApi, _>(node(None), Write).await,
        "pinned read" => ask::<PlugApi, _>(node(None), Read).await,
        "pool member" => ask::<MemberApi, _>(node(None), Write).await,
        "stateless" => ask::<SparkApi, _>(node(None), Read).await,
        "virtual default" => ask::<DudApi, _>(node(None), Read).await,
        "stateless default" => ask::<DudSparkApi, _>(node(None), Read).await,
        "pool member default" => {
            let client = node(None);
            let id = GrainId::<DudMemberApi>::new(KEY);
            let first = client.request_local(&id, Read).await;
            let behind = client.request_local(&id, Behind(Witness)).await;
            assert!(first.is_ok() && behind.is_ok(), "the pool took no message");
            behind.unwrap().reply().await
        }
        "undelivered hook" => {
            lose();
            Ok(0)
        }
        "undelivered hook in a task" => {
            relay().await;
            Ok(0)
        }
        "clock sleeper" => {
            wake().await;
            Ok(0)
        }
        "clock drain" => {
            drain().await;
            Ok(0)
        }
        unknown => panic!("no part {unknown}"),
    };
    if !part.starts_with("clock ") {
        tell(format_args!("answered {answer:?}"));
    }
    // The clock is paused: by its end, whatever could run has run.
    tokio::time::sleep(Duration::from_secs(1)).await;
    tell(format_args!("{WENT_ON}"));
}

/// Wherever a grain panics, in a turn or outside of one, its process ends
/// there, after telling of the panic and of what panicked. A turn that panics
/// is neither saved nor answered.
#[test]
fn a_grain_that_panics_ends_the_process() {
    if let Some(part) = part() {
        return Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .unwrap()
            .block_on(play(&part));
    }
    let path = concat!(module_path!(), "::a_grain_that_panics_ends_the_process");
    let ended = PARTS.map(|part| (part, rerun(path, part, WITHIN)));
    let mut wrong = Vec::new();
    for (part, ended) in &ended {
        let told: &[&str] = match *part {
            "virtual write" => &["saved 1", "counted Ok(1)"],
            "undelivered hook" => &["answered Ok(0)"],
            _ => &[],
        };
        let named = match *part {
            "virtual write" => "test.crashes.kept",
            "pinned write" | "pinned read" => "test.crashes.plug",
            "pool member" => "test.crashes.member",
            "stateless" => "test.crashes.spark",
            "virtual default" => "test.crashes.dud",
            "stateless default" => "test.crashes.dud_spark",
            "pool member default" => "test.crashes.dud_member",
            "undelivered hook" | "undelivered hook in a task" => "an undelivered hook",
            "clock sleeper" => "the sleeper of the clock",
            _ => "a wake-up of the clock",
        };
        let last = format!("a panic in {named} ends the process");
        let ended_so = ended.aborted() && ended.stderr.contains(PANIC);
        if !ended_so || !ended.stderr.contains(&last) || ended.told() != told {
            wrong.push((part, ended.status, ended.told(), ended.stderr.clone()));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// Begin a turn that never ends in a virtual grain, a pinned one and a member
/// of a pool, and hand back what hears that each was dropped.
async fn hanging(client: Client<Node>) -> [oneshot::Receiver<()>; 3] {
    async fn hang<I>(client: Client<Node>) -> oneshot::Receiver<()>
    where
        Node: Route<I>,
        I: Accepts<Hang> + GrainInterface<Key = u32>,
        I::Placement: Sends<Node, I, Hang> + Awaits<Node, I, Hang>,
    {
        let ((began, begins), (dropped, drops)) = (oneshot::channel(), oneshot::channel());
        let hung = client
            .request_local(&GrainId::<I>::new(KEY), Hang { began, dropped })
            .await;
        assert!(hung.is_ok(), "a grain took no message");
        begins.await.unwrap();
        drops
    }
    [
        hang::<KeptApi>(client).await,
        hang::<PlugApi>(client).await,
        hang::<MemberApi>(client).await,
    ]
}

fn runtime() -> Runtime {
    Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

/// An activation dropped halfway through a turn did not panic.
#[test]
fn dropped_activations_leave_the_process_alone() {
    let (tasks, mut running) = mpsc::unbounded_channel();
    runtime().block_on(async {
        let turns = hanging(node(Some(tasks))).await;
        while let Ok(task) = running.try_recv() {
            task.abort();
        }
        for dropped in turns {
            assert!(dropped.await.is_err(), "a turn ended");
        }
    });
}

/// A runtime that shuts down drops the turns it runs, which is no panic.
#[test]
fn a_runtime_shut_down_leaves_the_process_alone() {
    let runtime = runtime();
    let turns = runtime.block_on(async { hanging(node(None)).await });
    drop(runtime);
    for dropped in turns {
        assert!(dropped.blocking_recv().is_err(), "a turn ended");
    }
}

/// A panic that the grain catches itself never leaves its turn.
#[test]
fn a_panic_the_grain_catches_leaves_the_process_alone() {
    runtime().block_on(async {
        let client = node(None);
        assert_eq!(ask::<KeptApi, _>(client, Catch).await, Ok(1));
        assert_eq!(ask::<KeptApi, _>(client, Count).await, Ok(2));
        assert_eq!(ask::<PlugApi, _>(client, Catch).await, Ok(1));
        assert_eq!(ask::<PlugApi, _>(client, Count).await, Ok(2));
    });
}
