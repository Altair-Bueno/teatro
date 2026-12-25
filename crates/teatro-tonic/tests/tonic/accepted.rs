//! A silo's server answers a frame only once its silo took it, so that no
//! one-way message is lost unseen between the two: both for silos hosting
//! grains on any thread, and for those keeping them on one.

#![expect(clippy::unwrap_used, reason = "test fixtures fail loudly")]

use core::future::ready;
use core::net::SocketAddr;
use core::time::Duration;

use bytes::Bytes;
use teatro::GrainId;
use teatro::Handle;
use teatro::NoReply;
use teatro::runtime::Fingerprint;
use teatro::system::Advertise;
use teatro::system::Eligible;
use teatro::system::Frame;
use teatro::system::Header;
use teatro::system::Hosting;
use teatro::system::Kind;
use teatro::system::Loss;
use teatro::system::Sharing;
use teatro::system::SpawnApi;
use teatro::system::Undeliverable;
use teatro_postcard::Postcard;
use teatro_silo::Boot;
use teatro_silo::Capacity;
use teatro_silo::ClusterConfig;
use teatro_silo::Cx;
use teatro_silo::Declined;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Joining;
use teatro_silo::LocalTask;
use teatro_silo::Network;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::SiloHandle;
use teatro_silo::local;
use teatro_tokio::TokioLocal;
use teatro_tonic::Listener;
use teatro_tonic::Peer;
use teatro_tonic::TonicConfig;
use teatro_tonic::TonicLink;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::task::JoinSet;
use tokio::time::timeout;

use super::cluster::RegistryApi;
use super::gated::Fleeting;
use super::gated::Grpc;
use super::gated::Hosting::Kept as InKept;
use super::gated::Kept;
use super::gated::KeptApi;
use super::gated::Losses;
use super::gated::PATIENCE;
use super::gated::Pass;
use super::gated::Plan;
use super::gated::Server;
use super::gated::Site;
use super::gated::Swell;
use super::gated::Turn;
use super::gated::Turns;
use super::gated::gate;
use super::gated::localhost;
use super::local::Always;

/// The key of the grain each receiving silo pins.
const KEY: u32 = 1;

/// A key no silo pins.
const NOBODYS: u32 = 9;

/// How long a receiving silo lets a frame wait for room.
pub(super) const ROOM: Duration = Duration::from_secs(1);

/// A silo keeping its grains on one thread, pinning [`KEY`] with room for
/// one queued message.
struct LocalNode {
    binding: TokioLocal,
    config: SiloConfig,
    spawner: Host<SpawnApi<LocalTask>, Self>,
    kept: Host<KeptApi, Self>,
    turns: mpsc::UnboundedSender<Turn>,
    lost: mpsc::Sender<Undeliverable<Peer>>,
    network: Network<Self>,
}

impl Silo for LocalNode {
    type Binding = TokioLocal;
    type Flavor = teatro_silo::binding::Local;
    type Cluster = Grpc;

    fn binding(&self) -> &TokioLocal {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }

    fn network(&self) -> Option<&Network<Self>> {
        Some(&self.network)
    }

    fn undelivered(silo: &SiloHandle<Self>, undeliverable: &Undeliverable<Peer>) {
        silo.lost.try_send(undeliverable.clone()).unwrap();
    }
}

teatro_silo::routes!(LocalNode {
    SpawnApi<LocalTask> => spawner,
    KeptApi => kept,
});

impl Handle<Pass, Cx<LocalNode, KeptApi>> for Kept {
    async fn handle(
        &mut self,
        Pass(id): Pass,
        cx: &mut Cx<LocalNode, KeptApi>,
    ) -> Result<u32, NoReply> {
        gate(&cx.silo().turns, cx.silo().network.me().clone(), id).await
    }
}

impl Handle<Fleeting, Cx<LocalNode, KeptApi>> for Kept {
    async fn handle(
        &mut self,
        Fleeting(id): Fleeting,
        cx: &mut Cx<LocalNode, KeptApi>,
    ) -> Result<u32, NoReply> {
        gate(&cx.silo().turns, cx.silo().network.me().clone(), id).await
    }
}

impl Handle<Swell, Cx<LocalNode, KeptApi>> for Kept {
    fn handle(
        &mut self,
        Swell(length): Swell,
        _: &mut Cx<LocalNode, KeptApi>,
    ) -> impl Future<Output = Result<Vec<u8>, NoReply>> {
        ready(Ok(vec![0; usize::try_from(length).unwrap()]))
    }
}

/// Start a [`LocalNode`] on `binding`, served by
/// [`Listener::serve_local`](teatro_tonic::Listener::serve_local).
fn start_local(binding: &TokioLocal) -> Receiver {
    start_local_with(binding, &localhost()).0
}

/// [`start_local`] a silo with these `settings`, and tell where its server
/// listens.
pub(super) fn start_local_with(
    binding: &TokioLocal,
    settings: &TonicConfig,
) -> (Receiver, SocketAddr) {
    let ear = Listener::bind(settings, teatro_tokio::seed().unwrap()).unwrap();
    let me = ear.me().clone();
    let address = ear.local_addr().unwrap();
    let mut boot = Boot::new();
    let config = HostConfig::default;
    let tight = HostConfig::builder().mailbox(Capacity::ONE).build();
    let joining = Joining {
        me: me.clone(),
        codec: Postcard,
        seed: teatro_tokio::seed().unwrap(),
        config: ClusterConfig::default(),
        links: local::pin_all(&mut boot, config(), TonicLink::new(me.clone(), settings)),
        directory: local::pin_all(&mut boot, config(), Always(None)),
    };
    let (turns, begun) = Turns::channel();
    let (lost, losses) = mpsc::channel(1024);
    let silo = LocalNode {
        binding: binding.clone(),
        config: SiloConfig::builder().response_timeout(ROOM).build(),
        spawner: local::spawner(&mut boot, config()),
        kept: local::pin(&mut boot, tight, [(KEY, Kept)]),
        turns,
        lost,
        network: local::network(&mut boot, joining),
    };
    let running = boot.start(silo).unwrap();
    let silo = running.handle();
    let serve = |stopped: oneshot::Receiver<()>| async move {
        let served = ear.serve_local(silo, async {
            let _stopped = stopped.await;
        });
        served.await.unwrap();
    };
    let receiver = Receiver {
        me,
        losses: Losses(losses),
        server: Server::start(serve, |server| binding.spawn_local(server)),
        turns: begun,
    };
    (receiver, address)
}

/// A silo that receives frames, whichever thread its grains are on.
pub(super) struct Receiver {
    pub(super) me: Peer,
    losses: Losses,
    server: Server,
    pub(super) turns: Turns,
}

impl From<(Site, Turns)> for Receiver {
    fn from((site, turns): (Site, Turns)) -> Self {
        Self {
            me: site.me,
            losses: site.losses,
            server: site.server,
            turns,
        }
    }
}

/// A silo pinning [`KEY`] as [`LocalNode`] does, with grains on any
/// thread.
pub(super) fn tight() -> Plan {
    Plan {
        keeps: &[KEY],
        mailbox: Capacity::ONE,
        response_timeout: ROOM,
        ..Plan::default()
    }
}

/// `plan`, for a silo that gives up after `response_timeout` and pauses a
/// fifth of that before a retry.
fn giving_up_after(response_timeout: Duration, mut plan: Plan) -> Plan {
    plan.response_timeout = response_timeout;
    plan.cluster.fenced_retry = response_timeout / 5;
    plan
}

/// A silo that sends requests to `peer`, one after the other: each leaves
/// once `peer` answered the one before.
async fn sender_to(peer: &Peer) -> Site {
    sender(peer, one_by_one()).await
}

/// A sender whose requests each leave once the one before was answered.
fn one_by_one() -> Plan {
    Plan {
        cluster: ClusterConfig::builder().in_flight(Capacity::ONE).build(),
        ..Plan::default()
    }
}

/// A silo whose directory names `peer` for every grain of [`KeptApi`].
pub(super) async fn sender(peer: &Peer, plan: Plan) -> Site {
    let site = plan.start().0;
    let hosts = Advertise::<Bytes> {
        interface: Fingerprint::interface::<KeptApi>(),
        version: 1,
        eligible: Eligible::AnyKey,
        hosting: Hosting::Open,
        sharing: Sharing::One,
    };
    let registry = GrainId::<RegistryApi>::new(peer.clone());
    let advertised = site.caller.0.request(&registry, hosts).await.unwrap();
    assert_eq!(advertised.reply().await, Ok(()));
    site
}

/// Have the grain at `peer` run turn 1 and queue message 2, so that it has
/// room for no other. The sender's next message leaves only once message 2
/// was answered, and so queued.
async fn fill(sender: &Site, turns: &mut Turns) -> Turn {
    assert!(sender.caller.post(InKept, KEY, 1).await);
    let running = turns.next().await;
    assert_eq!(running.id, 1);
    assert!(sender.caller.post(InKept, KEY, 2).await);
    running
}

/// A one-way message for a grain that stays full is not acknowledged: its
/// sender hears that there was no room, and it never runs.
async fn full_grains_refuse(mut host: Receiver) {
    let mut sender = sender_to(&host.me).await;
    let running = fill(&sender, &mut host.turns).await;
    // Once this is refused, message 2 was answered, and so queued.
    assert!(sender.caller.post(InKept, NOBODYS, 0).await);
    assert_eq!(sender.losses.next().await.loss, Loss::Refused);
    // The frame waits for room as long as its sender waits for an answer:
    // one that gives up soon sends it, over a link that is already open.
    // It also needs its last message answered in time.
    let waits_briefly = giving_up_after(Duration::from_secs(3), one_by_one());
    let mut hasty = self::sender(&host.me, waits_briefly).await;
    assert!(hasty.caller.post(InKept, NOBODYS, 0).await);
    hasty.losses.next().await;
    assert!(hasty.caller.post(InKept, KEY, 3).await);
    let lost = hasty.losses.next().await;
    assert_eq!((lost.loss, lost.header.kind), (Loss::Full, Kind::Send));
    assert_eq!(lost.header.message, Fingerprint::message::<Pass>());
    assert_eq!(lost.origin, Some(hasty.me));
    running.pass();
    assert_eq!(host.turns.next().await.pass(), 2);
    // From the sender of message 3, so that 3, were it kept, would run first.
    assert!(hasty.caller.post(InKept, KEY, 4).await);
    assert_eq!(host.turns.next().await.pass(), 4, "the refused message ran");
    assert_eq!(
        (sender.losses.rest(), hasty.losses.rest()),
        (vec![], vec![])
    );
    assert_eq!(host.losses.rest(), []);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_way_frames_a_full_grain_has_no_room_for_are_reported_refused() {
    full_grains_refuse(tight().start().into()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_way_frames_a_full_local_grain_has_no_room_for_are_reported_refused() {
    let binding = TokioLocal::current().unwrap();
    let host = start_local(&binding);
    binding.run_until(Box::pin(full_grains_refuse(host))).await;
}

/// A one-way message whose time runs out before the full grain has room is
/// not acknowledged either: its sender hears of it once. The peer counts
/// its time from its arrival, so the sender gives up first and calls it
/// lost, unless the peer's refusal overtakes that. A message for a grain
/// nobody pins goes first: once it is refused, none before it is on its way,
/// so that the message leaves at once.
async fn time_runs_out(mut host: Receiver) {
    let mut sender = sender_to(&host.me).await;
    let running = fill(&sender, &mut host.turns).await;
    assert!(sender.caller.post(InKept, NOBODYS, 0).await);
    assert_eq!(sender.losses.next().await.loss, Loss::Refused);
    let to = GrainId::<KeptApi>::new(KEY);
    assert!(sender.caller.0.post(&to, Fleeting(3)).await.is_ok());
    let lost = sender.losses.next().await;
    assert!(
        matches!(lost.loss, Loss::Lost | Loss::Refused | Loss::Full),
        "{lost:?}"
    );
    assert_eq!(lost.header.message, Fingerprint::message::<Fleeting>());
    running.pass();
    assert_eq!(host.turns.next().await.pass(), 2);
    assert_eq!((sender.losses.rest(), host.losses.rest()), (vec![], vec![]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_way_frames_whose_time_ran_out_at_a_full_grain_are_reported() {
    time_runs_out(tight().start().into()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_way_frames_whose_time_ran_out_at_a_full_local_grain_are_reported() {
    let binding = TokioLocal::current().unwrap();
    let host = start_local(&binding);
    binding.run_until(time_runs_out(host)).await;
}

/// How many messages race the end of a server.
const RACING: u32 = 16;

/// Let turns pass until `count` messages began one or are `unsent`, as those
/// reported to `losses` are.
async fn account(turns: &mut Turns, losses: &mut Losses, unsent: &mut usize, count: usize) {
    while turns.began.len() + *unsent < count {
        tokio::select! {
            turn = turns.next() => {
                turn.pass();
            }
            _reported = losses.next() => *unsent += 1,
        }
    }
}

/// Messages that wait at the server as it is told to stop, or are still on
/// their way, run or are reported, and none runs twice. A message reported
/// lost may have run as well, and then hides one that vanished from the sum:
/// it proves that none did only when no loss is [`Loss::Lost`].
async fn servers_stop(mut host: Receiver) {
    // The frames that wait at the server wait out their sender's response
    // timeout: theirs is short, but not that of the one that is to run.
    let first = sender(&host.me, Plan::default()).await;
    let waits_briefly = giving_up_after(ROOM, Plan::default());
    let mut sender = sender(&host.me, waits_briefly).await;
    assert!(first.caller.post(InKept, KEY, 0).await);
    let running = host.turns.next().await;
    let posts = (1..=RACING).map(|id| sender.caller.post(InKept, KEY, id));
    let sent = futures_util::future::join_all(posts).await;
    running.pass();
    let mut unsent = sent.iter().filter(|sent| !**sent).count();
    let expected = usize::try_from(RACING).unwrap() + 1;
    account(
        &mut host.turns,
        &mut sender.losses,
        &mut unsent,
        expected / 2,
    )
    .await;
    let rest = account(&mut host.turns, &mut sender.losses, &mut unsent, expected);
    tokio::join!(host.server.stop(), rest);
    let ran = host.turns.numbers();
    assert!(
        ran.is_sorted_by(|one, next| one < next),
        "ran twice: {ran:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stopping_servers_lose_no_frame_unseen() {
    servers_stop(tight().start().into()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stopping_servers_of_local_grains_lose_no_frame_unseen() {
    let binding = TokioLocal::current().unwrap();
    let host = start_local(&binding);
    binding.run_until(servers_stop(host)).await;
}

/// A call of an interface that nobody serves, which the ingress declines in
/// its own turn, once the hook heard of it.
fn unserved() -> Frame<Bytes, Peer> {
    let header = Header {
        interface: Fingerprint::message::<Pass>(),
        version: 1,
        message: Fingerprint::message::<Pass>(),
        kind: Kind::Call(0),
        ttl: None,
        waits: None,
        leave: None,
        hops: 0,
        trace: None,
    };
    Frame {
        header,
        key: Bytes::new(),
        payload: Bytes::new(),
        continuation: None,
        peer: None,
        id: None,
    }
}

/// What the silo at `origin` reports of an [`unserved`] call of its own.
fn loss(origin: &Peer) -> Undeliverable<Peer> {
    Undeliverable {
        header: unserved().header,
        origin: Some(origin.clone()),
        loss: Loss::Unserved,
        position: None,
    }
}

/// One-way messages are not acknowledged while the ingress stands still,
/// neither the one its mailbox holds nor one it has no room for: each
/// sender's next message waits. Once the ingress goes on, each message runs,
/// or, if it waited too long for room, is reported refused to its sender. A
/// hook that blocks holds the ingress up.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_way_frames_wait_unacknowledged_for_a_full_ingress() {
    let host = Plan {
        cluster: ClusterConfig::builder()
            .ingress_mailbox(Capacity::ONE)
            .build(),
        losses: 1,
        ..tight()
    }
    .start();
    let (mut site, turns) = host;
    let client = site.caller.0.clone();
    let mut one = sender_to(&site.me).await;
    let mut other = sender_to(&site.me).await;
    // The first call fills the hook's room, and the second blocks it.
    let filled = client.receive(site.me.clone(), unserved()).await;
    assert_eq!(filled, Err(Declined::Busy));
    let me = site.me.clone();
    let blocking = tokio::spawn(async move { client.receive(me, unserved()).await });
    assert_eq!(timeout(PATIENCE, site.blocked.recv()).await, Ok(Some(())));
    let mut host = Receiver::from((site, turns));
    let firsts = [
        one.caller.post(InKept, KEY, 1).await,
        other.caller.post(InKept, KEY, 2).await,
    ];
    assert_eq!(firsts, [true; 2]);
    let mut next = JoinSet::from_iter([
        one.caller.post(InKept, KEY, 3),
        other.caller.post(InKept, KEY, 4),
    ]);
    let early = timeout(ROOM * 2, next.join_next()).await;
    assert!(early.is_err(), "a frame was acknowledged: {early:?}");
    for _told in 0..2 {
        assert_eq!(host.losses.next().await, loss(&host.me));
    }
    let mut refused = 0;
    while host.turns.began.len() + refused < 4 {
        let lost = tokio::select! {
            turn = host.turns.next() => {
                turn.pass();
                continue;
            }
            lost = one.losses.next() => lost,
            lost = other.losses.next() => lost,
        };
        assert_eq!((lost.loss, lost.header.kind), (Loss::Refused, Kind::Send));
        refused += 1;
    }
    assert_eq!(next.join_all().await, [true; 2]);
    assert_eq!((one.losses.rest(), other.losses.rest()), (vec![], vec![]));
    assert_eq!(blocking.await.unwrap(), Err(Declined::Busy));
}

/// A one-way message is not acknowledged once the grains of the silo
/// stopped, its server still running: its sender hears that it was
/// refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_way_frames_a_closed_ingress_cannot_take_are_reported_refused() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let host = Plan {
        grains: Some(runtime.handle().clone()),
        ..tight()
    }
    .start();
    let mut host = Receiver::from(host);
    let mut sender = sender_to(&host.me).await;
    assert!(sender.caller.post(InKept, KEY, 1).await);
    assert_eq!(host.turns.next().await.pass(), 1);
    tokio::task::spawn_blocking(move || drop(runtime))
        .await
        .unwrap();
    assert!(sender.caller.post(InKept, KEY, 2).await);
    let lost = sender.losses.next().await;
    assert_eq!((lost.loss, lost.header.kind), (Loss::Refused, Kind::Send));
    assert_eq!((sender.losses.rest(), host.losses.rest()), (vec![], vec![]));
}
