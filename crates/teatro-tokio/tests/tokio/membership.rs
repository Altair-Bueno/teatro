//! Two silos in a cluster whose links, directory and listener are all written
//! here, joined through a `Membership` by silos written with `silo!`.

mod orders;

use core::convert::Infallible;
use core::future::Future;
use core::future::ready;
use core::pin::Pin;
use std::sync::mpsc as std_mpsc;

use serde::Deserialize;
use serde::Serialize;
use teatro::Activation as _;
use teatro::Anywhere;
use teatro::CallError;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::Handle;
use teatro::NoReply;
use teatro::Pinned;
use teatro::Query;
use teatro::Virtual;
use teatro::runtime::Fingerprint;
use teatro::system::Address;
use teatro::system::Advertise;
use teatro::system::Cease;
use teatro::system::Claim;
use teatro::system::Claimed;
use teatro::system::DirectoryApi;
use teatro::system::Fate;
use teatro::system::Frame;
use teatro::system::GrainLinkApi;
use teatro::system::Header;
use teatro::system::Kind;
use teatro::system::Leave;
use teatro::system::LinkApi;
use teatro::system::Listen;
use teatro::system::Locate;
use teatro::system::Located;
use teatro::system::LogApi;
use teatro::system::Loss;
use teatro::system::Refused;
use teatro::system::Release;
use teatro::system::Renew;
use teatro::system::Superseded;
use teatro::system::Term;
use teatro::system::Transmit;
use teatro::system::Undeliverable;
use teatro_fixtures::eventually;
use teatro_postcard::Postcard;
use teatro_silo::Binding as _;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;
use teatro_silo::Cx;
use teatro_silo::Declined;
use teatro_silo::DrainConfig;
use teatro_silo::HostConfig;
use teatro_silo::Route;
use teatro_silo::Shared;
use teatro_silo::SharedRoute;
use teatro_silo::SharedSilo;
use teatro_silo::Silo;
use teatro_silo::Spawn;
use teatro_silo::cluster::Accompanied;
use teatro_silo::cluster::Backend;
use teatro_silo::cluster::Cluster;
use teatro_silo::cluster::Companion;
use teatro_silo::cluster::CompanionResult;
use teatro_silo::cluster::Membership;
use teatro_silo::part;
use teatro_silo::part::Channel;
use teatro_silo::part::Remote;
use teatro_silo::part::Stored;
use teatro_silo::part::Undelivered;
use teatro_silo::store::MemoryStores;
use teatro_tokio::Tokio;
use tokio::sync::mpsc;
use tokio::sync::oneshot;

use self::orders::Journal;
use self::orders::Order;
use self::orders::OrderApi;
use self::orders::Pay;

type Peer = u8;
type Buffer = Vec<u8>;

const LEFT: Peer = 1;
const RIGHT: Peer = 2;

/// A frame, who sent it, and where to say whether it was taken.
type Arrival = (
    Peer,
    Frame<Buffer, Peer>,
    oneshot::Sender<Result<(), Declined>>,
);

/// Sends frames down the channel of each peer.
#[derive(Dispatch)]
struct Wires {
    me: Peer,
    peers: Vec<(Peer, mpsc::UnboundedSender<Arrival>)>,
}

impl Grain for Wires {
    type Interface = LinkApi<Buffer, Peer>;
    type Error = Infallible;
}

impl Pinned for Wires {}

impl<S> Handle<Transmit<Buffer, Peer>, Cx<S, LinkApi<Buffer, Peer>>> for Wires
where
    S: SharedSilo + Silo<Binding: Spawn + Sync, Cluster: Cluster<Buffer = Buffer, Peer = Peer>>,
{
    async fn handle(
        &mut self,
        Transmit(frame): Transmit<Buffer, Peer>,
        cx: &mut Cx<S, LinkApi<Buffer, Peer>>,
    ) -> Result<Result<(), Refused>, Infallible> {
        let (silo, to) = (cx.silo_handle(), *cx.id().key());
        let (taken, answer) = oneshot::channel();
        let kept = frame.clone();
        let wire = self.peers.iter().find(|(peer, _)| *peer == to);
        let sent = wire.is_some_and(|(_, wire)| wire.send((self.me, frame, taken)).is_ok());
        if !sent {
            return Ok(Err(Refused));
        }
        let started = silo.binding().now();
        let held = silo.clone();
        let settled = Box::pin(async move {
            let fate = match answer.await {
                Ok(Ok(())) => Fate::Arrived,
                Ok(Err(Declined::Busy)) => Fate::Declined,
                Ok(Err(Declined::Full)) => Fate::Full,
                Ok(Err(Declined::Fenced(lapse_in))) => Fate::Fenced(lapse_in),
                Ok(Err(Declined::Unknown)) | Err(_) => Fate::Unknown,
            };
            let elapsed = held.binding().now().saturating_sub(started);
            Client::new(&held).settle(to, kept, fate, elapsed).await;
        });
        Ok(silo.binding().offer(settled).await.map_err(|_task| Refused))
    }
}

/// Says that the silo `RIGHT` has every grain.
#[derive(Dispatch)]
struct Fixed {
    me: Peer,
}

impl Grain for Fixed {
    type Interface = DirectoryApi<Buffer, Peer>;
    type Error = NoReply;
}

impl Pinned for Fixed {}

impl<C> Handle<Renew, C> for Fixed {
    fn handle(
        &mut self,
        _: Renew,
        _: &mut C,
    ) -> impl Future<Output = Result<Result<Term, Superseded>, NoReply>> {
        ready(Ok(Ok(Term::OPENING)))
    }
}

impl<C> Handle<Leave, C> for Fixed {
    fn handle(&mut self, _: Leave, _: &mut C) -> impl Future<Output = Result<(), NoReply>> {
        ready(Ok(()))
    }
}

impl<C> Handle<Advertise<Buffer>, C> for Fixed {
    fn handle(
        &mut self,
        _: Advertise<Buffer>,
        _: &mut C,
    ) -> impl Future<Output = Result<(), NoReply>> {
        ready(Ok(()))
    }
}

impl<C> Query<Claim<Buffer, Peer>, C> for Fixed {
    fn query(
        &self,
        _: Claim<Buffer, Peer>,
        _: &mut C,
    ) -> impl Future<Output = Result<Result<(), Claimed<Peer>>, NoReply>> {
        let granted = self.me == RIGHT;
        ready(Ok(granted.then_some(()).ok_or(Claimed(RIGHT))))
    }
}

impl<C> Query<Release<Buffer>, C> for Fixed {
    fn query(&self, _: Release<Buffer>, _: &mut C) -> impl Future<Output = Result<(), NoReply>> {
        ready(Ok(()))
    }
}

impl<C> Query<Locate<Buffer, Peer>, C> for Fixed {
    fn query(
        &self,
        _: Locate<Buffer, Peer>,
        _: &mut C,
    ) -> impl Future<Output = Result<Located<Peer>, NoReply>> {
        ready(Ok(Located::At(RIGHT)))
    }
}

/// Hands a silo the frames that arrive for it.
struct Reader(mpsc::UnboundedReceiver<Arrival>);

impl<S> Companion<S, Shared> for Reader
where
    S: SharedSilo + Silo<Cluster: Cluster<Buffer = Buffer, Peer = Peer>>,
{
    fn run(
        mut self,
        silo: Accompanied<S>,
    ) -> Pin<Box<dyn Future<Output = CompanionResult> + Send>> {
        Box::pin(async move {
            let client = silo.client();
            let reading = async {
                while let Some((from, frame, taken)) = self.0.recv().await {
                    let client = client.clone();
                    tokio::spawn(async move {
                        let _sender_gone = taken.send(client.receive(from, frame).await);
                    });
                }
            };
            match silo.until_drained(reading).await {
                Some(()) => Err("every link to the silo is gone".into()),
                None => Ok(()),
            }
        })
    }
}

type Mine = Membership<Peer, Postcard, Wires, Fixed, Reader>;

#[teatro::interface(
    name = "membership.counter",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Serialize, Deserialize),
)]
trait CounterApi {
    fn add(n: u32) -> u32;
}

#[derive(Clone, Default, Dispatch)]
struct Counter(u32);

impl Grain for Counter {
    type Interface = CounterApi;
    type Error = NoReply;
}

impl Virtual for Counter {}

impl<C> Handle<Add, C> for Counter {
    fn handle(&mut self, Add { n }: Add, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> {
        self.0 += n;
        ready(Ok(self.0))
    }
}

teatro_silo::silo! {
    /// Only calls counters.
    struct Caller on Tokio in Mine {
        counters: remote CounterApi,
    }
}

teatro_silo::silo! {
    /// Hosts the counters.
    struct Keeper on Tokio in Mine {
        counters: stored CounterApi => Counter in MemoryStores,
    }
}

async fn add<S>(client: &Client<S>, n: u32) -> Result<u32, CallError>
where
    S: SharedRoute<CounterApi> + Silo<Cluster = <Mine as Backend>::Cluster>,
{
    let counter = GrainId::<CounterApi>::new(7);
    let awaiting = client.request(&counter, Add { n }).await;
    awaiting
        .map_err(|undelivered| undelivered.error())?
        .reply()
        .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn silos_join_with_parts_of_their_own_and_a_drain_ends_their_listeners() {
    let (to_left, left_frames) = mpsc::unbounded_channel();
    let (to_right, right_frames) = mpsc::unbounded_channel();
    let membership = |me, frames| Mine {
        me,
        codec: Postcard,
        seed: teatro_tokio::seed().unwrap(),
        config: ClusterConfig::default(),
        host: HostConfig::default(),
        links: Wires {
            me,
            peers: vec![(LEFT, to_left.clone()), (RIGHT, to_right.clone())],
        },
        directory: Fixed { me },
        listener: Reader(frames),
        upkeep: (),
    };
    let binding = Tokio::current().unwrap();
    let keeper = Keeper {
        cluster: membership(RIGHT, right_frames),
        counters: Stored::new(MemoryStores),
    };
    let caller = Caller {
        cluster: membership(LEFT, left_frames),
        counters: Remote::default(),
    };
    let right = keeper.start(binding.clone()).unwrap();
    let left = caller.start(binding).unwrap();

    assert_eq!(add(&left.client(), 2).await, Ok(2));
    assert_eq!(add(&right.client(), 3).await, Ok(5));
    assert_eq!(add(&left.client(), 1).await, Ok(6));

    assert!(!to_right.is_closed());
    assert!(right.drain(DrainConfig::default()).await.is_clean());
    assert!(to_right.is_closed(), "it still listens");
    assert!(!to_left.is_closed());
    assert!(left.drain(DrainConfig::default()).await.is_clean());
    assert!(to_left.is_closed(), "it still listens");
}

teatro_silo::silo! {
    /// Its channel names no codec: it has that of the cluster.
    struct Till on Tokio in Mine {
        orders: stored OrderApi => Order in MemoryStores through outbox,
        outbox: channel,
        log: pinned LogApi => Journal,
        lost: undelivered,
    }
}

#[tokio::test(start_paused = true)]
async fn a_silo_of_a_cluster_has_a_channel_and_hears_of_losses() {
    let (_open, frames) = mpsc::unbounded_channel();
    let (kept, appended) = std_mpsc::channel();
    let (report, reports) = std_mpsc::channel();
    let till = Till {
        cluster: Mine {
            me: RIGHT,
            codec: Postcard,
            seed: teatro_tokio::seed().unwrap(),
            config: ClusterConfig::default(),
            host: HostConfig::default(),
            links: Wires {
                me: RIGHT,
                peers: Vec::new(),
            },
            directory: Fixed { me: RIGHT },
            listener: Reader(frames),
            upkeep: (),
        },
        orders: Stored::new(MemoryStores),
        outbox: Channel::default(),
        log: part::Pinned::new(Journal::new(kept)),
        lost: Undelivered::new(move |lost: &Undeliverable<Peer>| {
            let _hung_up = report.send(lost.clone());
        }),
    };
    let running = till.start(Tokio::current().unwrap()).unwrap();
    let client = running.client();
    let sent = client.grain::<OrderApi>(1_u8).post(Pay { cents: 5 }).await;
    assert!(sent.is_ok());
    assert_eq!(appended.try_iter().sum::<usize>(), 1, "the log had it not");
    let paid = || async { client.grain::<OrderApi>(1_u8).paid().await == Ok(5) };
    assert!(eventually(paid).await, "the order never came");

    // What a link reports that took a frame and could not carry it.
    let lost = Undeliverable {
        header: Header {
            interface: Fingerprint::interface::<CounterApi>(),
            version: 1,
            message: Fingerprint::message::<Add>(),
            kind: Kind::Send,
            ttl: None,
            waits: None,
            leave: None,
            hops: 0,
            trace: None,
        },
        origin: Some(LEFT),
        loss: Loss::Lost,
        position: None,
    };
    client.undelivered(&lost);
    assert_eq!(reports.try_recv(), Ok(lost));
    assert!(running.drain(DrainConfig::default()).await.is_clean());
}

/// A grain link that tells of which interfaces it is to listen for a grain.
#[derive(Dispatch)]
struct Listener(mpsc::UnboundedSender<Fingerprint>);

impl Grain for Listener {
    type Interface = GrainLinkApi<Buffer, Peer>;
    type Error = NoReply;
}

impl Pinned for Listener {}

impl<C> Handle<Listen<Buffer>, C> for Listener {
    fn handle(
        &mut self,
        Listen { interface, .. }: Listen<Buffer>,
        _: &mut C,
    ) -> impl Future<Output = Result<(), NoReply>> {
        let _test_gone = self.0.send(interface);
        ready(Ok(()))
    }
}

impl<C> Handle<Cease<Buffer>, C> for Listener {
    fn handle(&mut self, _: Cease<Buffer>, _: &mut C) -> impl Future<Output = Result<(), NoReply>> {
        ready(Ok(()))
    }
}

impl<C> Handle<Address<Buffer, Peer>, C> for Listener {
    fn handle(
        &mut self,
        _: Address<Buffer, Peer>,
        _: &mut C,
    ) -> impl Future<Output = Result<Result<(), Refused>, NoReply>> {
        ready(Ok(Err(Refused)))
    }
}

/// Grains that only other silos host.
#[teatro::interface(name = "membership.far", version = 1, key = u32, placement = Anywhere)]
trait FarApi {
    fn ping();
}

teatro_silo::silo! {
    /// Finds counters and orders by name.
    struct Finder on Tokio in Mine {
        counters: stored CounterApi => Counter in MemoryStores over by_name,
        orders: stored OrderApi => Order in MemoryStores through outbox over by_name,
        far: remote FarApi over by_name,
        outbox: channel,
        log: pinned LogApi => Journal,
        by_name: pinned GrainLinkApi<Buffer, Peer> => Listener,
    }
}

#[tokio::test(start_paused = true)]
async fn a_field_over_a_grain_link_has_it_listen_for_its_grains() {
    let (_open, frames) = mpsc::unbounded_channel();
    let (kept, _appended) = std_mpsc::channel();
    let (listened, mut listens) = mpsc::unbounded_channel();
    let finder = Finder {
        cluster: Mine {
            me: RIGHT,
            codec: Postcard,
            seed: teatro_tokio::seed().unwrap(),
            config: ClusterConfig::default(),
            host: HostConfig::default(),
            links: Wires {
                me: RIGHT,
                peers: Vec::new(),
            },
            directory: Fixed { me: RIGHT },
            listener: Reader(frames),
            upkeep: (),
        },
        counters: Stored::new(MemoryStores),
        orders: Stored::new(MemoryStores),
        far: Remote::default(),
        outbox: Channel::default(),
        log: part::Pinned::new(Journal::new(kept)),
        by_name: part::Pinned::new(Listener(listened)),
    };
    let running = finder.start(Tokio::current().unwrap()).unwrap();
    // A `remote` field sends over the link too.
    assert!(<_ as Route<FarApi>>::grain_link(&*running.handle()).is_some());
    let client = &running.client();

    assert_eq!(add(client, 1).await, Ok(1));
    let counters = Fingerprint::interface::<CounterApi>();
    assert_eq!(listens.recv().await, Some(counters));
    let mut order = client.grain::<OrderApi>(1_u8);
    assert_eq!(order.paid().await, Ok(0));
    let orders = Fingerprint::interface::<OrderApi>();
    assert_eq!(listens.recv().await, Some(orders));
    assert!(running.drain(DrainConfig::default()).await.is_clean());
}
