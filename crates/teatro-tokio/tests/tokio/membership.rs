//! Two silos in a cluster whose links, directory and listener are all written
//! here, joined through a `Membership` by silos written with `silo!`.

use core::convert::Infallible;
use core::future::Future;
use core::future::ready;
use core::pin::Pin;

use serde::Deserialize;
use serde::Serialize;
use teatro::Activation as _;
use teatro::Anywhere;
use teatro::CallError;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::Handle;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::NoReply;
use teatro::Pinned;
use teatro::Query;
use teatro::Virtual;
use teatro::system::Advertise;
use teatro::system::Claim;
use teatro::system::Claimed;
use teatro::system::DirectoryApi;
use teatro::system::Fate;
use teatro::system::Frame;
use teatro::system::Leave;
use teatro::system::LinkApi;
use teatro::system::Locate;
use teatro::system::Located;
use teatro::system::Refused;
use teatro::system::Release;
use teatro::system::Renew;
use teatro::system::Superseded;
use teatro::system::Term;
use teatro::system::Transmit;
use teatro_postcard::Postcard;
use teatro_silo::Binding as _;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;
use teatro_silo::Cx;
use teatro_silo::Declined;
use teatro_silo::DrainConfig;
use teatro_silo::HostConfig;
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
use teatro_silo::part::Remote;
use teatro_silo::part::Stored;
use teatro_silo::store::MemoryStores;
use teatro_tokio::Tokio;
use tokio::sync::mpsc;
use tokio::sync::oneshot;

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
        let (silo, to) = (cx.silo(), *cx.id().key());
        let (taken, answer) = oneshot::channel();
        let kept = frame.clone();
        let wire = self.peers.iter().find(|(peer, _)| *peer == to);
        let sent = wire.is_some_and(|(_, wire)| wire.send((self.me, frame, taken)).is_ok());
        if !sent {
            return Ok(Err(Refused));
        }
        let started = silo.binding().now();
        let settled = Box::pin(async move {
            let fate = match answer.await {
                Ok(Ok(())) => Fate::Arrived,
                Ok(Err(Declined::Busy)) => Fate::Declined,
                Ok(Err(Declined::Full)) => Fate::Full,
                Ok(Err(Declined::Fenced(lapse_in))) => Fate::Fenced(lapse_in),
                Ok(Err(Declined::Unknown)) | Err(_) => Fate::Unknown,
            };
            let elapsed = silo.binding().now().saturating_sub(started);
            Client::new(silo).settle(to, kept, fate, elapsed).await;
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

impl<C: Send> Handle<Renew, C> for Fixed {
    fn handle(
        &mut self,
        _: Renew,
        _: &mut C,
    ) -> impl Future<Output = Result<Result<Term, Superseded>, NoReply>> + Send {
        ready(Ok(Ok(Term::OPENING)))
    }
}

impl<C: Send> Handle<Leave, C> for Fixed {
    fn handle(&mut self, _: Leave, _: &mut C) -> impl Future<Output = Result<(), NoReply>> + Send {
        ready(Ok(()))
    }
}

impl<C: Send> Handle<Advertise<Buffer>, C> for Fixed {
    fn handle(
        &mut self,
        _: Advertise<Buffer>,
        _: &mut C,
    ) -> impl Future<Output = Result<(), NoReply>> + Send {
        ready(Ok(()))
    }
}

impl<C: Send> Query<Claim<Buffer, Peer>, C> for Fixed {
    fn query(
        &self,
        _: Claim<Buffer, Peer>,
        _: &mut C,
    ) -> impl Future<Output = Result<Result<(), Claimed<Peer>>, NoReply>> + Send {
        let granted = self.me == RIGHT;
        ready(Ok(granted.then_some(()).ok_or(Claimed(RIGHT))))
    }
}

impl<C: Send> Query<Release<Buffer>, C> for Fixed {
    fn query(
        &self,
        _: Release<Buffer>,
        _: &mut C,
    ) -> impl Future<Output = Result<(), NoReply>> + Send {
        ready(Ok(()))
    }
}

impl<C: Send> Query<Locate<Buffer, Peer>, C> for Fixed {
    fn query(
        &self,
        _: Locate<Buffer, Peer>,
        _: &mut C,
    ) -> impl Future<Output = Result<Located<Peer>, NoReply>> + Send {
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

#[derive(Clone, Default, LocalDispatch)]
struct Counter(u32);

impl Grain for Counter {
    type Interface = CounterApi;
    type Error = NoReply;
}

impl Virtual for Counter {}

impl<C> LocalHandle<Add, C> for Counter {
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

async fn add<S>(client: Client<S>, n: u32) -> Result<u32, CallError>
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

    assert_eq!(add(left.client(), 2).await, Ok(2));
    assert_eq!(add(right.client(), 3).await, Ok(5));
    assert_eq!(add(left.client(), 1).await, Ok(6));

    assert!(!to_right.is_closed());
    assert!(right.drain(DrainConfig::default()).await.is_clean());
    assert!(to_right.is_closed(), "it still listens");
    assert!(!to_left.is_closed());
    assert!(left.drain(DrainConfig::default()).await.is_clean());
    assert!(to_left.is_closed(), "it still listens");
}
