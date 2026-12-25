//! Reaching grains by their names, over core NATS.
//!
//! The silo that holds a grain subscribes to a subject made of the grain's
//! interface and key, and a silo that has a message for the grain makes a NATS
//! request to that subject. NATS finds the silo, so the sender does not ask the
//! [directory](crate::directory) first. A silo hosts a [`NatsGrainLink`] for
//! that, and names it for each interface that is to use it.
//!
//! What any such link must do, and what choosing one means whatever it runs on,
//! is told in [`teatro::system::grain_link`]. This page says what NATS makes
//! different.
//!
//! # When to choose it
//!
//! It saves one lookup in the directory for each grain that a silo has not sent
//! to for a while. Choose it for an interface with many grains that each get a
//! few messages from many silos, once you measured that those lookups cost too
//! much.
//!
//! Leave the interface to the directory and the [`link`](crate::link):
//!
//! - when its grains are stateless or in a pool. Nobody [listens for
//!   those](teatro::system::grain_link#which-grains-are-listened-for), so each
//!   costs a request that finds nobody before the lookup.
//! - when a few grains get most of the messages. A silo remembers where a grain
//!   lives, so these cost one round trip either way.
//! - when messages in doubt are worse than a lookup. [A silo that hangs and a
//!   grain that moves](#what-it-costs) leave more of them.
//! - when NATS has to keep a silo from taking messages for grains it does not
//!   hold. [Permissions](#permissions) cannot.
//!
//! The silo needs its directory and its links all the same: the directory says
//! who may run a grain and finds those nobody listens for, and replies travel
//! over the links.
//!
//! # Routing an interface over it
//!
//! Open the link with the address that the silo's
//! [`NatsListener`](crate::link::NatsListener) tells, pin it, and write `over`
//! and its field before the route of the interface. A silo without that still
//! reaches the grains, and is reached, through the directory, so you can change
//! the silos of a cluster one after the other.
//!
//! ```no_run
//! # use async_nats::jetstream;
//! # use bytes::Bytes;
//! # use serde::{Deserialize, Serialize};
//! # use teatro::grain::{Grain, LocalHandle, Virtual};
//! # use teatro::messaging::NoReply;
//! # use teatro::placement::Anywhere;
//! # use teatro::system::directory::DirectoryApi;
//! # use teatro::system::spawn::SpawnApi;
//! # use teatro_nats::directory::{DirectoryConfig, NatsDirectory};
//! use teatro_nats::grain_link::{GrainLinkConfig, NatsGrainLink};
//! # use teatro_nats::link::{LinkConfig, NatsLink, NatsListener, Peer};
//! # use teatro_nats::store::{NatsStore, StoreConfig, StoreGrain};
//! # use teatro_postcard::Postcard;
//! # use teatro_silo::binding::SendTask;
//! use teatro_silo::cluster::GrainLinks;
//! # use teatro_silo::cluster::{Cluster, ClusterConfig, Joining, Network};
//! # use teatro_silo::host::{Host, HostConfig, Stored, StoredConfig};
//! # use teatro_silo::lifecycle::{Boot, DrainConfig};
//! # use teatro_silo::shared;
//! # use teatro_silo::silo::{Silo, SiloConfig};
//! # use teatro_tokio::Tokio;
//! # use tokio::sync::oneshot;
//! # #[teatro::interface(
//! #     name = "doc.order",
//! #     version = 1,
//! #     key = u32,
//! #     placement = Anywhere,
//! #     derive(Serialize, Deserialize),
//! # )]
//! # trait OrderApi {
//! #     fn add(n: u32) -> u32;
//! # }
//! # #[derive(Default, Clone, Serialize, Deserialize, teatro::LocalDispatch)]
//! # struct Order(u32);
//! # impl Grain for Order {
//! #     type Interface = OrderApi;
//! #     type Error = NoReply;
//! # }
//! # impl Virtual for Order {}
//! # impl<C> LocalHandle<Add, C> for Order {
//! #     async fn handle(&mut self, add: Add, _: &mut C) -> Result<u32, NoReply> {
//! #         self.0 += add.n;
//! #         Ok(self.0)
//! #     }
//! # }
//! # enum Lan {}
//! # impl Cluster for Lan {
//! #     type Codec = Postcard;
//! #     type Buffer = Bytes;
//! #     type Peer = Peer;
//! # }
//!
//! struct Node {
//!     orders: Stored<Order, Self>,
//!     by_name: GrainLinks<Self>,
//!     // and what every silo of a cluster has
//! #     binding: Tokio,
//! #     config: SiloConfig,
//! #     spawner: Host<SpawnApi<SendTask>, Self>,
//! #     directory: Host<DirectoryApi<Bytes, Peer>, Self>,
//! #     network: Network<Self>,
//! }
//! # impl Silo for Node {
//! #     type Binding = Tokio;
//! #     type Flavor = teatro_silo::binding::Shared;
//! #     type Cluster = Lan;
//! #     fn binding(&self) -> &Tokio {
//! #         &self.binding
//! #     }
//! #     fn config(&self) -> &SiloConfig {
//! #         &self.config
//! #     }
//! #     fn network(&self) -> Option<&Network<Self>> {
//! #         Some(&self.network)
//! #     }
//! # }
//!
//! teatro_silo::routes!(Node {
//!     over by_name: stored OrderApi = Order => orders,
//! #     SpawnApi<SendTask> => spawner,
//! #     DirectoryApi<Bytes, Peer> => directory,
//! });
//! teatro_silo::tasks!(Node {
//!     virtual Order,
//!     pinned NatsGrainLink,
//! #     pinned StoreGrain<Order, Postcard>,
//! #     pinned NatsLink,
//! #     pinned NatsDirectory<Peer, Postcard>,
//! });
//!
//! # #[tokio::main]
//! # async fn main() -> Result<(), Box<dyn std::error::Error>> {
//! # let seed = teatro_tokio::seed()?;
//! # let nats = async_nats::connect("nats://localhost").await?;
//! # let js = jetstream::new(nats.clone());
//! # let binding = Tokio::new(tokio::runtime::Handle::current());
//! # let link = LinkConfig::default();
//! # let listener = NatsListener::bind(nats.clone(), &link, seed).await?;
//! # let me = listener.me().clone();
//! # let store = NatsStore::open(&js, &binding, Postcard, &StoreConfig::default()).await?;
//! # let cluster = ClusterConfig::default();
//! # let settings = DirectoryConfig::default();
//! # let directory =
//! #     NatsDirectory::open(js, &me, &binding, Postcard, seed, &cluster, &settings).await?;
//! # let upkeep = directory.upkeep();
//! # let mut boot: Boot<Node> = Boot::new();
//! # let host = HostConfig::default;
//! // Where the silo boots, with the `NatsListener` in `listener`:
//! let settings = GrainLinkConfig::default();
//! let (by_name, subscriptions) =
//!     NatsGrainLink::open(nats.clone(), listener.me(), &settings);
//! let by_name = shared::pin_all(&mut boot, HostConfig::default(), by_name);
//! # let links = shared::pin_all(&mut boot, host(), NatsLink::new(nats, me.clone(), &link));
//! # let directory = shared::pin_all(&mut boot, host(), directory);
//! # let joining = Joining {
//! #     me,
//! #     codec: Postcard,
//! #     seed,
//! #     config: cluster,
//! #     links,
//! #     directory: directory.share().ok_or("the directory is not shared")?,
//! # };
//! # let network = shared::network(&mut boot, joining);
//! # let silo: &'static Node = Box::leak(Box::new(Node {
//! #     binding,
//! #     config: SiloConfig::default(),
//! #     spawner: shared::spawner(&mut boot, host()),
//! #     orders: shared::host_stored(&mut boot, StoredConfig::default(), store),
//! #     by_name,
//! #     directory,
//! #     network,
//! # }));
//! # let running = boot.start(silo)?;
//! # tokio::spawn(upkeep.run(silo));
//! # let (stop, stopped) = oneshot::channel::<()>();
//! # let serving = tokio::spawn(listener.serve(silo, async {
//! #     let _ = stopped.await;
//! # }));
//!
//! // Where it stops:
//! let drained = running.drain(DrainConfig::default()).await;
//! subscriptions.end().await;
//! # let _ = stop.send(());
//! # serving.await?;
//! # drop(drained);
//! # Ok(())
//! # }
//! ```
//!
//! Write the silo by hand: [`silo!`](teatro_silo::silo!) has no route over such
//! a link.
//!
//! Keep the [`Subscriptions`] for as long as the silo runs: without them the
//! link listens for nothing. End them after
//! [draining](teatro_silo::lifecycle::Running::drain) the silo. Stop the
//! listener of its links after that, if you run it yourself. In a silo that
//! [joined](teatro_silo::shared::join) with its listener, the drain ends that
//! one.
//!
//! To [stop](teatro_silo::lifecycle::Running::stop) the silo, drain it, end the
//! subscriptions, and stop it after that. The stop drops the tasks that read
//! them, so what the NATS client still held for one that was left would get no
//! answer, and be in doubt.
//!
//! # What becomes of a frame
//!
//! As over a [`link`](crate::link#what-becomes-of-a-frame), every frame is a
//! NATS request, answered once the mailbox of its grain holds it, and is never
//! stored on the way.
//!
//! - A frame is refused before it leaves while the silo is not connected to
//!   NATS, when it is larger than [`GrainLinkConfig::max_message`], when the
//!   grain's key is longer than [`GrainLinkConfig::max_key_len`], and when no
//!   task can be started to send it. The silo then takes the way through the
//!   directory.
//! - When nobody listens for the grain, it is not active, or its silo does not
//!   listen for it. The silo takes that way too.
//! - When no answer comes in time, or the connection is lost first, the frame
//!   may have arrived. It is reported lost and not sent again.
//!
//! Let nothing but the silos subscribe to these subjects, nor a stream store
//! them. While a monitor listens to `teatro.grain.>`, the server takes it for a
//! holder: a frame for a grain that is not active is then in doubt instead of
//! going through the directory.
//!
//! The answer names the silo that gave it, which is how the sender learns where
//! the grain lives. In a cluster of NATS servers the others hear of a
//! subscription in under a millisecond; until then their senders find nobody.
//!
//! # What it costs
//!
//! - **Four messages for each call**: the call, its receipt, the reply as a
//!   frame over the [`link`](crate::link), and its receipt. Over a link alone a
//!   quick call takes two, as its [reply is in the
//!   answer](crate::link#replies-in-the-answer). A silo that remembers where
//!   the grain lives sends its next calls that way.
//!
//! Measured on two clustered NATS servers:
//!
//! - **A silo that hangs keeps its subscriptions** until its server notices.
//!   Meanwhile, once another silo took a grain over, about half of the messages
//!   for it still go to the silo that hangs, and are in doubt: they may have
//!   run, are never sent again, and their senders are told. With the defaults
//!   of the server that lasted 242 s. [Set shorter pings](#pings) to end it
//!   sooner. A silo that is killed closes its connection, which left 2 to 6
//!   messages in doubt.
//! - **A connection lost just as a grain ends** can leave its subscription
//!   behind, as the NATS client then subscribes to it again and forgets it.
//!   Until that silo next reconnects, messages for the grain that go there are
//!   in doubt.
//! - **A grain that moves** or ends while messages stream in from another NATS
//!   server leaves 1.5 to 2.5 of them in doubt, as they were under way when its
//!   silo unsubscribed. On one server it was about 3 in 100 moves that left
//!   one.
//! - **A subscription for each active grain.** Each takes some 6 KB in the
//!   silo, an estimate from the queue the NATS client gives it, so about 60 MB
//!   for 10,000 grains, and an entry in every NATS server of the cluster. After
//!   a lost connection the client subscribes to all of them again by itself,
//!   and a grain has no listener until its turn came.
//!   [`GrainLinkConfig::max_subscriptions`] bounds them.
//!
//! # Pings
//!
//! A NATS server pings each client, and closes the connection of one that left
//! some pings unanswered. That is the only way it learns that a silo hangs. By
//! default it pings every 2 minutes and allows 2 without an answer. Set this in
//! the configuration of every server that silos connect to:
//!
//! ```text
//! ping_interval: "5s"
//! ping_max: 2
//! ```
//!
//! The subscriptions of a silo that hangs then lasted 12 to 14 s on an idle
//! connection, and 11 to 37 s with messages under way.
//!
//! Both settings hold for all clients of the server, not only for silos. Each
//! gets 24 times as many pings, some bytes every 5 s both ways, and one that
//! only stalls or loses its network for that long is disconnected too, and has
//! to connect and subscribe again.
//!
//! # Permissions
//!
//! A frame travels on
//! `{prefix}.{interface}.k{key}.{name}.{incarnation}`. The interface is the
//! [`Fingerprint`] of its name in 16 hexadecimal
//! digits, the key is encoded by the cluster's codec and written in
//! hexadecimal, and the last two name the sender. Holders subscribe with `*`
//! for those, in the queue group `holder`, so that one of them gets each frame
//! even while two silos listen for a grain.
//!
//! In addition to what the [`link`](crate::link#permissions) needs, let the
//! NATS user of the silo `till-1` publish and subscribe to this, with
//! `0123456789abcdef` for each interface that it may host:
//!
//! ```text
//! publish: { allow: ["teatro.grain.*.*.till-1.*"] }
//! subscribe: { allow: ["teatro.grain.0123456789abcdef.> holder"] }
//! ```
//!
//! Grant this before a silo routes an interface over the link. A server that
//! forbids a frame tells its sender nothing in the answer, so the frame is in
//! doubt instead of going through the directory.
//!
//! - **The sender stays tied to its name**: a silo cannot send frames as
//!   another, as over a link.
//! - **The receiver is not tied to its grains.** A silo that may host an
//!   interface may subscribe to all its grains, as nobody knows beforehand
//!   which it will hold. So it can take frames for grains of other silos and
//!   answer that they arrived. The queue group in the permission only keeps it
//!   from reading along while the holder gets them too.
//!
//! Frames are not encrypted by teatro: connect the client with TLS.
//!
//! # Reading frames
//!
//! Frames and their answers have the headers they have over a
//! [`link`](crate::link#reading-frames). An answer also names the silo that gave
//! it, in `Teatro-Peer`.

use alloc::borrow::ToOwned as _;
use alloc::boxed::Box;
use alloc::format;
use alloc::string::String;
use alloc::sync::Arc;
use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::future::ready;
use core::pin::pin;
use core::time::Duration;
use std::collections::HashMap;

use async_nats::Client as Nats;
use bytes::Bytes;
use duplicate::duplicate;
use futures_util::future;
use teatro::grain::Grain;
use teatro::grain::LocalHandle;
use teatro::grain::Pinned;
use teatro::runtime::Fingerprint;
use teatro::system::grain_link::Address;
use teatro::system::grain_link::Cease;
use teatro::system::grain_link::GrainLinkApi;
use teatro::system::grain_link::Listen;
use teatro::system::link::Frame;
use teatro::system::link::Refused;
use teatro_silo::Local;
use teatro_silo::Shared;
use teatro_silo::binding::Spawn;
use teatro_silo::binding::SpawnLocal;
use teatro_silo::binding::fatal;
use teatro_silo::cluster::Cluster;
use teatro_silo::cluster::SharedSilo;
use teatro_silo::host::Capacity;
use teatro_silo::silo::Client;
use teatro_silo::silo::Cx;
use teatro_silo::silo::Declined;
use teatro_silo::silo::Silo;
use tokio::sync::mpsc;
use tokio::sync::oneshot;

pub use crate::config::GrainLinkConfig;
use crate::headers::hex;
use crate::listener::hand_over;
use crate::outbound::Landed;
use crate::outbound::Outbound;
use crate::outbound::Shipment;
use crate::trace;
use crate::wire::Peer;

/// The queue group of those who listen for a grain. NATS hands each frame to
/// one member of the group.
const GROUP: &str = "holder";

/// Reaches grains by their names over NATS: one pinned grain for the silo. It
/// answers [`Address`] as soon as the frame is on its way, and tells the silo
/// later how it fared.
///
/// See [routing an interface over it](crate::grain_link#routing-an-interface-over-it).
#[derive(teatro::LocalDispatch)]
pub struct NatsGrainLink {
    /// How frames and answers name this silo; `None` when its name is not one
    /// subject token.
    me: Option<Arc<str>>,
    subjects: Subjects,
    outbound: Outbound,
    max_subscriptions: Capacity,
    /// What ends each subscription when dropped, by its subject.
    listening: HashMap<String, oneshot::Sender<Infallible>>,
    /// Closed once the [`Subscriptions`] end.
    open: mpsc::UnboundedSender<Infallible>,
    /// Handed to every subscription for as long as it runs; gone once the
    /// [`Subscriptions`] end and the last one did.
    running: mpsc::WeakUnboundedSender<Infallible>,
}

impl fmt::Debug for NatsGrainLink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NatsGrainLink")
            .field("me", &self.me)
            .field("prefix", &self.subjects.prefix)
            .field("subscriptions", &self.listening.len())
            .finish_non_exhaustive()
    }
}

impl Grain for NatsGrainLink {
    type Interface = GrainLinkApi<Bytes, Peer>;
    type Error = Infallible;
}

impl Pinned for NatsGrainLink {}

/// The subscriptions of a [`NatsGrainLink`], which last for as long as this is
/// kept. Dropping it ends them too, without waiting for what they took.
#[must_use = "the link listens for no grain once this is dropped"]
pub struct Subscriptions {
    nats: Nats,
    open: mpsc::UnboundedReceiver<Infallible>,
    running: mpsc::UnboundedSender<Infallible>,
    ended: mpsc::UnboundedReceiver<Infallible>,
}

impl fmt::Debug for Subscriptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Subscriptions").finish_non_exhaustive()
    }
}

impl Subscriptions {
    /// End the subscriptions that are left, and wait until the silo took or
    /// declined every frame that arrived and the answers left for the NATS
    /// server. The link listens for no grain from then on, and still sends.
    ///
    /// Call it once the silo [drained](teatro_silo::lifecycle::Running::drain).
    /// While the client is not connected to NATS it waits until it is again.
    /// Once the silo [stopped](teatro_silo::lifecycle::Running::stop) there is
    /// none left to end.
    pub async fn end(self) {
        let Self {
            nats,
            open,
            running,
            mut ended,
        } = self;
        drop(open);
        drop(running);
        let _last_one_ended = ended.recv().await;
        let _client_closed = nats.flush().await;
    }
}

/// How the grains of a cluster are named in subjects.
struct Subjects {
    prefix: String,
    max_key_len: usize,
}

impl Subjects {
    /// The subject of frames to grain `key` of `interface` from the silo that
    /// the token `from` names; `None` when the key is too long.
    fn frame(&self, interface: Fingerprint, key: &Bytes, from: &str) -> Option<String> {
        let grain = self.grain(interface, key)?;
        Some(format!("{grain}.{from}"))
    }

    /// The subjects of every frame to grain `key` of `interface`; `None` when
    /// the key is too long.
    fn holder(&self, interface: Fingerprint, key: &Bytes) -> Option<String> {
        let grain = self.grain(interface, key)?;
        Some(format!("{grain}.*.*"))
    }

    /// What the subjects of grain `key` of `interface` start with. The `k`
    /// keeps the token of an empty key from being empty, which NATS refuses.
    fn grain(&self, interface: Fingerprint, key: &Bytes) -> Option<String> {
        let fits = key.len() <= self.max_key_len;
        fits.then(|| format!("{}.{}.k{}", self.prefix, hex(interface), hex::encode(key)))
    }
}

/// One subscription, about to start.
struct Listening {
    nats: Nats,
    subject: String,
    /// How answers name this silo.
    me: Option<Arc<str>>,
    /// Closed once the silo ceased to listen.
    ceased: oneshot::Receiver<Infallible>,
    /// Closed once every subscription is to end.
    open: mpsc::UnboundedSender<Infallible>,
    /// Kept until the last answer was given to the client.
    running: mpsc::UnboundedSender<Infallible>,
}

impl Listening {
    /// Subscribe, and hand every frame to `receive` until the silo ceases to
    /// listen or the NATS client closes, and then those the client still holds.
    async fn run<F>(self, receive: impl Fn(Peer, Frame<Bytes, Peer>) -> F)
    where
        F: Future<Output = Result<(), Declined>>,
    {
        let Self {
            nats,
            subject,
            me,
            ceased,
            open,
            running,
        } = self;
        match nats.queue_subscribe(subject, GROUP.to_owned()).await {
            Ok(frames) => {
                let end = async move {
                    let closed = pin!(open.closed());
                    future::select(ceased, closed).await;
                };
                hand_over(&nats, frames, end, me.as_deref(), receive).await;
            }
            Err(error) => trace::cluster("listening for a grain by name", error),
        }
        drop(running);
    }
}

impl NatsGrainLink {
    /// Reach grains by name through `nats` as `settings` say, for the silo
    /// `me`, as its [`NatsListener::me`](crate::link::NatsListener::me) tells.
    /// Pin the link, and keep the [`Subscriptions`] until the silo drained.
    pub fn open(nats: Nats, me: &Peer, settings: &GrainLinkConfig) -> (Self, Subscriptions) {
        let (open, closing) = mpsc::unbounded_channel();
        let (running, ended) = mpsc::unbounded_channel();
        let link = Self {
            me: me.token().map(Arc::from),
            subjects: Subjects {
                prefix: settings.prefix.clone().into_owned(),
                max_key_len: settings.max_key_len,
            },
            outbound: Outbound {
                nats: nats.clone(),
                max_message: settings.max_message,
                timeout: settings.timeout,
            },
            max_subscriptions: settings.max_subscriptions,
            listening: HashMap::new(),
            open,
            running: running.downgrade(),
        };
        let subscriptions = Subscriptions {
            nats,
            open: closing,
            running,
            ended,
        };
        (link, subscriptions)
    }

    /// Listen for grain `key` of `interface` in a task that `start` runs,
    /// unless one does already; `start` answers whether the executor took it.
    /// What cannot be listened for is left out.
    fn listen(
        &mut self,
        interface: Fingerprint,
        key: &Bytes,
        start: impl FnOnce(Listening) -> bool,
    ) {
        let Some(subject) = self.subjects.holder(interface, key) else {
            return trace::unheard(interface, "its key is too long");
        };
        // One that is closed ended by itself, as its client could not
        // subscribe.
        if let Some(cease) = self.listening.get(&subject)
            && !cease.is_closed()
        {
            return;
        }
        self.listening.remove(&subject);
        let most = self.max_subscriptions.limit();
        if most.is_some_and(|most| self.listening.len() >= most) {
            return trace::unheard(interface, "the link has as many subscriptions as it may");
        }
        let running = self.running.upgrade();
        let Some(running) = running.filter(|_| !self.open.is_closed()) else {
            return trace::unheard(interface, "the subscriptions of the link ended");
        };
        let (cease, ceased) = oneshot::channel();
        let listening = Listening {
            nats: self.outbound.nats.clone(),
            subject: subject.clone(),
            me: self.me.clone(),
            ceased,
            open: self.open.clone(),
            running,
        };
        if start(listening) {
            self.listening.insert(subject, cease);
        } else {
            trace::unheard(interface, "the executor had no room for a task");
        }
    }

    /// End what [`listen`](Self::listen) began for the same grain, if it did.
    fn cease(&mut self, interface: Fingerprint, key: &Bytes) {
        if let Some(subject) = self.subjects.holder(interface, key) {
            self.listening.remove(&subject);
        }
    }

    /// Make `frame` ready to leave for whoever listens for its grain, as
    /// [`Outbound::pack`] says. Refused too when no subject can name the grain
    /// or this silo.
    fn pack(&self, frame: Frame<Bytes, Peer>, wait: Duration) -> Result<Shipment, Refused> {
        let me = self.me.as_deref().ok_or(Refused)?;
        let subject = self
            .subjects
            .frame(frame.header.interface, &frame.key, me)
            .ok_or(Refused)?;
        self.outbound.pack(subject, frame, wait, None)
    }
}

impl<S> LocalHandle<Listen<Bytes>, Cx<S, GrainLinkApi<Bytes, Peer>>> for NatsGrainLink
where
    S: Silo<Cluster: Cluster<Buffer = Bytes, Peer = Peer>>,
    <S as Silo>::Flavor: sealed::Departs<S>,
{
    fn handle(
        &mut self,
        Listen { interface, key }: Listen<Bytes>,
        cx: &mut Cx<S, GrainLinkApi<Bytes, Peer>>,
    ) -> impl Future<Output = Result<(), Infallible>> {
        let silo = cx.silo();
        self.listen(interface, &key, |listening| {
            <<S as Silo>::Flavor as sealed::Departs<S>>::listen(
                silo,
                sealed::Subscription(listening),
            )
        });
        ready(Ok(()))
    }
}

impl<S> LocalHandle<Address<Bytes, Peer>, Cx<S, GrainLinkApi<Bytes, Peer>>> for NatsGrainLink
where
    S: Silo<Cluster: Cluster<Buffer = Bytes, Peer = Peer>>,
    <S as Silo>::Flavor: sealed::Departs<S>,
{
    fn handle(
        &mut self,
        Address(frame): Address<Bytes, Peer>,
        cx: &mut Cx<S, GrainLinkApi<Bytes, Peer>>,
    ) -> impl Future<Output = Result<Result<(), Refused>, Infallible>> {
        let silo = cx.silo();
        let wait = silo.config().response_timeout;
        let sent = self.pack(frame, wait).and_then(|shipment| {
            let departure = sealed::Departure(shipment);
            let departed = <<S as Silo>::Flavor as sealed::Departs<S>>::depart(silo, departure);
            departed.then_some(()).ok_or(Refused)
        });
        ready(Ok(sent))
    }
}

/// What the handlers do differently on silos of each flavour, out of reach of
/// other crates.
mod sealed {
    use core::fmt;

    use teatro_silo::silo::Silo;

    /// A subscription that is about to start.
    #[expect(
        unnameable_types,
        reason = "only `Departs`, which nobody outside this crate can name, takes it"
    )]
    pub struct Subscription(pub(super) super::Listening);

    impl fmt::Debug for Subscription {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("Subscription").finish_non_exhaustive()
        }
    }

    /// A frame that is about to leave.
    #[expect(
        unnameable_types,
        reason = "only `Departs`, which nobody outside this crate can name, takes it"
    )]
    pub struct Departure(pub(super) super::Shipment);

    impl fmt::Debug for Departure {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("Departure").finish_non_exhaustive()
        }
    }

    /// How the grain links of a silo of one flavour start their tasks: the
    /// tasks and what they hand on to the silo differ with the flavour, the
    /// handlers do not.
    #[expect(
        unnameable_types,
        reason = "nobody outside this crate can name it, which seals it"
    )]
    pub trait Departs<S: Silo> {
        /// Run `subscription` on `silo`, and tell whether the executor took it.
        fn listen(silo: &'static S, subscription: Subscription) -> bool;

        /// Run the delivery of `departure` on `silo`, and tell whether the
        /// executor took it.
        fn depart(silo: &'static S, departure: Departure) -> bool;
    }
}

duplicate! {
[
    flavor spawn_trait spawn_method receive_method settle_method shared_bounds;
    [Local] [SpawnLocal] [spawn_local] [receive_local] [settle_addressed_local] [];
    [Shared] [Spawn] [spawn] [receive] [settle_addressed] [
        S: SharedSilo,
        S::Binding: Sync,
    ];
]
impl<S> sealed::Departs<S> for flavor
where
    S: Silo<Binding: spawn_trait, Cluster: Cluster<Buffer = Bytes, Peer = Peer>>,
    shared_bounds
{
    fn listen(silo: &'static S, sealed::Subscription(listening): sealed::Subscription) -> bool {
        let serving =
            listening.run(move |from, frame| Client::new(silo).receive_method(from, frame));
        let task = Box::pin(fatal("a subscription of the NATS grain link", serving));
        silo.binding().spawn_method(task).is_ok()
    }

    fn depart(silo: &'static S, sealed::Departure(shipment): sealed::Departure) -> bool {
        let binding = silo.binding();
        let task = Box::pin(async move {
            let (landed, elapsed) = shipment.deliver(binding).await;
            let Landed {
                frame, fate, by, ..
            } = landed;
            Client::new(silo).settle_method(frame, by, fate, elapsed).await;
        });
        binding.spawn_method(task).is_ok()
    }
}}

impl<C> LocalHandle<Cease<Bytes>, C> for NatsGrainLink {
    fn handle(
        &mut self,
        Cease { interface, key }: Cease<Bytes>,
        _: &mut C,
    ) -> impl Future<Output = Result<(), Infallible>> {
        self.cease(interface, &key);
        ready(Ok(()))
    }
}

#[cfg(test)]
mod tests;
