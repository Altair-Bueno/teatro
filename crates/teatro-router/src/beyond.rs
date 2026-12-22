use alloc::vec::Vec;
use core::fmt;
use core::future::Future;
use core::future::ready;
use core::marker::PhantomData;
use core::time::Duration;

use duplicate::duplicate;
use hashbrown::HashMap;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainInterface;
use teatro::Handle;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::LocalQuery;
use teatro::NoReply;
use teatro::Pinned;
use teatro::Query;
use teatro::Remote;
use teatro::runtime::Access;
use teatro::runtime::Fingerprint;
use teatro::runtime::Holds;
use teatro::runtime::Respond;
use teatro::system::Advertise;
use teatro::system::Claim;
use teatro::system::Claimed;
use teatro::system::DirectoryApi;
use teatro::system::Lapsed;
use teatro::system::Leave;
use teatro::system::Locate;
use teatro::system::Release;
use teatro::system::Renew;
use teatro_silo::Binding as _;
use teatro_silo::Cx;
use teatro_silo::Silo;

/// Settings of a [`Beyond`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, bon::Builder)]
pub struct BeyondConfig {
    /// How long a route with several peers names one of them before it goes
    /// on to the next. A silo that a peer refused, because it drains or could
    /// not be reached, asks again after
    /// [`ClusterConfig::fenced_retry`](teatro_silo::ClusterConfig::fenced_retry):
    /// with the same time here, as by default, it is then told of another one.
    #[builder(default = Duration::from_secs(1))]
    pub turn_every: Duration,
}

impl Default for BeyondConfig {
    fn default() -> Self {
        Self::builder().build()
    }
}

/// The peers that serve the grains of one route.
#[derive(Debug, Clone)]
struct Peers<P> {
    first: P,
    others: Vec<P>,
}

impl<P> Peers<P> {
    /// The one whose turn is the `turn`th.
    fn at(&self, turn: u128) -> &P {
        let place = u128::try_from(self.others.len())
            .ok()
            .and_then(|others| turn.checked_rem(others.saturating_add(1)))
            .and_then(|place| usize::try_from(place).ok());
        place
            .and_then(|place| place.checked_sub(1))
            .and_then(|other| self.others.get(other))
            .unwrap_or(&self.first)
    }
}

/// The routes of one interface.
#[derive(Debug, Clone)]
struct Known<P> {
    /// By encoded key.
    keys: HashMap<Vec<u8>, Peers<P>>,
    every: Option<Peers<P>>,
}

/// Which grains live beyond a silo's own domain, and at which peers: those of
/// an interface under one key, or under every key. The operator's
/// configuration, read by a [`Beyond`].
///
/// A route needs at least one peer. Several are borders of one domain, any of
/// which reaches the grain.
///
/// ```ignore
/// let routes = Routes::new()
///     .every::<DepotApi>(border, [other_border])
///     .key::<DeviceApi>(encoded_key, edge, []);
/// ```
#[derive(Debug, Clone)]
pub struct Routes<P>(HashMap<Fingerprint, Known<P>>);

impl<P> Default for Routes<P> {
    fn default() -> Self {
        Self::new()
    }
}

impl<P> Routes<P> {
    /// No routes.
    #[must_use]
    pub fn new() -> Self {
        Self(HashMap::new())
    }

    /// Also find every grain of `J` at `peer`, or at one of `others`, but for
    /// the keys with a route of their own.
    #[must_use]
    pub fn every<J: GrainInterface<Placement: Remote>>(
        mut self,
        peer: P,
        others: impl IntoIterator<Item = P>,
    ) -> Self {
        self.of::<J>().every = Some(Peers {
            first: peer,
            others: others.into_iter().collect(),
        });
        self
    }

    /// Also find the grain of `J` under `key` at `peer`, or at one of
    /// `others`. The key is encoded in the codec of the silo's cluster.
    #[must_use]
    pub fn key<J: GrainInterface<Placement: Remote>>(
        mut self,
        key: impl Into<Vec<u8>>,
        peer: P,
        others: impl IntoIterator<Item = P>,
    ) -> Self {
        let peers = Peers {
            first: peer,
            others: others.into_iter().collect(),
        };
        self.of::<J>().keys.insert(key.into(), peers);
        self
    }

    fn of<J: GrainInterface>(&mut self) -> &mut Known<P> {
        self.0
            .entry(Fingerprint::interface::<J>())
            .or_insert_with(|| Known {
                keys: HashMap::new(),
                every: None,
            })
    }

    fn peers(&self, interface: Fingerprint, key: &[u8]) -> Option<&Peers<P>> {
        let known = self.0.get(&interface)?;
        known.keys.get(key).or(known.every.as_ref())
    }
}

/// A directory with routes beyond the domain: grains that `routes` names live
/// at the peers it says, and everything else is up to the domain's own
/// directory `D`.
///
/// It is how two domains reach each other without sharing a directory. Each
/// silo pins one in place of `D`, and names in it the borders of the other
/// domain: a cloud its edges, each for the keys of its devices, and an edge
/// the borders of its cloud. The peers join nothing and advertise nothing.
/// Nothing a peer sends changes a route, so none can claim, fence or forge a
/// grain of another.
///
/// A silo asks where a grain lives, or claims it before it would activate it.
/// For a grain with a route, both are answered with a peer, so this domain
/// never activates it. With several peers the answer moves on from one to the
/// next as [`BeyondConfig::turn_every`] says, so that a caller whom one refused
/// as it drains finds another. Renewals, advertisements and releases go to `D`
/// as they are.
///
/// Before routing an interface, know that:
///
/// - **Every silo of the domain needs the same routes.** One without them
///   activates the grain itself, or sends its calls on through another silo,
///   where the reply finds no way back.
/// - A silo that pins grains of the interface, or hosts them
///   [`Stateless`](teatro::Stateless), asks no directory about them and serves
///   them itself. One that hosts them [`Virtual`](teatro::Virtual) does ask,
///   and activates only the keys that have no route.
/// - What the peer answers is as good as the peer. Its address is this silo's
///   configuration, and TLS has to prove that whoever answers there is the one
///   meant: give each peer a server certificate for its own host alone.
/// - The types of the replies are decoded from what the peer wrote. Decoding
///   them must not panic, whatever the bytes.
/// - The silo remembers a peer for
///   [`HostConfig::location_ttl`](teatro_silo::HostConfig::location_ttl), or
///   until it refuses a message, as it does any silo. A peer that is down costs
///   a caller its timeout, and nothing here tells when it is back.
///
/// A border does not check the incarnation in a `Peer` of `teatro-tonic`, so a
/// route may name any, and holds across restarts of the peer.
#[derive(Debug)]
pub struct Beyond<D, P> {
    config: BeyondConfig,
    routes: Routes<P>,
    inner: D,
}

impl<D, P> Beyond<D, P> {
    /// `inner`, but for the grains that `routes` names.
    #[must_use]
    pub const fn new(config: BeyondConfig, routes: Routes<P>, inner: D) -> Self {
        Self {
            config,
            routes,
            inner,
        }
    }

    /// Answer `request` at `now` when it asks about a grain with a route, and
    /// hand it back otherwise.
    fn routed<B, Q, R>(&self, now: Duration, request: Q, responder: &mut R) -> Result<(), Q>
    where
        B: AsRef<[u8]> + 'static,
        P: Clone + 'static,
        Q: Holds<Locate<B, P>> + Holds<Claim<B, P>> + From<Locate<B, P>> + From<Claim<B, P>>,
        R: Respond<Locate<B, P>> + Respond<Claim<B, P>>,
    {
        let turn = now
            .as_nanos()
            .checked_div(self.config.turn_every.as_nanos())
            .unwrap_or_default();
        let peer = |interface, key: &B| {
            let peers = self.routes.peers(interface, key.as_ref())?;
            Some(peers.at(turn).clone())
        };
        let request = match Holds::<Locate<B, P>>::take(request) {
            Ok(locate) => match peer(locate.interface, &locate.key) {
                Some(peer) => {
                    Respond::<Locate<B, P>>::respond(responder, Some(peer));
                    return Ok(());
                }
                None => return Err(locate.into()),
            },
            Err(request) => request,
        };
        let claim = Holds::<Claim<B, P>>::take(request)?;
        match peer(claim.interface, &claim.key) {
            Some(peer) => {
                Respond::<Claim<B, P>>::respond(responder, Err(Claimed(peer)));
                Ok(())
            }
            None => Err(claim.into()),
        }
    }
}

impl<D: Grain, P: 'static> Grain for Beyond<D, P> {
    type Interface = D::Interface;
    type Error = D::Error;
}

impl<D: Pinned, P: 'static> Pinned for Beyond<D, P> {}

/// The requests of a directory.
type Asked<B, P> = <DirectoryApi<B, P> as GrainInterface>::Request;

// Written out rather than derived: whether a request runs alongside others is
// for the directory inside to say.
duplicate! {
[
    dispatch_trait shared_bounds;
    [teatro::runtime::LocalDispatch] [];
    [teatro::runtime::Dispatch] [B: Send + Sync, P: Send + Sync, S: Sync, R: Send, Asked<B, P>: Send,];
]
impl<D, B, P, S, R> dispatch_trait<Cx<S, DirectoryApi<B, P>>, R> for Beyond<D, P>
where
    D: Grain<Interface = DirectoryApi<B, P>>
        + dispatch_trait<Cx<S, DirectoryApi<B, P>>, R, Mailbox = Asked<B, P>>,
    B: AsRef<[u8]> + 'static,
    P: Clone + 'static,
    S: Silo,
    R: Respond<Locate<B, P>> + Respond<Claim<B, P>>,
    shared_bounds
{
    type Mailbox = Asked<B, P>;

    fn access(request: &Self::Mailbox) -> Access {
        D::access(request)
    }

    fn activated() -> Option<Self::Mailbox> {
        D::activated()
    }

    async fn dispatch(
        &mut self,
        request: Self::Mailbox,
        cx: &mut Cx<S, DirectoryApi<B, P>>,
        responder: &mut R,
    ) -> Result<(), D::Error> {
        let now = cx.silo().binding().now();
        match self.routed::<B, _, _>(now, request, responder) {
            Ok(()) => Ok(()),
            Err(request) => self.inner.dispatch(request, cx, responder).await,
        }
    }

    async fn query(
        &self,
        request: Self::Mailbox,
        cx: &mut Cx<S, DirectoryApi<B, P>>,
        responder: &mut R,
    ) -> Result<Result<(), D::Error>, Self::Mailbox> {
        let now = cx.silo().binding().now();
        match self.routed::<B, _, _>(now, request, responder) {
            Ok(()) => Ok(Ok(())),
            Err(request) => self.inner.query(request, cx, responder).await,
        }
    }
}
}

/// The directory of a domain of one silo, such as an edge: whatever the silo
/// claims is its own, no other silo is known, and its lease never lapses.
/// Behind a [`Beyond`], the silo still reaches grains of other domains.
///
/// Once the silo [left](Leave), it gets no reply, as from any directory.
#[derive(LocalDispatch, Dispatch)]
pub struct Alone<B, P> {
    left: bool,
    names: PhantomData<fn() -> (B, P)>,
}

impl<B, P> Alone<B, P> {
    /// The directory of a silo that has no others.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            left: false,
            names: PhantomData,
        }
    }

    /// `answer`, unless the silo left.
    fn here<T>(&self, answer: T) -> Result<T, NoReply> {
        if self.left { Err(NoReply) } else { Ok(answer) }
    }
}

impl<B, P> Default for Alone<B, P> {
    fn default() -> Self {
        Self::new()
    }
}

impl<B, P> fmt::Debug for Alone<B, P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Alone")
            .field("left", &self.left)
            .finish_non_exhaustive()
    }
}

impl<B: 'static, P: 'static> Grain for Alone<B, P> {
    type Interface = DirectoryApi<B, P>;
    type Error = NoReply;
}

impl<B: 'static, P: 'static> Pinned for Alone<B, P> {}

duplicate! {
[
    handle_trait maybe_send message;
    [LocalHandle] [] [Renew];
    [LocalHandle] [] [Advertise<B>];
    [Handle] [+ Send] [Renew];
    [Handle] [+ Send] [Advertise<B>];
]
impl<B: 'static, P: 'static, C> handle_trait<message, C> for Alone<B, P> {
    fn handle(
        &mut self,
        _: message,
        _: &mut C,
    ) -> impl Future<Output = Result<Result<(), Lapsed>, NoReply>> maybe_send {
        ready(self.here(Ok(())))
    }
}
}

duplicate! {
[
    handle_trait maybe_send;
    [LocalHandle] [];
    [Handle] [+ Send];
]
impl<B: 'static, P: 'static, C> handle_trait<Leave, C> for Alone<B, P> {
    fn handle(
        &mut self,
        _: Leave,
        _: &mut C,
    ) -> impl Future<Output = Result<(), NoReply>> maybe_send {
        self.left = true;
        ready(Ok(()))
    }
}
}

duplicate! {
[
    query_trait maybe_send message reply agreed bounds;
    [LocalQuery] [] [Claim<B, P>] [Result<(), Claimed<P>>] [Ok(())] [];
    [LocalQuery] [] [Release<B>] [()] [()] [];
    [LocalQuery] [] [Locate<B, P>] [Option<P>] [None] [];
    [Query] [+ Send] [Claim<B, P>] [Result<(), Claimed<P>>] [Ok(())] [P: Send];
    [Query] [+ Send] [Release<B>] [()] [()] [];
    [Query] [+ Send] [Locate<B, P>] [Option<P>] [None] [P: Send];
]
impl<B: 'static, P: 'static, C> query_trait<message, C> for Alone<B, P>
where
    bounds
{
    fn query(
        &self,
        _: message,
        _: &mut C,
    ) -> impl Future<Output = Result<reply, NoReply>> maybe_send {
        ready(self.here(agreed))
    }
}
}
