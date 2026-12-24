//! Reaching grains of another domain.

use core::fmt;
use core::future::Future;
use core::future::ready;
use core::marker::PhantomData;
use core::time::Duration;

use duplicate::duplicate;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Handle;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::LocalQuery;
use teatro::NoReply;
use teatro::Pinned;
use teatro::Query;
use teatro::runtime::Access;
use teatro::runtime::Holds;
use teatro::runtime::Respond;
use teatro::system::Advertise;
use teatro::system::Claim;
use teatro::system::Claimed;
use teatro::system::DirectoryApi;
use teatro::system::Leave;
use teatro::system::Locate;
use teatro::system::Located;
use teatro::system::Release;
use teatro::system::Renew;
use teatro::system::Superseded;
use teatro::system::Term;
use teatro_silo::Binding as _;
use teatro_silo::Client;
use teatro_silo::Cx;
use teatro_silo::Domain;
use teatro_silo::Route;
use teatro_silo::Seed;
use teatro_silo::Silo;

use crate::exports::Reach;
pub use crate::routes::FindRoute;
pub use crate::routes::ReplaceRoutes;
pub use crate::routes::RouteTable;
pub use crate::routes::Routes;
pub use crate::routes::RoutesApi;

/// A directory with routes beyond the domain: grains that the silo's
/// [`Routes`] name live at the peers they say, and everything
/// else is up to the domain's own directory `D`.
///
/// It is how two domains reach each other without sharing a directory. Each
/// silo pins one in place of `D`, and next to it a
/// [`RouteTable`], which its routes make
/// [`RoutesApi`] reach. The routes name the borders of the
/// other domain: a cloud its edges, each for the keys of its devices, and an
/// edge the borders of its cloud. The peers join nothing and advertise nothing.
/// Nothing a peer sends changes a route, so none can claim, fence or forge a
/// grain of another.
///
/// A silo asks where a grain lives, or claims it before it would activate it.
/// For a grain with a route, both are answered with a peer, so this domain
/// does not activate it from then on. With several peers, each answer names any
/// of them, drawn anew. So a message that one refused as it drains, or could
/// not reach, usually finds another when its silo asks again, but not always:
/// it may take several tries, each [`ClusterConfig::fenced_retry`](teatro_silo::ClusterConfig::fenced_retry)
/// apart at least. Renewals, advertisements and releases go to `D` as they are.
///
/// # Changing routes
///
/// The table is asked for each lookup and claim, and the operator's code
/// replaces it with [`ReplaceRoutes`], sent to each silo
/// of the domain. When the table gives no answer, neither does this grain, as a
/// directory that is out of reach: asking `D` could activate a routed grain
/// here.
///
/// The silos differ until the last one has answered. A silo that does not know
/// a route yet finds nobody, or its own domain's grain if it still hosts the
/// interface.
///
/// **A new route does not end an activation that already runs here.** Its silo
/// serves it without asking, for as long as it is used, while other silos
/// follow the route, so the grain then runs in both domains. A key that this
/// domain may have activated can get a route only once every silo that hosts
/// its interface [`Virtual`](teatro::Virtual) was restarted without it. Routes
/// for keys that nobody used here yet, or of interfaces that the domain only
/// reaches, can change at any time.
///
/// A silo goes on using an address it remembers for
/// [`HostConfig::location_ttl`](teatro_silo::HostConfig::location_ttl), so a
/// route that was moved or taken out is used that long still, and for good
/// without one, until the peer refuses a message.
///
/// A table is lost with its silo: give the current one as a silo starts.
///
/// Before routing an interface, know that:
///
/// - **Every silo of the domain needs the same routes.** One without them
///   activates the grain itself, or sends its calls on through another silo,
///   where the reply finds no way back.
/// - **No border of this domain may export to a peer what is routed back to
///   that peer.** A border sends each message anew, with new hops and a new
///   time to live. Between two domains that route a grain to each other, one
///   message goes round for ever, and nobody hears that it is lost. Only a
///   `LocalBorder` cannot take part in that: it delivers to its own silo alone.
/// - A silo that pins grains of the interface, or hosts them
///   [`Stateless`](teatro::Stateless), asks no directory about them and serves
///   them itself. One that hosts them [`Virtual`](teatro::Virtual) does ask,
///   and activates only keys that have no route as it asks.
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
pub struct Beyond<D> {
    seed: Seed,
    inner: D,
}

impl<D> Beyond<D> {
    /// `inner`, but for the grains that the silo's routes name. The silo's
    /// `seed` spreads lookups among the peers of a route.
    #[must_use]
    pub const fn new(seed: Seed, inner: D) -> Self {
        Self { seed, inner }
    }

    /// What to ask the table at `now` about `request`, a lookup or a claim,
    /// and hand it back when it is neither.
    fn asking<B, P, Q>(&self, now: Duration, request: Q) -> Result<(Asking<B, P>, FindRoute<P>), Q>
    where
        B: AsRef<[u8]> + 'static,
        P: 'static,
        Q: Holds<Locate<B, P>> + Holds<Claim<B, P>> + From<Locate<B, P>>,
    {
        let asking = match Holds::<Locate<B, P>>::take(request) {
            Ok(locate) => Asking::Locate(locate),
            Err(request) => Asking::Claim(Holds::<Claim<B, P>>::take(request)?),
        };
        let (interface, key) = match &asking {
            Asking::Locate(locate) => (locate.interface, locate.key.as_ref()),
            Asking::Claim(claim) => (claim.interface, claim.key.as_ref()),
        };
        let nanos = u64::try_from(now.as_nanos()).unwrap_or(u64::MAX);
        let inputs = [interface.get(), nanos];
        let draw = self.seed.mix_bytes(Domain::Locate, &inputs, key);
        let find = FindRoute::new(interface, key.to_vec(), draw);
        Ok((asking, find))
    }
}

/// A request that the routes may answer.
enum Asking<B, P> {
    Locate(Locate<B, P>),
    Claim(Claim<B, P>),
}

impl<B: 'static, P: 'static> Asking<B, P> {
    /// Answer that the grain lives at `peer`.
    fn routed<R>(&self, peer: P, responder: &mut R)
    where
        R: Respond<Locate<B, P>> + Respond<Claim<B, P>>,
    {
        match self {
            Self::Locate(_) => Respond::<Locate<B, P>>::respond(responder, Located::At(peer)),
            Self::Claim(_) => Respond::<Claim<B, P>>::respond(responder, Err(Claimed(peer))),
        }
    }

    fn unrouted<Q: From<Locate<B, P>> + From<Claim<B, P>>>(self) -> Q {
        match self {
            Self::Locate(locate) => locate.into(),
            Self::Claim(claim) => claim.into(),
        }
    }
}

/// The peer that the table of `silo` names for `find`.
async fn find_local<S, P>(silo: &'static S, find: FindRoute<P>) -> Result<Option<P>, NoReply>
where
    S: Silo + Route<RoutesApi<P>>,
    P: Send + 'static,
{
    let table = GrainId::<RoutesApi<P>>::new(());
    let asked = Client::new(silo).request_local(&table, find).await;
    let asked = asked.map_err(|_undelivered| NoReply)?;
    asked.reply().await.map_err(NoReply::from)
}

/// [`find_local`], as a future that moves between threads.
async fn find_shared<S, P>(silo: &'static S, find: FindRoute<P>) -> Result<Option<P>, NoReply>
where
    S: Reach<RoutesApi<P>, FindRoute<P>>,
    P: Send + 'static,
{
    let found = silo.ask(GrainId::new(()), find).await;
    found.map_err(NoReply::from)
}

impl<D: Grain> Grain for Beyond<D> {
    type Interface = D::Interface;
    type Error = D::Error;
}

impl<D: Pinned> Pinned for Beyond<D> {}

/// The requests of a directory.
type Asked<B, P> = <DirectoryApi<B, P> as GrainInterface>::Request;

// Written out rather than derived: whether a request runs alongside others is
// for the directory inside to say.
duplicate! {
[
    dispatch_trait find shared_bounds;
    [teatro::runtime::LocalDispatch] [find_local] [S: Route<RoutesApi<P>>,];
    [teatro::runtime::Dispatch] [find_shared] [B: Send + Sync, P: Sync, S: Reach<RoutesApi<P>, FindRoute<P>>, R: Send, Asked<B, P>: Send,];
]
impl<D, B, P, S, R> dispatch_trait<Cx<S, DirectoryApi<B, P>>, R> for Beyond<D>
where
    D: Grain<Interface = DirectoryApi<B, P>>
        + dispatch_trait<Cx<S, DirectoryApi<B, P>>, R, Mailbox = Asked<B, P>>,
    B: AsRef<[u8]> + 'static,
    P: Send + 'static,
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
        let (asking, sought) = match self.asking::<B, P, _>(now, request) {
            Ok(asking) => asking,
            Err(request) => return self.inner.dispatch(request, cx, responder).await,
        };
        match find(cx.silo(), sought).await {
            Ok(Some(peer)) => asking.routed(peer, responder),
            Ok(None) => {
                let request = asking.unrouted();
                return self.inner.dispatch(request, cx, responder).await;
            }
            // Left unanswered.
            Err(NoReply) => {}
        }
        Ok(())
    }

    async fn query(
        &self,
        request: Self::Mailbox,
        cx: &mut Cx<S, DirectoryApi<B, P>>,
        responder: &mut R,
    ) -> Result<Result<(), D::Error>, Self::Mailbox> {
        let now = cx.silo().binding().now();
        let (asking, sought) = match self.asking::<B, P, _>(now, request) {
            Ok(asking) => asking,
            Err(request) => return self.inner.query(request, cx, responder).await,
        };
        match find(cx.silo(), sought).await {
            Ok(Some(peer)) => asking.routed(peer, responder),
            Ok(None) => {
                let request = asking.unrouted();
                return self.inner.query(request, cx, responder).await;
            }
            // Left unanswered.
            Err(NoReply) => {}
        }
        Ok(Ok(()))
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
    handle_trait maybe_send message reply agreed;
    [LocalHandle] [] [Renew] [Result<Term, Superseded>] [Ok(Term::OPENING)];
    [LocalHandle] [] [Advertise<B>] [()] [()];
    [Handle] [+ Send] [Renew] [Result<Term, Superseded>] [Ok(Term::OPENING)];
    [Handle] [+ Send] [Advertise<B>] [()] [()];
]
impl<B: 'static, P: 'static, C> handle_trait<message, C> for Alone<B, P> {
    fn handle(
        &mut self,
        _: message,
        _: &mut C,
    ) -> impl Future<Output = Result<reply, NoReply>> maybe_send {
        ready(self.here(agreed))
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
    [LocalQuery] [] [Locate<B, P>] [Located<P>] [Located::Nowhere] [];
    [Query] [+ Send] [Claim<B, P>] [Result<(), Claimed<P>>] [Ok(())] [P: Send];
    [Query] [+ Send] [Release<B>] [()] [()] [];
    [Query] [+ Send] [Locate<B, P>] [Located<P>] [Located::Nowhere] [P: Send];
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
