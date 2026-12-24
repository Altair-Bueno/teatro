use alloc::vec::Vec;
use core::convert::Infallible;
use core::future::Future;
use core::future::ready;
use core::marker::PhantomData;

use duplicate::duplicate;
use hashbrown::HashMap;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainInterface;
use teatro::Handle;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::LocalQuery;
use teatro::Message;
use teatro::Pinned;
use teatro::Query;
use teatro::Remote;
use teatro::runtime::Fingerprint;

/// The peers that serve the grains of one route.
#[derive(Debug, Clone)]
struct Peers<P> {
    first: P,
    others: Vec<P>,
}

impl<P> Peers<P> {
    /// The one that `draw`, a random number, picks.
    fn at(&self, draw: u64) -> &P {
        let place = u64::try_from(self.others.len())
            .ok()
            .and_then(|others| draw.checked_rem(others.saturating_add(1)))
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
/// configuration, held by a [`RouteTable`] for its silo's
/// [`Beyond`](crate::beyond::Beyond).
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
    /// `others`. The key is encoded in the codec of the silo's cluster, as
    /// [`encoded_key`](crate::border::encoded_key) does.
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

    /// The peer that `draw`, a random number, picks among those of the route
    /// for `interface` under `key`.
    pub(crate) fn peer(&self, interface: Fingerprint, key: &[u8], draw: u64) -> Option<&P> {
        let known = self.0.get(&interface)?;
        let peers = known.keys.get(key).or(known.every.as_ref())?;
        Some(peers.at(draw))
    }
}

/// The [`Routes`] of one silo, which its [`Beyond`](crate::beyond::Beyond) asks for
/// each grain it is asked about. A [`RouteTable`] serves it.
///
/// Only the silo's own code reaches it, so no peer changes or reads a route.
/// The operator's code sends [`ReplaceRoutes`] to each silo of the domain.
#[teatro::interface(
    name = "teatro.router.routes",
    version = 1,
    key = (),
    placement = teatro::SiloOnly,
)]
pub trait RoutesApi<P: Send + 'static> {
    #[accepts]
    #[silo_only]
    fn replace(_: ReplaceRoutes<P>);
    #[accepts]
    #[silo_only]
    #[query]
    fn find(_: FindRoute<P>);
}

/// Hold these routes, and no others, from now on. The reply comes once the
/// silo's table holds them: every later lookup of the silo goes by them.
#[derive(Debug, Clone)]
pub struct ReplaceRoutes<P>(pub Routes<P>);

impl<P: Send + 'static> Message for ReplaceRoutes<P> {
    const NAME: &'static str = "teatro.router.routes.replace";
    type Reply = ();
}

/// Which peer the route for one grain names, if it has a route. The key is
/// encoded in the codec of the silo's cluster.
#[derive(Debug)]
pub struct FindRoute<P> {
    interface: Fingerprint,
    key: Vec<u8>,
    /// Picks one of the route's peers.
    draw: u64,
    peer: PhantomData<fn() -> P>,
}

impl<P> FindRoute<P> {
    pub(crate) const fn new(interface: Fingerprint, key: Vec<u8>, draw: u64) -> Self {
        Self {
            interface,
            key,
            draw,
            peer: PhantomData,
        }
    }
}

impl<P: Send + 'static> Message for FindRoute<P> {
    const NAME: &'static str = "teatro.router.routes.find";
    type Reply = Option<P>;
}

/// The grain that holds a silo's [`Routes`]: pin one next to every
/// [`Beyond`](crate::beyond::Beyond), with the routes the silo starts with.
///
/// The table lives as long as the silo, and is saved nowhere: the operator's
/// code gives the current one as it starts a silo.
#[derive(Debug, Clone, LocalDispatch, Dispatch)]
pub struct RouteTable<P>(Routes<P>);

impl<P> RouteTable<P> {
    /// A table that holds `routes` until they are
    /// [replaced](ReplaceRoutes).
    #[must_use]
    pub const fn new(routes: Routes<P>) -> Self {
        Self(routes)
    }
}

impl<P: Send + 'static> Grain for RouteTable<P> {
    type Interface = RoutesApi<P>;
    type Error = Infallible;
}

impl<P: Send + 'static> Pinned for RouteTable<P> {}

duplicate! {
[
    handle_trait maybe_send bounds;
    [LocalHandle] [] [P: Send + 'static];
    [Handle] [+ Send] [P: Send + Sync + 'static, C: Send];
]
impl<P, C> handle_trait<ReplaceRoutes<P>, C> for RouteTable<P>
where
    bounds
{
    fn handle(
        &mut self,
        ReplaceRoutes(routes): ReplaceRoutes<P>,
        _: &mut C,
    ) -> impl Future<Output = Result<(), Infallible>> maybe_send {
        self.0 = routes;
        ready(Ok(()))
    }
}
}

duplicate! {
[
    query_trait maybe_send bounds;
    [LocalQuery] [] [P: Clone + Send + 'static];
    [Query] [+ Send] [P: Clone + Send + Sync + 'static, C: Send];
]
impl<P, C> query_trait<FindRoute<P>, C> for RouteTable<P>
where
    bounds
{
    fn query(
        &self,
        FindRoute {
            interface,
            key,
            draw,
            ..
        }: FindRoute<P>,
        _: &mut C,
    ) -> impl Future<Output = Result<Option<P>, Infallible>> maybe_send {
        ready(Ok(self.0.peer(interface, &key, draw).cloned()))
    }
}
}
