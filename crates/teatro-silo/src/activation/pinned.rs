//! Pinned grains: one grain for a key or for every key, pools of them, and
//! the silo's own: its spawner, and its pool for work that holds its thread.

use alloc::vec::Vec;
use core::future::Future;
use core::future::poll_fn;
use core::hash::Hash;
use core::num::NonZeroUsize;
use core::pin::pin;
use core::task::Poll;

use derive_where::derive_where;
use futures_util::future::Either;
use futures_util::future::FutureExt as _;
use futures_util::stream::FuturesUnordered;
use futures_util::stream::StreamExt as _;
use hashbrown::HashMap;
use teatro::Grain;
use teatro::GrainInterface;
use teatro::Pinned;
use teatro::runtime::Access;
use teatro::runtime::Dispatch;
use teatro::system::BlockingApi;
use teatro::system::SpawnApi;
use teatro::system::Unrunnable;

use crate::activation::ACTIVATED;
use crate::activation::Key;
use crate::activation::Of;
use crate::activation::in_span;
use crate::activation::turns::Turn;
use crate::activation::turns::Turns;
use crate::backlog::Backlog;
use crate::binding::Blocker;
use crate::binding::Capacity;
use crate::binding::Silo;
use crate::cluster::Seeks;
use crate::cluster::Serves;
use crate::config::HostConfig;
use crate::config::PoolConfig;
use crate::context::Cx;
use crate::context::Responder;
use crate::crash::fatal;
use crate::crash::fatal_call;
use crate::delivery::refuse;
use crate::flavor::Flavor;
use crate::flavor::Job;
use crate::flavor::Local;
use crate::flavor::Makes;
use crate::flavor::MakesOn;
use crate::flavor::Runs;
use crate::flavor::Shared;
use crate::flavor::Spawns;
use crate::handle::SiloHandle;
use crate::handle::Waiting;
use crate::host::Boot;
use crate::host::Envelope;
use crate::host::Host;
use crate::host::Lanes;
use crate::spawner::Spawner;
use crate::spawner::spawn_at_boot;
use crate::unrun::Unrun;

/// What a pinned grain `G`, or a pool of them, reads.
pub(crate) type Requests<G, S> = Backlog<Of<G>, S, <Of<G> as GrainInterface>::Request>;

/// The task of a pinned grain, called `name` if it panics.
pub(crate) struct PinnedLoop<G: Grain, S: Silo> {
    name: &'static str,
    /// The key it is told it was activated for, if it serves only one.
    key: Option<Key<G>>,
    grain: G,
    backlog: Requests<G, S>,
    silo: Waiting<S>,
}

impl<G: Grain, S: Silo> PinnedLoop<G, S> {
    fn new(
        silo: &SiloHandle<S>,
        name: &'static str,
        key: Option<Key<G>>,
        grain: G,
        backlog: Requests<G, S>,
    ) -> Self {
        Self {
            name,
            key,
            grain,
            backlog: backlog.serving(silo),
            silo: silo.waiting(),
        }
    }
}

impl<F: Runs<G, S>, G: Pinned, S: Silo> Job<F> for PinnedLoop<G, S> {
    type Output = ();

    fn run(self) -> impl Future<Output = ()> + 'static {
        let Self {
            name,
            key,
            grain,
            backlog,
            silo,
        } = self;
        fatal(name, run_pinned::<F, G, S>(silo, key, grain, backlog))
    }
}

/// The task of a pool of grains `G`, as [`run_pool`] runs it.
struct PoolLoop<G: Grain, S: Silo> {
    key: Key<G>,
    members: NonZeroUsize,
    backlog: Requests<G, S>,
    silo: Waiting<S>,
}

impl<F: Runs<G, S>, G: Pinned + Default, S: Silo> Job<F> for PoolLoop<G, S> {
    type Output = ();

    fn run(self) -> impl Future<Output = ()> + 'static {
        let Self {
            key,
            members,
            backlog,
            silo,
        } = self;
        fatal(
            Of::<G>::NAME,
            run_pool::<F, G, S>(silo, key, members, backlog),
        )
    }
}

/// The work of the pinned grain `G` on silo `S`: all its turns.
///
/// The silo gets it through [`MakesTask`](crate::part::MakesTask).
#[derive_where(Debug)]
pub struct PinnedJob<G: Grain, S: Silo>(#[derive_where(skip)] PinnedLoop<G, S>);

impl<G: Grain, S: Silo> PinnedJob<G, S> {
    /// Runs the grain as long as its silo does. The future is `Send` if the
    /// grain and its key are `Send` and `Sync`, and what its handlers hold is
    /// `Send`.
    pub fn run(self) -> impl Future<Output = ()> + 'static
    where
        G: Pinned + Dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>,
    {
        Job::<Local>::run(self.0)
    }
}

impl<F: Runs<G, S>, G: Pinned, S: Silo> Job<F> for PinnedJob<G, S> {
    type Output = ();

    fn run(self) -> impl Future<Output = ()> + 'static {
        Job::<F>::run(self.0)
    }
}

/// The work of a pool of pinned grains `G` for one key on silo `S`: all their
/// turns.
///
/// The silo gets it through [`MakesTask`](crate::part::MakesTask).
#[derive_where(Debug)]
pub struct PoolJob<G: Grain, S: Silo>(#[derive_where(skip)] PoolLoop<G, S>);

impl<G: Grain, S: Silo> PoolJob<G, S> {
    /// Runs the pool as long as its silo does. The future is `Send` if the
    /// grain and its key are `Send` and `Sync`, and what its handlers hold is
    /// `Send`.
    pub fn run(self) -> impl Future<Output = ()> + 'static
    where
        G: Pinned + Default + Dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>,
    {
        Job::<Local>::run(self.0)
    }
}

impl<F: Runs<G, S>, G: Pinned + Default, S: Silo> Job<F> for PoolJob<G, S> {
    type Output = ();

    fn run(self) -> impl Future<Output = ()> + 'static {
        Job::<F>::run(self.0)
    }
}

/// The task that runs `grain` as a pinned grain serving every key, reading
/// `backlog`; called `name` if it panics.
pub(crate) fn pinned_task<F, G, S>(
    silo: &SiloHandle<S>,
    name: &'static str,
    grain: G,
    backlog: Requests<G, S>,
) -> F::Boxed<()>
where
    F: Makes<PinnedLoop<G, S>>,
    G: Pinned,
    S: Silo,
{
    F::task(PinnedLoop::new(silo, name, None, grain, backlog))
}

async fn run_pinned<F, G, S>(
    silo: Waiting<S>,
    key: Option<Key<G>>,
    grain: G,
    backlog: Requests<G, S>,
) where
    F: Runs<G, S>,
    G: Pinned,
    S: Silo,
{
    let Some(silo) = silo.hold() else { return };
    let silo = &silo;
    // Dropped before the silo, which what is left in the backlog needs.
    let (mut grain, mut backlog) = (grain, backlog);
    let mut cx = None;
    let mut held = key.and_then(|key| {
        fatal_call(Of::<G>::NAME, F::activated).map(|request| {
            let envelope: Turn<F, G, S> = Envelope::request(key, request, Some(ACTIVATED));
            (backlog.take(&envelope), envelope)
        })
    });
    loop {
        let (ticket, envelope) = match held.take() {
            Some(held) => held,
            None => match poll_fn(|cx| backlog.poll_next(cx)).await {
                Some((ticket, envelope)) => (ticket, envelope.into_mailbox()),
                None => return,
            },
        };
        if envelope.is_attempt() {
            envelope.decline_attempt(Unrunnable::Unsaved);
            backlog.finish(ticket);
            continue;
        }
        if envelope.expired(silo) {
            refuse(silo, envelope);
            backlog.finish(ticket);
            continue;
        }
        if F::access(&envelope.request) == Access::Read {
            held = Turns::<F, G, S>::read_batch(
                silo,
                &mut cx,
                &grain,
                (ticket, envelope),
                &mut backlog,
            )
            .await;
            continue;
        }
        let mut turn = pin!(in_span(silo, envelope, |envelope| {
            Turns::<F, G, S>::unstored(silo, &mut cx, &mut grain, envelope)
        }));
        let _outcome_is_the_callers = poll_fn(|cx| {
            backlog.hear(cx);
            turn.as_mut().poll(cx)
        })
        .await;
        backlog.finish(ticket);
    }
}

/// The pool of grain `key`: hands each request in `backlog` to an idle
/// member, or to a new one while fewer than `members` are alive, until the
/// mailbox closes and the turns that run ended. It closes as the silo stops, or
/// when no silo can reach it: the host was dropped before a silo was started
/// with it, or its key was given twice and the later pool took its place.
async fn run_pool<F, G, S>(
    silo: Waiting<S>,
    key: Key<G>,
    members: NonZeroUsize,
    backlog: Requests<G, S>,
) where
    F: Runs<G, S>,
    G: Grain + Default,
    S: Silo,
{
    let Some(silo) = silo.hold() else { return };
    let silo = &silo;
    // Dropped before the silo, which what is left in it needs.
    let mut backlog = backlog;
    let mut idle = Vec::new();
    let mut busy = FuturesUnordered::new();
    loop {
        let room = !idle.is_empty() || idle.len() + busy.len() < members.get();
        let next = poll_fn(|cx| {
            if let Poll::Ready(Some(ended)) = busy.poll_next_unpin(cx) {
                return Poll::Ready(Either::Left(ended));
            }
            if room {
                let next = backlog.poll_next(cx);
                if matches!(next, Poll::Ready(None)) && !busy.is_empty() {
                    return Poll::Pending;
                }
                return next.map(Either::Right);
            }
            backlog.hear(cx);
            Poll::Pending
        })
        .await;
        match next {
            Either::Left((ticket, member)) => {
                backlog.finish(ticket);
                idle.extend(member);
            }
            Either::Right(None) => return,
            Either::Right(Some((ticket, envelope))) => {
                if envelope.is_attempt() {
                    envelope.decline_attempt(Unrunnable::Unsaved);
                    backlog.finish(ticket);
                    continue;
                }
                let envelope: Turn<F, G, S> = envelope.into_mailbox();
                if envelope.expired(silo) {
                    refuse(silo, envelope);
                    backlog.finish(ticket);
                    continue;
                }
                let (member, new) = idle.pop().map_or_else(
                    || {
                        let grain = fatal_call(Of::<G>::NAME, G::default);
                        ((grain, None), Some(key.clone()))
                    },
                    |member| (member, None),
                );
                let turn = serve::<F, G, S>(silo, member, new, envelope);
                busy.push(turn.map(move |member| (ticket, member)));
            }
        }
    }
}

/// A member of a pool, with the context of its turns once it had one.
type Member<G, S> = (G, Option<Cx<S, Of<G>>>);

/// One turn of a pool member on `envelope`, after starting it as the grain of
/// the key `new` when it is new. Hands the member back, unless it failed to
/// start, which refuses the request: no turn of it ran.
async fn serve<F, G, S>(
    silo: &SiloHandle<S>,
    (mut grain, mut cx): Member<G, S>,
    new: Option<Key<G>>,
    mut envelope: Turn<F, G, S>,
) -> Option<Member<G, S>>
where
    F: Runs<G, S>,
    G: Grain,
    S: Silo,
{
    if let Some(key) = new
        && let Some(request) = fatal_call(Of::<G>::NAME, F::activated)
    {
        let first = Envelope::request(key, request, Some(ACTIVATED));
        let waiting = Unrun::new(silo, envelope);
        let started = in_span(silo, first, |first| {
            Turns::<F, G, S>::unstored(silo, &mut cx, &mut grain, first)
        });
        let started = started.await;
        envelope = waiting.take();
        if !started {
            refuse(silo, envelope);
            return None;
        }
    }
    if F::access(&envelope.request) == Access::Read {
        in_span(silo, envelope, |envelope| {
            Turns::<F, G, S>::query(silo, Some(&mut cx), &grain, envelope)
        })
        .await;
    } else {
        let _outcome_is_the_callers = in_span(silo, envelope, |envelope| {
            Turns::<F, G, S>::unstored(silo, &mut cx, &mut grain, envelope)
        })
        .await;
    }
    Some((grain, cx))
}

/// A grain that flavour `F` pins on silo `S`, each for its key, as
/// [`shared::pin`](crate::shared::pin) and [`local::pin`](crate::local::pin)
/// do: the bound that lets code generic over the grain or the silo call them.
///
/// Every [`Pinned`] grain is one whose requests `F` dispatches, whose key is
/// [`Hash`] and whose placement [`Seeks`] other keys, on a silo whose binding
/// runs the tasks of `F`. For [`Shared`](crate::Shared) the silo also makes the
/// task of the grain, as [`tasks!`](crate::tasks) says, which asks that what
/// both hold is `Send`.
pub trait Pins<S: Silo, F: Flavor>: Pinned {
    /// Host `grains`, each for the key beside it.
    fn pin(
        boot: &mut Boot<S>,
        config: HostConfig,
        grains: impl IntoIterator<Item = (Key<Self>, Self)>,
    ) -> Host<Of<Self>, S>;
}

impl<F, G, S> Pins<S, F> for G
where
    F: Spawns<S::Binding> + MakesOn<S, PinnedJob<G, S>>,
    G: Pinned,
    <Of<G> as GrainInterface>::Placement: Seeks<S, Of<G>, F>,
    Key<G>: Hash,
    S: Silo,
{
    fn pin(
        boot: &mut Boot<S>,
        config: HostConfig,
        grains: impl IntoIterator<Item = (Key<G>, G)>,
    ) -> Host<Of<G>, S> {
        pin_by::<F, G, S>(boot, config, grains, F::task)
    }
}

/// Host `grains`, each for the key beside it and in the task that `make` makes.
pub(crate) fn pin_by<F, G, S>(
    boot: &mut Boot<S>,
    config: HostConfig,
    grains: impl IntoIterator<Item = (Key<G>, G)>,
    make: impl FnOnce(PinnedJob<G, S>) -> F::Boxed<()> + Copy + 'static,
) -> Host<Of<G>, S>
where
    F: Spawns<S::Binding>,
    G: Pinned,
    <Of<G> as GrainInterface>::Placement: Seeks<S, Of<G>, F>,
    Key<G>: Hash,
    S: Silo,
{
    let start = move |silo: &SiloHandle<S>, key, grain, backlog| {
        let name = Of::<G>::NAME;
        make(PinnedJob(PinnedLoop::new(
            silo,
            name,
            Some(key),
            grain,
            backlog,
        )))
    };
    host_keys::<F, G, S, G>(boot, config.mailbox, &config, grains, start)
}

/// A grain that flavour `F` pins on silo `S` for every key, as
/// [`shared::pin_all`](crate::shared::pin_all) and
/// [`local::pin_all`](crate::local::pin_all) do.
///
/// It asks what [`Pins`] does, but nothing of the key's hash, and of the
/// placement only that it [`Serves`] the grain.
pub trait PinsAll<S: Silo, F: Flavor>: Pinned + Sized {
    /// Host the grain for every key, called `name` if it panics.
    fn pin_all(
        self,
        boot: &mut Boot<S>,
        config: HostConfig,
        name: &'static str,
    ) -> Host<Of<Self>, S>;
}

impl<F, G, S> PinsAll<S, F> for G
where
    F: Spawns<S::Binding> + MakesOn<S, PinnedJob<G, S>>,
    G: Pinned,
    <Of<G> as GrainInterface>::Placement: Serves<S, Of<G>, F>,
    S: Silo,
{
    fn pin_all(self, boot: &mut Boot<S>, config: HostConfig, name: &'static str) -> Host<Of<G>, S> {
        pin_all_by::<F, G, S>(boot, config, name, self, F::task)
    }
}

/// Host `grain` for every key, in the task that `make` makes, called `name` if
/// it panics.
pub(crate) fn pin_all_by<F, G, S>(
    boot: &mut Boot<S>,
    config: HostConfig,
    name: &'static str,
    grain: G,
    make: impl FnOnce(PinnedJob<G, S>) -> F::Boxed<()> + 'static,
) -> Host<Of<G>, S>
where
    F: Spawns<S::Binding>,
    G: Pinned,
    <Of<G> as GrainInterface>::Placement: Serves<S, Of<G>, F>,
    S: Silo,
{
    <<Of<G> as GrainInterface>::Placement as Serves<S, Of<G>, F>>::pinned(boot);
    let (mailbox, lane, backlog) = Backlog::open(config.mailbox, boot.asks());
    spawn_at_boot::<F, S>(boot, move |silo| {
        make(PinnedJob(PinnedLoop::new(silo, name, None, grain, backlog)))
    });
    let lanes = Lanes {
        any: lane,
        ..Lanes::default()
    };
    Host::pinned(HashMap::new(), Some(mailbox)).with_lanes(lanes)
}

/// A grain that flavour `F` pools on silo `S`, as
/// [`shared::pool`](crate::shared::pool) and
/// [`local::pool`](crate::local::pool) do.
///
/// It asks what [`Pins`] does, and that the grain is [`Default`].
pub trait Pools<S: Silo, F: Flavor>: Pinned {
    /// Host a pool for each of `keys`.
    fn pool(
        boot: &mut Boot<S>,
        config: PoolConfig,
        keys: impl IntoIterator<Item = Key<Self>>,
    ) -> Host<Of<Self>, S>;
}

impl<F, G, S> Pools<S, F> for G
where
    F: Spawns<S::Binding> + MakesOn<S, PoolJob<G, S>>,
    G: Pinned,
    <Of<G> as GrainInterface>::Placement: Seeks<S, Of<G>, F>,
    Key<G>: Hash,
    S: Silo,
{
    fn pool(
        boot: &mut Boot<S>,
        config: PoolConfig,
        keys: impl IntoIterator<Item = Key<G>>,
    ) -> Host<Of<G>, S> {
        pool_by::<F, G, S>(boot, config, keys, F::task)
    }
}

/// Host a pool for each of `keys`, in the task that `make` makes.
pub(crate) fn pool_by<F, G, S>(
    boot: &mut Boot<S>,
    config: PoolConfig,
    keys: impl IntoIterator<Item = Key<G>>,
    make: impl FnOnce(PoolJob<G, S>) -> F::Boxed<()> + Copy + 'static,
) -> Host<Of<G>, S>
where
    F: Spawns<S::Binding>,
    G: Pinned,
    <Of<G> as GrainInterface>::Placement: Seeks<S, Of<G>, F>,
    Key<G>: Hash,
    S: Silo,
{
    let start = move |silo: &SiloHandle<S>, key, (), backlog: Requests<G, S>| {
        make(PoolJob(PoolLoop {
            key,
            members: config.members,
            backlog: backlog.serving(silo),
            silo: silo.waiting(),
        }))
    };
    let keys = keys.into_iter().map(|key| (key, ()));
    host_keys::<F, G, S, ()>(boot, config.mailbox, &config.elsewhere(), keys, start).pooled()
}

/// Host a grain for each of `keys`, running the task `start` makes of the key
/// and what is beside it once the silo is shared. `elsewhere` holds the
/// settings for reaching other keys.
fn host_keys<F, G, S, T>(
    boot: &mut Boot<S>,
    mailbox: Capacity,
    elsewhere: &HostConfig,
    keys: impl IntoIterator<Item = (Key<G>, T)>,
    start: impl FnOnce(&SiloHandle<S>, Key<G>, T, Requests<G, S>) -> F::Boxed<()> + Copy + 'static,
) -> Host<Of<G>, S>
where
    F: Spawns<S::Binding>,
    G: Grain,
    <Of<G> as GrainInterface>::Placement: Seeks<S, Of<G>, F>,
    Key<G>: Hash,
    S: Silo,
    T: 'static,
{
    <<Of<G> as GrainInterface>::Placement as Serves<S, Of<G>, F>>::pinned(boot);
    let elsewhere =
        <<Of<G> as GrainInterface>::Placement as Seeks<S, Of<G>, F>>::elsewhere(boot, elsewhere);
    let mut mailboxes = HashMap::new();
    let mut lanes = Lanes::default();
    for (key, beside) in keys {
        let (sender, lane, backlog) = Backlog::open(mailbox, boot.asks());
        mailboxes.insert(key.clone(), sender);
        lanes.keys.extend(lane.map(|lane| (key.clone(), lane)));
        spawn_at_boot::<F, S>(boot, move |silo| start(silo, key, beside, backlog));
    }
    Host::pinned_beside(mailboxes, elsewhere).with_lanes(lanes)
}

pub(super) mod shared {
    use super::*;
    #[cfg(doc)]
    use crate::activation::activators::shared::host_remote;
    use crate::binding::SendTask;
    use crate::binding::Spawn;

    /// Host pinned grains, each serving the grain of its key, and started
    /// once the silo is shared. Once the silo joins a cluster, it serves them
    /// to other silos, advertising their keys, unless their interface is
    /// placed [`SiloOnly`](teatro::SiloOnly), as [`Serves`] tells.
    ///
    /// Messages for other keys go to the silo that pins them, which the
    /// directory names, as from a silo that reaches the interface with
    /// [`host_remote`]; [`Seeks`] tells what that asks for. It takes one task
    /// more on a silo in a cluster. A silo without a network hands such
    /// messages back at once, as does any silo for an interface placed
    /// [`SiloOnly`](teatro::SiloOnly).
    pub fn pin<G: Pins<S, Shared>, S: Silo>(
        boot: &mut Boot<S>,
        config: HostConfig,
        grains: impl IntoIterator<Item = (Key<G>, G)>,
    ) -> Host<Of<G>, S> {
        G::pin(boot, config, grains)
    }

    /// Host one pinned grain serving every key of its interface, started once
    /// the silo is shared. Once the silo joins a cluster, it serves the grain
    /// to other silos, for every key, unless its interface is placed
    /// [`SiloOnly`](teatro::SiloOnly), as [`Serves`] tells.
    pub fn pin_all<G: PinsAll<S, Shared>, S: Silo>(
        boot: &mut Boot<S>,
        config: HostConfig,
        grain: G,
    ) -> Host<Of<G>, S> {
        grain.pin_all(boot, config, Of::<G>::NAME)
    }

    /// [`pin`](fn@pin), for a library that hosts a grain of its own on any
    /// silo: `make` makes the task of each grain.
    ///
    /// For [`pin`](fn@pin) the silo says how the task is made, with
    /// [`tasks!`](crate::tasks). A library cannot say it for silos it does not
    /// know, and its users cannot where the grain is private. So the library
    /// makes the task here, where the grain is known:
    ///
    /// ```text
    /// shared::pin_by(boot, config, shards, |job| Box::pin(job.run()))
    /// ```
    ///
    /// The bounds of the function that calls this say what of the silo must be
    /// `Send`, such as [`SharedRoute`](crate::SharedRoute) for the interface of
    /// the grain.
    pub fn pin_by<G, S>(
        boot: &mut Boot<S>,
        config: HostConfig,
        grains: impl IntoIterator<Item = (Key<G>, G)>,
        make: impl FnOnce(PinnedJob<G, S>) -> SendTask + Copy + 'static,
    ) -> Host<Of<G>, S>
    where
        G: Pinned,
        <Of<G> as GrainInterface>::Placement: Seeks<S, Of<G>, Shared>,
        Key<G>: Hash,
        S: Silo<Binding: Spawn>,
    {
        super::pin_by::<Shared, G, S>(boot, config, grains, make)
    }

    /// [`pin_all`], for a library that hosts a grain of its own on any silo:
    /// `make` makes its task, as [`pin_by`] tells.
    pub fn pin_all_by<G, S>(
        boot: &mut Boot<S>,
        config: HostConfig,
        grain: G,
        make: impl FnOnce(PinnedJob<G, S>) -> SendTask + 'static,
    ) -> Host<Of<G>, S>
    where
        G: Pinned,
        <Of<G> as GrainInterface>::Placement: Serves<S, Of<G>, Shared>,
        S: Silo<Binding: Spawn>,
    {
        super::pin_all_by::<Shared, G, S>(boot, config, Of::<G>::NAME, grain, make)
    }

    /// A pinned grain that [`pin_all`] can host on silo `S`: the bound that
    /// lets code generic over the grain host it.
    pub trait PinAll<S: Silo>: PinsAll<S, Shared> {
        /// See [`pin_all`].
        fn hosted(self, boot: &mut Boot<S>, config: HostConfig) -> Host<Of<Self>, S> {
            pin_all(boot, config, self)
        }
    }

    impl<G: PinsAll<S, Shared>, S: Silo> PinAll<S> for G {}

    /// Host a pool of up to [`PoolConfig::members`] grains of type `G` for
    /// each key in `keys`, started once the silo is shared.
    ///
    /// The requests of a key queue in one mailbox, and an idle member takes
    /// the next one, answering its caller itself. A request that finds no
    /// member idle starts one while the pool has room, and otherwise waits. A
    /// member is built with `Default` and runs
    /// [`Activated`](teatro::Activated) first, when its grain asks to; if that
    /// turn fails, the request that started it is answered with no reply and
    /// the next one tries again. Members stay whatever their later turns
    /// return.
    ///
    /// Once the silo joins a cluster, it serves the pools to other silos,
    /// advertising their keys, unless their interface is placed
    /// [`SiloOnly`](teatro::SiloOnly), as [`Serves`] tells. Messages for other
    /// keys go to the silo that pools them, as [`pin`](fn@pin) tells.
    pub fn pool<G: Pools<S, Shared>, S: Silo>(
        boot: &mut Boot<S>,
        config: PoolConfig,
        keys: impl IntoIterator<Item = Key<G>>,
    ) -> Host<Of<G>, S> {
        G::pool(boot, config, keys)
    }

    /// Host the silo's spawner grain, which starts every activation of grains
    /// hosted with this flavor.
    pub fn spawner<S: Silo>(boot: &mut Boot<S>, config: HostConfig) -> Host<SpawnApi<SendTask>, S>
    where
        Spawner<SendTask>: PinsAll<S, Shared>,
    {
        Spawner::default().pin_all(boot, config, "the spawner")
    }

    /// Host the silo's pool for work that holds its thread, which grains and
    /// clients hand it through
    /// [`Blocking`](teatro::messaging::Blocking); a silo routes
    /// [`BlockingApi`] to it. The page of
    /// [messages](teatro::messaging#work-that-holds-its-thread) says how to use
    /// it, and what it holds up on embassy.
    ///
    /// Up to [`PoolConfig::members`] pieces of work run at once, on the threads
    /// the binding [has for them](crate::binding::Binding::block), and
    /// [`PoolConfig::mailbox`] more wait. An executor may have a limit of its
    /// own, such as tokio's `max_blocking_threads`.
    pub fn blocking<S: Silo>(boot: &mut Boot<S>, config: PoolConfig) -> Host<BlockingApi, S>
    where
        Blocker: Pools<S, Shared>,
    {
        pool::<Blocker, S>(boot, config, [()])
    }
}

pub(super) mod local {
    use super::*;
    use crate::binding::LocalTask;

    /// [`shared::pin`](crate::shared::pin), for grains that stay on the
    /// current thread.
    pub fn pin<G: Pins<S, Local>, S: Silo>(
        boot: &mut Boot<S>,
        config: HostConfig,
        grains: impl IntoIterator<Item = (Key<G>, G)>,
    ) -> Host<Of<G>, S> {
        G::pin(boot, config, grains)
    }

    /// [`shared::pin_all`](crate::shared::pin_all), for a grain that stays on
    /// the current thread.
    pub fn pin_all<G: PinsAll<S, Local>, S: Silo>(
        boot: &mut Boot<S>,
        config: HostConfig,
        grain: G,
    ) -> Host<Of<G>, S> {
        grain.pin_all(boot, config, Of::<G>::NAME)
    }

    /// A pinned grain that [`pin_all`] can host on silo `S`: the bound that
    /// lets code generic over the grain host it.
    pub trait PinAll<S: Silo>: PinsAll<S, Local> {
        /// See [`pin_all`].
        fn hosted(self, boot: &mut Boot<S>, config: HostConfig) -> Host<Of<Self>, S> {
            pin_all(boot, config, self)
        }
    }

    impl<G: PinsAll<S, Local>, S: Silo> PinAll<S> for G {}

    /// [`shared::pool`](crate::shared::pool), for grains that stay on the
    /// current thread.
    pub fn pool<G: Pools<S, Local>, S: Silo>(
        boot: &mut Boot<S>,
        config: PoolConfig,
        keys: impl IntoIterator<Item = Key<G>>,
    ) -> Host<Of<G>, S> {
        G::pool(boot, config, keys)
    }

    /// Host the silo's spawner grain, which starts every activation of grains
    /// hosted with this flavor.
    pub fn spawner<S: Silo>(boot: &mut Boot<S>, config: HostConfig) -> Host<SpawnApi<LocalTask>, S>
    where
        Spawner<LocalTask>: PinsAll<S, Local>,
    {
        Spawner::default().pin_all(boot, config, "the spawner")
    }

    /// [`shared::blocking`](crate::shared::blocking), for a silo running
    /// local grains, which use
    /// [`Blocking`](teatro::messaging::Blocking).
    pub fn blocking<S: Silo>(boot: &mut Boot<S>, config: PoolConfig) -> Host<BlockingApi, S>
    where
        Blocker: Pools<S, Local>,
    {
        pool::<Blocker, S>(boot, config, [()])
    }
}

#[cfg(test)]
mod tests {
    use teatro::Dispatch;
    use teatro::Grain;
    use teatro::NoReply;
    use teatro::Pinned;
    use teatro::Worker;

    use super::PinnedLoop;
    use crate::cluster::Probe;
    use crate::flavor::Job;
    use crate::flavor::Local;

    #[teatro::interface(name = "test.pinned.ballast", version = 1, key = (), placement = Worker)]
    trait BallastApi {}

    /// A grain of `N` bytes.
    #[derive(Dispatch)]
    struct Ballast<const N: usize>([u8; N]);

    impl<const N: usize> Default for Ballast<N> {
        fn default() -> Self {
            Self([0; N])
        }
    }

    impl<const N: usize> Grain for Ballast<N> {
        type Interface = BallastApi;
        type Error = NoReply;
    }

    impl<const N: usize> Pinned for Ballast<N> {}

    /// The size of what `run` returns.
    fn size<T, R>(_run: impl FnOnce(T) -> R) -> usize {
        size_of::<R>()
    }

    const BALLAST: usize = 4096;

    /// The compiler gives a grain that a future takes in and keeps two places
    /// there. Each future around that one would add another, for as long as the
    /// silo runs.
    #[test]
    fn the_task_of_a_pinned_grain_has_no_third_place_for_it() {
        let small = size(<PinnedLoop<Ballast<0>, Probe> as Job<Local>>::run);
        let large = size(<PinnedLoop<Ballast<BALLAST>, Probe> as Job<Local>>::run);
        assert!(large - small <= 2 * BALLAST, "{large} and {small} bytes");
    }
}
