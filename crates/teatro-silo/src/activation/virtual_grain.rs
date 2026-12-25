//! Virtual grains: their activation loop, and hosting them.

use alloc::boxed::Box;
use core::future::Future;
use core::future::poll_fn;
use core::hash::Hash;
use core::marker::PhantomData;
use core::pin::pin;
use core::task::Poll;
use core::time::Duration;

use derive_where::derive_where;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Pinned;
use teatro::Virtual;
use teatro::runtime::Access;
use teatro::runtime::Dispatch;
use teatro::system::ETag;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;

use crate::activation::ACTIVATED;
use crate::activation::Key;
use crate::activation::Of;
use crate::activation::activators::Activates;
use crate::activation::activators::Activating;
use crate::activation::activators::activated;
use crate::activation::ending::Ending;
use crate::activation::fence::Fenceable;
use crate::activation::fence::Fencing;
use crate::activation::in_span;
use crate::activation::persist::Storage;
use crate::activation::persist::Unsaved;
use crate::activation::pinned::PinnedJob;
use crate::activation::pinned::PinsAll;
use crate::activation::stored_turns::StoredTurns;
use crate::activation::turns::Turns;
use crate::activator::Mode;
use crate::binding::Binding as _;
use crate::binding::Channels;
use crate::binding::Route;
use crate::binding::Silo;
use crate::cluster::Serves;
use crate::config::HostConfig;
use crate::context::Cx;
use crate::context::Responder;
use crate::crash::fatal;
use crate::crash::fatal_call;
use crate::delivery::refuse;
use crate::flavor::Carries;
use crate::flavor::Crosses;
use crate::flavor::Flavor;
use crate::flavor::Job;
use crate::flavor::Local;
use crate::flavor::MakesOn;
use crate::flavor::Reaches;
use crate::flavor::Runs;
use crate::flavor::Shared;
use crate::handle::SiloHandle;
use crate::handle::Waiting;
use crate::host::Ask;
use crate::host::Boot;
use crate::host::ChannelsOf;
use crate::host::Done;
use crate::host::Envelope;
use crate::host::Finished;
use crate::host::Host;
use crate::host::Inbox;
use crate::host::Lineage;
use crate::host::Mail;
use crate::host::Stop;
use crate::placement::Placed;
use crate::stored::Stored;
use crate::stored::StoredConfig;
use crate::stored::Stores;
use crate::unrun::Unread;
use crate::unrun::Unrun;

/// Wait until the activation that `after` follows has ended.
async fn follow<S: Silo>(after: Option<Finished<S>>) {
    if let Some(mut finished) = after {
        let _ended = ChannelsOf::<S>::recv(&mut finished).await;
    }
}

/// What an activation does next.
enum Next<I: GrainInterface, S: Silo, R = <I as GrainInterface>::Request> {
    /// Run this request.
    Request(Envelope<I, S, R>),
    /// Save the deferred turns: they waited long enough.
    Flush,
    /// The inbox is closed and empty.
    Ended,
    /// The silo was fenced: take no more requests, and serve
    /// nothing more once the fence's deadline passed.
    Fenced,
}

/// What woke an activation waiting for its next request.
enum Woke<I: GrainInterface, S: Silo, R> {
    Arrived(Option<Envelope<I, S, R>>),
    Asked(Option<Done<S>>),
    Elapsed,
    Fenced,
}

/// Whether an activation still listens for a request to
/// retire, and the drain it holds until it ends once asked.
struct Retiring<S: Silo> {
    stop: Stop<S>,
    listening: bool,
    held: Option<Done<S>>,
}

impl<S: Silo> Retiring<S> {
    /// Retire for the drain that `done` tells once the activation
    /// ended: `inbox` takes no more.
    fn retire<T: 'static>(
        &mut self,
        done: Done<S>,
        inbox: &mut <ChannelsOf<S> as Channels>::Receiver<T>,
        closed: &mut bool,
    ) {
        self.listening = false;
        self.held = Some(done);
        ChannelsOf::<S>::close(inbox);
        *closed = true;
    }

    /// Whether a drain asked, taking in without waiting whether
    /// one did meanwhile.
    fn asked<T: 'static>(
        &mut self,
        inbox: &mut <ChannelsOf<S> as Channels>::Receiver<T>,
        closed: &mut bool,
    ) -> bool {
        if self.listening
            && let Some(done) = ChannelsOf::<S>::try_recv(&mut self.stop)
        {
            self.retire(done, inbox, closed);
        }
        self.held.is_some()
    }
}

/// The next request for an activation reading `inbox`, or
/// [`Next::Flush`] once `flush_at` passes first. Past the idle
/// timeout of `I` without a request, or once asked to retire,
/// the inbox is closed and only what was already queued comes,
/// then [`Next::Ended`]. As `fence` tells that the silo was
/// fenced, and once the fence's deadline passed, comes
/// [`Next::Fenced`].
async fn next_request<I, S>(
    silo: &SiloHandle<S>,
    inbox: &mut Inbox<I, S, Mail<I, S>>,
    closed: &mut bool,
    flush_at: Option<Duration>,
    retiring: &mut Retiring<S>,
    fence: &mut Fencing<S>,
) -> Next<I, S, Mail<I, S>>
where
    I: GrainInterface<Key: Hash>,
    S: Route<I>,
{
    loop {
        let idle = <S as Route<I>>::host(silo).idle().filter(|_| !*closed);
        let flush_in = flush_at.map(|at| at.saturating_sub(silo.binding().now()));
        let (wait, flushing) = match (flush_in, idle) {
            (Some(flush), Some(idle)) if idle < flush => (Some(idle), false),
            (Some(flush), _) => (Some(flush), true),
            (None, idle) => (idle, false),
        };
        let listening = retiring.listening && !*closed;
        let mut timeout = pin!(wait.map(|wait| silo.binding().sleep(wait)));
        let stop = &mut retiring.stop;
        let woke = poll_fn(|cx| {
            if fence.poll(silo, cx).is_ready() {
                return Poll::Ready(Woke::Fenced);
            }
            if let Poll::Ready(next) = ChannelsOf::<S>::poll_recv(inbox, cx) {
                return Poll::Ready(Woke::Arrived(next));
            }
            if listening && let Poll::Ready(asked) = ChannelsOf::<S>::poll_recv(stop, cx) {
                return Poll::Ready(Woke::Asked(asked));
            }
            if let Some(timeout) = timeout.as_mut().as_pin_mut()
                && timeout.poll(cx).is_ready()
            {
                return Poll::Ready(Woke::Elapsed);
            }
            Poll::Pending
        })
        .await;
        match woke {
            Woke::Arrived(next) => return next.map_or(Next::Ended, Next::Request),
            Woke::Fenced => return Next::Fenced,
            Woke::Elapsed if flushing => return Next::Flush,
            Woke::Asked(None) => retiring.listening = false,
            Woke::Asked(Some(done)) => retiring.retire(done, inbox, closed),
            Woke::Elapsed => {
                ChannelsOf::<S>::close(inbox);
                *closed = true;
            }
        }
    }
}

/// A request for a virtual grain `G`.
type Asked<G, S> = Envelope<Of<G>, S, Mail<Of<G>, S>>;

/// One that did not run yet, and is refused when it is dropped.
type Unserved<'a, G, S> = Unrun<'a, Of<G>, S, Mail<Of<G>, S>>;

/// What the task of an activation works on, in one place that its steps
/// borrow.
struct Live<'a, F, G: Grain, S: Route<Of<G>>> {
    silo: &'a SiloHandle<S>,
    /// The grain and its tag, once loaded: `None` again when a store refused
    /// it, and the activation must end.
    kept: Option<(G, Option<ETag>)>,
    /// What the grain asked to handle before any other request.
    first: Option<Asked<G, S>>,
    /// The write that ended a batch of reads.
    held: Option<Unserved<'a, G, S>>,
    unread: Unread<Of<G>, S, Mail<Of<G>, S>>,
    /// Whether its inbox takes no more.
    closed: bool,
    unsaved: Unsaved,
    /// Whether any request was served.
    served: bool,
    retiring: Retiring<S>,
    fence: Fencing<S>,
    /// The context of its turns.
    cx: Option<Cx<S, Of<G>>>,
    flavor: PhantomData<F>,
}

impl<F, G, S> Live<'_, F, G, S>
where
    F: Runs<G, S, Mailbox = Mail<Of<G>, S>> + Reaches<StoreApi<G>, S, Mail<StoreApi<G>, S>>,
    G: Virtual,
    S: Route<Of<G>> + Route<StoreApi<G>>,
    Key<G>: Hash,
{
    /// What to do next: end once a fence's deadline passed, flush what waited
    /// long enough, or serve the first request, the one held back, or the next
    /// one to arrive.
    async fn next(&mut self) -> Next<Of<G>, S, Mail<Of<G>, S>> {
        if self.fence.absorb() || (self.fence.fenced() && !self.closed) {
            ChannelsOf::<S>::close(&mut self.unread.inbox);
            self.closed = true;
        }
        if self.fence.lapsed(self.silo) {
            return Next::Fenced;
        }
        if self.unsaved.due(self.silo) {
            return Next::Flush;
        }
        if let Some(envelope) = self
            .first
            .take()
            .or_else(|| self.held.take().map(Unrun::take))
        {
            return Next::Request(envelope);
        }
        next_request::<Of<G>, S>(
            self.silo,
            &mut self.unread.inbox,
            &mut self.closed,
            self.unsaved.until,
            &mut self.retiring,
            &mut self.fence,
        )
        .await
    }

    /// Serve the grain `id` until it must end, and save what it deferred.
    /// Whether it lost any of that.
    async fn serve(&mut self, id: &GrainId<Of<G>>) -> bool {
        let silo = self.silo;
        while self.kept.is_some() {
            let starting = self.first.is_some();
            let mut envelope = match self.next().await {
                Next::Request(envelope) => envelope,
                Next::Flush => {
                    self.flush(id).await;
                    continue;
                }
                Next::Fenced if !self.fence.lapsed(silo) => continue,
                Next::Ended | Next::Fenced => break,
            };
            if let Some(attempt) = envelope.take_attempt() {
                let Some(kept) = self.kept.take() else { break };
                let ending = (&mut self.fence, || {
                    self.retiring
                        .asked(&mut self.unread.inbox, &mut self.closed)
                });
                let attempting = StoredTurns::<F, G, S>::attempt_turn(
                    silo,
                    &mut self.cx,
                    id,
                    kept,
                    &mut self.unsaved,
                    ending,
                    (attempt, envelope),
                );
                let (ran, kept) = Box::pin(attempting).await;
                self.served |= ran;
                self.kept = kept;
                continue;
            }
            self.served |= !starting;
            if envelope.expired(silo) {
                refuse(silo, envelope);
                continue;
            }
            if F::access(&envelope.request) == Access::Read {
                let Some((grain, _)) = &self.kept else { break };
                let mut source = Fenceable {
                    inbox: &mut self.unread.inbox,
                    fence: &mut self.fence,
                };
                let write = Turns::<F, G, S>::read_batch::<Mail<Of<G>, S>, _>(
                    silo,
                    &mut self.cx,
                    grain,
                    ((), envelope),
                    &mut source,
                )
                .await;
                self.held = write.map(|((), envelope)| Unrun::new(silo, envelope));
                continue;
            }
            let Some(kept) = self.kept.take() else { break };
            let turn = in_span(silo, envelope, |envelope| {
                StoredTurns::<F, G, S>::write_turn(
                    silo,
                    &mut self.cx,
                    id,
                    kept,
                    &mut self.unsaved,
                    &mut self.fence,
                    envelope,
                )
            });
            self.kept = turn.await;
        }
        let Some((grain, tag)) = self.kept.take() else {
            return self.unsaved.lost();
        };
        let unsaved = core::mem::take(&mut self.unsaved);
        Storage::<F, G, S>::save_deferred(silo, id, grain, tag, unsaved, &mut self.fence).await
    }

    /// Save the turns that were deferred.
    async fn flush(&mut self, id: &GrainId<Of<G>>) {
        if let Some((grain, tag)) = self.kept.take() {
            let (unsaved, fence) = (&mut self.unsaved, &mut self.fence);
            self.kept = Storage::<F, G, S>::flush(self.silo, id, grain, tag, unsaved, fence).await;
        }
    }
}

/// The task of one activation of a virtual grain `G`.
struct Activation<G: Grain, S: Route<Of<G>>> {
    key: Key<G>,
    unread: Unread<Of<G>, S, Mail<Of<G>, S>>,
    lineage: Lineage<S>,
    silo: Waiting<S>,
}

impl<F, G, S> Job<F> for Activation<G, S>
where
    F: Runs<G, S, Mailbox = Mail<Of<G>, S>>
        + Reaches<Of<G>, S, Mail<Of<G>, S>>
        + Reaches<StoreApi<G>, S, Mail<StoreApi<G>, S>>
        + Crosses<S>
        + Carries<Ask<S>, ChannelsOf<S>>,
    G: Virtual,
    S: Route<Of<G>> + Route<StoreApi<G>>,
    Key<G>: Hash,
{
    type Output = ();

    fn run(self) -> impl Future<Output = ()> + 'static {
        let Self {
            key,
            unread,
            lineage,
            silo,
        } = self;
        let Lineage {
            after,
            done,
            generation,
            stop,
            fence,
        } = lineage;
        fatal(Of::<G>::NAME, async move {
            let Some(silo) = silo.hold() else { return };
            let silo = &silo;
            let mut live = Live::<F, G, S> {
                silo,
                kept: None,
                first: None,
                held: None,
                unread,
                closed: false,
                unsaved: Unsaved::default(),
                served: false,
                retiring: Retiring {
                    stop,
                    listening: true,
                    held: None,
                },
                fence: Fencing::new(fence),
                cx: None,
                flavor: PhantomData,
            };
            follow::<S>(after).await;
            let id = GrainId::<Of<G>>::new(key.clone());
            live.kept = Storage::<F, G, S>::load(silo, &id).await;
            if live.kept.is_none() {
                let nothing =
                    Ending::<F, Of<G>, S>::unserved(silo, &key, live.unread, None, false, false)
                        .await;
                Ending::<F, Of<G>, S>::end(silo, key, done, generation, nothing, false).await;
                drop(live.retiring);
                return;
            }
            #[cfg(feature = "tracing")]
            tracing::debug!(
                target: crate::trace::GRAIN,
                grain = Of::<G>::NAME,
                ?key,
                new = live.kept.as_ref().is_some_and(|(_, tag)| tag.is_none()),
                "grain activated"
            );
            live.first = fatal_call(Of::<G>::NAME, F::activated)
                .map(|request| Envelope::request(key.clone(), request, Some(ACTIVATED)));
            let lost = live.serve(&id).await;
            let fenced = live.fence.heard();
            let leftovers = Ending::<F, Of<G>, S>::unserved(
                silo,
                &key,
                live.unread,
                live.held,
                live.served,
                fenced,
            )
            .await;
            Ending::<F, Of<G>, S>::retire(silo, key, done, generation, leftovers, lost).await;
            drop(live.retiring);
        })
    }
}

/// The work of one activation of the virtual grain `G` on silo `S`: loading it,
/// its turns, and saving it.
///
/// The silo gets it through [`MakesTask`](crate::part::MakesTask).
#[derive_where(Debug)]
pub struct VirtualJob<G: Grain, S: Route<Of<G>>>(#[derive_where(skip)] Activation<G, S>);

impl<G: Grain, S: Route<Of<G>>> VirtualJob<G, S> {
    pub(crate) fn new(
        silo: &SiloHandle<S>,
        key: Key<G>,
        inbox: Inbox<Of<G>, S, Mail<Of<G>, S>>,
        lineage: Lineage<S>,
    ) -> Self {
        Self(Activation {
            key,
            unread: Unread::new(silo, inbox),
            lineage,
            silo: silo.waiting(),
        })
    }

    /// Runs the activation until it retires. The future is `Send` if the grain
    /// and its key are `Send` and `Sync`, and what its handlers hold is `Send`.
    pub fn run(self) -> impl Future<Output = ()> + 'static
    where
        G: Virtual + Dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>,
        S: Route<Of<G>, Mail = G::Mailbox> + Route<StoreApi<G>>,
        Key<G>: Hash,
    {
        Job::<Local>::run(self.0)
    }
}

/// The virtual grains of this crate run as jobs of [`Shared`] on a shared silo,
/// and so wait for room as [`Carries`] does for it: where any silo may run the
/// job, the compiler knows no other way of waiting to be `Send`.
impl<F, G, S> Job<F> for VirtualJob<G, S>
where
    F: Runs<G, S, Mailbox = Mail<Of<G>, S>>
        + Reaches<Of<G>, S, Mail<Of<G>, S>>
        + Reaches<StoreApi<G>, S, Mail<StoreApi<G>, S>>
        + Crosses<S>
        + Carries<Ask<S>, ChannelsOf<S>>,
    G: Virtual,
    S: Route<Of<G>> + Route<StoreApi<G>>,
    Key<G>: Hash,
{
    type Output = ();

    fn run(self) -> impl Future<Output = ()> + 'static {
        Job::<F>::run(self.0)
    }
}

/// The work of the pinned grain that stores the virtual grains `G` of silo `S`
/// where `P` says.
///
/// The silo gets it through [`MakesTask`](crate::part::MakesTask). It is a
/// [`PinnedJob`] that names `G` and `P` instead of the store itself, which lets
/// the compiler tell it from the other jobs of a silo that is generic over `P`.
#[derive_where(Debug)]
pub struct StoreJob<G: Virtual, P: Stores<G, Grain: Grain>, S: Silo>(PinnedJob<P::Grain, S>);

impl<G: Virtual, P: Stores<G, Grain: Grain>, S: Silo> StoreJob<G, P, S> {
    pub(crate) fn new(job: PinnedJob<P::Grain, S>) -> Self {
        Self(job)
    }

    /// Runs the store as long as its silo does. The future is `Send` if the
    /// store is `Send` and `Sync`, and what its handlers hold is `Send`.
    pub fn run(self) -> impl Future<Output = ()> + 'static
    where
        P::Grain: Pinned + Dispatch<Cx<S, Of<P::Grain>>, Responder<S, Of<P::Grain>>>,
    {
        self.0.run()
    }
}

impl<F, G, P, S> Job<F> for StoreJob<G, P, S>
where
    F: Runs<P::Grain, S>,
    G: Virtual,
    P: Stores<G, Grain: Pinned> + 'static,
    S: Silo,
{
    type Output = ();

    fn run(self) -> impl Future<Output = ()> + 'static {
        Job::<F>::run(self.0)
    }
}

/// Refuse to start a silo that sends to `G` through a persistent channel when
/// `G` keeps nothing of what it settled.
fn settles<G, S>(
    silo: &SiloHandle<S>,
) -> Result<Option<crate::channel::Routed<S>>, crate::host::NotStarted>
where
    G: Virtual,
    S: Route<Of<G>>,
{
    let routed = <S as Route<Of<G>>>::channel(silo).is_some();
    if routed && fatal_call(Of::<G>::NAME, || G::default().settled().is_none()) {
        return Err(crate::host::NotStarted::Unsettled {
            interface: Of::<G>::NAME,
        });
    }
    Ok(None)
}

/// A virtual grain that flavour `F` hosts on silo `S`, as
/// [`shared::host_virtual`](crate::shared::host_virtual) and
/// [`local::host_virtual`](crate::local::host_virtual) do: the bound that lets
/// code generic over the grain or the silo call them.
///
/// Every [`Virtual`] grain is one whose requests `F` dispatches, as what the
/// silo's route of its interface carries, whose key is [`Hash`] and whose
/// placement [`Serves`] it, on a silo that also routes its [`StoreApi`] and
/// the [`SpawnApi`] of `F` and whose binding runs the tasks of `F`. For
/// [`Shared`](crate::Shared) the silo also makes the task of the grain, as
/// [`tasks!`](crate::tasks) says, which asks that what both hold is `Send`.
pub trait HostsVirtual<S: Silo, F: Flavor>: Sized {
    /// The interface of the grain.
    type Interface: GrainInterface;

    /// What the silo's route of the grain's interface carries.
    type Mail: 'static;

    /// Host activations of the grain.
    fn host_virtual(boot: &mut Boot<S>, config: HostConfig)
    -> Host<Self::Interface, S, Self::Mail>;
}

impl<F, G, S> HostsVirtual<S, F> for G
where
    F: Activates<Of<G>, S>
        + MakesOn<S, VirtualJob<G, S>>
        + Reaches<Of<G>, S, Mail<Of<G>, S>>
        + Crosses<S>
        + Carries<Ask<S>, ChannelsOf<S>>,
    G: Virtual,
    <Of<G> as GrainInterface>::Placement: Placed<S, Of<G>> + Serves<S, Of<G>, F>,
    Key<G>: Hash,
    S: Route<Of<G>> + Route<StoreApi<G>> + Route<SpawnApi<F::Boxed<()>>>,
{
    type Interface = Of<G>;
    type Mail = Mail<Of<G>, S>;

    fn host_virtual(boot: &mut Boot<S>, config: HostConfig) -> Host<Of<G>, S, Mail<Of<G>, S>> {
        virtual_by::<F, G, S>(boot, config, |silo, key, inbox, lineage| {
            <F as MakesOn<S, _>>::task(VirtualJob::<G, S>::new(silo, key, inbox, lineage))
        })
    }
}

/// Host activations of `G`, each the task that `activate` makes.
pub(crate) fn virtual_by<F, G, S>(
    boot: &mut Boot<S>,
    config: HostConfig,
    activate: Activating<F, Of<G>, S>,
) -> Host<Of<G>, S, Mail<Of<G>, S>>
where
    F: Activates<Of<G>, S>
        + Reaches<Of<G>, S, Mail<Of<G>, S>>
        + Crosses<S>
        + Carries<Ask<S>, ChannelsOf<S>>,
    G: Virtual,
    <Of<G> as GrainInterface>::Placement: Placed<S, Of<G>> + Serves<S, Of<G>, F>,
    Key<G>: Hash,
    S: Route<Of<G>> + Route<SpawnApi<F::Boxed<()>>>,
{
    boot.route(settles::<G, S>);
    let host = activated::<F, Of<G>, S>(boot, activate, Mode::PerKey, &config);
    boot.on_retire(|silo, until, last| {
        let silo = silo.clone();
        Box::pin(async move { Ending::<F, Of<G>, S>::drain(&silo, until, last).await })
    });
    host
}

/// [`shared::host_stored`](crate::shared::host_stored) and
/// [`local::host_stored`](crate::local::host_stored), for flavour `F`.
pub(crate) fn stored<F, G, S, P>(
    boot: &mut Boot<S>,
    config: StoredConfig,
    stores: P,
) -> Stored<G, S, G::Mail>
where
    F: Flavor,
    G: Virtual + HostsVirtual<S, F, Interface = Of<G>>,
    S: Silo,
    P: Stores<G, Grain: PinsAll<S, F, Interface = StoreApi<G>>>,
{
    stored_by(
        boot,
        config,
        stores,
        G::host_virtual,
        |boot, config, store| store.pin_all(boot, config, <StoreApi<G>>::NAME),
    )
}

/// Host virtual grains with `grains`, and their store with `store`.
pub(crate) fn stored_by<G, S, P, M>(
    boot: &mut Boot<S>,
    config: StoredConfig,
    stores: P,
    grains: impl FnOnce(&mut Boot<S>, HostConfig) -> Host<Of<G>, S, M>,
    store: impl FnOnce(&mut Boot<S>, HostConfig, P::Grain) -> Host<StoreApi<G>, S>,
) -> Stored<G, S, M>
where
    G: Virtual,
    S: Silo,
    P: Stores<G>,
    M: 'static,
{
    let grains = grains(boot, config.grains).stored(stores.outlives_silo());
    let store = store(boot, config.store, stores.grain());
    Stored { grains, store }
}

pub(super) mod shared {
    use super::*;
    #[cfg(doc)]
    use crate::cluster::shared::network;

    /// Host virtual grains of type `G`: activated on demand by an activator
    /// grain, where their placement allows, started by the silo's spawner
    /// grain, and persisted through its `StoreApi<G>`.
    ///
    /// What a grain's state does when the grain is next activated on another
    /// silo depends on that store. If the silos share it, as they do a NATS
    /// key-value bucket, the grain loads what it saved. If each silo has its
    /// own, as with [`MemoryStores`](crate::MemoryStores), the grain starts
    /// from `Default` there and its stored value waits on the old silo. This
    /// holds after a drain, a fence, a crash and an idle retirement, because a
    /// retired activation releases its claim and the next message may
    /// activate the grain on another silo. Grains that cannot leave their silo
    /// are not affected.
    ///
    /// A grain placed [`NextTo`](teatro::NextTo) a capability is only
    /// activated for keys the silo pins that capability for; messages to
    /// other keys are handed back undelivered.
    ///
    /// Once the silo joins a cluster with [`network`], it serves the grains to
    /// other silos: it advertises those its placement allows it to host, and
    /// decodes the requests for them that its links receive with the silo's
    /// codec, which must therefore decode every message of the interface that
    /// may cross silos.
    ///
    /// The silo's route of `G`'s interface carries `G`'s mailbox: a grain
    /// deriving `Interfaces` is routed `as Grain`, so that the silo decodes
    /// every message the grain stores for itself.
    pub fn host_virtual<G: HostsVirtual<S, Shared>, S: Silo>(
        boot: &mut Boot<S>,
        config: HostConfig,
    ) -> Host<G::Interface, S, G::Mail> {
        G::host_virtual(boot, config)
    }

    /// Host virtual grains of type `G`, as [`host_virtual`] does, together
    /// with their store: the grain `stores` hands out for `G`, pinned to
    /// serve the [`StoreApi<G>`] of every key.
    ///
    /// The silo routes the interface of `G` and its `StoreApi` through the two
    /// hosts returned.
    ///
    /// The store `stores` hands out decides whether the state of a grain
    /// follows it to another silo: it does only if the silos share the store,
    /// and not with [`MemoryStores`](crate::MemoryStores) or a database of one
    /// silo. See [`host_virtual`]. Whether the store outlives the silo is
    /// known to its grains through
    /// [`Host::store_outlives_silo`](crate::Host::store_outlives_silo).
    pub fn host_stored<G, S, P>(
        boot: &mut Boot<S>,
        config: StoredConfig,
        stores: P,
    ) -> Stored<G, S, G::Mail>
    where
        G: Virtual + HostsVirtual<S, Shared, Interface = Of<G>>,
        S: Silo,
        P: Stores<G, Grain: PinsAll<S, Shared, Interface = StoreApi<G>>>,
    {
        stored::<Shared, G, S, P>(boot, config, stores)
    }
}

pub(super) mod local {
    use super::*;

    /// [`shared::host_virtual`](crate::shared::host_virtual), for grains that
    /// stay on the current thread.
    pub fn host_virtual<G: HostsVirtual<S, Local>, S: Silo>(
        boot: &mut Boot<S>,
        config: HostConfig,
    ) -> Host<G::Interface, S, G::Mail> {
        G::host_virtual(boot, config)
    }

    /// [`shared::host_stored`](crate::shared::host_stored), for grains that
    /// stay on the current thread.
    pub fn host_stored<G, S, P>(
        boot: &mut Boot<S>,
        config: StoredConfig,
        stores: P,
    ) -> Stored<G, S, G::Mail>
    where
        G: Virtual + HostsVirtual<S, Local, Interface = Of<G>>,
        S: Silo,
        P: Stores<G, Grain: PinsAll<S, Local, Interface = StoreApi<G>>>,
    {
        stored::<Local, G, S, P>(boot, config, stores)
    }
}
