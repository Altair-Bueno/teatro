//! Virtual grains: their activation loop, and hosting them.

use alloc::boxed::Box;
use core::future::Future;
use core::future::poll_fn;
use core::hash::Hash;
use core::pin::pin;
use core::task::Poll;
use core::time::Duration;

use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Virtual;
use teatro::runtime::Access;
use teatro::runtime::Dispatch;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;

use crate::activation::ACTIVATED;
use crate::activation::Key;
use crate::activation::Of;
use crate::activation::activators::Activates;
use crate::activation::activators::activated;
use crate::activation::ending::Ending;
use crate::activation::fence::Fenceable;
use crate::activation::fence::Fencing;
use crate::activation::in_span;
use crate::activation::persist::Storage;
use crate::activation::persist::Unsaved;
use crate::activation::stored_turns::StoredTurns;
use crate::activation::turns::Turns;
use crate::activator::Mode;
use crate::binding::Binding as _;
use crate::binding::Channels;
use crate::binding::Route;
use crate::binding::SendTask;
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
use crate::flavor::Makes;
use crate::flavor::Reaches;
use crate::flavor::Runs;
use crate::flavor::Shared;
use crate::flavor::SharedRoute;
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
    silo: &'static S,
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
        let idle = Route::<I>::host(silo).idle().filter(|_| !*closed);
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

/// The task of one activation of a virtual grain `G`.
struct Activation<G: Grain, S: Route<Of<G>>> {
    silo: &'static S,
    key: Key<G>,
    inbox: Inbox<Of<G>, S, Mail<Of<G>, S>>,
    lineage: Lineage<S>,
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
            silo,
            key,
            mut inbox,
            lineage,
        } = self;
        fatal(Of::<G>::NAME, async move {
            let Lineage {
                after,
                done,
                generation,
                stop,
                fence,
            } = lineage;
            let mut retiring = Retiring::<S> {
                stop,
                listening: true,
                held: None,
            };
            let mut fence = Fencing::<S>::new(fence);
            follow::<S>(after).await;
            let id = GrainId::<Of<G>>::new(key.clone());
            let Some((mut grain, mut tag)) = Storage::<F, G, S>::load(silo, &id).await else {
                let nothing =
                    Ending::<F, Of<G>, S>::unserved(silo, &key, inbox, None, false, false).await;
                return Ending::<F, Of<G>, S>::end(silo, key, done, generation, nothing, false)
                    .await;
            };
            #[cfg(feature = "tracing")]
            tracing::debug!(
                target: crate::trace::GRAIN,
                grain = Of::<G>::NAME,
                ?key,
                new = tag.is_none(),
                "grain activated"
            );
            let mut first = fatal_call(Of::<G>::NAME, F::activated)
                .map(|request| Envelope::request(key.clone(), request, Some(ACTIVATED)));
            let mut held = None;
            let mut closed = false;
            let mut unsaved = Unsaved::default();
            let mut served = false;
            let lost = loop {
                if fence.absorb() || (fence.fenced() && !closed) {
                    ChannelsOf::<S>::close(&mut inbox);
                    closed = true;
                }
                let starting = first.is_some();
                let next = if fence.lapsed(silo) {
                    Next::Fenced
                } else if unsaved.due(silo) {
                    Next::Flush
                } else if let Some(envelope) = first.take().or_else(|| held.take()) {
                    Next::Request(envelope)
                } else {
                    next_request::<Of<G>, S>(
                        silo,
                        &mut inbox,
                        &mut closed,
                        unsaved.until,
                        &mut retiring,
                        &mut fence,
                    )
                    .await
                };
                let mut envelope = match next {
                    Next::Request(envelope) => envelope,
                    Next::Flush => {
                        match Storage::<F, G, S>::flush(
                            silo,
                            &id,
                            grain,
                            tag,
                            &mut unsaved,
                            &mut fence,
                        )
                        .await
                        {
                            Some((saved, new_tag)) => {
                                grain = saved;
                                tag = new_tag;
                                continue;
                            }
                            None => break unsaved.lost(),
                        }
                    }
                    Next::Fenced if !fence.lapsed(silo) => continue,
                    Next::Ended | Next::Fenced => {
                        break Storage::<F, G, S>::save_deferred(
                            silo, &id, grain, tag, unsaved, &mut fence,
                        )
                        .await;
                    }
                };
                if let Some(attempt) = envelope.take_attempt() {
                    let kept = (grain, tag);
                    let ending = (&mut fence, || retiring.asked(&mut inbox, &mut closed));
                    let attempting = StoredTurns::<F, G, S>::attempt_turn(
                        silo,
                        &id,
                        kept,
                        &mut unsaved,
                        ending,
                        attempt,
                        envelope,
                    );
                    let (ran, kept) = Box::pin(attempting).await;
                    served |= ran;
                    match kept {
                        Some(kept) => (grain, tag) = kept,
                        None => break unsaved.lost(),
                    }
                    continue;
                }
                served |= !starting;
                if envelope.expired(silo) {
                    refuse(silo, envelope);
                    continue;
                }
                if F::access(&envelope.request) == Access::Read {
                    let mut source = Fenceable {
                        inbox: &mut inbox,
                        fence: &mut fence,
                    };
                    let write = Turns::<F, G, S>::read_batch::<Mail<Of<G>, S>, _>(
                        silo,
                        &grain,
                        ((), envelope),
                        &mut source,
                    )
                    .await;
                    held = write.map(|((), envelope)| envelope);
                    continue;
                }
                let turn = in_span(silo, envelope, |envelope| {
                    StoredTurns::<F, G, S>::write_turn(
                        silo,
                        &id,
                        grain,
                        tag,
                        &mut unsaved,
                        &mut fence,
                        envelope,
                    )
                });
                match turn.await {
                    Some(kept) => (grain, tag) = kept,
                    None => break unsaved.lost(),
                }
            };
            let leftovers =
                Ending::<F, Of<G>, S>::unserved(silo, &key, inbox, held, served, fence.heard())
                    .await;
            Ending::<F, Of<G>, S>::retire(silo, key, done, generation, leftovers, lost).await;
            drop(retiring);
        })
    }
}

impl<G, S> Makes<Activation<G, S>> for Shared
where
    G: Virtual + Dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>> + Send,
    S: Route<Of<G>, Mail = G::Mailbox> + SharedRoute<Of<G>> + SharedRoute<StoreApi<G>>,
    Key<G>: Hash + Send + Sync,
{
    fn task(task: Activation<G, S>) -> SendTask {
        Box::pin(Job::<Self>::run(task))
    }
}

/// Refuse to start a silo that sends to `G` through a persistent channel when
/// `G` keeps nothing of what it settled.
fn settles<G, S>(
    silo: &'static S,
) -> Result<Option<crate::channel::Routed<S>>, crate::host::NotStarted>
where
    G: Virtual,
    S: Route<Of<G>>,
{
    let routed = Route::<Of<G>>::channel(silo).is_some();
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
/// [`Shared`](crate::Shared), what the grain and the silo hold must be `Send`
/// too. There is nothing to implement.
pub trait HostsVirtual<S: Route<Of<Self>>, F: Flavor>: Virtual {
    /// Host activations of the grain.
    fn host_virtual(boot: &mut Boot<S>, config: HostConfig)
    -> Host<Of<Self>, S, Mail<Of<Self>, S>>;
}

impl<F, G, S> HostsVirtual<S, F> for G
where
    F: Runs<G, S, Mailbox = Mail<Of<G>, S>>
        + Activates<Of<G>, S>
        + Makes<Activation<G, S>>
        + Reaches<Of<G>, S, Mail<Of<G>, S>>
        + Crosses<S>
        + Carries<Ask<S>, ChannelsOf<S>>,
    G: Virtual,
    <Of<G> as GrainInterface>::Placement: Placed<S, Of<G>> + Serves<S, Of<G>, F>,
    Key<G>: Hash,
    S: Route<Of<G>> + Route<StoreApi<G>> + Route<SpawnApi<F::Boxed<()>>>,
{
    fn host_virtual(boot: &mut Boot<S>, config: HostConfig) -> Host<Of<G>, S, Mail<Of<G>, S>> {
        boot.route(settles::<G, S>);
        let activate = |silo, key, inbox, lineage| {
            F::task(Activation::<G, S> {
                silo,
                key,
                inbox,
                lineage,
            })
        };
        let host = activated::<F, Of<G>, S>(boot, activate, Mode::PerKey, &config);
        boot.on_retire(Ending::<F, Of<G>, S>::drain);
        host
    }
}

pub(super) mod shared {
    use super::*;
    use crate::activation::pinned::shared::PinAll;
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
    pub fn host_virtual<G: HostsVirtual<S, Shared>, S: Route<Of<G>>>(
        boot: &mut Boot<S>,
        config: HostConfig,
    ) -> Host<Of<G>, S, Mail<Of<G>, S>> {
        G::host_virtual(boot, config)
    }

    /// A virtual grain that [`host_virtual`] can host on silo `S`: the bound
    /// that lets code generic over the grain host it.
    pub trait HostVirtual<S: Silo>: Sized {
        /// The interface of the grain.
        type Interface: GrainInterface;

        /// What the silo's route of the grain's interface carries.
        type Mail: 'static;

        /// See [`host_virtual`].
        fn host(boot: &mut Boot<S>, config: HostConfig) -> Host<Self::Interface, S, Self::Mail>;
    }

    impl<G: HostsVirtual<S, Shared>, S: Route<Of<G>>> HostVirtual<S> for G {
        type Interface = Of<G>;
        type Mail = Mail<Of<G>, S>;

        fn host(boot: &mut Boot<S>, config: HostConfig) -> Host<Of<G>, S, Mail<Of<G>, S>> {
            host_virtual::<G, S>(boot, config)
        }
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
        G: Virtual + HostVirtual<S, Interface = Of<G>>,
        S: Silo,
        P: Stores<G, Grain: PinAll<S, Interface = StoreApi<G>>>,
    {
        let grains = G::host(boot, config.grains).stored(stores.outlives_silo());
        let store = stores.grain().hosted(boot, config.store);
        Stored { grains, store }
    }
}

pub(super) mod local {
    use super::*;
    use crate::activation::pinned::local::PinAll;
    use crate::flavor::Local;

    /// [`shared::host_virtual`](crate::shared::host_virtual), for grains that
    /// stay on the current thread.
    pub fn host_virtual<G: HostsVirtual<S, Local>, S: Route<Of<G>>>(
        boot: &mut Boot<S>,
        config: HostConfig,
    ) -> Host<Of<G>, S, Mail<Of<G>, S>> {
        G::host_virtual(boot, config)
    }

    /// A virtual grain that [`host_virtual`] can host on silo `S`: the bound
    /// that lets code generic over the grain host it.
    pub trait HostVirtual<S: Silo>: Sized {
        /// The interface of the grain.
        type Interface: GrainInterface;

        /// What the silo's route of the grain's interface carries.
        type Mail: 'static;

        /// See [`host_virtual`].
        fn host(boot: &mut Boot<S>, config: HostConfig) -> Host<Self::Interface, S, Self::Mail>;
    }

    impl<G: HostsVirtual<S, Local>, S: Route<Of<G>>> HostVirtual<S> for G {
        type Interface = Of<G>;
        type Mail = Mail<Of<G>, S>;

        fn host(boot: &mut Boot<S>, config: HostConfig) -> Host<Of<G>, S, Mail<Of<G>, S>> {
            host_virtual::<G, S>(boot, config)
        }
    }

    /// [`shared::host_stored`](crate::shared::host_stored), for grains that
    /// stay on the current thread.
    pub fn host_stored<G, S, P>(
        boot: &mut Boot<S>,
        config: StoredConfig,
        stores: P,
    ) -> Stored<G, S, G::Mail>
    where
        G: Virtual + HostVirtual<S, Interface = Of<G>>,
        S: Silo,
        P: Stores<G, Grain: PinAll<S, Interface = StoreApi<G>>>,
    {
        let grains = G::host(boot, config.grains).stored(stores.outlives_silo());
        let store = stores.grain().hosted(boot, config.store);
        Stored { grains, store }
    }
}
