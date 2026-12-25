//! Starting the activator of an interface and telling it of its silo, and
//! reaching grains that other silos host.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::future::Future;
use core::future::ready;
use core::hash::Hash;
use core::marker::PhantomData;

use teatro::Anywhere;
use teatro::GrainInterface;
use teatro::NextTo;
use teatro::Worker;
use teatro::runtime::Decode;
use teatro::runtime::Fingerprint;
use teatro::system::SpawnApi;

use crate::activation::PinnedLoop;
use crate::activation::pinned_task;
use crate::activator::Activator;
use crate::activator::ActivatorApi;
use crate::activator::Fence;
use crate::activator::Mode;
use crate::activator::Relocated;
use crate::attempt::Attempts;
use crate::attempt::Carrying;
use crate::backlog::Backlog;
use crate::binding::Binding;
use crate::binding::Capacity;
use crate::binding::Channels as _;
use crate::binding::Route;
use crate::binding::SendChannels;
use crate::binding::SendTask;
use crate::binding::Silo;
use crate::cluster::BufferOf;
use crate::cluster::CodecOf;
use crate::cluster::Handover;
use crate::cluster::PeerOf;
use crate::cluster::Seeks;
use crate::cluster::Serves;
use crate::config::Deferral;
use crate::config::HostConfig;
use crate::config::Locating;
use crate::delivery;
use crate::delivery::Delivery;
use crate::flavor::Carries;
use crate::flavor::Flavor;
use crate::flavor::Job;
use crate::flavor::Makes;
use crate::flavor::SendSilo;
use crate::flavor::Shared;
use crate::flavor::Spawns;
use crate::handle::SiloHandle;
use crate::handle::Waiting;
use crate::host::Activate;
use crate::host::Asker;
use crate::host::Boot;
use crate::host::ChannelsOf;
use crate::host::Envelope;
use crate::host::Host;
use crate::host::Inbox;
use crate::host::Lineage;
use crate::host::Mail;
use crate::host::Mailbox;
use crate::host::Places;
use crate::host::Reached;
use crate::host::Standing;
use crate::host::StandingSender;
use crate::placement::Placed;
use crate::spawner::Refused;
use crate::spawner::spawn_detached;

/// What the activator of `I` on silo `S` reads.
type Asked<I, S> = ActivatorApi<I, S, Mail<I, S>>;

/// Where the activator of `I` is reached, and where it hears of the silo's
/// lease and of what its activations lost.
type Started<I, S> = (Mailbox<Asked<I, S>, S>, (StandingSender<S>, Asker<S>));

/// What makes the task of an activation of a grain of `I`.
pub(crate) type Activating<F, I, S> = Activate<I, S, <F as Flavor>::Boxed<()>, Mail<I, S>>;

/// Tells the activator of `I` that `from` found that the grain with the
/// encoded key `key` lives on `peers`. A peer wrote the key, so this task
/// decodes it too: a codec that panics there costs the notice, not the silo
/// its ingress.
pub(crate) struct Relocation<I: GrainInterface, S: Route<I>> {
    activator: Mailbox<Asked<I, S>, S>,
    from: PeerOf<S>,
    key: BufferOf<S>,
    peers: Vec<PeerOf<S>>,
    silo: Waiting<S>,
}

impl<F, I, S> Job<F> for Relocation<I, S>
where
    F: Flavor + Carries<Envelope<Asked<I, S>, S>, ChannelsOf<S>>,
    I: GrainInterface,
    S: Route<I>,
    CodecOf<S>: Decode<I::Key>,
{
    type Output = ();

    async fn run(self) {
        let Self {
            activator,
            from,
            key,
            peers,
            silo,
        } = self;
        let Some(silo) = silo.hold() else { return };
        let decoded = silo
            .network()
            .and_then(|network| network.codec.decode(key.as_ref()).ok());
        let Some(key) = decoded else {
            return;
        };
        let until = delivery::until::<S>(&silo, None);
        let relocated = Relocated::<I, S> { key, peers, from };
        let _activator_gone = Delivery::<F>::offer(&silo, activator, until, relocated, |msg| {
            Envelope::internal((), msg.into())
        })
        .await;
    }
}

impl<I, S> Makes<Relocation<I, S>> for Shared
where
    I: GrainInterface<Key: Send>,
    S: SendSilo + Route<I, Binding: Binding<Sleep: Send, Channels: SendChannels>>,
    CodecOf<S>: Decode<I::Key>,
    Mailbox<Asked<I, S>, S>: Send,
    Envelope<Asked<I, S>, S>: Send,
{
    fn task(task: Relocation<I, S>) -> SendTask {
        Box::pin(Job::<Self>::run(task))
    }
}

/// An activation of a grain this silo never runs.
pub(crate) struct Never;

impl<F> Job<F> for Never {
    type Output = ();

    fn run(self) -> impl Future<Output = ()> + 'static {
        ready(())
    }
}

impl Makes<Never> for Shared {
    fn task(task: Never) -> SendTask {
        Box::pin(Job::<Self>::run(task))
    }
}

/// A flavour that runs the activator of `I` on silo `S`, and the tasks that
/// come with it.
pub(crate) trait Activates<I: GrainInterface, S: Route<I>>:
    Spawns<S::Binding>
    + Makes<PinnedLoop<Activator<I, S, <Self as Flavor>::Boxed<()>, Mail<I, S>>, S>>
    + Makes<Relocation<I, S>>
    + Makes<Never>
{
}

impl<F, I: GrainInterface, S: Route<I>> Activates<I, S> for F where
    F: Spawns<S::Binding>
        + Makes<PinnedLoop<Activator<I, S, <F as Flavor>::Boxed<()>, Mail<I, S>>, S>>
        + Makes<Relocation<I, S>>
        + Makes<Never>
{
}

/// The activators of `I` on silos `S`, whose tasks are those of flavour `F`.
struct Activators<F, I, S>(PhantomData<(F, I, S)>);

impl<F, I, S> Activators<F, I, S>
where
    F: Activates<I, S>,
    I: GrainInterface<Key: Hash>,
    S: Route<I> + Route<SpawnApi<F::Boxed<()>>>,
{
    /// Start an activator once the silo is shared. One that only finds grains
    /// on other silos is not started on a silo without a network, whose hosts
    /// never ask it.
    fn start(
        boot: &mut Boot<S>,
        activate: Activating<F, I, S>,
        places: Places<I, S>,
        mode: Mode,
        config: &HostConfig,
    ) -> Started<I, S> {
        let (fencing, fences) = ChannelsOf::<S>::channel(Capacity::Unbounded);
        let (asker, asks) = boot.activator_asks();
        let (own, heard) = (mode != Mode::Remote)
            .then(|| ChannelsOf::<S>::channel(Capacity::Unbounded))
            .unzip();
        let mut activator = Activator::new(
            activate,
            places.allows,
            mode,
            config.mailbox,
            Locating::of(config),
            (fences, asker.clone(), own),
        );
        let (mailbox, inbox) = ChannelsOf::<S>::channel(config.activator);
        let backlog = Backlog::new(inbox, asks, config.activator).hearing(heard);
        boot.defer(move |silo| {
            if mode == Mode::Remote && silo.network().is_none() {
                return Ok(());
            }
            if <S as Route<I>>::grain_link(silo).is_some() {
                activator.find_by_name();
            }
            let running = pinned_task::<F, _, S>(silo, I::NAME, activator, backlog);
            F::spawn(silo.binding(), running).map_err(|_task| Refused)
        });
        match mode {
            Mode::PerKey => boot.on_fence(Self::fence),
            Mode::PerRequest => {
                let leaving = fencing.clone();
                boot.on_drain(move |_| {
                    let _told_before_or_gone =
                        ChannelsOf::<S>::try_send(&leaving, Standing::Leaving);
                    ready(())
                });
            }
            Mode::Remote => {}
        }
        boot.reach(
            Fingerprint::interface::<I>(),
            Reached {
                relocate: Self::relocate,
                by_name: |silo| <S as Route<I>>::grain_link(silo).is_some(),
            },
        );
        (mailbox, (fencing, asker))
    }

    /// Start an activator once the silo is shared, and build the host that
    /// reaches it.
    fn host(
        boot: &mut Boot<S>,
        activate: Activating<F, I, S>,
        places: Places<I, S>,
        mode: Mode,
        config: &HostConfig,
        handover: Option<Handover<I, S, Mail<I, S>>>,
    ) -> Host<I, S, Mail<I, S>> {
        let (mailbox, tellers) = Self::start(boot, activate, places, mode, config);
        let lifetime = (config.idle, Deferral::of(config));
        Host::activated(
            mailbox,
            tellers,
            places,
            handover,
            lifetime,
            mode == Mode::PerRequest,
        )
    }

    /// Have a task of the silo's spawner tell the activator of a
    /// [`Relocation`], without waiting.
    fn relocate(
        silo: &SiloHandle<S>,
        from: PeerOf<S>,
        key: BufferOf<S>,
        peers: Vec<PeerOf<S>>,
    ) -> bool {
        let Some(activator) = <S as Route<I>>::host(silo).activator().cloned() else {
            return false;
        };
        let telling = F::task(Relocation {
            activator,
            from,
            key,
            peers,
            silo: silo.waiting(),
        });
        spawn_detached(silo, telling)
    }

    /// Tell the activator how the silo's lease stands: it reads it before its
    /// next turn, and is woken for one unless its mailbox already holds the
    /// message that starts it.
    fn fence(silo: &SiloHandle<S>, standing: Standing) {
        let host = <S as Route<I>>::host(silo);
        let (Some(fencing), Some(activator)) = (host.fencing(), host.activator()) else {
            return;
        };
        let _activator_gone = ChannelsOf::<S>::try_send(fencing, standing);
        let wake = Envelope::internal((), Fence.into());
        let _busy_or_gone = ChannelsOf::<S>::try_send(activator, wake);
    }

    fn never(
        _: &SiloHandle<S>,
        _: I::Key,
        _: Inbox<I, S, Mail<I, S>>,
        _: Lineage<S>,
    ) -> F::Boxed<()> {
        F::task(Never)
    }
}

/// Start the activator of `I` once the silo is shared, serve it to other
/// silos once the silo joins a cluster, and build the host that reaches it.
pub(in crate::activation) fn activated<F, I, S>(
    boot: &mut Boot<S>,
    activate: Activating<F, I, S>,
    mode: Mode,
    config: &HostConfig,
) -> Host<I, S, Mail<I, S>>
where
    F: Activates<I, S>,
    I: GrainInterface<Key: Hash, Placement: Placed<S, I> + Serves<S, I, F>>,
    S: Route<I> + Route<SpawnApi<F::Boxed<()>>>,
{
    <I::Placement as Serves<S, I, F>>::activated(boot);
    let places = Places {
        allows: <I::Placement as Placed<S, I>>::allows,
        eligible: <I::Placement as Placed<S, I>>::eligible,
    };
    let handover = <I::Placement as Serves<S, I, F>>::handover();
    Activators::<F, I, S>::host(boot, activate, places, mode, config, handover)
}

/// Where a silo that never runs grains of `I` may run them.
fn nowhere<I: GrainInterface, S: Silo>() -> Places<I, S> {
    Places {
        allows: |_, _| false,
        eligible: |_, _, _| Vec::new(),
    }
}

/// An interface whose grains on other silos flavour `F` reaches from silo
/// `S`, as [`shared::host_remote`](crate::shared::host_remote) and
/// [`local::host_remote`](crate::local::host_remote) do: the bound that lets
/// code generic over the interface or the silo call them.
///
/// Every interface is one whose key is [`Hash`] and crosses silos with the
/// codec of `S`, which also routes the [`SpawnApi`] of `F` and whose binding
/// runs the tasks of `F`. For [`Shared`](crate::Shared), what the silo holds
/// for the interface must be `Send` too. There is nothing to implement.
pub trait HostRemote<S: Route<Self>, F: Flavor>: GrainInterface {
    /// Reach the grains of this interface that other silos host.
    fn host_remote(boot: &mut Boot<S>, config: HostConfig) -> Host<Self, S, Mail<Self, S>>;
}

impl<F, I, S> HostRemote<S, F> for I
where
    F: Activates<I, S> + Makes<Carrying<I, S>>,
    I: GrainInterface<Key: Hash>,
    S: Route<I> + Route<SpawnApi<F::Boxed<()>>>,
    CodecOf<S>: Decode<I::Key>,
{
    fn host_remote(boot: &mut Boot<S>, config: HostConfig) -> Host<I, S, Mail<I, S>> {
        boot.route(Attempts::<F, I, S>::carried_away);
        let never = Activators::<F, I, S>::never;
        Activators::<F, I, S>::host(boot, never, nowhere(), Mode::Remote, &config, None)
    }
}

/// A placement that has a silo look for pinned grains on others, all of them in
/// the one way its implementation of [`Seeks`] tells.
trait Roams {}

impl Roams for Anywhere {}
impl Roams for Worker {}
impl<C> Roams for NextTo<C> {}

impl<F, I, P, S> Seeks<S, I, F> for P
where
    F: Activates<I, S>,
    I: GrainInterface<Key: Hash>,
    P: Roams + Serves<S, I, F>,
    S: Route<I, Mail = <I as GrainInterface>::Request> + Route<SpawnApi<F::Boxed<()>>>,
{
    fn elsewhere(
        boot: &mut Boot<S>,
        config: &HostConfig,
    ) -> Option<Mailbox<ActivatorApi<I, S>, S>> {
        let never = Activators::<F, I, S>::never;
        let (finder, _) =
            Activators::<F, I, S>::start(boot, never, nowhere(), Mode::Remote, config);
        Some(finder)
    }
}

pub(super) mod shared {
    use super::HostRemote;
    use crate::binding::Route;
    use crate::config::HostConfig;
    use crate::flavor::Shared;
    use crate::host::Boot;
    use crate::host::Host;
    use crate::host::Mail;

    /// Reach grains of `I` that other silos host: the silo runs none of them,
    /// serves none to other silos, and sends every message to the silo the
    /// directory names. Without a network, messages to them are handed back
    /// undelivered.
    pub fn host_remote<I: HostRemote<S, Shared>, S: Route<I>>(
        boot: &mut Boot<S>,
        config: HostConfig,
    ) -> Host<I, S, Mail<I, S>> {
        I::host_remote(boot, config)
    }
}

pub(super) mod local {
    use super::HostRemote;
    use crate::binding::Route;
    use crate::config::HostConfig;
    use crate::flavor::Local;
    use crate::host::Boot;
    use crate::host::Host;
    use crate::host::Mail;

    /// [`shared::host_remote`](crate::shared::host_remote), on a silo whose
    /// tasks stay on the current thread.
    pub fn host_remote<I: HostRemote<S, Local>, S: Route<I>>(
        boot: &mut Boot<S>,
        config: HostConfig,
    ) -> Host<I, S, Mail<I, S>> {
        I::host_remote(boot, config)
    }
}
