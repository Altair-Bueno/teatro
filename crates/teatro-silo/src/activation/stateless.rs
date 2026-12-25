//! Stateless grains: an activation for each request, and hosting them.

use alloc::boxed::Box;
use core::future::Future;
use core::hash::Hash;

use derive_where::derive_where;
use teatro::Grain;
use teatro::GrainInterface;
use teatro::Stateless;
use teatro::runtime::Access;
use teatro::runtime::Dispatch;
use teatro::runtime::LocalDispatch;
use teatro::system::SpawnApi;
use teatro::system::Unrunnable;

use crate::activation::Key;
use crate::activation::Of;
use crate::activation::activators::Activates;
use crate::activation::activators::Activating;
use crate::activation::activators::activated;
use crate::activation::in_span;
use crate::activation::turns::Turn;
use crate::activation::turns::Turns;
use crate::activator::Mode;
use crate::binding::Channels as _;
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
use crate::flavor::Flavor;
use crate::flavor::Job;
use crate::flavor::Local;
use crate::flavor::Makes;
use crate::flavor::Runs;
use crate::flavor::Shared;
use crate::host::Boot;
use crate::host::ChannelsOf;
use crate::host::Done;
use crate::host::Host;
use crate::host::Inbox;
use crate::host::Lineage;
use crate::host::Mail;
use crate::host::ReceiptSender;
use crate::host::ReplyReceiver;
use crate::host::ReplySender;
use crate::placement::Placed;
use crate::unrun::Unread;

/// Held by the activation of a stateless grain, and tells the other end of
/// `Done` as it is dropped, wherever that is.
struct Ending<S: Silo>(Done<S>);

impl<S: Silo> Drop for Ending<S> {
    fn drop(&mut self) {
        let _activator_gone = ChannelsOf::<S>::try_send(&self.0, ());
    }
}

/// The task of one activation of a stateless grain `G`.
struct OneTurn<G: Grain, S: Route<Of<G>>> {
    silo: &'static S,
    inbox: Inbox<Of<G>, S, Mail<Of<G>, S>>,
    ending: Ending<S>,
}

impl<F, G, S> Job<F> for OneTurn<G, S>
where
    F: Runs<G, S, Mailbox = Mail<Of<G>, S>>,
    G: Stateless,
    S: Route<Of<G>>,
{
    type Output = ();

    fn run(self) -> impl Future<Output = ()> + 'static {
        let Self {
            silo,
            inbox,
            ending,
        } = self;
        let unread = Unread::new(silo, inbox);
        fatal(
            Of::<G>::NAME,
            run_stateless::<F, G, S>(silo, unread, ending),
        )
    }
}

impl<G, S> Makes<OneTurn<G, S>> for Shared
where
    G: Stateless + Dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>,
    S: Route<Of<G>, Mail = G::Mailbox> + Sync,
    Key<G>: Send,
    ReplySender<S>: Send,
    ReceiptSender<S>: Send,
    ReplyReceiver<S>: Send,
    Done<S>: Send,
    Inbox<Of<G>, S, Mail<Of<G>, S>>: Send,
    Mail<Of<G>, S>: Send,
{
    fn task(task: OneTurn<G, S>) -> SendTask {
        Box::pin(Job::<Self>::run(task))
    }
}

/// The work of one activation of the stateless grain `G` on silo `S`: its only
/// turn.
///
/// The silo gets it through [`MakesTask`](crate::part::MakesTask).
#[derive_where(Debug)]
pub struct StatelessJob<G: Grain, S: Route<Of<G>>>(#[derive_where(skip)] OneTurn<G, S>);

impl<G: Grain, S: Route<Of<G>>> StatelessJob<G, S> {
    pub(crate) fn new(
        silo: &'static S,
        inbox: Inbox<Of<G>, S, Mail<Of<G>, S>>,
        lineage: Lineage<S>,
    ) -> Self {
        Self(OneTurn {
            silo,
            inbox,
            ending: Ending(lineage.done),
        })
    }

    /// Runs the turn. The future is `Send` if the grain is `Send` and `Sync`,
    /// and what its handlers hold is `Send`.
    pub fn run(self) -> impl Future<Output = ()> + 'static
    where
        G: Stateless + LocalDispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>,
        S: Route<Of<G>, Mail = G::Mailbox>,
    {
        Job::<Local>::run(self.0)
    }
}

/// The one turn of a stateless activation, which the silo's drains wait for
/// through `ending`, unless somebody awaits its reply: who waits on this silo
/// learns of a loss, and the drain waits for replies to other silos already.
async fn run_stateless<F, G, S>(
    silo: &'static S,
    mut unread: Unread<Of<G>, S, Mail<Of<G>, S>>,
    ending: Ending<S>,
) where
    F: Runs<G, S, Mailbox = Mail<Of<G>, S>>,
    G: Stateless,
    S: Route<Of<G>>,
{
    let Some(envelope) = ChannelsOf::<S>::recv(&mut unread.inbox).await else {
        return;
    };
    let _held_while_the_turn_runs = envelope.sink.unwatched().then_some(ending);
    if envelope.is_attempt() {
        return envelope.decline_attempt(Unrunnable::Unsaved);
    }
    let envelope: Turn<F, G, S> = envelope.into_mailbox();
    if envelope.expired(silo) || F::access(&envelope.request) == Access::Write {
        refuse(silo, envelope);
        return;
    }
    let grain = fatal_call(Of::<G>::NAME, G::default);
    in_span(silo, envelope, |envelope| {
        Turns::<F, G, S>::query(silo, &grain, envelope)
    })
    .await;
}

/// A stateless grain that flavour `F` hosts on silo `S`, as
/// [`shared::host_stateless`](crate::shared::host_stateless) and
/// [`local::host_stateless`](crate::local::host_stateless) do: the bound that
/// lets code generic over the grain or the silo call them.
///
/// Every [`Stateless`] grain is one whose requests `F` dispatches, as what the
/// silo's route of its interface carries, whose key is [`Hash`] and whose
/// placement [`Serves`] it, on a silo that also routes the [`SpawnApi`] of `F`
/// and whose binding runs the tasks of `F`. For [`Shared`](crate::Shared),
/// what the grain and the silo hold must be `Send` too. There is nothing to
/// implement.
pub trait HostsStateless<S: Route<Of<Self>>, F: Flavor>: Stateless {
    /// Host activations of the grain.
    fn host_stateless(
        boot: &mut Boot<S>,
        config: HostConfig,
    ) -> Host<Of<Self>, S, Mail<Of<Self>, S>>;
}

impl<F, G, S> HostsStateless<S, F> for G
where
    F: Runs<G, S, Mailbox = Mail<Of<G>, S>> + Activates<Of<G>, S> + Makes<OneTurn<G, S>>,
    G: Stateless,
    <Of<G> as GrainInterface>::Placement: Placed<S, Of<G>> + Serves<S, Of<G>, F>,
    Key<G>: Hash,
    S: Route<Of<G>> + Route<SpawnApi<F::Boxed<()>>>,
{
    fn host_stateless(boot: &mut Boot<S>, config: HostConfig) -> Host<Of<G>, S, Mail<Of<G>, S>> {
        stateless_by::<F, G, S>(boot, config, |silo, _key, inbox, lineage| {
            F::task(StatelessJob::<G, S>::new(silo, inbox, lineage).0)
        })
    }
}

/// Host activations of `G`, each the task that `activate` makes.
pub(crate) fn stateless_by<F, G, S>(
    boot: &mut Boot<S>,
    config: HostConfig,
    activate: Activating<F, Of<G>, S>,
) -> Host<Of<G>, S, Mail<Of<G>, S>>
where
    F: Activates<Of<G>, S>,
    G: Stateless,
    <Of<G> as GrainInterface>::Placement: Placed<S, Of<G>> + Serves<S, Of<G>, F>,
    Key<G>: Hash,
    S: Route<Of<G>> + Route<SpawnApi<F::Boxed<()>>>,
{
    boot.route(crate::attempt::unsettled::<Of<G>, S>);
    activated::<F, Of<G>, S>(boot, activate, Mode::PerRequest, &config)
}

pub(super) mod shared {
    use super::Boot;
    use super::Host;
    use super::HostConfig;
    use super::HostsStateless;
    use super::Mail;
    use super::Of;
    use super::Route;
    use super::Shared;
    #[cfg(doc)]
    use crate::activation::virtual_grain::shared::host_virtual;

    /// Host stateless grains of type `G`: a fresh activation for every
    /// request, started through the silo's spawner grain, never stored. Once
    /// the silo joins a cluster, it serves them to other silos, as
    /// [`host_virtual`] does.
    ///
    /// The silo's route of `G`'s interface carries `G`'s mailbox: a grain
    /// deriving `Interfaces` is routed `as Grain`, so that the silo decodes
    /// every message the grain stores for itself.
    pub fn host_stateless<G: HostsStateless<S, Shared>, S: Route<Of<G>>>(
        boot: &mut Boot<S>,
        config: HostConfig,
    ) -> Host<Of<G>, S, Mail<Of<G>, S>> {
        G::host_stateless(boot, config)
    }
}

pub(super) mod local {
    use super::Boot;
    use super::Host;
    use super::HostConfig;
    use super::HostsStateless;
    use super::Mail;
    use super::Of;
    use super::Route;
    use crate::flavor::Local;

    /// [`shared::host_stateless`](crate::shared::host_stateless), for grains
    /// that stay on the current thread.
    pub fn host_stateless<G: HostsStateless<S, Local>, S: Route<Of<G>>>(
        boot: &mut Boot<S>,
        config: HostConfig,
    ) -> Host<Of<G>, S, Mail<Of<G>, S>> {
        G::host_stateless(boot, config)
    }
}
