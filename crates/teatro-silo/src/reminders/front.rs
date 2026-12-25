//! The grain an application asks for reminders, and hosting them.

use alloc::boxed::Box;
use core::fmt;
use core::future::Future;
use core::hash::Hash;
use core::marker::PhantomData;

use derive_where::derive_where;
use teatro::Activation as _;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainInterface;
use teatro::NoReply;
use teatro::Pinned;
use teatro::Query;
use teatro::runtime::Decode;
use teatro::runtime::Encode;
use teatro::runtime::EncodeMail;
use teatro::runtime::Mailboxes;
use teatro::system::ReminderName;
use teatro::system::ScanApi;
use teatro::system::SetReminderApi;
use teatro::system::Start;
use teatro::system::Stop;
use teatro::system::StoreApi;

use super::Arm;
use super::ArmEncoded;
use super::Disarm;
use super::NotArmed;
use super::Reminders;
use super::RemindersApi;
use crate::activation::HostsVirtual;
use crate::activation::PinnedJob;
use crate::activation::PinsAll;
use crate::activation::Requests;
use crate::activation::stored_by;
use crate::binding::Capacity;
use crate::binding::Channels as _;
use crate::binding::Route;
use crate::binding::SendTask;
use crate::binding::Silo;
use crate::binding::Spawn;
use crate::binding::SpawnLocal;
use crate::cluster::Cluster;
use crate::cluster::CodecOf;
use crate::cluster::encode_mail;
use crate::config::HostConfig;
use crate::config::RemindersConfig;
use crate::context::Called;
use crate::context::Cx;
use crate::context::ask;
use crate::delivery::Delivery;
use crate::delivery::Need;
use crate::delivery::Refusal;
use crate::flavor::Crosses;
use crate::flavor::Local;
use crate::flavor::Reaches;
use crate::flavor::Shared;
use crate::flavor::SharedRoute;
use crate::handle::SiloHandle;
use crate::host::Boot;
use crate::host::ChannelsOf;
use crate::host::Envelope;
use crate::host::Host;
use crate::host::Implemented;
use crate::host::Mail;
use crate::host::Sink;
use crate::lookout::Begins;
use crate::lookout::Lookout;
use crate::lookout::LookoutApi;
use crate::part::MakesTask;
use crate::stored::Scans;
use crate::stored::Stored;
use crate::stored::StoredConfig;

/// [`Arm`] with its request encoded for the silo that holds the reminder
/// grain; `None` when this silo cannot encode it.
fn encoded<S, I, Q>(silo: &S, arm: Arm<Q>) -> Option<ArmEncoded>
where
    S: Route<I, Implements: EncodeMail<CodecOf<S>>>,
    I: GrainInterface,
    Implemented<I, S>: From<Q>,
{
    let Arm {
        name,
        schedule,
        ttl,
        pacing,
        firings,
        request,
    } = arm;
    let mail = Implemented::<I, S>::from(request);
    let (message, payload) = encode_mail::<S, <S as Route<I>>::Implements>(silo, &mail)?;
    Some(ArmEncoded {
        name,
        schedule,
        ttl,
        pacing,
        firings,
        message: message.get(),
        payload: payload.as_ref().to_vec(),
    })
}

/// The grain grains start and stop reminders through, one per interface and
/// silo. It answers once the reminder grain did. Starts and stops keep no
/// order unless answered `Ok`: after no reply, an old start may still take
/// effect after a later stop or start, even one answered `Ok`. Waiting one
/// response timeout does not rule that out. A start no silo can host, keep or
/// encode gets no reply.
#[derive_where(Default)]
#[derive(Dispatch)]
#[dispatch(reads)]
pub struct ReminderFront<I: GrainInterface, Q> {
    config: RemindersConfig,
    requests: PhantomData<fn() -> (I, Q)>,
}

impl<I: GrainInterface, Q> ReminderFront<I, Q> {
    /// Reminders configured by `config`.
    #[must_use]
    pub fn new(config: RemindersConfig) -> Self {
        Self {
            config,
            requests: PhantomData,
        }
    }

    /// The [`Arm`] of the reminder `name` that `start` starts.
    fn arm(&self, name: ReminderName, start: Start<I, Q>) -> Arm<Q> {
        Arm {
            name,
            schedule: start.schedule,
            ttl: start.ttl,
            pacing: self.config.pacing,
            firings: self.config.firings,
            request: start.request,
        }
    }
}

impl<I: GrainInterface, Q> fmt::Debug for ReminderFront<I, Q> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReminderFront")
            .field("config", &self.config)
            .finish()
    }
}

impl<I: GrainInterface, Q: 'static> Grain for ReminderFront<I, Q> {
    type Interface = SetReminderApi<I, Q>;
    type Error = NoReply;
}

impl<I: GrainInterface, Q: 'static> Pinned for ReminderFront<I, Q> {}

/// The hosts of the reminders of interface `I`, returned by `host_reminders`
/// and held as a field of the silo. `Q` is what is delivered: by default what
/// the silo's route of `I` carries. Name `<I as GrainInterface>::Request` to
/// deliver only the requests of `I`, also in code generic over a silo without
/// a route of `I`. See [host reminders](crate::reminder#host-reminders).
pub struct ReminderHosts<I: GrainInterface, S: Silo, Q: 'static = Mail<I, S>> {
    /// Host through which grains start and stop reminders.
    pub front: Host<SetReminderApi<I, Q>, S>,
    /// Hosts of the reminder grains and their store.
    pub reminders: Stored<Reminders<I, Q>, S, <RemindersApi<I, Q> as GrainInterface>::Request>,
    /// Host of the grain that reads the store page by page.
    pub scanner: Host<ScanApi<Reminders<I, Q>>, S>,
    /// Host of the [`Lookout`](crate::reminder::Lookout).
    pub lookout: Host<LookoutApi<I, Q>, S>,
}

impl<I: GrainInterface, S: Silo, Q: 'static> ReminderHosts<I, S, Q> {
    /// Hosts that reach no reminders, for a silo that never starts any.
    #[must_use]
    pub const fn nothing() -> Self {
        Self {
            front: Host::nothing(),
            reminders: Stored {
                grains: Host::nothing(),
                store: Host::nothing(),
            },
            scanner: Host::nothing(),
            lookout: Host::nothing(),
        }
    }
}

impl<I: GrainInterface, S: Silo, Q: 'static> fmt::Debug for ReminderHosts<I, S, Q> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReminderHosts")
            .field("front", &self.front)
            .field("reminders", &self.reminders)
            .field("scanner", &self.scanner)
            .field("lookout", &self.lookout)
            .finish()
    }
}

/// A silo whose grains reach the reminders of `I` that deliver requests `Q`,
/// on whichever silo keeps them.
trait Starts<I: GrainInterface, Q: 'static>:
    Silo<
        Cluster: Cluster<
            Codec: Encode<I::Key>
                       + Encode<ArmEncoded>
                       + Encode<Disarm>
                       + Decode<Result<(), NotArmed>>
                       + Decode<()>,
        >,
    > + Route<I, Implements: EncodeMail<CodecOf<Self>> + Mailboxes<Mail: From<Q>>>
    + Route<RemindersApi<I, Q>>
{
}

impl<I: GrainInterface, Q: 'static, S> Starts<I, Q> for S where
    S: Silo<
            Cluster: Cluster<
                Codec: Encode<I::Key>
                           + Encode<ArmEncoded>
                           + Encode<Disarm>
                           + Decode<Result<(), NotArmed>>
                           + Decode<()>,
            >,
        > + Route<I, Implements: EncodeMail<CodecOf<S>> + Mailboxes<Mail: From<Q>>>
        + Route<RemindersApi<I, Q>>
{
}

/// How the [`ReminderFront`] of `I` and requests `Q` on silos `S` reaches the
/// reminder grains, in futures that stay on the current thread when `F` is
/// [`Local`], or may move between threads when it is [`Shared`].
struct Reaching<F, S, I, Q>(PhantomData<(F, S, I, Q)>);

impl<F, S, I, Q> Reaching<F, S, I, Q>
where
    F: Reaches<RemindersApi<I, Q>, S, Mail<RemindersApi<I, Q>, S>> + Crosses<S>,
    S: Starts<I, Q>,
    I: GrainInterface<Key: Hash>,
    Q: 'static,
{
    /// Start the reminder `arm` on the reminder grain of the grain `key`: as
    /// it is on this silo, or encoded for the silo that holds the reminder
    /// grain, and wait until that grain kept it.
    async fn arm(silo: &SiloHandle<S>, key: I::Key, arm: Arm<Q>) -> Result<(), NoReply> {
        let (sender, receiver) = ChannelsOf::<S>::channel(Capacity::ONE);
        let forwarded = Delivery::<F>::deliver_told::<RemindersApi<I, Q>, S, _>(
            silo,
            key,
            (arm, Sink::awaiting(sender)),
            Need::Needed,
            |key, (arm, sink)| Envelope::message(key, arm, sink, None),
        )
        .await;
        let (key, arm) = match forwarded {
            Ok(()) => {
                let kept = Called::<S, Result<(), NotArmed>>::new(silo, receiver);
                return kept.reply(silo).await?.map_err(|NotArmed| NoReply);
            }
            Err(
                Refusal::Refused(_)
                | Refusal::Full(_)
                | Refusal::Ended(_)
                | Refusal::ByName(..)
                | Refusal::Fenced(..),
            ) => return Err(NoReply),
            Err(Refusal::Remote(_, key, (arm, _sink))) => (key, arm),
        };
        let encoded = encoded::<S, I, Q>(silo, arm).ok_or(NoReply)?;
        let kept =
            Delivery::<F>::call::<S, RemindersApi<I, Q>, ArmEncoded>(silo, None, key, encoded);
        ask(silo, kept).await?.map_err(|NotArmed| NoReply)
    }

    /// Start the reminder that `cx` names as `start` says.
    fn start<'a>(
        front: &ReminderFront<I, Q>,
        start: Start<I, Q>,
        cx: &'a Cx<S, SetReminderApi<I, Q>>,
    ) -> impl Future<Output = Result<(), NoReply>> + use<'a, F, S, I, Q> {
        let (target, name) = cx.id().key().clone();
        Self::arm(cx.held(), target.key().clone(), front.arm(name, start))
    }

    /// Stop the reminder that `cx` names.
    fn stop(cx: &Cx<S, SetReminderApi<I, Q>>) -> impl Future<Output = Result<(), NoReply>> {
        let (silo, (target, name)) = (cx.held(), cx.id().key().clone());
        let called = Delivery::<F>::call::<S, RemindersApi<I, Q>, Disarm>(
            silo,
            None,
            target.key().clone(),
            Disarm { name },
        );
        async move { Ok(ask(silo, called).await?) }
    }
}

impl<S, I, Q> Query<Start<I, Q>, Cx<S, SetReminderApi<I, Q>>> for ReminderFront<I, Q>
where
    S: Starts<I, Q>,
    S::Flavor: Reaches<RemindersApi<I, Q>, S, Mail<RemindersApi<I, Q>, S>> + Crosses<S>,
    I: GrainInterface<Key: Hash>,
    Q: 'static,
{
    fn query(
        &self,
        start: Start<I, Q>,
        cx: &mut Cx<S, SetReminderApi<I, Q>>,
    ) -> impl Future<Output = Result<(), NoReply>> {
        Reaching::<S::Flavor, S, I, Q>::start(self, start, cx)
    }
}

impl<S, I, Q> Query<Stop, Cx<S, SetReminderApi<I, Q>>> for ReminderFront<I, Q>
where
    S: Starts<I, Q>,
    S::Flavor: Reaches<RemindersApi<I, Q>, S, Mail<RemindersApi<I, Q>, S>> + Crosses<S>,
    I: GrainInterface<Key: Hash>,
    Q: 'static,
{
    fn query(
        &self,
        Stop: Stop,
        cx: &mut Cx<S, SetReminderApi<I, Q>>,
    ) -> impl Future<Output = Result<(), NoReply>> {
        Reaching::<S::Flavor, S, I, Q>::stop(cx)
    }
}

impl<S, I, Q> MakesTask<PinnedJob<ReminderFront<I, Q>, S>, Shared> for S
where
    S: Silo<Flavor = Shared> + Starts<I, Q> + SharedRoute<RemindersApi<I, Q>>,
    I: GrainInterface<Key: Hash + Send + Sync>,
    Q: Send + 'static,
    Requests<ReminderFront<I, Q>, S>: Send,
    <SetReminderApi<I, Q> as GrainInterface>::Request: Send,
{
    fn task(job: PinnedJob<ReminderFront<I, Q>, S>) -> SendTask {
        Box::pin(job.run())
    }
}

/// [`shared::host_reminders`](crate::shared::host_reminders) and
/// [`local::host_reminders`](crate::local::host_reminders), for flavour `F`.
fn host<F, I, S, Q, P>(
    boot: &mut Boot<S>,
    config: &RemindersConfig,
    stores: P,
) -> ReminderHosts<I, S, Q>
where
    F: Begins<S, I, Q>,
    I: GrainInterface,
    S: Silo,
    Q: Clone + 'static,
    ReminderFront<I, Q>: PinsAll<S, F> + Pinned<Interface = SetReminderApi<I, Q>>,
    Reminders<I, Q>: HostsVirtual<
            S,
            F,
            Interface = RemindersApi<I, Q>,
            Mail = <RemindersApi<I, Q> as GrainInterface>::Request,
        >,
    Lookout<I, Q>: PinsAll<S, F> + Pinned<Interface = LookoutApi<I, Q>>,
    P: Scans<
            Reminders<I, Q>,
            Grain: PinsAll<S, F, Interface = StoreApi<Reminders<I, Q>>>,
            Scanner: PinsAll<S, F, Interface = ScanApi<Reminders<I, Q>>>,
        >,
{
    reminders_by::<F, I, S, Q, P>(
        boot,
        config,
        stores,
        |boot, config, store| store.pin_all(boot, config, StoreApi::<Reminders<I, Q>>::NAME),
        |boot, config, scanner| scanner.pin_all(boot, config, ScanApi::<Reminders<I, Q>>::NAME),
    )
}

/// Host the reminders of `I`, their store with `store`, and the grain that
/// reads the store page by page with `scanner`.
pub(crate) fn reminders_by<F, I, S, Q, P>(
    boot: &mut Boot<S>,
    config: &RemindersConfig,
    stores: P,
    store: impl FnOnce(&mut Boot<S>, HostConfig, P::Grain) -> Host<StoreApi<Reminders<I, Q>>, S>,
    scanner: impl FnOnce(&mut Boot<S>, HostConfig, P::Scanner) -> Host<ScanApi<Reminders<I, Q>>, S>,
) -> ReminderHosts<I, S, Q>
where
    F: Begins<S, I, Q>,
    I: GrainInterface,
    S: Silo,
    Q: Clone + 'static,
    ReminderFront<I, Q>: PinsAll<S, F> + Pinned<Interface = SetReminderApi<I, Q>>,
    Reminders<I, Q>: HostsVirtual<
            S,
            F,
            Interface = RemindersApi<I, Q>,
            Mail = <RemindersApi<I, Q> as GrainInterface>::Request,
        >,
    Lookout<I, Q>: PinsAll<S, F> + Pinned<Interface = LookoutApi<I, Q>>,
    P: Scans<Reminders<I, Q>>,
{
    boot.reminds(I::NAME);
    let front = ReminderFront::<I, Q>::new(*config).pin_all(
        boot,
        config.front,
        SetReminderApi::<I, Q>::NAME,
    );
    let lookout = Lookout::new(config.scan).filter(|_| stores.outlives_silo());
    let (scanner, lookout) = lookout.map_or_else(
        || (Host::nothing(), Host::nothing()),
        |lookout| {
            let scanner = scanner(boot, config.store, stores.scanner());
            let name = LookoutApi::<I, Q>::NAME;
            let lookout = lookout.pin_all(boot, config.scan.host, name);
            F::begin(boot, config.scan);
            (scanner, lookout)
        },
    );
    let tables = StoredConfig {
        grains: config.reminders,
        store: config.store,
    };
    let grains = <Reminders<I, Q> as HostsVirtual<S, F>>::host_virtual;
    let reminders = stored_by(boot, tables, stores, grains, store);
    ReminderHosts {
        front,
        reminders,
        scanner,
        lookout,
    }
}

pub(super) mod shared {
    use super::*;
    use crate::activation::shared::PinAll;
    #[cfg(doc)]
    use crate::reminders::Fired;

    /// [`local::host_reminders`](crate::local::host_reminders) for `Send`
    /// grains, on a silo that names `Shared` as its [`Flavor`](Silo::Flavor). It
    /// starts only with [`shared::clock`](crate::shared::clock) or
    /// [`shared::drain_clock`](crate::shared::drain_clock).
    pub fn host_reminders<I, S, Q, P>(
        boot: &mut Boot<S>,
        config: RemindersConfig,
        stores: P,
    ) -> ReminderHosts<I, S, Q>
    where
        I: GrainInterface,
        S: Route<RemindersApi<I, Q>, Mail = <RemindersApi<I, Q> as GrainInterface>::Request>
            + SharedRoute<LookoutApi<I, Q>>,
        S::Binding: Spawn,
        Q: Clone + 'static,
        ReminderFront<I, Q>: PinAll<S, Interface = SetReminderApi<I, Q>>,
        Reminders<I, Q>: HostsVirtual<
                S,
                Shared,
                Interface = RemindersApi<I, Q>,
                Mail = Mail<RemindersApi<I, Q>, S>,
            >,
        Lookout<I, Q>: PinAll<S, Interface = LookoutApi<I, Q>>,
        P: Scans<
                Reminders<I, Q>,
                Grain: PinAll<S, Interface = StoreApi<Reminders<I, Q>>>,
                Scanner: PinAll<S, Interface = ScanApi<Reminders<I, Q>>>,
            >,
    {
        host::<Shared, I, S, Q, P>(boot, &config, stores)
    }
}

pub(super) mod local {
    use super::*;
    use crate::activation::local::PinAll;

    /// Hosts the reminders of grains of interface `I`, woken by the silo's
    /// [clock](crate::clock). The store decides whether stops and firings
    /// follow a reminder grain to another silo, so there is no default: see
    /// [choose a store](crate::reminder#choose-a-store).
    ///
    /// The silo does not [start](Boot::start) unless its drains ask its clock,
    /// which [`clock`](crate::local::clock) and
    /// [`drain_clock`](crate::local::drain_clock) see to:
    /// [`NotStarted::UndrainedClock`](crate::NotStarted::UndrainedClock). One
    /// that never starts a reminder needs no clock with
    /// [`ReminderHosts::nothing`].
    pub fn host_reminders<I, S, Q, P>(
        boot: &mut Boot<S>,
        config: RemindersConfig,
        stores: P,
    ) -> ReminderHosts<I, S, Q>
    where
        I: GrainInterface,
        S: Route<RemindersApi<I, Q>, Mail = <RemindersApi<I, Q> as GrainInterface>::Request>
            + Route<LookoutApi<I, Q>>,
        S::Binding: SpawnLocal,
        Q: Clone + 'static,
        ReminderFront<I, Q>: PinAll<S, Interface = SetReminderApi<I, Q>>,
        Reminders<I, Q>: HostsVirtual<
                S,
                Local,
                Interface = RemindersApi<I, Q>,
                Mail = Mail<RemindersApi<I, Q>, S>,
            >,
        Lookout<I, Q>: PinAll<S, Interface = LookoutApi<I, Q>>,
        P: Scans<
                Reminders<I, Q>,
                Grain: PinAll<S, Interface = StoreApi<Reminders<I, Q>>>,
                Scanner: PinAll<S, Interface = ScanApi<Reminders<I, Q>>>,
            >,
    {
        host::<Local, I, S, Q, P>(boot, &config, stores)
    }
}
