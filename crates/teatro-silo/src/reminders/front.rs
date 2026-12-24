//! The grain an application asks for reminders, and hosting them.

use core::fmt;
use core::marker::PhantomData;

use derive_where::derive_where;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainInterface;
use teatro::LocalDispatch;
use teatro::NoReply;
use teatro::Pinned;
use teatro::runtime::EncodeMail;
use teatro::system::ReminderName;
use teatro::system::ScanApi;
use teatro::system::SetReminderApi;
use teatro::system::Start;

use super::Arm;
use super::ArmEncoded;
use super::Reminders;
use super::RemindersApi;
use crate::binding::Route;
use crate::binding::Silo;
use crate::cluster::CodecOf;
use crate::cluster::encode_mail;
use crate::config::RemindersConfig;
use crate::host::Host;
use crate::host::Implemented;
use crate::lookout::LookoutApi;
use crate::stored::Stored;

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

/// The grain behind [`SetReminderApi`] on one silo, the way grains of interface
/// `I` start and stop their reminders: it hands each to the [`Reminders`]
/// grain of the target grain, wherever the directory places it, and answers
/// once that grain did, so a grain that started a reminder and then stops it,
/// or moved to another silo since, reaches the same reminder. A start for a
/// grain no silo can host, or that the reminder grain did not keep, or whose
/// request this silo cannot encode for another silo holding the reminder grain,
/// is answered with no reply.
///
/// It takes starts and stops in read turns, side by side, so none waits
/// until the reminder grain of another target answered. They keep no order
/// among themselves: only a start or stop answered `Ok` comes before the
/// later ones of its reminder. A stop sent while the start is on its way may
/// be taken first, as it is when the reminder grain lives on another silo,
/// to which a start takes one step more, and the reminder then stays.
///
/// A sender that got no reply knows no order either. It stops waiting after
/// one response timeout, while its start may still be on its way, and may
/// take effect after a later stop, or replace the reminder of a later start.
/// No single response timeout bounds that: finding the reminder grain and
/// then handing the start to its silo may take one each, and a link may
/// deliver it later still. Nor does an `Ok` for a later start or stop settle
/// it: the older start may still land after that one.
///
/// It stays because grains reach their reminders through
/// [`LocalSetReminder`](teatro::system::LocalSetReminder), a capability of their
/// context that calls a grain pinned on their silo, and because a typed
/// request crosses to a reminder grain on another silo only encoded with
/// the starting silo's codec.
///
/// One instance serves every reminder of `I` on its silo: hosted by
/// [`local::host_reminders`](crate::local::host_reminders) or
/// [`shared::host_reminders`](crate::shared::host_reminders) for all keys.
#[derive_where(Default)]
#[derive(LocalDispatch, Dispatch)]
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

/// The hosts of the reminders of grains of interface `I` that deliver
/// requests `Q`, as returned by
/// [`local::host_reminders`](crate::local::host_reminders) and
/// [`shared::host_reminders`](crate::shared::host_reminders).
///
/// A silo holds one as a field and routes its hosts in one line, next to the
/// route of the silo's clock. By default `Q` is what the silo's route of `I`
/// carries, [`Mail`](crate::Mail), as `SetReminderApi<I, _>` routes them: `ReminderHosts<LampApi,
/// Self>` is right however the lamps are routed. A silo routing a grain `as
/// Grain` but its reminders `SetReminderApi<LampApi>`, delivering the requests
/// of `LampApi` alone, names those: `ReminderHosts<LampApi, Self, <LampApi as
/// GrainInterface>::Request>`. So does code generic over a silo without a
/// route of `I`.
///
/// ```ignore
/// teatro_silo::routes!(Node {
///     ClockApi<Local> => clock,
///     SetReminderApi<LampApi, _> => lamp_reminders,
/// });
/// ```
pub struct ReminderHosts<I: GrainInterface, S: Silo, Q: 'static = crate::host::Mail<I, S>> {
    /// The host of [`SetReminderApi`].
    pub front: Host<SetReminderApi<I, Q>, S>,
    /// The hosts of [`RemindersApi`] and of its store.
    pub reminders: Stored<Reminders<I, Q>, S, <RemindersApi<I, Q> as GrainInterface>::Request>,
    /// The host of the grain that finds the reminder grains in their store.
    pub scanner: Host<ScanApi<Reminders<I, Q>>, S>,
    /// The host of the [`Lookout`](crate::Lookout), which wakes those whose
    /// reminders are due.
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

macro_rules! flavor {
    (
        $flavor:ident,
        $handle:ident,
        $query:ident,
        $task:ty,
        $kind:ty,
        $request:ident,
        $outcome:ident,
        [$($send:tt)*],
        [$($wake:tt)*],
        [$($reminders:tt)*],
        [$($front:tt)*],
        $spawn:ident,
        [$($lookout:tt)*]
    ) => {
        pub(in crate::reminders) mod $flavor {
            use core::future::Future;
            use core::hash::Hash;

            use teatro::runtime::EncodeMail;
            use teatro::system::{ScanApi, Start, Stop, StoreApi};
            use teatro::{Activation as _, NoReply};

            use crate::activation::$flavor::{HostVirtual, PinAll, host_stored};
            use crate::binding::{Capacity, Channels as _};
            use crate::cluster::CodecOf;
            use crate::config::RemindersConfig;
            use crate::context::{Awaiting, Cx};
            use crate::delivery::Refusal;
            use crate::host::{Boot, ChannelsOf, Host, Sink};
            use crate::lookout::Lookout;
            use crate::stored::{Scans, StoredConfig};
            use crate::reminders::Arm;
            use crate::reminders::ArmEncoded;
            use crate::reminders::Disarm;
            #[cfg(doc)]
            use crate::reminders::Fired;
            use crate::reminders::NotArmed;
            use crate::reminders::Reminders;
            use crate::reminders::front::ReminderHosts;
            use crate::reminders::front::ReminderFront;
            use crate::reminders::front::encoded;
            use crate::reminders::handles::$flavor::Api;
            use crate::reminders::prelude::*;

            impl<S, I, Q> teatro::$query<Start<I, Q>, Cx<S, SetReminderApi<I, Q>>> for ReminderFront<I, Q>
            where
                S: Route<I, Implements: EncodeMail<CodecOf<S>>> + Route<Api<I, Q>>,
                I: GrainInterface<Key: Hash>,
                Q: 'static,
                CodecOf<S>: teatro::runtime::Encode<I::Key>
                    + teatro::runtime::Encode<ArmEncoded>
                    + teatro::runtime::Encode<Disarm>
                    + teatro::runtime::Decode<Result<(), NotArmed>>
                    + teatro::runtime::Decode<()>,
                Implemented<I, S>: From<Q>,
                $($front)*
            {
                fn query(
                    &self,
                    start: Start<I, Q>,
                    cx: &mut Cx<S, SetReminderApi<I, Q>>,
                ) -> impl Future<Output = Result<(), NoReply>> $($send)* {
                    let (target, name) = cx.id().key().clone();
                    arm::<S, I, Q>(cx.silo(), target.key().clone(), self.arm(name, start))
                }
            }

            impl<S, I, Q> teatro::$query<Stop, Cx<S, SetReminderApi<I, Q>>> for ReminderFront<I, Q>
            where
                S: Route<I, Implements: EncodeMail<CodecOf<S>>> + Route<Api<I, Q>>,
                I: GrainInterface<Key: Hash>,
                Q: 'static,
                CodecOf<S>: teatro::runtime::Encode<I::Key>
                    + teatro::runtime::Encode<ArmEncoded>
                    + teatro::runtime::Encode<Disarm>
                    + teatro::runtime::Decode<Result<(), NotArmed>>
                    + teatro::runtime::Decode<()>,
                Implemented<I, S>: From<Q>,
                $($front)*
            {
                fn query(
                    &self,
                    Stop: Stop,
                    cx: &mut Cx<S, SetReminderApi<I, Q>>,
                ) -> impl Future<Output = Result<(), NoReply>> $($send)* {
                    let (target, name) = cx.id().key().clone();
                    let disarm = Disarm { name };
                    let called = crate::delivery::Delivery::<$kind>::call::<S, Api<I, Q>, Disarm>(
                        cx.silo(),
                        None,
                        target.key().clone(),
                        disarm,
                    );
                    async move { Ok(called.await.map_err(|_undelivered| NoReply)?.reply().await?) }
                }
            }

            /// Start the reminder `arm` on the reminder grain of the grain
            /// `key`: as it is on this silo, or encoded for the silo that
            /// holds the reminder grain, and wait until that grain kept
            /// it.
            pub(crate) async fn arm<S, I, Q>(silo: &'static S, key: I::Key, arm: Arm<Q>) -> Result<(), NoReply>
            where
                S: Route<I, Implements: EncodeMail<CodecOf<S>>> + Route<Api<I, Q>>,
                I: GrainInterface<Key: Hash>,
                Q: 'static,
                CodecOf<S>: teatro::runtime::Encode<I::Key>
                    + teatro::runtime::Encode<ArmEncoded>
                    + teatro::runtime::Decode<Result<(), NotArmed>>,
                Implemented<I, S>: From<Q>,
                $($front)*
            {
                let (sender, receiver) = ChannelsOf::<S>::channel(Capacity::ONE);
                let forwarded = crate::delivery::Delivery::<$kind>::forward_to::<Api<I, Q>, S, _>(
                    silo,
                    key,
                    (arm, Sink::awaiting(sender)),
                    crate::delivery::Need::Needed,
                    |key, (arm, sink)| crate::host::Envelope::message(key, arm, sink, None),
                )
                .await;
                let (key, arm) = match forwarded {
                    Ok(()) => {
                        let kept = Awaiting::<S, Result<(), NotArmed>>::new(silo, receiver).reply().await;
                        return kept?.map_err(|NotArmed| NoReply);
                    }
                    Err(Refusal::Refused(_) | Refusal::Full(_) | Refusal::Ended(_) | Refusal::Fenced(..)) => return Err(NoReply),
                    Err(Refusal::Remote(_, key, (arm, _sink))) => (key, arm),
                };
                let encoded = encoded::<S, I, Q>(silo, arm).ok_or(NoReply)?;
                crate::delivery::Delivery::<$kind>::call::<S, Api<I, Q>, ArmEncoded>(silo, None, key, encoded)
                    .await
                    .map_err(|_undelivered| NoReply)?
                    .reply()
                    .await?
                    .map_err(|NotArmed| NoReply)
            }

            /// Host the reminders of grains of interface `I` that deliver
            /// requests `Q`: the [`ReminderFront`] grain grains reach them
            /// through, configured by `config`, pinned for every key, and
            /// the [`Reminders`] grains keeping them, stored virtual
            /// grains activated on demand on a silo where their grain may
            /// live too, first on this one if it hosts `I`, together with the store `stores`
            /// hands out for them, such as
            /// [`MemoryStores`](crate::MemoryStores).
            ///
            /// The store decides whether reminders are one per grain and name
            /// across a cluster. With a store of each silo's own, a
            /// reminder grain next activated on another silo, after a
            /// drain, a fence, a crash or an ordinary idle retirement,
            /// starts there with an empty table: a stop taken there misses
            /// a reminder the first silo still keeps, and that reminder fires. A
            /// single silo is not affected. A cluster that needs every stop
            /// to win passes a store that all silos share, such as the
            /// `NatsStore` of `teatro-nats`. That is why `stores` has no
            /// default: the silo decides whether stops and firings follow a
            /// reminder grain to another silo.
            ///
            /// A start is saved before it is answered if `stores` hands out
            /// a store that outlives the silo, and otherwise deferred like
            /// a firing: see [its source](crate::Stores::outlives_silo) and [`Reminders`].
            ///
            /// A store that outlives the silo also asks for a binding that
            /// tells the time since the Unix epoch, and keeps the requests
            /// encoded: a silo without a network cannot keep reminders in a
            /// store that encodes them. See [`Reminders`].
            ///
            /// A firing defers its save as `config.reminders` allows, so a
            /// reminder grain saves once as it retires rather than at every
            /// firing. With a durable store, a crash before that save makes
            /// the firings since the last save repeat once after the reload.
            /// Firings are one-way messages whose outcome comes back to the
            /// reminder grain as [`Fired`]: a one-shot's firing is
            /// delivered again, as `config.firings` says, until a turn of
            /// its grain handled it, and any firing whose outcome comes
            /// late may be delivered twice. Reminders are at least once.
            ///
            /// The reminder grains are woken by the silo's clock, which the
            /// silo hosts with [`clock`](super::super::super::$flavor::clock) and
            /// routes as `ClockApi`. The silo routes [`SetReminderApi`],
            /// [`RemindersApi`] and its [`StoreApi`] through the hosts
            /// returned, in one line of [`routes!`](crate::routes).
            pub fn host_reminders<I, S, Q, P>(
                boot: &mut Boot<S>,
                config: RemindersConfig,
                stores: P,
            ) -> ReminderHosts<I, S, Q>
            where
                I: GrainInterface,
                S: Silo
                    + Route<Api<I, Q>, Mail = <Api<I, Q> as GrainInterface>::Request>
                    + Route<LookoutApi<I, Q>>,
                S::Binding: crate::binding::$spawn,
                $($lookout)*
                Q: Clone + 'static,
                ReminderFront<I, Q>: PinAll<S, Interface = SetReminderApi<I, Q>>,
                Reminders<I, Q>: HostVirtual<S, Interface = Api<I, Q>, Mail = crate::host::Mail<Api<I, Q>, S>>,
                Lookout<I, Q>: PinAll<S, Interface = LookoutApi<I, Q>>,
                P: Scans<
                    Reminders<I, Q>,
                    Grain: PinAll<S, Interface = StoreApi<Reminders<I, Q>>>,
                    Scanner: PinAll<S, Interface = ScanApi<Reminders<I, Q>>>,
                >,
            {
                let front = ReminderFront::<I, Q>::new(config).hosted(boot, config.front);
                let stored = StoredConfig { grains: config.reminders, store: config.store };
                let lookout = Lookout::new(config.scan).filter(|_| stores.outlives_silo());
                let (scanner, lookout) = lookout.map_or_else(
                    || (Host::nothing(), Host::nothing()),
                    |lookout| {
                        let scanner = stores.scanner().hosted(boot, config.store);
                        let lookout = lookout.hosted(boot, config.scan.host);
                        crate::lookout::$flavor::begin::<S, I, Q>(boot, config.scan);
                        (scanner, lookout)
                    },
                );
                let reminders = host_stored::<Reminders<I, Q>, S, P>(boot, stored, stores);
                ReminderHosts { front, reminders, scanner, lookout }
            }
        }
    };
}

each_flavor!(flavor);
