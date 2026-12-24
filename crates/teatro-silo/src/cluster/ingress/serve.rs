//! Which interfaces a silo serves to other silos, as each placement says.

use alloc::vec::Vec;
use core::hash::Hash;

use teatro::GrainInterface;
use teatro::SiloOnly;
use teatro::runtime::Encode;
use teatro::runtime::Fingerprint;
use teatro::system::Eligible;

use super::Inbound;
use crate::activator::ActivatorApi;
use crate::binding::Route;
use crate::binding::Silo;
use crate::cluster::BufferOf;
use crate::cluster::CodecOf;
use crate::cluster::Eligibility;
use crate::cluster::FrameSize;
use crate::config::HostConfig;
use crate::host::Boot;
use crate::host::Mailbox;

/// An interface a silo serves to other silos, registered by the host of
/// its grains.
pub(crate) struct Served<S: Silo> {
    pub(crate) interface: Fingerprint,
    pub(crate) version: u16,
    pub(crate) inbound: Inbound<S>,
    pub(crate) eligibility: Eligibility<S>,
}

/// How a silo `S` of flavour `F`, which is [`Local`](crate::Local) or
/// [`Shared`](crate::Shared), serves the grains of interface `I` it hosts,
/// which `Self` places, to the other silos of its cluster.
///
/// Hosting a grain serves it once the silo joins a cluster: requests for it
/// from other silos are decoded with the silo's codec and delivered, and
/// the silo advertises the grains it may hold. A placement that lets a
/// grain live on another silo therefore asks the codec to decode the key
/// and every message of `I` that may cross silos; [`SiloOnly`] serves
/// nothing, and asks nothing of the codec.
pub trait Serves<S: Silo, I: GrainInterface, F> {
    /// Serve the grains of `I` an activator hosts, advertising those the
    /// placement lets the silo hold.
    fn activated(boot: &mut Boot<S>);

    /// Serve the grains of `I` the silo pins or pools, advertising the keys
    /// they serve.
    fn pinned(boot: &mut Boot<S>);

    /// How a request that a fenced activation of a grain of `I` still
    /// queued crosses to the silo that took the grain over: encoded with
    /// the silo's codec, which the placement then asks to encode the key
    /// and every message of `I` that may cross silos; `None` when the
    /// grain never lives on another silo.
    fn handover() -> Option<crate::cluster::Handover<I, S, crate::host::Mail<I, S>>>
    where
        S: Route<I>;
}

impl<S: Silo, I: GrainInterface, F> Serves<S, I, F> for SiloOnly {
    fn activated(_: &mut Boot<S>) {}

    fn pinned(_: &mut Boot<S>) {}

    fn handover() -> Option<crate::cluster::Handover<I, S, crate::host::Mail<I, S>>>
    where
        S: Route<I>,
    {
        None
    }
}

/// How a silo `S` of flavour `F`, which is [`Local`](crate::Local) or
/// [`Shared`](crate::Shared), reaches grains of interface `I`, which `Self`
/// places, when it pins or pools those of other keys.
///
/// They may be pinned on other silos, so a placement that lets a grain live on
/// another silo, as [`Anywhere`](teatro::Anywhere), [`Worker`](teatro::Worker)
/// and [`NextTo`](teatro::NextTo) do, has the silo ask the directory where they
/// are, as [`host_remote`](crate::shared::host_remote) does, and asks that the silo
/// routes `I` with its own requests as [mail](Route::Mail), as every silo
/// routing what [`pin`](crate::shared::pin) returns does. Grains placed
/// [`SiloOnly`] are looked for nowhere else, and nothing is asked.
///
/// A placement of one's own that lets grains live on another silo implements
/// this by delegating to that of [`Anywhere`](teatro::Anywhere):
///
/// ```
/// use teatro::{Anywhere, GrainInterface};
/// use teatro_silo::{ActivatorApi, Boot, HostConfig, Mailbox, Seeks, Serves, Silo};
///
/// /// Places grains on silos below ground.
/// struct Cellar;
///
/// # use teatro::runtime::Fingerprint;
/// # use teatro_silo::{BufferOf, Mail, Route};
/// # impl<S: Silo, I: GrainInterface, F> Serves<S, I, F> for Cellar
/// # where
/// #     Anywhere: Serves<S, I, F>,
/// # {
/// #     fn activated(boot: &mut Boot<S>) {
/// #         <Anywhere as Serves<S, I, F>>::activated(boot);
/// #     }
/// #     fn pinned(boot: &mut Boot<S>) {
/// #         <Anywhere as Serves<S, I, F>>::pinned(boot);
/// #     }
/// #     fn handover() -> Option<
/// #         fn(
/// #             &'static S,
/// #             &I::Key,
/// #             Mail<I, S>,
/// #         ) -> (Mail<I, S>, Option<(Fingerprint, BufferOf<S>, BufferOf<S>)>),
/// #     >
/// #     where
/// #         S: Route<I>,
/// #     {
/// #         <Anywhere as Serves<S, I, F>>::handover()
/// #     }
/// # }
/// impl<S: Silo, I: GrainInterface, F> Seeks<S, I, F> for Cellar
/// where
///     Self: Serves<S, I, F>,
///     Anywhere: Seeks<S, I, F>,
/// {
///     fn elsewhere(
///         boot: &mut Boot<S>,
///         config: &HostConfig,
///     ) -> Option<Mailbox<ActivatorApi<I, S>, S>> {
///         <Anywhere as Seeks<S, I, F>>::elsewhere(boot, config)
///     }
/// }
/// ```
pub trait Seeks<S: Silo, I: GrainInterface, F>: Serves<S, I, F> {
    /// Start what finds the grains of `I` that other silos pin, once the silo
    /// is shared, as `config` says; `None` when they never live on another
    /// silo.
    fn elsewhere(boot: &mut Boot<S>, config: &HostConfig)
    -> Option<Mailbox<ActivatorApi<I, S>, S>>;
}

impl<S: Silo, I: GrainInterface, F> Seeks<S, I, F> for SiloOnly {
    fn elsewhere(_: &mut Boot<S>, _: &HostConfig) -> Option<Mailbox<ActivatorApi<I, S>, S>> {
        None
    }
}

/// Which grains of `I` pinned or pooled on `silo` it advertises: the keys
/// its host serves, encoded by `codec` in at most `size.limit` bytes.
fn held<I, S>(silo: &'static S, codec: &CodecOf<S>, size: FrameSize) -> Vec<Eligible<BufferOf<S>>>
where
    I: GrainInterface<Key: Hash>,
    S: Route<I>,
    CodecOf<S>: Encode<I::Key>,
{
    Route::<I>::host(silo).eligible(silo, codec, size)
}

macro_rules! serve {
    (
        $flavor:ident,
        $handle:ident,
        $spawn:ident :: $method:ident,
        $task:ty,
        $kind:ty,
        [$($send:tt)*],
        [$($bounds:tt)*],
        [$($inbound:tt)*],
        [$($network:tt)*]
    ) => {
        pub(in crate::cluster::ingress) mod $flavor {
            use alloc::vec::Vec;
            use core::hash::Hash;

            use teatro::runtime::{Decode, DecodeMail, DecodeRequest, Encode, EncodeMail, Fingerprint};
            use teatro::system::SpawnApi;
            use teatro::{Anywhere, NextTo, SameAs, Worker};

            use super::{Served, Serves, held};
            use crate::binding::{Route, Silo, $spawn};
            use crate::cluster::ingress::inbound::$flavor::received;
            use crate::cluster::ingress::prelude::*;
            use crate::cluster::CodecOf;
            use crate::host::Boot;
            use crate::placement::Placed;

            /// Which grains of `I` silo `S` advertises it may host.
            fn eligible<I, S>(
                silo: &'static S,
                codec: &CodecOf<S>,
                size: crate::cluster::FrameSize,
            ) -> Vec<teatro::system::Eligible<BufferOf<S>>>
            where
                I: GrainInterface<Placement: Placed<S, I>>,
                S: Silo,
            {
                <I::Placement as Placed<S, I>>::eligible(silo, codec, size)
            }

            /// Serve the grains of `I` this silo hosts to other silos, once
            /// it joins a cluster: requests for them that links receive are
            /// decoded and delivered, and the silo advertises the grains of
            /// `I` that `eligibility` names. `routing` tells how the silo's
            /// persistent channel reaches them.
            fn serve<I, S>(
                boot: &mut Boot<S>,
                eligibility: crate::cluster::Eligibility<S>,
                routing: crate::channel::Routing<S>,
            )
            where
                I: DecodeRequest<CodecOf<S>> + GrainInterface<Key: Hash>,
                S: Route<I, Implements: DecodeMail<CodecOf<S>>> + Route<SpawnApi<$task>>,
                S::Binding: $spawn,
                CodecOf<S>: Decode<I::Key>,
                $($bounds)*
                $($inbound)*
            {
                boot.serve(Served {
                    interface: Fingerprint::interface::<I>(),
                    version: I::VERSION,
                    inbound: received::<I, S>,
                    eligibility,
                });
                boot.route(routing);
            }

            impl<S, I> Serves<S, I, $kind> for Anywhere
            where
                I: DecodeRequest<CodecOf<S>> + GrainInterface<Key: Hash, Placement: Placed<S, I>>,
                S: Route<I, Implements: DecodeMail<CodecOf<S>> + EncodeMail<CodecOf<S>>> + Route<SpawnApi<$task>>,
                S::Binding: $spawn,
                CodecOf<S>: Encode<I::Key> + Decode<I::Key>,
                $($bounds)*
                $($inbound)*
            {
                fn activated(boot: &mut Boot<S>) {
                    serve::<I, S>(boot, eligible::<I, S>, crate::attempt::Attempts::<$kind, I, S>::carried);
                }

                fn pinned(boot: &mut Boot<S>) {
                    serve::<I, S>(boot, held::<I, S>, crate::attempt::unsettled::<I, S>);
                }

                fn handover() -> Option<crate::cluster::Handover<I, S, crate::host::Mail<I, S>>> {
                    Some(crate::cluster::hand_over::<I, S>)
                }
            }

            impl<S, I> Serves<S, I, $kind> for Worker
            where
                I: DecodeRequest<CodecOf<S>> + GrainInterface<Key: Hash, Placement: Placed<S, I>>,
                S: Route<I, Implements: DecodeMail<CodecOf<S>> + EncodeMail<CodecOf<S>>> + Route<SpawnApi<$task>>,
                S::Binding: $spawn,
                CodecOf<S>: Encode<I::Key> + Decode<I::Key>,
                $($bounds)*
                $($inbound)*
            {
                fn activated(boot: &mut Boot<S>) {
                    serve::<I, S>(boot, eligible::<I, S>, crate::attempt::Attempts::<$kind, I, S>::carried);
                }

                fn pinned(boot: &mut Boot<S>) {
                    serve::<I, S>(boot, held::<I, S>, crate::attempt::unsettled::<I, S>);
                }

                fn handover() -> Option<crate::cluster::Handover<I, S, crate::host::Mail<I, S>>> {
                    Some(crate::cluster::hand_over::<I, S>)
                }
            }

            impl<S, I, C> Serves<S, I, $kind> for NextTo<C>
            where
                I: DecodeRequest<CodecOf<S>> + GrainInterface<Key: Hash, Placement: Placed<S, I>>,
                S: Route<I, Implements: DecodeMail<CodecOf<S>> + EncodeMail<CodecOf<S>>> + Route<SpawnApi<$task>>,
                S::Binding: $spawn,
                CodecOf<S>: Encode<I::Key> + Decode<I::Key>,
                $($bounds)*
                $($inbound)*
            {
                fn activated(boot: &mut Boot<S>) {
                    serve::<I, S>(boot, eligible::<I, S>, crate::attempt::Attempts::<$kind, I, S>::carried);
                }

                fn pinned(boot: &mut Boot<S>) {
                    serve::<I, S>(boot, held::<I, S>, crate::attempt::unsettled::<I, S>);
                }

                fn handover() -> Option<crate::cluster::Handover<I, S, crate::host::Mail<I, S>>> {
                    Some(crate::cluster::hand_over::<I, S>)
                }
            }

            impl<S, I, J> Serves<S, I, $kind> for SameAs<J>
            where
                I: DecodeRequest<CodecOf<S>> + GrainInterface<Key: Hash, Placement: Placed<S, I>>,
                S: Route<I, Implements: DecodeMail<CodecOf<S>> + EncodeMail<CodecOf<S>>> + Route<SpawnApi<$task>>,
                S::Binding: $spawn,
                CodecOf<S>: Encode<I::Key> + Decode<I::Key>,
                $($bounds)*
                $($inbound)*
            {
                fn activated(boot: &mut Boot<S>) {
                    serve::<I, S>(boot, eligible::<I, S>, crate::attempt::Attempts::<$kind, I, S>::carried);
                }

                fn pinned(boot: &mut Boot<S>) {
                    serve::<I, S>(boot, held::<I, S>, crate::attempt::unsettled::<I, S>);
                }

                fn handover() -> Option<crate::cluster::Handover<I, S, crate::host::Mail<I, S>>> {
                    Some(crate::cluster::hand_over::<I, S>)
                }
            }
        }
    };
}

each_flavor!(serve);
