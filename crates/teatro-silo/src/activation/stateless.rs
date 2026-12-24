//! Stateless grains: an activation for each request, and hosting them.

use crate::binding::Channels as _;
use crate::binding::Silo;
use crate::host::ChannelsOf;

/// Held by the activation of a stateless grain, and tells the other end of
/// `Done` as it is dropped, wherever that is.
struct Ending<S: Silo>(crate::host::Done<S>);

impl<S: Silo> Drop for Ending<S> {
    fn drop(&mut self) {
        let _activator_gone = ChannelsOf::<S>::try_send(&self.0, ());
    }
}

macro_rules! stateless {
    (
        $doc:literal,
        $flavor:ident,
        $dispatch:ident,
        $spawn:ident :: $method:ident,
        $task:ty,
        $kind:ty,
        [$($extra:tt)*],
        [$($activated:tt)*],
        [$($spawner:tt)*],
        [$($reach:tt)*],
        [$($stored:tt)*],
        [$($interface:tt)*],
        [$($pool:tt)*],
        [$($handback:tt)*]
    ) => {
        pub(in crate::activation) mod $flavor {
            use alloc::boxed::Box;
            use core::hash::Hash;

            use teatro::Stateless;
            use teatro::runtime::{Access, Decode, Encode, $dispatch};
            use teatro::system::Unrunnable;

            use super::Ending;
            use crate::activation::activators::$flavor::activated;
            use crate::activation::prelude::*;
            use crate::activation::turns::{Turn, Turns};
            #[cfg(doc)]
            use crate::activation::virtual_grain::$flavor::host_virtual;
            use crate::activator::Mode;
            use crate::binding::{Route, $spawn};
            use crate::cluster::{CodecOf, Serves};
            use crate::config::HostConfig;
            use crate::context::{Cx, Responder};
            use crate::crash::{fatal, fatal_call};
            use crate::delivery::refuse;
            use crate::host::{Boot, Lineage};
            use crate::placement::Placed;

            /// The one turn of a stateless activation, which the silo's drains
            /// wait for through `ending`, unless somebody awaits its reply: who
            /// waits on this silo learns of a loss, and the drain waits for
            /// replies to other silos already.
            async fn run_stateless<G, S>(
                silo: &'static S,
                mut inbox: Inbox<Of<G>, S, Mail<Of<G>, S>>,
                ending: Ending<S>,
            )
            where
                G: Stateless + $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>,
                G::Mailbox: From<Mail<Of<G>, S>>,
                S: Route<Of<G>>,
            {
                let Some(envelope) = ChannelsOf::<S>::recv(&mut inbox).await else {
                    return;
                };
                let _held_while_the_turn_runs = envelope.sink.unwatched().then_some(ending);
                if envelope.is_attempt() {
                    return envelope.decline_attempt(Unrunnable::Unsaved);
                }
                let envelope: Turn<$kind, G, S> = envelope.into_mailbox();
                if envelope.expired(silo) || G::access(&envelope.request) == Access::Write {
                    refuse(silo, envelope);
                    return;
                }
                let grain = fatal_call(Of::<G>::NAME, G::default);
                turn!(silo, envelope, Turns::<$kind, G, S>::query(silo, &grain, envelope)).await;
            }

            fn activate_stateless<G, S>(
                silo: &'static S,
                _key: Key<G>,
                inbox: Inbox<Of<G>, S, Mail<Of<G>, S>>,
                lineage: Lineage<S>,
            ) -> $task
            where
                G: Stateless + $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>,
                G::Mailbox: From<Mail<Of<G>, S>>,
                S: Route<Of<G>> + Route<SpawnApi<$task>>,
                $($extra)*
                $($activated)*
            {
                Box::pin(fatal(Of::<G>::NAME, run_stateless::<G, S>(silo, inbox, Ending(lineage.done))))
            }

            /// Host stateless grains of type `G`: a fresh activation for
            /// every request, started through the silo's spawner grain,
            /// never stored. Once the silo joins a cluster, it serves them
            /// to other silos, as [`host_virtual`] does.
            ///
            /// The silo's route of `G`'s interface carries `G`'s mailbox:
            /// a grain deriving `Interfaces` is routed `as Grain`, so that
            /// the silo decodes every message the grain stores for itself.
            pub fn host_stateless<G, S>(
                boot: &mut Boot<S>,
                config: HostConfig,
            ) -> Host<Of<G>, S, Mail<Of<G>, S>>
            where
                G: Stateless + $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>,
                S: Route<Of<G>, Mail = G::Mailbox>
                    + Route<SpawnApi<$task>>,
                S::Binding: $spawn,
                <Of<G> as GrainInterface>::Placement: Placed<S, Of<G>> + Serves<S, Of<G>, $task>,
                Key<G>: Hash + Send,
                CodecOf<S>: Encode<Key<G>> + Decode<Key<G>>,
                $($extra)*
                $($activated)*
            {
                boot.route(crate::attempt::unsettled::<Of<G>, S>);
                activated::<G, S>(
                    boot,
                    activate_stateless::<G, S>,
                    Mode::PerRequest,
                    &config,
                )
            }
        }
    };
}

each_flavor!(stateless);
