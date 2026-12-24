//! Starting the activator of an interface and telling it of its silo, and
//! reaching grains that other silos host.

macro_rules! activators {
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
            use alloc::vec::Vec;
            use core::hash::Hash;

            use teatro::runtime::{Decode, Encode, Fingerprint};
            use teatro::{Anywhere, NextTo, Worker};

            use crate::activation::pinned::$flavor::run_pinned;
            use crate::activation::prelude::*;
            use crate::activator::Mode;
            use crate::backlog::Backlog;
            use crate::binding::{Capacity, Route, Silo, $spawn};
            use crate::cluster::{CodecOf, Seeks, Serves};
            use crate::config::{Deferral, HostConfig, Locating};
            use crate::crash::fatal;
            use crate::delivery;
            use crate::delivery::Delivery;
            use crate::host::{Activate, Boot, Lineage, Places};
            use crate::placement::Placed;
            use crate::spawner::{Refused, spawn_detached};

            fn placed<G, S>() -> Places<Of<G>, S>
            where
                G: teatro::Grain,
                S: Silo,
                <Of<G> as GrainInterface>::Placement: Placed<S, Of<G>> + Serves<S, Of<G>, $task>,
            {
                Places {
                    allows: <<Of<G> as GrainInterface>::Placement as Placed<S, Of<G>>>::allows,
                    eligible: <<Of<G> as GrainInterface>::Placement as Placed<S, Of<G>>>::eligible,
                }
            }

            pub(crate) fn spawn_at_boot<S>(boot: &mut Boot<S>, start: impl FnOnce(&'static S) -> $task + 'static)
            where
                S: Silo,
                S::Binding: $spawn,
            {
                boot.defer(move |silo| silo.binding().$method(start(silo)).map_err(|_task| Refused));
            }

            /// Start an activator of `I` once the silo is shared, and hand
            /// back where it is reached, and where it hears of the silo's
            /// lease and of what its activations lost. One that only finds
            /// grains on other silos is not started on a silo without a
            /// network, whose hosts never ask it.
            fn start_activator<I, S>(
                boot: &mut Boot<S>,
                activate: Activate<I, S, $task, Mail<I, S>>,
                places: Places<I, S>,
                mode: Mode,
                config: &HostConfig,
            ) -> (
                crate::host::Mailbox<crate::ActivatorApi<I, S, Mail<I, S>>, S>,
                (crate::host::StandingSender<S>, Asker<S>),
            )
            where
                I: GrainInterface<Key: Hash>,
                S: Route<I> + Route<SpawnApi<$task>>,
                S::Binding: $spawn,
                CodecOf<S>: Encode<I::Key> + Decode<I::Key>,
                $($interface)*
            {
                let (fencing, fences) = ChannelsOf::<S>::channel(Capacity::Unbounded);
                let (asker, asks) = boot.activator_asks();
                let (starting, started) = (mode == Mode::PerRequest)
                    .then(|| ChannelsOf::<S>::channel(Capacity::Unbounded))
                    .unzip();
                let activator = Activator::new(
                    activate,
                    places.allows,
                    mode,
                    config.mailbox,
                    Locating::of(config),
                    (fences, asker.clone(), starting),
                );
                let (mailbox, inbox) = ChannelsOf::<S>::channel(config.activator);
                let backlog = Backlog::new(inbox, asks, config.activator).hearing(started);
                boot.defer(move |silo| {
                    if mode == Mode::Remote && silo.network().is_none() {
                        return Ok(());
                    }
                    let running: $task = Box::pin(fatal(
                        I::NAME,
                        run_pinned::<Activator<I, S, $task, Mail<I, S>>, S>(silo, None, activator, backlog),
                    ));
                    silo.binding().$method(running).map_err(|_task| Refused)
                });
                match mode {
                    Mode::PerKey => boot.on_fence(fence::<I, S>),
                    Mode::PerRequest => {
                        let leaving = fencing.clone();
                        boot.on_drain(move |_| {
                            let _told_before_or_gone =
                                ChannelsOf::<S>::try_send(&leaving, crate::host::Standing::Leaving);
                            core::future::ready(())
                        });
                    }
                    Mode::Remote => {}
                }
                boot.reach(Fingerprint::interface::<I>(), relocate::<I, S>);
                (mailbox, (fencing, asker))
            }

            /// Start an activator of `I` once the silo is shared, and build
            /// the host that reaches it.
            fn activator_host<I, S>(
                boot: &mut Boot<S>,
                activate: Activate<I, S, $task, Mail<I, S>>,
                places: Places<I, S>,
                mode: Mode,
                config: &HostConfig,
                handover: Option<crate::cluster::Handover<I, S, Mail<I, S>>>,
            ) -> Host<I, S, Mail<I, S>>
            where
                I: GrainInterface<Key: Hash>,
                S: Route<I> + Route<SpawnApi<$task>>,
                S::Binding: $spawn,
                CodecOf<S>: Encode<I::Key> + Decode<I::Key>,
                $($interface)*
            {
                let (mailbox, tellers) = start_activator::<I, S>(boot, activate, places, mode, config);
                let lifetime = (config.idle, Deferral::of(config));
                Host::activated(mailbox, tellers, places, handover, lifetime, mode == Mode::PerRequest)
            }

            /// Tell the activator of `I` that `from` found that the grain
            /// with the encoded key `key` lives on `peer`, from a task of the
            /// silo's spawner, without waiting. A peer wrote the key, so that
            /// task decodes it too: a codec that panics there costs the
            /// notice, not the silo its ingress.
            fn relocate<I, S>(
                silo: &'static S,
                from: crate::PeerOf<S>,
                key: crate::BufferOf<S>,
                peer: crate::PeerOf<S>,
            ) -> bool
            where
                I: GrainInterface<Key: Hash>,
                S: Route<I> + Route<SpawnApi<$task>>,
                CodecOf<S>: Decode<I::Key>,
                $($interface)*
            {
                let Some(activator) = Route::<I>::host(silo).activator().cloned() else {
                    return false;
                };
                let telling: $task = Box::pin(async move {
                    let decoded = silo
                        .network()
                        .and_then(|network| network.codec.decode(key.as_ref()).ok());
                    let Some(key) = decoded else {
                        return;
                    };
                    let until = delivery::until(silo, None);
                    let relocated = crate::activator::Relocated::<I, S> { key, peer, from };
                    let _activator_gone = Delivery::<$kind>::offer(silo, activator, until, relocated, |msg| {
                        Envelope::internal((), msg.into())
                    })
                    .await;
                });
                spawn_detached(silo, telling)
            }

            /// Tell the activator of `I` how the silo's lease stands: it
            /// reads it before its next turn, and is woken for one unless
            /// its mailbox already holds the message that starts it.
            fn fence<I, S>(silo: &'static S, standing: crate::host::Standing)
            where
                I: GrainInterface<Key: Hash>,
                S: Route<I> + Route<SpawnApi<$task>>,
                $($interface)*
            {
                let host = Route::<I>::host(silo);
                let (Some(fencing), Some(activator)) = (host.fencing(), host.activator()) else {
                    return;
                };
                let _activator_gone = ChannelsOf::<S>::try_send(fencing, standing);
                let wake = Envelope::internal((), crate::activator::Fence.into());
                let _busy_or_gone = ChannelsOf::<S>::try_send(activator, wake);
            }

            /// Start the activator of `G`'s interface once the silo is
            /// shared, serve it to other silos once the silo joins a
            /// cluster, and build the host that reaches it.
            pub(in crate::activation) fn activated<G, S>(
                boot: &mut Boot<S>,
                activate: Activate<Of<G>, S, $task, Mail<Of<G>, S>>,
                mode: Mode,
                config: &HostConfig,
            ) -> Host<Of<G>, S, Mail<Of<G>, S>>
            where
                G: teatro::Grain,
                S: Route<Of<G>>,
                S: Route<SpawnApi<$task>>,
                S::Binding: $spawn,
                <Of<G> as GrainInterface>::Placement: Placed<S, Of<G>> + Serves<S, Of<G>, $task>,
                Key<G>: Hash + Send,
                CodecOf<S>: Encode<Key<G>> + Decode<Key<G>>,
                $($extra)*
                $($activated)*
            {
                <<Of<G> as GrainInterface>::Placement as Serves<S, Of<G>, $task>>::activated(boot);
                let handover = <<Of<G> as GrainInterface>::Placement as Serves<S, Of<G>, $task>>::handover();
                activator_host::<Of<G>, S>(boot, activate, placed::<G, S>(), mode, config, handover)
            }

            /// An activation of a grain this silo never runs.
            fn never<I: GrainInterface, S: Route<I>>(
                _: &'static S,
                _: I::Key,
                _: Inbox<I, S, Mail<I, S>>,
                _: Lineage<S>,
            ) -> $task {
                Box::pin(async {})
            }

            /// Where a silo that never runs grains of `I` may run them.
            fn nowhere<I: GrainInterface, S: Silo>() -> Places<I, S> {
                Places { allows: |_, _| false, eligible: |_, _, _| Vec::new() }
            }

            /// Reach grains of `I` that other silos host: the silo runs
            /// none of them, serves none to other silos, and sends every
            /// message to the silo the directory names. Without a network,
            /// messages to them are handed back undelivered.
            pub fn host_remote<I, S>(boot: &mut Boot<S>, config: HostConfig) -> Host<I, S, Mail<I, S>>
            where
                I: GrainInterface<Key: Hash>,
                S: Route<I> + Route<SpawnApi<$task>>,
                S::Binding: $spawn,
                CodecOf<S>: Encode<I::Key> + Decode<I::Key>,
                $($interface)*
                $($handback)*
            {
                boot.route(crate::attempt::$flavor::carried_away::<I, S>);
                activator_host::<I, S>(boot, never::<I, S>, nowhere::<I, S>(), Mode::Remote, &config, None)
            }

            /// Start an activator that finds grains of `I` on other silos and
            /// runs none, for a host that pins others.
            fn finder<I, S>(
                boot: &mut Boot<S>,
                config: &HostConfig,
            ) -> crate::host::Mailbox<crate::ActivatorApi<I, S, Mail<I, S>>, S>
            where
                I: GrainInterface<Key: Hash>,
                S: Route<I> + Route<SpawnApi<$task>>,
                S::Binding: $spawn,
                CodecOf<S>: Encode<I::Key> + Decode<I::Key>,
                $($interface)*
            {
                start_activator::<I, S>(boot, never::<I, S>, nowhere::<I, S>(), Mode::Remote, config).0
            }

            impl<S, I> Seeks<S, I, $task> for Anywhere
            where
                Self: Serves<S, I, $task>,
                I: GrainInterface<Key: Hash>,
                S: Route<I, Mail = <I as GrainInterface>::Request> + Route<SpawnApi<$task>>,
                S::Binding: $spawn,
                CodecOf<S>: Encode<I::Key> + Decode<I::Key>,
                $($interface)*
            {
                fn elsewhere(
                    boot: &mut Boot<S>,
                    config: &HostConfig,
                ) -> Option<crate::host::Mailbox<crate::ActivatorApi<I, S>, S>> {
                    Some(finder::<I, S>(boot, config))
                }
            }

            impl<S, I> Seeks<S, I, $task> for Worker
            where
                Self: Serves<S, I, $task>,
                I: GrainInterface<Key: Hash>,
                S: Route<I, Mail = <I as GrainInterface>::Request> + Route<SpawnApi<$task>>,
                S::Binding: $spawn,
                CodecOf<S>: Encode<I::Key> + Decode<I::Key>,
                $($interface)*
            {
                fn elsewhere(
                    boot: &mut Boot<S>,
                    config: &HostConfig,
                ) -> Option<crate::host::Mailbox<crate::ActivatorApi<I, S>, S>> {
                    Some(finder::<I, S>(boot, config))
                }
            }

            impl<S, I, C> Seeks<S, I, $task> for NextTo<C>
            where
                Self: Serves<S, I, $task>,
                I: GrainInterface<Key: Hash>,
                S: Route<I, Mail = <I as GrainInterface>::Request> + Route<SpawnApi<$task>>,
                S::Binding: $spawn,
                CodecOf<S>: Encode<I::Key> + Decode<I::Key>,
                $($interface)*
            {
                fn elsewhere(
                    boot: &mut Boot<S>,
                    config: &HostConfig,
                ) -> Option<crate::host::Mailbox<crate::ActivatorApi<I, S>, S>> {
                    Some(finder::<I, S>(boot, config))
                }
            }
        }
    };
}

each_flavor!(activators);
