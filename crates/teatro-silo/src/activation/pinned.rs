//! Pinned grains: one grain for a key or for every key, pools of them, and
//! the silo's spawner.

macro_rules! pinned {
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
            use core::future::{Future as _, poll_fn};
            use core::hash::Hash;
            use core::num::NonZeroUsize;
            use core::pin::pin;
            use core::task::Poll;

            use futures_util::future::{Either, FutureExt as _};
            use futures_util::stream::{FuturesUnordered, StreamExt};
            use hashbrown::HashMap;
            use teatro::runtime::{Access, $dispatch};
            use teatro::system::Unrunnable;
            use teatro::Pinned;

            use crate::activation::ACTIVATED;
            use crate::activation::activators::$flavor::spawn_at_boot;
            #[cfg(doc)]
            use crate::activation::activators::$flavor::host_remote;
            use crate::activation::prelude::*;
            use crate::activation::turns::{Turn, Turns};
            use crate::backlog::Backlog;
            use crate::binding::{Silo, $spawn};
            use crate::cluster::{Seeks, Serves};
            use crate::config::{HostConfig, PoolConfig};
            use crate::context::{Cx, Responder};
            use crate::crash::{fatal, fatal_call};
            use crate::delivery::refuse;
            use crate::host::Boot;
            use crate::host::Lanes;
            use crate::spawner::Spawner;

            /// Run `grain` as a pinned grain serving every key, reading
            /// `backlog`.
            pub(crate) fn pinned_task<G, S>(
                silo: &'static S,
                grain: G,
                backlog: Backlog<Of<G>, S, <Of<G> as GrainInterface>::Request>,
            ) -> $task
            where
                G: Pinned + $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>,
                S: Silo,
                Key<G>: Hash,
                $($extra)*
            {
                Box::pin(fatal(Of::<G>::NAME, run_pinned::<G, S>(silo, None, grain, backlog)))
            }

            pub(in crate::activation) async fn run_pinned<G, S>(
                silo: &'static S,
                key: Option<Key<G>>,
                mut grain: G,
                mut backlog: Backlog<Of<G>, S, <Of<G> as GrainInterface>::Request>,
            ) where
                G: Pinned + $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>,
                S: Silo,
            {
                let mut held = key.and_then(|key| {
                    fatal_call(Of::<G>::NAME, G::activated).map(|request| {
                        let envelope = Envelope::request(key, request, Some(ACTIVATED));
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
                    if G::access(&envelope.request) == Access::Read {
                        held = Turns::<$kind, G, S>::read_batch(silo, &grain, (ticket, envelope), &mut backlog).await;
                        continue;
                    }
                    let mut turn =
                        pin!(turn!(silo, envelope, Turns::<$kind, G, S>::unstored(silo, &mut grain, envelope)));
                    let _outcome_is_the_callers = poll_fn(|cx| {
                        backlog.hear(cx);
                        turn.as_mut().poll(cx)
                    })
                    .await;
                    backlog.finish(ticket);
                }
            }

            /// Host pinned grains, each serving the grain of its key, and
            /// started once the silo is shared. Once the silo joins a
            /// cluster, it serves them to other silos, advertising their
            /// keys, unless their interface is placed
            /// [`SiloOnly`](teatro::SiloOnly), as [`Serves`] tells.
            ///
            /// Messages for other keys go to the silo that pins them, which
            /// the directory names, as from a silo that reaches the interface
            /// with [`host_remote`]; [`Seeks`] tells what that asks for. It
            /// takes one task more on a silo in a cluster. A silo without a
            /// network hands such messages back at once, as does any silo for
            /// an interface placed [`SiloOnly`](teatro::SiloOnly).
            pub fn pin<G, S>(
                boot: &mut Boot<S>,
                config: HostConfig,
                grains: impl IntoIterator<Item = (Key<G>, G)>,
            ) -> Host<Of<G>, S>
            where
                G: Pinned + $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>,
                <Of<G> as GrainInterface>::Placement: Seeks<S, Of<G>, $task>,
                S: Silo,
                S::Binding: $spawn,
                Key<G>: Hash,
                $($extra)*
            {
                <<Of<G> as GrainInterface>::Placement as Serves<S, Of<G>, $task>>::pinned(boot);
                let elsewhere = <<Of<G> as GrainInterface>::Placement as Seeks<S, Of<G>, $task>>::elsewhere(boot, &config);
                let mut keys = HashMap::new();
                let mut lanes = Lanes::default();
                for (key, grain) in grains {
                    let (mailbox, lane, backlog) = Backlog::open(config.mailbox, boot.asks());
                    keys.insert(key.clone(), mailbox);
                    lanes.keys.extend(lane.map(|lane| (key.clone(), lane)));
                    spawn_at_boot(boot, move |silo| {
                        Box::pin(fatal(Of::<G>::NAME, run_pinned::<G, S>(silo, Some(key), grain, backlog)))
                    });
                }
                Host::pinned_beside(keys, elsewhere).with_lanes(lanes)
            }

            /// Host one pinned grain serving every key of its interface,
            /// started once the silo is shared. Once the silo joins a
            /// cluster, it serves the grain to other silos, for every key,
            /// unless its interface is placed
            /// [`SiloOnly`](teatro::SiloOnly), as [`Serves`] tells.
            pub fn pin_all<G, S>(
                boot: &mut Boot<S>,
                config: HostConfig,
                grain: G,
            ) -> Host<Of<G>, S>
            where
                G: Pinned + $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>,
                <Of<G> as GrainInterface>::Placement: Serves<S, Of<G>, $task>,
                S: Silo,
                S::Binding: $spawn,
                Key<G>: Hash,
                $($extra)*
            {
                <<Of<G> as GrainInterface>::Placement as Serves<S, Of<G>, $task>>::pinned(boot);
                let (mailbox, lane, backlog) = Backlog::open(config.mailbox, boot.asks());
                spawn_at_boot(boot, move |silo| pinned_task::<G, S>(silo, grain, backlog));
                let lanes = Lanes { any: lane, ..Lanes::default() };
                Host::pinned(HashMap::new(), Some(mailbox)).with_lanes(lanes)
            }

            /// A pinned grain that [`pin_all`] can host on silo `S`: the
            /// bound that lets code generic over the grain host it.
            pub trait PinAll<S: Silo>: Sized {
                /// The interface of the grain.
                type Interface: GrainInterface;

                /// See [`pin_all`].
                fn hosted(self, boot: &mut Boot<S>, config: HostConfig) -> Host<Self::Interface, S>;
            }

            impl<G, S> PinAll<S> for G
            where
                G: Pinned + $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>,
                <Of<G> as GrainInterface>::Placement: Serves<S, Of<G>, $task>,
                S: Silo,
                S::Binding: $spawn,
                Key<G>: Hash,
                $($extra)*
            {
                type Interface = Of<G>;

                fn hosted(self, boot: &mut Boot<S>, config: HostConfig) -> Host<Of<G>, S> {
                    pin_all::<G, S>(boot, config, self)
                }
            }

            /// Host a pool of up to [`PoolConfig::members`] grains of type
            /// `G` for each key in `keys`, started once the silo is shared.
            ///
            /// The requests of a key queue in one mailbox, and an idle
            /// member takes the next one, answering its caller itself. A
            /// request that finds no member idle starts one while the pool
            /// has room, and otherwise waits. A member is built with
            /// `Default` and runs [`Activated`](teatro::Activated) first,
            /// when its grain asks to; if that turn fails, the request that
            /// started it is answered with no reply and the next one tries
            /// again. Members stay whatever their later turns return.
            ///
            /// Once the silo joins a cluster, it serves the pools to other
            /// silos, advertising their keys, unless their interface is
            /// placed [`SiloOnly`](teatro::SiloOnly), as [`Serves`] tells.
            /// Messages for other keys go to the silo that pools them, as
            /// [`pin`](fn@pin) tells.
            pub fn pool<G, S>(
                boot: &mut Boot<S>,
                config: PoolConfig,
                keys: impl IntoIterator<Item = Key<G>>,
            ) -> Host<Of<G>, S>
            where
                G: Pinned + Default + $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>,
                <Of<G> as GrainInterface>::Placement: Seeks<S, Of<G>, $task>,
                S: Silo,
                S::Binding: $spawn,
                Key<G>: Hash,
                $($extra)*
                $($pool)*
            {
                <<Of<G> as GrainInterface>::Placement as Serves<S, Of<G>, $task>>::pinned(boot);
                let elsewhere = <<Of<G> as GrainInterface>::Placement as Seeks<S, Of<G>, $task>>::elsewhere(boot, &config.elsewhere());
                let mut mailboxes = HashMap::new();
                let mut lanes = Lanes::default();
                for key in keys {
                    let (mailbox, lane, backlog) = Backlog::open(config.mailbox, boot.asks());
                    mailboxes.insert(key.clone(), mailbox);
                    lanes.keys.extend(lane.map(|lane| (key.clone(), lane)));
                    spawn_at_boot(boot, move |silo| {
                        Box::pin(fatal(Of::<G>::NAME, run_pool::<G, S>(silo, key, config.members, backlog)))
                    });
                }
                Host::pinned_beside(mailboxes, elsewhere).with_lanes(lanes)
            }

            /// The pool of grain `key`: hands each request in `backlog` to an
            /// idle member, or to a new one while fewer than `members` are
            /// alive, until the silo stops and the busy members are done.
            async fn run_pool<G, S>(
                silo: &'static S,
                key: Key<G>,
                members: NonZeroUsize,
                mut backlog: Backlog<Of<G>, S, <Of<G> as GrainInterface>::Request>,
            ) where
                G: Default + $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>,
                S: Silo,
            {
                let mut idle = Vec::new();
                let mut busy = FuturesUnordered::new();
                let mut open = true;
                loop {
                    if !open && busy.is_empty() {
                        return;
                    }
                    let room = !idle.is_empty() || idle.len() + busy.len() < members.get();
                    let next = poll_fn(|cx| {
                        if let Poll::Ready(Some(ended)) = busy.poll_next_unpin(cx) {
                            return Poll::Ready(Either::Left(ended));
                        }
                        if open && room {
                            return backlog.poll_next(cx).map(Either::Right);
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
                        Either::Right(None) => open = false,
                        Either::Right(Some((ticket, envelope))) => {
                            if envelope.is_attempt() {
                                envelope.decline_attempt(Unrunnable::Unsaved);
                                backlog.finish(ticket);
                                continue;
                            }
                            let envelope: Turn<$kind, G, S> = envelope.into_mailbox();
                            if envelope.expired(silo) {
                                refuse(silo, envelope);
                                backlog.finish(ticket);
                                continue;
                            }
                            let member = idle
                                .pop()
                                .map_or_else(|| (fatal_call(Of::<G>::NAME, G::default), Some(key.clone())), |grain| (grain, None));
                            busy.push(serve::<G, S>(silo, member, envelope).map(move |member| (ticket, member)));
                        }
                    }
                }
            }

            /// One turn of a pool member on `envelope`, after starting it as
            /// the grain of its key when it is new. Hands the member back,
            /// unless it failed to start, which refuses the request: no turn
            /// of it ran.
            async fn serve<G, S>(
                silo: &'static S,
                (mut grain, new): (G, Option<Key<G>>),
                envelope: Turn<$kind, G, S>,
            ) -> Option<G>
            where
                G: $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>,
                S: Silo,
            {
                if let Some(key) = new
                    && let Some(request) = fatal_call(Of::<G>::NAME, G::activated)
                {
                    let first = Envelope::request(key, request, Some(ACTIVATED));
                    if !turn!(silo, first, Turns::<$kind, G, S>::unstored(silo, &mut grain, first)).await {
                        refuse(silo, envelope);
                        return None;
                    }
                }
                if G::access(&envelope.request) == Access::Read {
                    turn!(silo, envelope, Turns::<$kind, G, S>::query(silo, &grain, envelope)).await;
                } else {
                    let _outcome_is_the_callers =
                        turn!(silo, envelope, Turns::<$kind, G, S>::unstored(silo, &mut grain, envelope)).await;
                }
                Some(grain)
            }

            /// Host the silo's spawner grain, which starts every activation
            /// of grains hosted with this flavor.
            pub fn spawner<S>(
                boot: &mut Boot<S>,
                config: HostConfig,
            ) -> Host<SpawnApi<$task>, S>
            where
                S: Silo,
                S::Binding: $spawn,
                Spawner<$task>: $dispatch<Cx<S, SpawnApi<$task>>, Responder<S, SpawnApi<$task>>>,
                $($spawner)*
            {
                let (mailbox, lane, backlog) = Backlog::open(config.mailbox, boot.asks());
                spawn_at_boot(boot, move |silo| {
                    Box::pin(fatal("the spawner", run_pinned::<Spawner<$task>, S>(silo, None, Spawner::default(), backlog)))
                });
                let lanes = Lanes { any: lane, ..Lanes::default() };
                Host::pinned(HashMap::new(), Some(mailbox)).with_lanes(lanes)
            }
        }
    };
}

each_flavor!(pinned);
