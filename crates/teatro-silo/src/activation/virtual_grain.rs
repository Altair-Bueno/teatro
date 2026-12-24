//! Virtual grains: their activation loop, and hosting them.

macro_rules! virtual_grain {
    (
        $doc:literal,
        $flavor:ident,
        $dispatch:ident,
        $spawn:ident :: $method:ident,
        $task:ty,
        $kind:ty,
        [$($extra:tt)*],
        [$($activated:tt)*],
        [$($reach:tt)*],
        [$($stored:tt)*],
        [$($interface:tt)*],
        [$($handback:tt)*]
    ) => {
        pub(in crate::activation) mod $flavor {
            use alloc::boxed::Box;
            use core::future::{Future as _, poll_fn};
            use core::hash::Hash;
            use core::pin::pin;
            use core::task::Poll;
            use core::time::Duration;

            use teatro::runtime::{Access, Decode, Encode, $dispatch};
            use teatro::{GrainId, Virtual};

            use crate::activation::ACTIVATED;
            use crate::activation::activators::$flavor::activated;
            use crate::activation::ending::Ending;
            use crate::activation::fence::{Fenceable, Fencing};
            use crate::activation::persist::{Storage, Unsaved};
            use crate::activation::pinned::$flavor::PinAll;
            use crate::activation::prelude::*;
            use crate::activation::stored_turns::StoredTurns;
            use crate::activation::turns::Turns;
            use crate::activator::Mode;
            use crate::binding::{Route, Silo, $spawn};
            #[cfg(doc)]
            use crate::cluster::$flavor::network;
            use crate::cluster::{CodecOf, Serves};
            use crate::config::HostConfig;
            use crate::context::{Cx, Responder};
            use crate::crash::{fatal, fatal_call};
            use crate::delivery::refuse;
            use crate::host::{Boot, Lineage};
            use crate::placement::Placed;
            use crate::stored::{Stored, StoredConfig, Stores};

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
                        if listening
                            && let Poll::Ready(asked) = ChannelsOf::<S>::poll_recv(stop, cx)
                        {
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

            async fn run_virtual<G, S>(
                silo: &'static S,
                key: Key<G>,
                mut inbox: Inbox<Of<G>, S, Mail<Of<G>, S>>,
                lineage: Lineage<S>,
            ) where
                G: Virtual + $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>> + Send,
                G::Mailbox: From<Mail<Of<G>, S>>,
                S: Route<Of<G>, Mail = G::Mailbox> + Route<StoreApi<G>> + Route<SpawnApi<$task>>,
                Key<G>: Hash,
                GrainId<Of<G>>: Hash,
                $($stored)*
                $($handback)*
                $($activated)*
            {
                let Lineage { after, done, generation, stop, fence } = lineage;
                let mut retiring = Retiring::<S> { stop, listening: true, held: None };
                let mut fence = Fencing::<S>::new(fence);
                follow::<S>(after).await;
                let id = GrainId::<Of<G>>::new(key.clone());
                let Some((mut grain, mut tag)) = Storage::<$kind, G, S>::load(silo, &id).await else {
                    let nothing = Ending::<$kind, Of<G>, S>::unserved(silo, &key, inbox, None, false, false).await;
                    return Ending::<$kind, Of<G>, S>::end(silo, key, done, generation, nothing, false).await;
                };
                #[cfg(feature = "tracing")]
                tracing::debug!(
                    target: crate::trace::GRAIN,
                    grain = Of::<G>::NAME,
                    ?key,
                    new = tag.is_none(),
                    "grain activated"
                );
                let mut first = fatal_call(Of::<G>::NAME, G::activated)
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
                        Next::Flush => match Storage::<$kind, G, S>::flush(silo, &id, grain, tag, &mut unsaved, &mut fence).await {
                            Some((saved, new_tag)) => {
                                grain = saved;
                                tag = new_tag;
                                continue;
                            }
                            None => break unsaved.lost(),
                        },
                        Next::Fenced if !fence.lapsed(silo) => continue,
                        Next::Ended | Next::Fenced => {
                            break Storage::<$kind, G, S>::save_deferred(silo, &id, grain, tag, unsaved, &mut fence).await;
                        }
                    };
                    if let Some(attempt) = envelope.take_attempt() {
                        let kept = (grain, tag);
                        let ending = (&mut fence, || retiring.asked(&mut inbox, &mut closed));
                        let attempting = StoredTurns::<$kind, G, S>::attempt_turn(silo, &id, kept, &mut unsaved, ending, attempt, envelope);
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
                    if G::access(&envelope.request) == Access::Read {
                        let mut source = Fenceable { inbox: &mut inbox, fence: &mut fence };
                        let write = Turns::<$kind, G, S>::read_batch(silo, &grain, ((), envelope), &mut source).await;
                        held = write.map(|((), envelope)| envelope);
                        continue;
                    }
                    let turn = turn!(
                        silo,
                        envelope,
                        StoredTurns::<$kind, G, S>::write_turn(silo, &id, grain, tag, &mut unsaved, &mut fence, envelope)
                    );
                    match turn.await {
                        Some(kept) => (grain, tag) = kept,
                        None => break unsaved.lost(),
                    }
                };
                let leftovers =
                    Ending::<$kind, Of<G>, S>::unserved(silo, &key, inbox, held, served, fence.heard()).await;
                Ending::<$kind, Of<G>, S>::retire(silo, key, done, generation, leftovers, lost).await;
                drop(retiring);
            }

            fn activate_virtual<G, S>(
                silo: &'static S,
                key: Key<G>,
                inbox: Inbox<Of<G>, S, Mail<Of<G>, S>>,
                lineage: Lineage<S>,
            ) -> $task
            where
                G: Virtual + $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>> + Send,
                S: Route<Of<G>, Mail = G::Mailbox> + Route<StoreApi<G>> + Route<SpawnApi<$task>>,
                Key<G>: Hash,
                GrainId<Of<G>>: Hash,
                $($extra)*
                $($activated)*
                $($stored)*
                $($handback)*
            {
                Box::pin(fatal(Of::<G>::NAME, run_virtual::<G, S>(silo, key, inbox, lineage)))
            }

            /// Refuse to start a silo that sends to `G` through a persistent
            /// channel when `G` keeps nothing of what it settled.
            fn settles<G, S>(
                silo: &'static S,
            ) -> Result<Option<crate::channel::Routed<S>>, crate::host::NotStarted>
            where
                G: Virtual,
                S: Route<Of<G>>,
            {
                let routed = Route::<Of<G>>::channel(silo).is_some();
                if routed && fatal_call(Of::<G>::NAME, || G::default().settled().is_none()) {
                    return Err(crate::host::NotStarted::Unsettled { interface: Of::<G>::NAME });
                }
                Ok(None)
            }

            /// Host virtual grains of type `G`: activated on demand by an
            /// activator grain, where their placement allows, started by the
            /// silo's spawner grain, and persisted through its
            /// `StoreApi<G>`.
            ///
            /// What a grain's state does when the grain is next activated on
            /// another silo depends on that store. If the silos share it, as
            /// they do a NATS key-value bucket, the grain loads what it
            /// saved. If each silo has its own, as with
            /// [`MemoryStores`](crate::MemoryStores), the grain starts from
            /// `Default` there and its stored value waits on the old silo.
            /// This holds after a drain, a fence, a crash and an idle
            /// retirement, because a retired activation releases its claim
            /// and the next message may activate the grain on another silo.
            /// Grains that cannot leave their silo are not affected.
            ///
            /// A grain placed [`NextTo`](teatro::NextTo) a capability is only
            /// activated for keys the silo pins that capability for;
            /// messages to other keys are handed back undelivered.
            ///
            /// Once the silo joins a cluster with [`network`], it serves
            /// the grains to other silos: it advertises those its placement
            /// allows it to host, and decodes the requests for them that
            /// its links receive with the silo's codec, which must
            /// therefore decode every message of the interface that may
            /// cross silos.
            ///
            /// The silo's route of `G`'s interface carries `G`'s mailbox:
            /// a grain deriving `Interfaces` is routed `as Grain`, so that
            /// the silo decodes every message the grain stores for itself.
            pub fn host_virtual<G, S>(
                boot: &mut Boot<S>,
                config: HostConfig,
            ) -> Host<Of<G>, S, Mail<Of<G>, S>>
            where
                G: Virtual + $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>> + Send,
                S: Route<Of<G>, Mail = G::Mailbox>
                    + Route<StoreApi<G>>
                    + Route<SpawnApi<$task>>,
                S::Binding: $spawn,
                <Of<G> as GrainInterface>::Placement: Placed<S, Of<G>> + Serves<S, Of<G>, $task>,
                Key<G>: Hash + Send,
                GrainId<Of<G>>: Hash,
                CodecOf<S>: Encode<Key<G>> + Decode<Key<G>>,
                $($extra)*
                $($activated)*
                $($stored)*
                $($handback)*
            {
                boot.route(settles::<G, S>);
                let host = activated::<G, S>(boot, activate_virtual::<G, S>, Mode::PerKey, &config);
                boot.on_retire(Ending::<$kind, Of<G>, S>::drain);
                host
            }

            /// A virtual grain that [`host_virtual`] can host on silo `S`:
            /// the bound that lets code generic over the grain host it.
            pub trait HostVirtual<S: Silo>: Sized {
                /// The interface of the grain.
                type Interface: GrainInterface;

                /// What the silo's route of the grain's interface carries.
                type Mail: 'static;

                /// See [`host_virtual`].
                fn host(
                    boot: &mut Boot<S>,
                    config: HostConfig,
                ) -> Host<Self::Interface, S, Self::Mail>;
            }

            impl<G, S> HostVirtual<S> for G
            where
                G: Virtual + $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>> + Send,
                S: Route<Of<G>, Mail = G::Mailbox>
                    + Route<StoreApi<G>>
                    + Route<SpawnApi<$task>>,
                S::Binding: $spawn,
                <Of<G> as GrainInterface>::Placement: Placed<S, Of<G>> + Serves<S, Of<G>, $task>,
                Key<G>: Hash + Send,
                GrainId<Of<G>>: Hash,
                CodecOf<S>: Encode<Key<G>> + Decode<Key<G>>,
                $($extra)*
                $($activated)*
                $($stored)*
                $($handback)*
            {
                type Interface = Of<G>;
                type Mail = Mail<Of<G>, S>;

                fn host(boot: &mut Boot<S>, config: HostConfig) -> Host<Of<G>, S, Mail<Of<G>, S>> {
                    host_virtual::<G, S>(boot, config)
                }
            }

            /// Host virtual grains of type `G`, as [`host_virtual`] does,
            /// together with their store: the grain `stores` hands out for
            /// `G`, pinned to serve the [`StoreApi<G>`] of every key.
            ///
            /// The silo routes the interface of `G` and its `StoreApi`
            /// through the two hosts returned.
            ///
            /// The store `stores` hands out decides whether the state of a
            /// grain follows it to another silo: it does only if the silos
            /// share the store, and not with [`MemoryStores`](crate::MemoryStores)
            /// or a database of one silo. See [`host_virtual`]. Whether the
            /// store outlives the silo is known to its grains through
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
    };
}

each_flavor!(virtual_grain);
