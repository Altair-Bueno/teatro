//! Activation loops and the functions that register grains while a silo is
//! built, stamped out for the local and the `Send` dispatch traits.

/// The message every activation handles first, when its grain asks to.
const ACTIVATED: &str = <teatro::Activated as teatro::Message>::NAME;

/// `$future`, the turn on `$silo` of the request in `$envelope`, within its
/// span.
macro_rules! turn {
    ($silo:expr, $envelope:ident, $future:expr) => {{
        #[cfg(feature = "tracing")]
        let (span, $envelope) = {
            let mut envelope = $envelope;
            (envelope.turn($silo), envelope)
        };
        let turn = $future;
        #[cfg(feature = "tracing")]
        let turn = tracing::Instrument::instrument(turn, span);
        turn
    }};
}

macro_rules! flavor {
    (
        $doc:literal,
        $flavor:ident,
        $dispatch:ident,
        $spawn:ident :: $method:ident,
        $task:ty,
        [$($extra:tt)*],
        [$($activated:tt)*],
        [$($spawner:tt)*],
        [$($reach:tt)*],
        [$($stored:tt)*],
        [$($interface:tt)*],
        [$($pool:tt)*]
    ) => {
        #[doc = $doc]
        pub mod $flavor {
            use alloc::boxed::Box;
            use alloc::vec::Vec;
            use core::future::{Future as _, poll_fn};
            use core::hash::Hash;
            use core::num::NonZeroUsize;
            use core::pin::pin;
            use core::task::Poll;
            use core::time::Duration;

            use futures_util::future::{Either, select};
            use futures_util::stream::{FuturesUnordered, StreamExt};
            use hashbrown::HashMap;
            use teatro::runtime::{Access, Decode, Encode, Fingerprint, $dispatch};
            use teatro::system::{ETag, Load, Save, Saved, SpawnApi, StoreApi};
            use teatro::{GrainId, GrainInterface, NoReply, Persistence, Pinned, Stateless, Virtual};

            use super::ACTIVATED;
            use crate::activator::{Activator, Drain, Mode, Retired};
            use crate::binding::{Binding, Capacity, Channels, Route, Silo, $spawn};
            use crate::cluster::CodecOf;
            use crate::config::{Deferral, HostConfig, Locating, PoolConfig};
            use crate::context::{Awaiting, Cx, Responder};
            use crate::delivery::$flavor as delivery;
            use crate::host::{
                Activate, Boot, ChannelsOf, Done, Envelope, Finished, Host, Inbox, Lineage, Mail,
                Sink, Stop,
            };
            pub use crate::cluster::$flavor::{expose, network};
            pub use crate::topic::$flavor::{topic, topic_for};
            use crate::placement::Placed;
            use crate::stored::{Stored, StoredConfig};
            use crate::spawner::{Refused, Spawner};

            type Key<G> = <<G as teatro::Grain>::Interface as GrainInterface>::Key;
            type Of<G> = <G as teatro::Grain>::Interface;

            async fn recv<I: GrainInterface, S: Silo, R: 'static>(
                inbox: &mut Inbox<I, S, R>,
            ) -> Option<Envelope<I, S, R>> {
                poll_fn(|cx| ChannelsOf::<S>::poll_recv(inbox, cx)).await
            }

            /// Wait until the activation that `after` follows has ended.
            async fn follow<S: Silo>(after: Option<Finished<S>>) {
                if let Some(mut finished) = after {
                    let _ended = poll_fn(|cx| ChannelsOf::<S>::poll_recv(&mut finished, cx)).await;
                }
            }

            /// Tell the activator of `I` that the activation `generation`
            /// of `key` ended.
            async fn retired<I, S>(silo: &'static S, key: I::Key, generation: u64)
            where
                I: GrainInterface<Key: Hash>,
                S: Route<I>,
                $($reach)*
            {
                let Some(activator) = Route::<I>::host(silo).activator().cloned() else {
                    return;
                };
                let until = delivery::until(silo, None);
                let msg = Retired::<I> { key, generation };
                let _activator_gone = delivery::offer(silo, activator, until, msg, |msg| {
                    Envelope::internal((), msg.into())
                })
                .await;
            }

            /// Drain the activator of `I`: see
            /// [`Running::drain`](crate::Running::drain).
            async fn drain<I, S>(silo: &'static S)
            where
                I: GrainInterface<Key: Hash>,
                S: Route<I>,
                $($reach)*
            {
                let Some(activator) = Route::<I>::host(silo).activator().cloned() else {
                    return;
                };
                let (done, finished) = ChannelsOf::<S>::channel(Capacity::ONE);
                let mut msg = Drain::<S> { done };
                loop {
                    let until = delivery::until(silo, None);
                    let offered =
                        delivery::offer(silo, activator.clone(), until, msg, |msg| {
                            Envelope::internal((), msg.into())
                        })
                        .await;
                    match offered {
                        Ok(()) => break,
                        Err(_) if ChannelsOf::<S>::room(&activator).is_none() => return,
                        Err(refused) => msg = refused,
                    }
                }
                crate::host::finished::<S>(finished).await;
            }

            /// End an activation: refuse further requests, answer those
            /// still queued with no reply, let the activation following it
            /// start, and tell its activator.
            async fn end<I, S>(
                silo: &'static S,
                key: I::Key,
                mut inbox: Inbox<I, S, Mail<I, S>>,
                done: Done<S>,
                generation: u64,
            )
            where
                I: GrainInterface<Key: Hash>,
                S: Route<I>,
                $($reach)*
            {
                ChannelsOf::<S>::close(&mut inbox);
                drop(inbox);
                drop(done);
                retired::<I, S>(silo, key, generation).await;
            }

            /// Ask the store of `G` with `msg` and await its reply.
            #[cfg_attr(feature = "tracing", tracing::instrument(
                target = "teatro::grain",
                level = "debug",
                name = "store",
                skip_all,
                fields(grain = Of::<G>::NAME, key = ?id.key(), request = M::NAME),
            ))]
            async fn store<G, S, M>(
                silo: &'static S,
                id: &GrainId<Of<G>>,
                msg: M,
            ) -> Result<M::Reply, NoReply>
            where
                G: Virtual,
                S: Route<StoreApi<G>>,
                <StoreApi<G> as GrainInterface>::Request: From<M>,
                M: teatro::Message,
                Key<G>: Hash,
                GrainId<Of<G>>: Hash,
                $($stored)*
            {
                let (sender, receiver) = ChannelsOf::<S>::channel(Capacity::ONE);
                let delivered = delivery::deliver::<StoreApi<G>, S, _>(
                    silo,
                    id.clone(),
                    msg,
                    None,
                    |key, msg| Envelope::message(key, msg, Sink::awaiting(sender), None),
                )
                .await;
                match delivered {
                    Ok(()) => Awaiting::<S, M::Reply>::new(silo, receiver).reply().await,
                    Err(_refused) => Err(NoReply),
                }
            }

            /// A request in the mailbox of grain `G`.
            type Turn<G, S> =
                Envelope<Of<G>, S, <G as $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>>::Mailbox>;

            async fn query_turn<G, S>(
                silo: &'static S,
                grain: &G,
                envelope: Turn<G, S>,
            ) where
                G: $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>,
                S: Silo,
            {
                let mut cx = Cx::new(silo, GrainId::new(envelope.key), envelope.deadline);
                let mut responder = Responder::of(silo, &envelope.sink);
                let handled = grain.query(envelope.request, &mut cx, &mut responder).await;
                #[cfg(feature = "tracing")]
                crate::trace::handled::<G>(matches!(handled, Ok(Ok(()))));
                match handled {
                    Ok(Ok(())) => envelope.sink.complete(responder.take()),
                    Ok(Err(_)) | Err(_) => envelope.sink.fail(),
                }
            }

            /// Run every read request that arrives while reads are running,
            /// alongside each other. Returns the write request that ended
            /// the batch, if any.
            async fn read_batch<G, S, R>(
                silo: &'static S,
                grain: &G,
                first: Turn<G, S>,
                inbox: &mut Inbox<Of<G>, S, R>,
            ) -> Option<Turn<G, S>>
            where
                G: $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>,
                G::Mailbox: From<R>,
                S: Silo,
                R: 'static,
            {
                let mut running = FuturesUnordered::new();
                running.push(turn!(silo, first, query_turn(silo, grain, first)));
                loop {
                    let next = {
                        let incoming = pin!(recv(inbox));
                        match select(running.next(), incoming).await {
                            Either::Left((done, _)) => Either::Left(done),
                            Either::Right((arrived, _)) => Either::Right(arrived),
                        }
                    };
                    match next {
                        Either::Left(Some(())) => {
                            if running.is_empty() {
                                return None;
                            }
                        }
                        Either::Left(None) => return None,
                        Either::Right(Some(envelope)) => {
                            let envelope: Turn<G, S> = envelope.into_mailbox();
                            if envelope.expired(silo) {
                                envelope.sink.fail();
                            } else if G::access(&envelope.request) == Access::Write {
                                while running.next().await.is_some() {}
                                return Some(envelope);
                            } else {
                                running.push(turn!(silo, envelope, query_turn(silo, grain, envelope)));
                            }
                        }
                        Either::Right(None) => {
                            while running.next().await.is_some() {}
                            return None;
                        }
                    }
                }
            }

            /// Deferred turns of an activation that replied before being
            /// saved.
            #[derive(Default)]
            struct Unsaved {
                turns: usize,
                until: Option<Duration>,
            }

            impl Unsaved {
                fn any(&self) -> bool {
                    self.turns > 0
                }

                fn due<S: Silo>(&self, silo: &'static S) -> bool {
                    self.until.is_some_and(|until| silo.binding().now() >= until)
                }
            }

            /// Save `grain` if the store still holds `expected`.
            async fn save<G, S>(
                silo: &'static S,
                id: &GrainId<Of<G>>,
                grain: G,
                expected: Option<ETag>,
            ) -> Option<(G, ETag)>
            where
                G: Virtual,
                S: Route<StoreApi<G>>,
                Key<G>: Hash,
                GrainId<Of<G>>: Hash,
                $($stored)*
            {
                match store::<G, S, Save<G>>(silo, id, Save { grain, expected }).await {
                    Ok(Saved { grain, outcome: Ok(tag) }) => Some((grain, tag)),
                    Ok(Saved { outcome: Err(_), .. }) | Err(_) => {
                        #[cfg(feature = "tracing")]
                        tracing::error!(
                            target: crate::trace::GRAIN,
                            grain = Of::<G>::NAME,
                            key = ?id.key(),
                            "grain could not be saved"
                        );
                        None
                    }
                }
            }

            /// Save the deferred turns of an activation. Returns the grain
            /// and its new tag, or `None` when they could not be saved and
            /// the activation must end.
            async fn flush<G, S>(
                silo: &'static S,
                id: &GrainId<Of<G>>,
                grain: G,
                expected: Option<ETag>,
                unsaved: &mut Unsaved,
            ) -> Option<(G, Option<ETag>)>
            where
                G: Virtual,
                S: Route<StoreApi<G>>,
                Key<G>: Hash,
                GrainId<Of<G>>: Hash,
                $($stored)*
            {
                let (grain, tag) = save::<G, S>(silo, id, grain, expected).await?;
                *unsaved = Unsaved::default();
                Some((grain, Some(tag)))
            }

            /// Run a write turn of a virtual grain and persist it as the
            /// turn asked: saved before its reply, skipped, or deferred.
            /// A failed turn is always saved. Returns the grain and its
            /// tag, or `None` when the grain could not be saved and the
            /// activation must end.
            async fn write_turn<G, S>(
                silo: &'static S,
                id: &GrainId<Of<G>>,
                mut grain: G,
                expected: Option<ETag>,
                unsaved: &mut Unsaved,
                envelope: Turn<G, S>,
            ) -> Option<(G, Option<ETag>)>
            where
                G: Virtual + $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>> + Send,
                S: Route<Of<G>> + Route<StoreApi<G>>,
                Key<G>: Hash,
                GrainId<Of<G>>: Hash,
                $($stored)*
            {
                let Envelope { request, sink, deadline, .. } = envelope;
                let mut cx = Cx::new(silo, id.clone(), deadline);
                let mut responder = Responder::of(silo, &sink);
                let handled = grain.dispatch(request, &mut cx, &mut responder).await;
                #[cfg(feature = "tracing")]
                crate::trace::handled::<G>(handled.is_ok());
                let persistence = match handled {
                    Ok(()) => cx.persistence(),
                    Err(_) => Persistence::Save,
                };
                let deferral = Route::<Of<G>>::host(silo).deferral();
                match persistence {
                    Persistence::Skip => {
                        sink.complete(responder.take());
                        return Some((grain, expected));
                    }
                    Persistence::Defer if deferral.defers() => {
                        sink.complete(responder.take());
                        unsaved.turns = unsaved.turns.saturating_add(1);
                        if unsaved.until.is_none() {
                            unsaved.until = deferral
                                .within
                                .map(|within| silo.binding().now().saturating_add(within));
                        }
                        if deferral.turns.limit().is_some_and(|turns| unsaved.turns >= turns) {
                            return flush::<G, S>(silo, id, grain, expected, unsaved).await;
                        }
                        return Some((grain, expected));
                    }
                    Persistence::Save | Persistence::Defer => {}
                }
                match save::<G, S>(silo, id, grain, expected).await {
                    Some((grain, tag)) => {
                        *unsaved = Unsaved::default();
                        let reply = handled.map_err(|_| NoReply).and_then(|()| responder.take());
                        sink.complete(reply);
                        Some((grain, Some(tag)))
                    }
                    None => {
                        sink.fail();
                        None
                    }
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
            }

            impl<I: GrainInterface, S: Silo, R> Next<I, S, R> {
                fn into_mailbox<T: From<R>>(self) -> Next<I, S, T> {
                    match self {
                        Self::Request(envelope) => Next::Request(envelope.into_mailbox()),
                        Self::Flush => Next::Flush,
                        Self::Ended => Next::Ended,
                    }
                }
            }

            /// What woke an activation waiting for its next request.
            enum Woke<I: GrainInterface, S: Silo, R> {
                Arrived(Option<Envelope<I, S, R>>),
                Asked(Option<Done<S>>),
                Elapsed,
            }

            /// Whether an activation still listens for a request to
            /// retire, and the drain it holds until it ends once asked.
            struct Retiring<S: Silo> {
                stop: Stop<S>,
                listening: bool,
                held: Option<Done<S>>,
            }

            /// The next request for an activation reading `inbox`, or
            /// [`Next::Flush`] once `flush_at` passes first. Past the idle
            /// timeout of `I` without a request, or once asked to retire,
            /// the inbox is closed and only what was already queued comes,
            /// then [`Next::Ended`].
            async fn next_request<I, S>(
                silo: &'static S,
                inbox: &mut Inbox<I, S, Mail<I, S>>,
                closed: &mut bool,
                flush_at: Option<Duration>,
                retiring: &mut Retiring<S>,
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
                        Woke::Elapsed if flushing => return Next::Flush,
                        Woke::Asked(None) => retiring.listening = false,
                        Woke::Asked(Some(done)) => {
                            retiring.listening = false;
                            retiring.held = Some(done);
                            ChannelsOf::<S>::close(inbox);
                            *closed = true;
                        }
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
                S: Route<Of<G>> + Route<StoreApi<G>> + Route<SpawnApi<$task>>,
                Key<G>: Hash,
                GrainId<Of<G>>: Hash,
                $($stored)*
                $($activated)*
            {
                let Lineage { after, done, generation, stop } = lineage;
                let mut retiring = Retiring::<S> { stop, listening: true, held: None };
                follow::<S>(after).await;
                let id = GrainId::<Of<G>>::new(key.clone());
                let loaded = store::<G, S, Load<G>>(silo, &id, Load::new()).await;
                let (mut grain, mut tag) = match loaded {
                    Ok(Some((grain, tag))) => (grain, Some(tag)),
                    Ok(None) => (G::default(), None),
                    Err(_) => {
                        #[cfg(feature = "tracing")]
                        tracing::error!(
                            target: crate::trace::GRAIN,
                            grain = Of::<G>::NAME,
                            ?key,
                            "grain could not be loaded"
                        );
                        return end::<Of<G>, S>(silo, key, inbox, done, generation).await;
                    }
                };
                #[cfg(feature = "tracing")]
                tracing::debug!(
                    target: crate::trace::GRAIN,
                    grain = Of::<G>::NAME,
                    ?key,
                    new = tag.is_none(),
                    "grain activated"
                );
                let mut held = G::activated()
                    .map(|request| Envelope::request(key.clone(), request, Some(ACTIVATED)));
                let mut closed = false;
                let mut unsaved = Unsaved::default();
                loop {
                    let next = if unsaved.due(silo) {
                        Next::Flush
                    } else if let Some(envelope) = held.take() {
                        Next::Request(envelope)
                    } else {
                        next_request::<Of<G>, S>(
                            silo,
                            &mut inbox,
                            &mut closed,
                            unsaved.until,
                            &mut retiring,
                        )
                        .await
                        .into_mailbox()
                    };
                    let envelope = match next {
                        Next::Request(envelope) => envelope,
                        Next::Flush => {
                            match flush::<G, S>(silo, &id, grain, tag, &mut unsaved).await {
                                Some((saved, new_tag)) => {
                                    grain = saved;
                                    tag = new_tag;
                                    continue;
                                }
                                None => break,
                            }
                        }
                        Next::Ended => {
                            if unsaved.any() {
                                let _saved_or_lost = save::<G, S>(silo, &id, grain, tag).await;
                            }
                            break;
                        }
                    };
                    if envelope.expired(silo) {
                        envelope.sink.fail();
                        continue;
                    }
                    if G::access(&envelope.request) == Access::Read {
                        held = read_batch(silo, &grain, envelope, &mut inbox).await;
                        continue;
                    }
                    let turn = turn!(
                        silo,
                        envelope,
                        write_turn(silo, &id, grain, tag, &mut unsaved, envelope)
                    );
                    match turn.await {
                        Some((kept, new_tag)) => {
                            grain = kept;
                            tag = new_tag;
                        }
                        None => break,
                    }
                }
                #[cfg(feature = "tracing")]
                tracing::debug!(
                    target: crate::trace::GRAIN,
                    grain = Of::<G>::NAME,
                    ?key,
                    "grain retired"
                );
                end::<Of<G>, S>(silo, key, inbox, done, generation).await;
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
                G::Mailbox: From<Mail<Of<G>, S>>,
                S: Route<Of<G>> + Route<StoreApi<G>> + Route<SpawnApi<$task>>,
                Key<G>: Hash,
                GrainId<Of<G>>: Hash,
                $($extra)*
                $($activated)*
                $($stored)*
            {
                Box::pin(run_virtual::<G, S>(silo, key, inbox, lineage))
            }

            fn placed<G, S>(silo: &'static S, key: &Key<G>) -> bool
            where
                G: teatro::Grain,
                S: Silo,
                <Of<G> as GrainInterface>::Placement: Placed<S, Of<G>>,
            {
                <<Of<G> as GrainInterface>::Placement as Placed<S, Of<G>>>::allows(silo, key)
            }

            /// Start an activator of `I` once the silo is shared, and build
            /// the host that reaches it.
            fn activator_host<I, S>(
                boot: &mut Boot<S>,
                activate: Activate<I, S, $task, Mail<I, S>>,
                allows: crate::host::Allows<I, S>,
                mode: Mode,
                config: &HostConfig,
            ) -> Host<I, S, Mail<I, S>>
            where
                I: GrainInterface<Key: Hash + Send>,
                S: Route<I> + Route<SpawnApi<$task>>,
                S::Binding: $spawn,
                CodecOf<S>: Encode<I::Key> + Decode<I::Key>,
                $($interface)*
            {
                let activator =
                    Activator::new(activate, allows, mode, config.mailbox, Locating::of(config));
                let (mailbox, inbox) = ChannelsOf::<S>::channel(config.activator);
                boot.defer(move |silo| {
                    silo.binding()
                        .$method(Box::pin(run_pinned::<Activator<I, S, $task, Mail<I, S>>, S>(
                            silo, None, activator, inbox,
                        )))
                        .map_err(|_task| Refused)
                });
                if mode == Mode::PerKey {
                    boot.on_drain(drain::<I, S>);
                    boot.on_fence(fence::<I, S>);
                }
                boot.on_moved(Fingerprint::interface::<I>(), relocate::<I, S>);
                Host::activated(mailbox, allows, config.idle, Deferral::of(config))
            }

            /// Hand `msg` to the activator of `I` from a task of the silo's
            /// spawner, without waiting.
            fn tell_activator<I, S, M>(silo: &'static S, msg: M) -> bool
            where
                I: GrainInterface<Key: Hash + Send>,
                S: Route<I> + Route<SpawnApi<$task>>,
                M: teatro::Message + Send,
                <crate::ActivatorApi<I, S, Mail<I, S>> as GrainInterface>::Request: From<M>,
                $($interface)*
            {
                let Some(activator) = Route::<I>::host(silo).activator().cloned() else {
                    return false;
                };
                let telling: $task = Box::pin(async move {
                    let until = delivery::until(silo, None);
                    let _activator_gone = delivery::offer(silo, activator, until, msg, |msg| {
                        Envelope::internal((), msg.into())
                    })
                    .await;
                });
                Route::<SpawnApi<$task>>::host(silo)
                    .try_deliver(silo, (), telling, |key, task| {
                        Envelope::internal(key, teatro::system::Spawn(task).into())
                    })
                    .is_ok()
            }

            /// Tell the activator of `I` that the grain with the encoded
            /// key `key` lives on `peer`.
            fn relocate<I, S>(silo: &'static S, key: &[u8], peer: crate::PeerOf<S>) -> bool
            where
                I: GrainInterface<Key: Hash + Send>,
                S: Route<I> + Route<SpawnApi<$task>>,
                CodecOf<S>: Decode<I::Key>,
                $($interface)*
            {
                let Some(key) = silo.network().and_then(|network| network.codec.decode(key).ok())
                else {
                    return false;
                };
                tell_activator::<I, S, _>(silo, crate::activator::Relocated::<I, S> { key, peer })
            }

            /// Retire every activation of `I`.
            fn fence<I, S>(silo: &'static S)
            where
                I: GrainInterface<Key: Hash + Send>,
                S: Route<I> + Route<SpawnApi<$task>>,
                $($interface)*
            {
                let _spawner_full = tell_activator::<I, S, _>(silo, crate::activator::Fence);
            }

            /// Run `grain` as a pinned grain serving every key, reading
            /// `inbox`.
            pub(crate) fn pinned_task<G, S>(silo: &'static S, grain: G, inbox: Inbox<Of<G>, S>) -> $task
            where
                G: Pinned + $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>,
                S: Silo,
                Key<G>: Hash,
                $($extra)*
            {
                Box::pin(run_pinned::<G, S>(silo, None, grain, inbox))
            }

            /// Start the activator of `G`'s interface once the silo is
            /// shared, and build the host that reaches it.
            fn activated<G, S>(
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
                <Of<G> as GrainInterface>::Placement: Placed<S, Of<G>>,
                Key<G>: Hash + Send,
                CodecOf<S>: Encode<Key<G>> + Decode<Key<G>>,
                $($extra)*
                $($activated)*
            {
                activator_host::<Of<G>, S>(boot, activate, placed::<G, S>, mode, config)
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

            /// Whether this silo may run a grain it never runs.
            const fn nowhere<I: GrainInterface, S: Silo>(_: &'static S, _: &I::Key) -> bool {
                false
            }

            /// Reach grains of `I` that other silos host: the silo runs
            /// none of them, and sends every message to the silo the
            /// directory names. Without a network, messages to them are
            /// handed back undelivered.
            pub fn host_remote<I, S>(boot: &mut Boot<S>, config: HostConfig) -> Host<I, S, Mail<I, S>>
            where
                I: GrainInterface<Key: Hash + Send>,
                S: Route<I> + Route<SpawnApi<$task>>,
                S::Binding: $spawn,
                CodecOf<S>: Encode<I::Key> + Decode<I::Key>,
                $($interface)*
            {
                activator_host::<I, S>(boot, never::<I, S>, nowhere::<I, S>, Mode::Remote, &config)
            }

            /// Host virtual grains of type `G`: activated on demand by an
            /// activator grain, where their placement allows, started by the
            /// silo's spawner grain, and persisted through its
            /// `StoreApi<G>`.
            ///
            /// A grain placed [`NextTo`](teatro::NextTo) a capability is only
            /// activated for keys the silo pins that capability for;
            /// messages to other keys are handed back undelivered.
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
                S: Route<Of<G>, Mail = G::Mailbox> + Route<StoreApi<G>> + Route<SpawnApi<$task>>,
                S::Binding: $spawn,
                <Of<G> as GrainInterface>::Placement: Placed<S, Of<G>>,
                Key<G>: Hash + Send,
                GrainId<Of<G>>: Hash,
                CodecOf<S>: Encode<Key<G>> + Decode<Key<G>>,
                $($extra)*
                $($activated)*
                $($stored)*
            {
                activated::<G, S>(boot, activate_virtual::<G, S>, Mode::PerKey, &config)
            }

            async fn run_stateless<G, S>(silo: &'static S, mut inbox: Inbox<Of<G>, S, Mail<Of<G>, S>>)
            where
                G: Stateless + $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>,
                G::Mailbox: From<Mail<Of<G>, S>>,
                S: Route<Of<G>>,
            {
                let Some(envelope) = recv(&mut inbox).await else {
                    return;
                };
                let envelope: Turn<G, S> = envelope.into_mailbox();
                if envelope.expired(silo) || G::access(&envelope.request) == Access::Write {
                    envelope.sink.fail();
                    return;
                }
                let grain = G::default();
                turn!(silo, envelope, query_turn(silo, &grain, envelope)).await;
            }

            fn activate_stateless<G, S>(
                silo: &'static S,
                _key: Key<G>,
                inbox: Inbox<Of<G>, S, Mail<Of<G>, S>>,
                _first: Lineage<S>,
            ) -> $task
            where
                G: Stateless + $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>,
                G::Mailbox: From<Mail<Of<G>, S>>,
                S: Route<Of<G>> + Route<SpawnApi<$task>>,
                $($extra)*
                $($activated)*
            {
                Box::pin(run_stateless::<G, S>(silo, inbox))
            }

            /// Host stateless grains of type `G`: a fresh activation for
            /// every request, started through the silo's spawner grain,
            /// never stored.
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
                S: Route<Of<G>, Mail = G::Mailbox> + Route<SpawnApi<$task>>,
                S::Binding: $spawn,
                <Of<G> as GrainInterface>::Placement: Placed<S, Of<G>>,
                Key<G>: Hash + Send,
                CodecOf<S>: Encode<Key<G>> + Decode<Key<G>>,
                $($extra)*
                $($activated)*
            {
                activated::<G, S>(
                    boot,
                    activate_stateless::<G, S>,
                    Mode::PerRequest,
                    &config,
                )
            }

            async fn run_pinned<G, S>(
                silo: &'static S,
                key: Option<Key<G>>,
                mut grain: G,
                inbox: Inbox<Of<G>, S>,
            ) where
                G: Pinned + $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>,
                S: Silo,
            {
                let mut inbox = inbox;
                let mut held = key.and_then(|key| {
                    G::activated()
                        .map(|request| Envelope::request(key, request, Some(ACTIVATED)))
                });
                loop {
                    let envelope = match held.take() {
                        Some(envelope) => envelope,
                        None => match recv(&mut inbox).await {
                            Some(envelope) => envelope.into_mailbox(),
                            None => return,
                        },
                    };
                    if envelope.expired(silo) {
                        envelope.sink.fail();
                        continue;
                    }
                    if G::access(&envelope.request) == Access::Read {
                        held = read_batch(silo, &grain, envelope, &mut inbox).await;
                        continue;
                    }
                    let _outcome_is_the_callers = unstored_turn(silo, &mut grain, envelope).await;
                }
            }

            /// Host pinned grains, each serving the grain of its key, and
            /// started once the silo is shared.
            pub fn pin<G, S>(
                boot: &mut Boot<S>,
                config: HostConfig,
                grains: impl IntoIterator<Item = (Key<G>, G)>,
            ) -> Host<Of<G>, S>
            where
                G: Pinned + $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>,
                S: Silo,
                S::Binding: $spawn,
                Key<G>: Hash,
                $($extra)*
            {
                let mut keys = HashMap::new();
                for (key, grain) in grains {
                    let (mailbox, inbox) = ChannelsOf::<S>::channel(config.mailbox);
                    keys.insert(key.clone(), mailbox);
                    boot.defer(move |silo| {
                        silo.binding()
                            .$method(Box::pin(run_pinned::<G, S>(silo, Some(key), grain, inbox)))
                            .map_err(|_task| Refused)
                    });
                }
                Host::pinned(keys, None)
            }

            /// Host one pinned grain serving every key of its interface,
            /// started once the silo is shared.
            pub fn pin_all<G, S>(
                boot: &mut Boot<S>,
                config: HostConfig,
                grain: G,
            ) -> Host<Of<G>, S>
            where
                G: Pinned + $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>,
                S: Silo,
                S::Binding: $spawn,
                Key<G>: Hash,
                $($extra)*
            {
                let (mailbox, inbox) = ChannelsOf::<S>::channel(config.mailbox);
                boot.defer(move |silo| {
                    silo.binding()
                        .$method(Box::pin(run_pinned::<G, S>(silo, None, grain, inbox)))
                        .map_err(|_task| Refused)
                });
                Host::pinned(HashMap::new(), Some(mailbox))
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
                S: Route<Of<G>, Mail = G::Mailbox> + Route<StoreApi<G>> + Route<SpawnApi<$task>>,
                S::Binding: $spawn,
                <Of<G> as GrainInterface>::Placement: Placed<S, Of<G>>,
                Key<G>: Hash + Send,
                GrainId<Of<G>>: Hash,
                CodecOf<S>: Encode<Key<G>> + Decode<Key<G>>,
                $($extra)*
                $($activated)*
                $($stored)*
            {
                type Interface = Of<G>;
                type Mail = Mail<Of<G>, S>;

                fn host(boot: &mut Boot<S>, config: HostConfig) -> Host<Of<G>, S, Mail<Of<G>, S>> {
                    host_virtual::<G, S>(boot, config)
                }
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

            /// Host virtual grains of type `G`, as [`host_virtual`] does,
            /// together with their store: a pinned grain serving the
            /// [`StoreApi<G>`] of every key.
            ///
            /// The silo routes the interface of `G` and its `StoreApi`
            /// through the two hosts returned.
            pub fn host_stored<G, S, P>(
                boot: &mut Boot<S>,
                config: StoredConfig,
                store: P,
            ) -> Stored<G, S, G::Mail>
            where
                G: Virtual + HostVirtual<S, Interface = Of<G>>,
                S: Silo,
                P: PinAll<S, Interface = StoreApi<G>>,
            {
                let grains = G::host(boot, config.grains);
                let store = store.hosted(boot, config.store);
                Stored { grains, store }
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
            pub fn pool<G, S>(
                boot: &mut Boot<S>,
                config: PoolConfig,
                keys: impl IntoIterator<Item = Key<G>>,
            ) -> Host<Of<G>, S>
            where
                G: Pinned + Default + $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>,
                S: Silo,
                S::Binding: $spawn,
                Key<G>: Hash,
                $($extra)*
                $($pool)*
            {
                let mut mailboxes = HashMap::new();
                for key in keys {
                    let (mailbox, inbox) = ChannelsOf::<S>::channel(config.mailbox);
                    mailboxes.insert(key.clone(), mailbox);
                    boot.defer(move |silo| {
                        let pool = run_pool::<G, S>(silo, key, config.members, inbox);
                        silo.binding()
                            .$method(Box::pin(pool))
                            .map_err(|_task| Refused)
                    });
                }
                Host::pinned(mailboxes, None)
            }

            /// The pool of grain `key`: hands each request in `inbox` to an
            /// idle member, or to a new one while fewer than `members` are
            /// alive, until the silo stops and the busy members are done.
            async fn run_pool<G, S>(
                silo: &'static S,
                key: Key<G>,
                members: NonZeroUsize,
                mut inbox: Inbox<Of<G>, S>,
            ) where
                G: Default + $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>,
                S: Silo,
            {
                let mut idle = Vec::new();
                let mut busy = FuturesUnordered::new();
                let mut open = true;
                loop {
                    let room = !idle.is_empty() || idle.len() + busy.len() < members.get();
                    let next = if !(open && room) {
                        match busy.next().await {
                            Some(member) => Either::Left(member),
                            None => return,
                        }
                    } else if busy.is_empty() {
                        Either::Right(recv(&mut inbox).await)
                    } else {
                        let incoming = pin!(recv(&mut inbox));
                        match select(busy.next(), incoming).await {
                            Either::Left((member, _)) => Either::Left(member.flatten()),
                            Either::Right((arrived, _)) => Either::Right(arrived),
                        }
                    };
                    match next {
                        Either::Left(member) => idle.extend(member),
                        Either::Right(None) => open = false,
                        Either::Right(Some(envelope)) => {
                            let envelope: Turn<G, S> = envelope.into_mailbox();
                            if envelope.expired(silo) {
                                envelope.sink.fail();
                                continue;
                            }
                            let member = idle
                                .pop()
                                .map_or_else(|| (G::default(), Some(key.clone())), |grain| (grain, None));
                            busy.push(serve::<G, S>(silo, member, envelope));
                        }
                    }
                }
            }

            /// One turn of a pool member on `envelope`, after starting it as
            /// the grain of its key when it is new. Hands the member back,
            /// unless it failed to start, which answers the request with no
            /// reply.
            async fn serve<G, S>(
                silo: &'static S,
                (mut grain, new): (G, Option<Key<G>>),
                envelope: Turn<G, S>,
            ) -> Option<G>
            where
                G: $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>,
                S: Silo,
            {
                if let Some(key) = new
                    && let Some(request) = G::activated()
                {
                    let first = Envelope::request(key, request, Some(ACTIVATED));
                    if !unstored_turn(silo, &mut grain, first).await {
                        envelope.sink.fail();
                        return None;
                    }
                }
                if G::access(&envelope.request) == Access::Read {
                    turn!(silo, envelope, query_turn(silo, &grain, envelope)).await;
                } else {
                    let _outcome_is_the_callers = unstored_turn(silo, &mut grain, envelope).await;
                }
                Some(grain)
            }

            /// Run the write turn of `envelope` on `grain`, which is never
            /// saved, and answer its sender; whether the handler succeeded.
            async fn unstored_turn<G, S>(silo: &'static S, grain: &mut G, envelope: Turn<G, S>) -> bool
            where
                G: $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>,
                S: Silo,
            {
                #[cfg(feature = "tracing")]
                let (turn, envelope) = {
                    let mut envelope = envelope;
                    (envelope.turn(silo), envelope)
                };
                let mut cx = Cx::new(silo, GrainId::new(envelope.key), envelope.deadline);
                let mut responder = Responder::of(silo, &envelope.sink);
                #[cfg(not(feature = "tracing"))]
                let handling = grain.dispatch(envelope.request, &mut cx, &mut responder);
                #[cfg(feature = "tracing")]
                let handling = tracing::Instrument::instrument(
                    turn.in_scope(|| grain.dispatch(envelope.request, &mut cx, &mut responder)),
                    turn.clone(),
                );
                let handled = handling.await;
                #[cfg(feature = "tracing")]
                let _ending = turn.enter();
                #[cfg(feature = "tracing")]
                crate::trace::handled::<G>(handled.is_ok());
                let succeeded = handled.is_ok();
                let reply = handled.map_err(|_| NoReply).and_then(|()| responder.take());
                envelope.sink.complete(reply);
                succeeded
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
                let (mailbox, inbox) = ChannelsOf::<S>::channel(config.mailbox);
                boot.defer(move |silo| {
                    silo.binding()
                        .$method(Box::pin(run_pinned::<Spawner<$task>, S>(
                            silo,
                            None,
                            Spawner::default(),
                            inbox,
                        )))
                        .map_err(|_task| Refused)
                });
                Host::pinned(HashMap::new(), Some(mailbox))
            }
        }
    };
}

flavor!(
    "Hosting grains that implement [`LocalDispatch`](teatro::runtime::LocalDispatch), \
     on the current thread.",
    local,
    LocalDispatch,
    SpawnLocal::spawn_local,
    crate::binding::LocalTask,
    [],
    [],
    [],
    [],
    [],
    [],
    []
);

flavor!(
    "Hosting grains that implement [`Dispatch`](teatro::runtime::Dispatch), on any thread.",
    shared,
    Dispatch,
    Spawn::spawn,
    crate::binding::SendTask,
    [
        S: Sync,
        <S::Binding as Binding>::Sleep: Send,
        crate::host::ReplySender<S>: Send,
        crate::host::ReplyReceiver<S>: Send,
        Inbox<Of<G>, S>: Send,
        Key<G>: Send + Sync,
        <Of<G> as GrainInterface>::Request: Send,
        <G as teatro::Grain>::Error: Send,
        Host<Of<G>, S>: Sync,
        crate::host::Mailbox<Of<G>, S>: Send,
    ],
    [
        Mail<Of<G>, S>: Send,
        Inbox<Of<G>, S, Mail<Of<G>, S>>: Send,
        Host<Of<G>, S, Mail<Of<G>, S>>: Sync,
        crate::host::Mailbox<Of<G>, S, Mail<Of<G>, S>>: Send,
        Inbox<crate::ActivatorApi<Of<G>, S, Mail<Of<G>, S>>, S>: Send,
        Activator<Of<G>, S, crate::binding::SendTask, Mail<Of<G>, S>>: Send + Sync,
        Done<S>: Send,
        Stop<S>: Send,
        crate::host::Stopper<S>: Send,
        Finished<S>: Send,
        crate::host::Resolver<Of<G>, S, Mail<Of<G>, S>>: Send,
        Envelope<SpawnApi<crate::binding::SendTask>, S, Mail<SpawnApi<crate::binding::SendTask>, S>>: Send,
        Envelope<crate::ActivatorApi<SpawnApi<crate::binding::SendTask>, S, Mail<SpawnApi<crate::binding::SendTask>, S>>, S>: Send,
        crate::host::Mailbox<SpawnApi<crate::binding::SendTask>, S, Mail<SpawnApi<crate::binding::SendTask>, S>>: Send,
        crate::host::Mailbox<crate::ActivatorApi<SpawnApi<crate::binding::SendTask>, S, Mail<SpawnApi<crate::binding::SendTask>, S>>, S>: Send,
        crate::host::Resolution<SpawnApi<crate::binding::SendTask>, S, Mail<SpawnApi<crate::binding::SendTask>, S>>: Send,
        crate::host::Resolver<SpawnApi<crate::binding::SendTask>, S, Mail<SpawnApi<crate::binding::SendTask>, S>>: Send,
        <crate::ActivatorApi<Of<G>, S, Mail<Of<G>, S>> as GrainInterface>::Request: Send,
        crate::host::Mailbox<crate::ActivatorApi<Of<G>, S, Mail<Of<G>, S>>, S>: Send + Sync,
        ChannelsOf<S>: crate::binding::SendChannels,
        Envelope<crate::ActivatorApi<Of<G>, S, Mail<Of<G>, S>>, S>: Send,
        Envelope<teatro::system::DirectoryApi<crate::BufferOf<S>, crate::PeerOf<S>>, S>: Send,
        crate::host::Mailbox<teatro::system::DirectoryApi<crate::BufferOf<S>, crate::PeerOf<S>>, S>: Send,
    ],
    [
        S: Sync,
        Inbox<SpawnApi<crate::binding::SendTask>, S>: Send,
        crate::host::Mailbox<SpawnApi<crate::binding::SendTask>, S>: Send,
        crate::host::ReplySender<S>: Send,
    ],
    [
        ChannelsOf<S>: crate::binding::SendChannels,
        Envelope<crate::ActivatorApi<I, S, Mail<I, S>>, S>: Send,
        crate::host::Mailbox<crate::ActivatorApi<I, S, Mail<I, S>>, S>: Send,
        I::Key: Send,
    ],
    [
        ChannelsOf<S>: crate::binding::SendChannels,
        Envelope<StoreApi<G>, S, Mail<StoreApi<G>, S>>: Send,
        Envelope<crate::ActivatorApi<StoreApi<G>, S, Mail<StoreApi<G>, S>>, S>: Send,
        crate::host::Mailbox<StoreApi<G>, S, Mail<StoreApi<G>, S>>: Send,
        crate::host::Mailbox<crate::ActivatorApi<StoreApi<G>, S, Mail<StoreApi<G>, S>>, S>: Send,
        crate::host::Resolution<StoreApi<G>, S, Mail<StoreApi<G>, S>>: Send,
        crate::host::Resolver<StoreApi<G>, S, Mail<StoreApi<G>, S>>: Send,
        Key<G>: Send,
    ],
    [
        S: Sync,
        <S::Binding as Binding>::Sleep: Send,
        crate::host::ReplySender<S>: Send,
        crate::host::ReplyReceiver<S>: Send,
        Mail<I, S>: Send,
        Inbox<crate::ActivatorApi<I, S, Mail<I, S>>, S>: Send,
        Inbox<I, S, Mail<I, S>>: Send,
        Activator<I, S, crate::binding::SendTask, Mail<I, S>>: Send + Sync,
        Done<S>: Send,
        Stop<S>: Send,
        crate::host::Stopper<S>: Send,
        Finished<S>: Send,
        crate::host::Resolver<I, S, Mail<I, S>>: Send,
        crate::host::Mailbox<I, S, Mail<I, S>>: Send,
        Envelope<SpawnApi<crate::binding::SendTask>, S, Mail<SpawnApi<crate::binding::SendTask>, S>>: Send,
        Envelope<crate::ActivatorApi<SpawnApi<crate::binding::SendTask>, S, Mail<SpawnApi<crate::binding::SendTask>, S>>, S>: Send,
        crate::host::Mailbox<SpawnApi<crate::binding::SendTask>, S, Mail<SpawnApi<crate::binding::SendTask>, S>>: Send,
        crate::host::Mailbox<crate::ActivatorApi<SpawnApi<crate::binding::SendTask>, S, Mail<SpawnApi<crate::binding::SendTask>, S>>, S>: Send,
        crate::host::Resolution<SpawnApi<crate::binding::SendTask>, S, Mail<SpawnApi<crate::binding::SendTask>, S>>: Send,
        crate::host::Resolver<SpawnApi<crate::binding::SendTask>, S, Mail<SpawnApi<crate::binding::SendTask>, S>>: Send,
        <crate::ActivatorApi<I, S, Mail<I, S>> as GrainInterface>::Request: Send,
        crate::host::Mailbox<crate::ActivatorApi<I, S, Mail<I, S>>, S>: Send + Sync,
        ChannelsOf<S>: crate::binding::SendChannels,
        Envelope<crate::ActivatorApi<I, S, Mail<I, S>>, S>: Send,
        Envelope<teatro::system::DirectoryApi<crate::BufferOf<S>, crate::PeerOf<S>>, S>: Send,
        crate::host::Mailbox<teatro::system::DirectoryApi<crate::BufferOf<S>, crate::PeerOf<S>>, S>: Send,
    ],
    [
        G: Send,
    ]
);
