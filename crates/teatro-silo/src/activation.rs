//! Activation loops and the functions that register grains while a silo is
//! built, stamped out for the local and the `Send` dispatch traits.

macro_rules! flavor {
    (
        $doc:literal,
        $flavor:ident,
        $dispatch:ident,
        $spawn:ident :: $method:ident,
        [$($extra:tt)*],
        [$($activated:tt)*]
    ) => {
        #[doc = $doc]
        pub mod $flavor {
            use alloc::boxed::Box;
            use core::future::poll_fn;
            use core::hash::Hash;
            use core::pin::pin;
            use core::time::Duration;

            use futures_util::future::{Either, select};
            use futures_util::stream::{FuturesUnordered, StreamExt};
            use hashbrown::HashMap;
            use teatro::runtime::{Access, $dispatch};
            use teatro::system::{ETag, Load, Save, Saved, StoreApi};
            use teatro::{GrainId, GrainInterface, NoReply, Pinned, Stateless, Virtual};

            use crate::activator::{Activator, ActivatorApi, Mode, Retire};
            use crate::binding::{Binding, Channels, Route, Silo, $spawn};
            use crate::context::{Awaiting, Cx, Responder};
            use crate::host::{Boot, ChannelsOf, Envelope, Host, Inbox, Mail, Reply, Sink};
            use crate::placement::Placed;

            type Key<G> = <<G as teatro::Grain>::Interface as GrainInterface>::Key;
            type Of<G> = <G as teatro::Grain>::Interface;

            async fn recv<I: GrainInterface, S: Silo>(
                mail: &mut Mail<I, S>,
            ) -> Option<Envelope<I, S>> {
                poll_fn(|cx| mail.poll_recv(cx)).await
            }

            /// Send `msg` to the pinned grain behind `mailbox`, returning
            /// the reply to await.
            fn ask<J, S, M>(
                silo: &'static S,
                mailbox: &crate::host::Mailbox<J, S>,
                key: J::Key,
                msg: M,
            ) -> Option<Awaiting<S, M::Reply>>
            where
                J: teatro::Accepts<M>,
                S: Silo,
                M: teatro::Message,
            {
                let (sender, receiver) = ChannelsOf::<S>::channel::<Result<Reply, NoReply>>();
                let envelope = Envelope {
                    key,
                    request: msg.into(),
                    sink: Sink::Await(sender),
                    deadline: None,
                };
                ChannelsOf::<S>::try_send(mailbox, envelope)
                    .ok()
                    .map(|()| Awaiting::new(silo, receiver))
            }

            /// Ask the activator of `I` whether the activation of `key` may
            /// end, having taken `handled` requests.
            async fn retire<I, S>(silo: &'static S, key: &I::Key, handled: u64) -> bool
            where
                I: GrainInterface<Key: Hash>,
                S: Route<I>,
            {
                let awaiting = match Route::<I>::host(silo).activator() {
                    None => return true,
                    Some(activator) => {
                        let msg = Retire::<I> {
                            key: key.clone(),
                            handled,
                        };
                        ask::<ActivatorApi<I, S>, S, _>(silo, activator, (), msg)
                    }
                };
                match awaiting {
                    Some(awaiting) => awaiting.reply().await.unwrap_or(false),
                    None => false,
                }
            }

            /// End the activation of `key` now, answering everything given
            /// to it with [`NoReply`] until its activator lets it go.
            async fn abandon<I, S>(silo: &'static S, key: &I::Key, mail: &mut Mail<I, S>)
            where
                I: GrainInterface<Key: Hash>,
                S: Route<I>,
            {
                loop {
                    while let Some(envelope) = mail.try_recv() {
                        envelope.sink.fail(silo);
                    }
                    if retire::<I, S>(silo, key, mail.taken).await {
                        return;
                    }
                }
            }

            /// Ask the store of `G` with `msg` and await its reply.
            async fn store<G, S, M>(
                silo: &'static S,
                id: &GrainId<Of<G>>,
                msg: M,
            ) -> Result<M::Reply, NoReply>
            where
                G: Virtual,
                S: Route<StoreApi<G>>,
                teatro::system::StoreRequest<G>: From<M>,
                M: teatro::Message,
                Key<G>: Hash,
                GrainId<Of<G>>: Hash,
            {
                let (sender, receiver) = ChannelsOf::<S>::channel::<Result<Reply, NoReply>>();
                let store = Route::<StoreApi<G>>::host(silo);
                let delivered = store.deliver(silo, id.clone(), msg, |key, msg| Envelope {
                    key,
                    request: msg.into(),
                    sink: Sink::Await(sender),
                    deadline: None,
                });
                match delivered {
                    Ok(()) => Awaiting::<S, M::Reply>::new(silo, receiver).reply().await,
                    Err(_undelivered) => Err(NoReply),
                }
            }

            async fn query_turn<G, S>(
                silo: &'static S,
                grain: &G,
                id: &GrainId<Of<G>>,
                envelope: Envelope<Of<G>, S>,
            ) where
                G: $dispatch<Cx<S, Of<G>>, Responder>,
                S: Silo,
            {
                let mut cx = Cx::new(silo, id.clone(), envelope.deadline);
                let mut responder = Responder::default();
                match grain.query(envelope.request, &mut cx, &mut responder).await {
                    Ok(Ok(())) => envelope.sink.complete(silo, responder.take()),
                    Ok(Err(_)) | Err(_) => envelope.sink.fail(silo),
                }
            }

            /// Run every read request that arrives while reads are running,
            /// alongside each other. Returns the write request that ended
            /// the batch, if any.
            async fn read_batch<G, S>(
                silo: &'static S,
                grain: &G,
                id: &GrainId<Of<G>>,
                first: Envelope<Of<G>, S>,
                mail: &mut Mail<Of<G>, S>,
            ) -> Option<Envelope<Of<G>, S>>
            where
                G: $dispatch<Cx<S, Of<G>>, Responder>,
                S: Silo,
            {
                let mut running = FuturesUnordered::new();
                running.push(query_turn(silo, grain, id, first));
                loop {
                    let next = {
                        let incoming = pin!(recv(mail));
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
                            if envelope.expired(silo) {
                                envelope.sink.fail(silo);
                            } else if G::access(&envelope.request) == Access::Write {
                                while running.next().await.is_some() {}
                                return Some(envelope);
                            } else {
                                running.push(query_turn(silo, grain, id, envelope));
                            }
                        }
                        Either::Right(None) => {
                            while running.next().await.is_some() {}
                            return None;
                        }
                    }
                }
            }

            /// Run a write turn of a virtual grain and save it. Returns the
            /// grain and its new tag, or `None` when the turn could not be
            /// saved and the activation must end.
            async fn write_turn<G, S>(
                silo: &'static S,
                id: &GrainId<Of<G>>,
                mut grain: G,
                expected: Option<ETag>,
                request: <Of<G> as GrainInterface>::Request,
                deadline: Option<Duration>,
                sink: Sink<S>,
            ) -> Option<(G, ETag)>
            where
                G: Virtual + $dispatch<Cx<S, Of<G>>, Responder> + Send,
                S: Route<StoreApi<G>>,
                Key<G>: Hash,
                GrainId<Of<G>>: Hash,
            {
                let mut cx = Cx::new(silo, id.clone(), deadline);
                let mut responder = Responder::default();
                let handled = grain.dispatch(request, &mut cx, &mut responder).await;
                let saved = store::<G, S, Save<G>>(silo, id, Save { grain, expected }).await;
                match saved {
                    Ok(Saved { grain, outcome: Ok(tag) }) => {
                        let reply = handled.map_err(|_| NoReply).and_then(|()| responder.take());
                        sink.complete(silo, reply);
                        Some((grain, tag))
                    }
                    Ok(Saved { outcome: Err(_), .. }) | Err(_) => {
                        sink.fail(silo);
                        None
                    }
                }
            }

            /// The next request for the activation of `key`, or `None` once
            /// it was idle long enough and its activator let it retire.
            async fn next_request<I, S>(
                silo: &'static S,
                key: &I::Key,
                mail: &mut Mail<I, S>,
            ) -> Option<Envelope<I, S>>
            where
                I: GrainInterface<Key: Hash>,
                S: Route<I>,
            {
                let Some(idle) = Route::<I>::host(silo).idle() else {
                    return recv(mail).await;
                };
                loop {
                    let timeout = silo.binding().sleep(idle);
                    let arrived = {
                        let incoming = pin!(recv(mail));
                        match select(incoming, pin!(timeout)).await {
                            Either::Left((next, _)) => Some(next),
                            Either::Right(((), _)) => None,
                        }
                    };
                    match arrived {
                        Some(next) => return next,
                        None => {
                            if retire::<I, S>(silo, key, mail.taken).await {
                                return None;
                            }
                        }
                    }
                }
            }

            async fn run_virtual<G, S>(silo: &'static S, key: Key<G>, inbox: Inbox<Of<G>, S>)
            where
                G: Virtual + $dispatch<Cx<S, Of<G>>, Responder> + Send,
                S: Route<Of<G>> + Route<StoreApi<G>>,
                Key<G>: Hash,
                GrainId<Of<G>>: Hash,
            {
                let mut mail = Mail::new(inbox);
                let id = GrainId::<Of<G>>::new(key.clone());
                let loaded = store::<G, S, Load<G>>(silo, &id, Load::new()).await;
                let (mut grain, mut tag) = match loaded {
                    Ok(Some((grain, tag))) => (grain, Some(tag)),
                    Ok(None) => (G::default(), None),
                    Err(_) => return abandon::<Of<G>, S>(silo, &key, &mut mail).await,
                };
                let mut held = G::activated().map(|request| Envelope {
                    key: key.clone(),
                    request,
                    sink: Sink::Ignore,
                    deadline: None,
                });
                loop {
                    let envelope = match held.take() {
                        Some(envelope) => envelope,
                        None => match next_request::<Of<G>, S>(silo, &key, &mut mail).await {
                            Some(envelope) => envelope,
                            None => return,
                        },
                    };
                    if envelope.expired(silo) {
                        envelope.sink.fail(silo);
                        continue;
                    }
                    if G::access(&envelope.request) == Access::Read {
                        held = read_batch(silo, &grain, &id, envelope, &mut mail).await;
                        continue;
                    }
                    let Envelope { request, sink, deadline, .. } = envelope;
                    match write_turn(silo, &id, grain, tag, request, deadline, sink).await {
                        Some((saved, new_tag)) => {
                            grain = saved;
                            tag = Some(new_tag);
                        }
                        None => return abandon::<Of<G>, S>(silo, &key, &mut mail).await,
                    }
                }
            }

            fn activate_virtual<G, S>(silo: &'static S, key: Key<G>, inbox: Inbox<Of<G>, S>)
            where
                G: Virtual + $dispatch<Cx<S, Of<G>>, Responder> + Send,
                S: Route<Of<G>> + Route<StoreApi<G>>,
                S::Binding: $spawn,
                Key<G>: Hash,
                GrainId<Of<G>>: Hash,
                $($extra)*
            {
                silo.binding().$method(Box::pin(run_virtual::<G, S>(silo, key, inbox)));
            }

            fn placed<G, S>(silo: &'static S, key: &Key<G>) -> bool
            where
                G: teatro::Grain,
                S: Silo,
                <Of<G> as GrainInterface>::Placement: Placed<S, Of<G>>,
            {
                <<Of<G> as GrainInterface>::Placement as Placed<S, Of<G>>>::allows(silo, key)
            }

            /// Start the activator of `G`'s interface once the silo is
            /// shared, and build the host that reaches it.
            fn activated<G, S>(
                boot: &mut Boot<S>,
                activator: Activator<Of<G>, S>,
                idle: Option<Duration>,
            ) -> Host<Of<G>, S>
            where
                G: teatro::Grain,
                S: Silo,
                S::Binding: $spawn,
                <Of<G> as GrainInterface>::Placement: Placed<S, Of<G>>,
                Key<G>: Hash,
                $($extra)*
                $($activated)*
            {
                let (mailbox, inbox) = ChannelsOf::<S>::channel();
                boot.defer(move |silo| {
                    silo.binding().$method(Box::pin(run_pinned::<Activator<Of<G>, S>, S>(
                        silo, None, activator, inbox,
                    )));
                });
                Host::activated(mailbox, placed::<G, S>, idle)
            }

            /// Host virtual grains of type `G`: activated on demand by an
            /// activator grain, where their placement allows, and persisted
            /// through the silo's `StoreApi<G>`. An activation retires after
            /// `idle` without requests, when given.
            ///
            /// A grain placed [`NextTo`](teatro::NextTo) a capability is only
            /// activated for keys the silo pins that capability for;
            /// messages to other keys are handed back undelivered.
            pub fn host_virtual<G, S>(boot: &mut Boot<S>, idle: Option<Duration>) -> Host<Of<G>, S>
            where
                G: Virtual + $dispatch<Cx<S, Of<G>>, Responder> + Send,
                S: Route<Of<G>> + Route<StoreApi<G>>,
                S::Binding: $spawn,
                <Of<G> as GrainInterface>::Placement: Placed<S, Of<G>>,
                Key<G>: Hash,
                GrainId<Of<G>>: Hash,
                $($extra)*
                $($activated)*
            {
                let activator = Activator::new(activate_virtual::<G, S>, Mode::PerKey);
                activated::<G, S>(boot, activator, idle)
            }

            async fn run_stateless<G, S>(silo: &'static S, key: Key<G>, inbox: Inbox<Of<G>, S>)
            where
                G: Stateless + $dispatch<Cx<S, Of<G>>, Responder>,
                S: Silo,
            {
                let mut mail = Mail::new(inbox);
                let Some(envelope) = recv(&mut mail).await else {
                    return;
                };
                if envelope.expired(silo) || G::access(&envelope.request) == Access::Write {
                    envelope.sink.fail(silo);
                    return;
                }
                let grain = G::default();
                query_turn(silo, &grain, &GrainId::new(key), envelope).await;
            }

            fn activate_stateless<G, S>(silo: &'static S, key: Key<G>, inbox: Inbox<Of<G>, S>)
            where
                G: Stateless + $dispatch<Cx<S, Of<G>>, Responder>,
                S: Silo,
                S::Binding: $spawn,
                $($extra)*
            {
                silo.binding().$method(Box::pin(run_stateless::<G, S>(silo, key, inbox)));
            }

            /// Host stateless grains of type `G`: a fresh activation for
            /// every request, started by an activator grain, never stored.
            pub fn host_stateless<G, S>(boot: &mut Boot<S>) -> Host<Of<G>, S>
            where
                G: Stateless + $dispatch<Cx<S, Of<G>>, Responder>,
                S: Route<Of<G>>,
                S::Binding: $spawn,
                Key<G>: Hash,
                $($extra)*
                $($activated)*
            {
                let activator = Activator::new(activate_stateless::<G, S>, Mode::PerRequest);
                activated::<G, S>(boot, activator, None)
            }

            async fn run_pinned<G, S>(
                silo: &'static S,
                key: Option<Key<G>>,
                mut grain: G,
                inbox: Inbox<Of<G>, S>,
            ) where
                G: Pinned + $dispatch<Cx<S, Of<G>>, Responder>,
                S: Silo,
            {
                let mut mail = Mail::new(inbox);
                let mut held = key.and_then(|key| {
                    G::activated().map(|request| Envelope {
                        key,
                        request,
                        sink: Sink::Ignore,
                        deadline: None,
                    })
                });
                loop {
                    let envelope = match held.take() {
                        Some(envelope) => envelope,
                        None => match recv(&mut mail).await {
                            Some(envelope) => envelope,
                            None => return,
                        },
                    };
                    if envelope.expired(silo) {
                        envelope.sink.fail(silo);
                        continue;
                    }
                    let id = GrainId::new(envelope.key.clone());
                    if G::access(&envelope.request) == Access::Read {
                        held = read_batch(silo, &grain, &id, envelope, &mut mail).await;
                        continue;
                    }
                    let mut cx = Cx::new(silo, id, envelope.deadline);
                    let mut responder = Responder::default();
                    let handled = grain.dispatch(envelope.request, &mut cx, &mut responder).await;
                    let reply = handled.map_err(|_| NoReply).and_then(|()| responder.take());
                    envelope.sink.complete(silo, reply);
                }
            }

            /// Host pinned grains, each serving the grain of its key, and
            /// started once the silo is shared.
            pub fn pin<G, S>(
                boot: &mut Boot<S>,
                grains: impl IntoIterator<Item = (Key<G>, G)>,
            ) -> Host<Of<G>, S>
            where
                G: Pinned + $dispatch<Cx<S, Of<G>>, Responder>,
                S: Silo,
                S::Binding: $spawn,
                Key<G>: Hash,
                $($extra)*
            {
                let mut keys = HashMap::new();
                for (key, grain) in grains {
                    let (mailbox, inbox) = ChannelsOf::<S>::channel();
                    keys.insert(key.clone(), mailbox);
                    boot.defer(move |silo| {
                        silo.binding().$method(Box::pin(run_pinned::<G, S>(
                            silo,
                            Some(key),
                            grain,
                            inbox,
                        )));
                    });
                }
                Host::pinned(keys, None)
            }

            /// Host one pinned grain serving every key of its interface,
            /// started once the silo is shared.
            pub fn pin_all<G, S>(boot: &mut Boot<S>, grain: G) -> Host<Of<G>, S>
            where
                G: Pinned + $dispatch<Cx<S, Of<G>>, Responder>,
                S: Silo,
                S::Binding: $spawn,
                Key<G>: Hash,
                $($extra)*
            {
                let (mailbox, inbox) = ChannelsOf::<S>::channel();
                boot.defer(move |silo| {
                    silo.binding().$method(Box::pin(run_pinned::<G, S>(silo, None, grain, inbox)));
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
    [],
    []
);

flavor!(
    "Hosting grains that implement [`Dispatch`](teatro::runtime::Dispatch), on any thread.",
    shared,
    Dispatch,
    Spawn::spawn,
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
    ],
    [
        Inbox<ActivatorApi<Of<G>, S>, S>: Send,
        Activator<Of<G>, S>: Send + Sync,
        crate::ActivatorRequest<Of<G>, S>: Send,
    ]
);
