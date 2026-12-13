//! Activation loops and the functions that register grains while a silo is
//! built, stamped out for the local and the `Send` dispatch traits.

macro_rules! flavor {
    (
        $doc:literal,
        $flavor:ident,
        $dispatch:ident,
        $spawn:ident :: $method:ident,
        $task:ty,
        [$($extra:tt)*],
        [$($activated:tt)*],
        [$($spawner:tt)*]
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
            use teatro::system::{ETag, Load, Save, Saved, Spawn as Run, SpawnApi, StoreApi};
            use teatro::{GrainId, GrainInterface, NoReply, Pinned, Stateless, Virtual};

            use crate::activator::{Activator, Drained, Mode, Retire};
            use crate::binding::{Binding, Capacity, Channels, Route, Silo, $spawn};
            use crate::config::{HostSettings, SiloSettings};
            use crate::context::{Awaiting, Cx, Responder};
            use crate::host::{
                Activate, Boot, ChannelsOf, Envelope, Host, Inbox, Mail, Mailbox, Reply, Sink,
            };
            use crate::placement::Placed;
            use crate::spawner::{Refused, Spawner};

            type Key<G> = <<G as teatro::Grain>::Interface as GrainInterface>::Key;
            type Of<G> = <G as teatro::Grain>::Interface;

            async fn recv<I: GrainInterface, S: Silo>(
                mail: &mut Mail<I, S>,
            ) -> Option<Envelope<I, S>> {
                poll_fn(|cx| mail.poll_recv(cx)).await
            }

            /// Whether the response timeout started at `started` elapsed.
            fn expired<S: Silo>(silo: &'static S, started: Duration) -> bool {
                let waited = silo.binding().now().saturating_sub(started);
                waited >= silo.config().response_timeout()
            }

            /// Hand `msg` to the activator of `I`, offering it again after
            /// the silo's retry pause while the activator's mailbox is full,
            /// until the response timeout. Returns the reply to await when
            /// `reply` is set.
            async fn to_activator<I, S, M>(
                silo: &'static S,
                msg: M,
            ) -> Result<Option<Awaiting<S, M::Reply>>, NoReply>
            where
                I: GrainInterface<Key: Hash>,
                S: Route<I>,
                crate::ActivatorRequest<I, S>: From<M>,
                M: teatro::Message,
            {
                let started = silo.binding().now();
                loop {
                    let room = match Route::<I>::host(silo).activator() {
                        None => return Ok(None),
                        Some(activator) => ChannelsOf::<S>::room(activator),
                    };
                    match room {
                        None => return Err(NoReply),
                        Some(0) => {
                            if expired(silo, started) {
                                return Err(NoReply);
                            }
                            silo.binding().sleep(silo.config().retry()).await;
                        }
                        Some(_) => {
                            let Some(activator) = Route::<I>::host(silo).activator() else {
                                return Ok(None);
                            };
                            let (sender, receiver) = ChannelsOf::<S>::channel(Capacity::ONE);
                            let envelope = Envelope {
                                key: (),
                                request: msg.into(),
                                sink: Sink::awaiting(sender),
                                deadline: None,
                            };
                            let _answered_on_drop = ChannelsOf::<S>::try_send(activator, envelope);
                            return Ok(Some(Awaiting::new(silo, receiver)));
                        }
                    }
                }
            }

            /// Ask the activator of `I` whether the activation of `key` may
            /// end, having taken `handled` requests.
            async fn retire<I, S>(silo: &'static S, key: &I::Key, handled: u64) -> bool
            where
                I: GrainInterface<Key: Hash>,
                S: Route<I>,
            {
                let msg = Retire::<I> {
                    key: key.clone(),
                    handled,
                };
                match to_activator::<I, S, _>(silo, msg).await {
                    Ok(None) => true,
                    Ok(Some(awaiting)) => awaiting.reply().await.unwrap_or(false),
                    Err(NoReply) => false,
                }
            }

            /// Tell the activator of `I` that the activation of `key` freed
            /// its full mailbox.
            async fn drained<I, S>(silo: &'static S, key: &I::Key)
            where
                I: GrainInterface<Key: Hash>,
                S: Route<I>,
            {
                let msg = Drained::<I> { key: key.clone() };
                let _gone = to_activator::<I, S, _>(silo, msg).await;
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
                        envelope.sink.fail();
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
                let started = silo.binding().now();
                let mut msg = msg;
                loop {
                    let (sender, receiver) = ChannelsOf::<S>::channel::<Result<Reply, NoReply>>(Capacity::ONE);
                    let store = Route::<StoreApi<G>>::host(silo);
                    let delivered = store.deliver(silo, id.clone(), msg, |key, msg| Envelope {
                        key,
                        request: msg.into(),
                        sink: Sink::awaiting(sender),
                        deadline: None,
                    });
                    match delivered {
                        Ok(()) => return Awaiting::<S, M::Reply>::new(silo, receiver).reply().await,
                        Err(refused) => {
                            if expired(silo, started) {
                                return Err(NoReply);
                            }
                            msg = refused;
                            silo.binding().sleep(silo.config().retry()).await;
                        }
                    }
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
                    Ok(Ok(())) => envelope.sink.complete(responder.take()),
                    Ok(Err(_)) | Err(_) => envelope.sink.fail(),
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
                                envelope.sink.fail();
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
                        sink.complete(reply);
                        Some((grain, tag))
                    }
                    Ok(Saved { outcome: Err(_), .. }) | Err(_) => {
                        sink.fail();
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

            async fn run_virtual<G, S>(
                silo: &'static S,
                key: Key<G>,
                inbox: Inbox<Of<G>, S>,
                own: Mailbox<Of<G>, S>,
            ) where
                G: Virtual + $dispatch<Cx<S, Of<G>>, Responder> + Send,
                S: Route<Of<G>> + Route<StoreApi<G>>,
                Key<G>: Hash,
                GrainId<Of<G>>: Hash,
            {
                let mut mail = Mail::new(inbox, Some(own));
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
                    sink: Sink::ignore(),
                    deadline: None,
                });
                loop {
                    if mail.drained() {
                        drained::<Of<G>, S>(silo, &key).await;
                    }
                    let envelope = match held.take() {
                        Some(envelope) => envelope,
                        None => match next_request::<Of<G>, S>(silo, &key, &mut mail).await {
                            Some(envelope) => envelope,
                            None => return,
                        },
                    };
                    if envelope.expired(silo) {
                        envelope.sink.fail();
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

            /// Hand `task` to the silo's spawner grain; whether it took it.
            fn spawn<S>(silo: &'static S, task: $task) -> bool
            where
                S: Route<SpawnApi<$task>>,
            {
                Route::<SpawnApi<$task>>::host(silo)
                    .deliver(silo, (), task, |key, task| Envelope {
                        key,
                        request: Run(task),
                        sink: Sink::ignore(),
                        deadline: None,
                    })
                    .is_ok()
            }

            fn activate_virtual<G, S>(
                silo: &'static S,
                key: Key<G>,
                inbox: Inbox<Of<G>, S>,
                own: Mailbox<Of<G>, S>,
            ) -> bool
            where
                G: Virtual + $dispatch<Cx<S, Of<G>>, Responder> + Send,
                S: Route<Of<G>> + Route<StoreApi<G>> + Route<SpawnApi<$task>>,
                Key<G>: Hash,
                GrainId<Of<G>>: Hash,
                $($extra)*
                $($activated)*
            {
                spawn::<S>(silo, Box::pin(run_virtual::<G, S>(silo, key, inbox, own)))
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
                activate: Activate<Of<G>, S>,
                mode: Mode,
                config: &impl HostSettings,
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
                let activator = Activator::new(activate, mode, config.mailbox(), config.backlog());
                let (mailbox, inbox) = ChannelsOf::<S>::channel(config.activator());
                boot.defer(move |silo| {
                    silo.binding()
                        .$method(Box::pin(run_pinned::<Activator<Of<G>, S>, S>(
                            silo, None, activator, inbox,
                        )))
                        .map_err(|_task| Refused)
                });
                Host::activated(mailbox, placed::<G, S>, config.idle())
            }

            /// Host virtual grains of type `G`: activated on demand by an
            /// activator grain, where their placement allows, started by the
            /// silo's spawner grain, and persisted through its
            /// `StoreApi<G>`.
            ///
            /// A grain placed [`NextTo`](teatro::NextTo) a capability is only
            /// activated for keys the silo pins that capability for;
            /// messages to other keys are handed back undelivered.
            pub fn host_virtual<G, S>(
                boot: &mut Boot<S>,
                config: impl HostSettings,
            ) -> Host<Of<G>, S>
            where
                G: Virtual + $dispatch<Cx<S, Of<G>>, Responder> + Send,
                S: Route<Of<G>> + Route<StoreApi<G>> + Route<SpawnApi<$task>>,
                S::Binding: $spawn,
                <Of<G> as GrainInterface>::Placement: Placed<S, Of<G>>,
                Key<G>: Hash,
                GrainId<Of<G>>: Hash,
                $($extra)*
                $($activated)*
            {
                activated::<G, S>(boot, activate_virtual::<G, S>, Mode::PerKey, &config)
            }

            async fn run_stateless<G, S>(silo: &'static S, key: Key<G>, inbox: Inbox<Of<G>, S>)
            where
                G: Stateless + $dispatch<Cx<S, Of<G>>, Responder>,
                S: Silo,
            {
                let mut mail = Mail::new(inbox, None);
                let Some(envelope) = recv(&mut mail).await else {
                    return;
                };
                if envelope.expired(silo) || G::access(&envelope.request) == Access::Write {
                    envelope.sink.fail();
                    return;
                }
                let grain = G::default();
                query_turn(silo, &grain, &GrainId::new(key), envelope).await;
            }

            fn activate_stateless<G, S>(
                silo: &'static S,
                key: Key<G>,
                inbox: Inbox<Of<G>, S>,
                _own: Mailbox<Of<G>, S>,
            ) -> bool
            where
                G: Stateless + $dispatch<Cx<S, Of<G>>, Responder>,
                S: Route<SpawnApi<$task>>,
                $($extra)*
                $($activated)*
            {
                spawn::<S>(silo, Box::pin(run_stateless::<G, S>(silo, key, inbox)))
            }

            /// Host stateless grains of type `G`: a fresh activation for
            /// every request, started through the silo's spawner grain,
            /// never stored.
            pub fn host_stateless<G, S>(
                boot: &mut Boot<S>,
                config: impl HostSettings,
            ) -> Host<Of<G>, S>
            where
                G: Stateless + $dispatch<Cx<S, Of<G>>, Responder>,
                S: Route<Of<G>> + Route<SpawnApi<$task>>,
                S::Binding: $spawn,
                Key<G>: Hash,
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
                G: Pinned + $dispatch<Cx<S, Of<G>>, Responder>,
                S: Silo,
            {
                let mut mail = Mail::new(inbox, None);
                let mut held = key.and_then(|key| {
                    G::activated().map(|request| Envelope {
                        key,
                        request,
                        sink: Sink::ignore(),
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
                        envelope.sink.fail();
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
                    envelope.sink.complete(reply);
                }
            }

            /// Host pinned grains, each serving the grain of its key, and
            /// started once the silo is shared.
            pub fn pin<G, S>(
                boot: &mut Boot<S>,
                config: impl HostSettings,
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
                    let (mailbox, inbox) = ChannelsOf::<S>::channel(config.mailbox());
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
                config: impl HostSettings,
                grain: G,
            ) -> Host<Of<G>, S>
            where
                G: Pinned + $dispatch<Cx<S, Of<G>>, Responder>,
                S: Silo,
                S::Binding: $spawn,
                Key<G>: Hash,
                $($extra)*
            {
                let (mailbox, inbox) = ChannelsOf::<S>::channel(config.mailbox());
                boot.defer(move |silo| {
                    silo.binding()
                        .$method(Box::pin(run_pinned::<G, S>(silo, None, grain, inbox)))
                        .map_err(|_task| Refused)
                });
                Host::pinned(HashMap::new(), Some(mailbox))
            }

            /// Host the silo's spawner grain, which starts every activation
            /// of grains hosted with this flavor.
            pub fn spawner<S>(
                boot: &mut Boot<S>,
                config: impl HostSettings,
            ) -> Host<SpawnApi<$task>, S>
            where
                S: Silo,
                S::Binding: $spawn,
                Spawner<$task>: $dispatch<Cx<S, SpawnApi<$task>>, Responder>,
                $($spawner)*
            {
                let (mailbox, inbox) = ChannelsOf::<S>::channel(config.mailbox());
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
        Mailbox<Of<G>, S>: Send,
    ],
    [
        Inbox<crate::ActivatorApi<Of<G>, S>, S>: Send,
        Activator<Of<G>, S>: Send + Sync,
        crate::ActivatorRequest<Of<G>, S>: Send,
        Mailbox<crate::ActivatorApi<Of<G>, S>, S>: Send + Sync,
    ],
    [
        S: Sync,
        Inbox<SpawnApi<crate::binding::SendTask>, S>: Send,
        Mailbox<SpawnApi<crate::binding::SendTask>, S>: Send,
        crate::host::ReplySender<S>: Send,
    ]
);
