//! Queueing requests into mailboxes, waiting for room while they are full,
//! stamped out for futures that stay on one thread and futures that move
//! between threads.

macro_rules! delivery {
    (
        $doc:literal,
        $flavor:ident,
        $trait:path => $reserve:ident,
        [$($send:tt)*],
        [$($offer:tt)*],
        [$($deliver:tt)*],
        [$($forward:tt)*]
    ) => {
        #[doc = $doc]
        pub(crate) mod $flavor {
            use core::future::Future;
            use core::hash::Hash;
            use core::pin::pin;
            use core::time::Duration;

            use futures_util::future::{Either, select};
            use teatro::{Accepts, GrainInterface, Message, Undelivered};

            use crate::activator::Resolve;
            use crate::binding::{Binding as _, Capacity, Channels as _, Route, Silo};
            use crate::config::SiloSettings as _;
            use crate::context::{Awaiting, deadline_of};
            use crate::host::{ChannelsOf, Envelope, Mailbox, Sink, Target};

            type SenderOf<S, T> = <ChannelsOf<S> as crate::binding::Channels>::Sender<T>;

            /// The instant until which a request with `deadline` may wait
            /// for room: its deadline, or the response timeout from now if
            /// that comes first.
            pub(crate) fn until<S: Silo>(silo: &S, deadline: Option<Duration>) -> Duration {
                let timeout = silo
                    .binding()
                    .now()
                    .saturating_add(silo.config().response_timeout());
                deadline.map_or(timeout, |deadline| deadline.min(timeout))
            }

            /// Wait until `mailbox` has room, or `until`, then queue
            /// `wrap(value)`. Hands `value` back when the mailbox closed or
            /// stayed full.
            pub(crate) async fn offer<S, T, U>(
                silo: &'static S,
                mailbox: SenderOf<S, T>,
                until: Duration,
                value: U,
                wrap: impl FnOnce(U) -> T,
            ) -> Result<(), U>
            where
                S: Silo,
                T: 'static,
                $($offer)*
            {
                let wait = until.saturating_sub(silo.binding().now());
                let reserved = {
                    let reserve = pin!(<ChannelsOf<S> as $trait>::$reserve(&mailbox));
                    let timeout = pin!(silo.binding().sleep(wait));
                    match select(reserve, timeout).await {
                        Either::Left((permit, _)) => permit,
                        Either::Right(((), _)) => None,
                    }
                };
                match reserved {
                    Some(permit) => {
                        ChannelsOf::<S>::send(permit, wrap(value));
                        Ok(())
                    }
                    None => Err(value),
                }
            }

            /// The mailbox of the activation of `key`, as its activator
            /// answers before `until`.
            async fn resolve<J, S>(
                silo: &'static S,
                activator: crate::host::Mailbox<crate::ActivatorApi<J, S>, S>,
                key: J::Key,
                until: Duration,
            ) -> Option<Mailbox<J, S>>
            where
                J: GrainInterface<Key: Hash>,
                S: Silo,
                $($deliver)*
            {
                let (reply, mut resolution) = ChannelsOf::<S>::channel(Capacity::ONE);
                let asked = offer(silo, activator, until, (key, reply), |(key, reply)| Envelope {
                    key: (),
                    request: Resolve { key, reply }.into(),
                    sink: Sink::ignore(),
                    deadline: None,
                });
                asked.await.ok()?;
                let wait = until.saturating_sub(silo.binding().now());
                let answer = pin!(core::future::poll_fn(|cx| {
                    ChannelsOf::<S>::poll_recv(&mut resolution, cx)
                }));
                match select(answer, pin!(silo.binding().sleep(wait))).await {
                    Either::Left((mailbox, _)) => mailbox,
                    Either::Right(((), _)) => None,
                }
            }

            /// Queue `value`, wrapped into an envelope, for the grain `key`,
            /// waiting while its mailbox is full until the response timeout
            /// or `deadline`. Hands `value` back when the silo cannot take
            /// it: no grain serves the key, its placement forbids it here,
            /// no activation could be started for it, or its mailbox stayed
            /// full.
            pub(crate) async fn deliver<J, S, T>(
                silo: &'static S,
                key: J::Key,
                value: T,
                deadline: Option<Duration>,
                wrap: impl FnOnce(J::Key, T) -> Envelope<J, S>,
            ) -> Result<(), T>
            where
                J: GrainInterface<Key: Hash>,
                S: Route<J>,
                $($deliver)*
            {
                let until = until(silo, deadline);
                let target = match Route::<J>::host(silo).target(silo, &key) {
                    Target::Refused => return Err(value),
                    Target::Grain(mailbox) => Either::Left(mailbox.clone()),
                    Target::Activator(activator) => Either::Right(activator.clone()),
                };
                let activator = match target {
                    Either::Left(mailbox) => {
                        return offer(silo, mailbox, until, (key, value), |(key, value)| {
                            wrap(key, value)
                        })
                        .await
                        .map_err(|(_, value)| value);
                    }
                    Either::Right(activator) => activator,
                };
                for _attempt in 0..silo.config().resolve_attempts() {
                    let resolved = resolve::<J, S>(silo, activator.clone(), key.clone(), until).await;
                    let Some(mailbox) = resolved else {
                        return Err(value);
                    };
                    let wait = until.saturating_sub(silo.binding().now());
                    let reserved = {
                        let reserve = pin!(<ChannelsOf<S> as $trait>::$reserve(&mailbox));
                        let timeout = pin!(silo.binding().sleep(wait));
                        match select(reserve, timeout).await {
                            Either::Left((permit, _)) => permit,
                            Either::Right(((), _)) => None,
                        }
                    };
                    if let Some(permit) = reserved {
                        ChannelsOf::<S>::send(permit, wrap(key, value));
                        return Ok(());
                    }
                    if silo.binding().now() >= until {
                        return Err(value);
                    }
                }
                Err(value)
            }

            /// [`deliver`], as a future whose `Send`-ness is declared rather
            /// than inferred, for callers that build it outside the async
            /// block awaiting it.
            pub(crate) fn forward<J, S, T>(
                silo: &'static S,
                key: J::Key,
                value: T,
                deadline: Option<Duration>,
                wrap: impl FnOnce(J::Key, T) -> Envelope<J, S> $($send)* + 'static,
            ) -> impl Future<Output = Result<(), T>> $($send)*
            where
                J: GrainInterface<Key: Hash>,
                S: Route<J>,
                T: 'static $($send)*,
                $($deliver)*
                $($forward)*
            {
                deliver(silo, key, value, deadline, wrap)
            }

            /// [`send`], as a future whose `Send`-ness is declared rather
            /// than inferred.
            pub(crate) fn sending<S, J, M>(
                silo: &'static S,
                deadline: Option<Duration>,
                key: J::Key,
                msg: M,
            ) -> impl Future<Output = Result<(), Undelivered<M>>> $($send)*
            where
                S: Route<J>,
                J: Accepts<M> + GrainInterface<Key: Hash>,
                M: Message $($send)*,
                $($deliver)*
                $($forward)*
            {
                send::<S, J, M>(silo, deadline, key, msg)
            }

            async fn post<S, J, M>(
                silo: &'static S,
                deadline: Option<Duration>,
                key: J::Key,
                msg: M,
                sink: Sink<S>,
            ) -> Result<(), (M, Sink<S>)>
            where
                S: Route<J>,
                J: Accepts<M> + GrainInterface<Key: Hash>,
                M: Message,
                $($deliver)*
            {
                let deadline = deadline_of::<S, M>(silo, deadline);
                deliver::<J, S, _>(silo, key, (msg, sink), deadline, move |key, (msg, sink)| {
                    Envelope {
                        key,
                        request: msg.into(),
                        sink,
                        deadline,
                    }
                })
                .await
            }

            /// Send `msg` one way to the grain `key`.
            pub(crate) async fn send<S, J, M>(
                silo: &'static S,
                deadline: Option<Duration>,
                key: J::Key,
                msg: M,
            ) -> Result<(), Undelivered<M>>
            where
                S: Route<J>,
                J: Accepts<M> + GrainInterface<Key: Hash>,
                M: Message,
                $($deliver)*
            {
                post(silo, deadline, key, msg, Sink::ignore())
                    .await
                    .map_err(|(msg, _)| Undelivered::new(msg))
            }

            /// Send `msg` to the grain `key`, returning its reply to await.
            pub(crate) async fn call<S, J, M>(
                silo: &'static S,
                deadline: Option<Duration>,
                key: J::Key,
                msg: M,
            ) -> Result<Awaiting<S, M::Reply>, Undelivered<M>>
            where
                S: Route<J>,
                J: Accepts<M> + GrainInterface<Key: Hash>,
                M: Message,
                $($deliver)*
            {
                let (sender, receiver) = ChannelsOf::<S>::channel(Capacity::ONE);
                match post(silo, deadline, key, msg, Sink::awaiting(sender)).await {
                    Ok(()) => Ok(Awaiting::new(silo, receiver)),
                    Err((msg, _)) => Err(Undelivered::new(msg)),
                }
            }

            /// Send `msg` to the grain `key`, its outcome becoming a message
            /// built by `then`.
            pub(crate) async fn call_then<S, J, M>(
                silo: &'static S,
                deadline: Option<Duration>,
                key: J::Key,
                msg: M,
                then: crate::host::Continue<S>,
            ) -> Result<(), Undelivered<M>>
            where
                S: Route<J>,
                J: Accepts<M> + GrainInterface<Key: Hash>,
                M: Message,
                $($deliver)*
            {
                post(silo, deadline, key, msg, Sink::then(silo, then))
                    .await
                    .map_err(|(msg, _)| Undelivered::new(msg))
            }
        }
    };
}

delivery!(
    "Delivery whose futures stay on the current thread.",
    local,
    crate::binding::Channels => reserve,
    [],
    [],
    [],
    []
);

delivery!(
    "Delivery whose futures move between threads.",
    shared,
    crate::binding::SendChannels => reserve_send,
    [+ Send],
    [
        ChannelsOf<S>: crate::binding::SendChannels,
        T: Send,
    ],
    [
        ChannelsOf<S>: crate::binding::SendChannels,
        J::Key: Send,
        Envelope<J, S>: Send,
        Envelope<crate::ActivatorApi<J, S>, S>: Send,
        crate::host::Resolution<J, S>: Send,
        crate::host::Resolver<J, S>: Send,
    ],
    [
        S: Sync,
        Mailbox<J, S>: Send,
        Mailbox<crate::ActivatorApi<J, S>, S>: Send,
        <S::Binding as crate::binding::Binding>::Sleep: Send,
        crate::host::ReplySender<S>: Send,
    ]
);
