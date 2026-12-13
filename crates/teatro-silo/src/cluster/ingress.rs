//! The silo's ingress grain, and the functions that expose interfaces to
//! other silos and join a cluster, stamped out for the local and the `Send`
//! dispatch traits.

use alloc::vec::Vec;
use core::fmt;

use hashbrown::HashMap;
use teatro::runtime::Fingerprint;
use teatro::system::{Frame, IngressApi};
use teatro::{Grain, Pinned};

use super::{BufferOf, Eligibility, PeerOf};
use crate::binding::Silo;
use crate::host::Relocate;

/// Builds the task that delivers one incoming frame to its grain.
pub(crate) type Inbound<S, F> = fn(&'static S, PeerOf<S>, Frame<BufferOf<S>, PeerOf<S>>) -> F;

/// The interfaces a silo serves to other silos, gathered while it is built
/// and handed to `network`.
pub struct Exposed<S: Silo, F> {
    pub(crate) inbound: HashMap<Fingerprint, Inbound<S, F>>,
    pub(crate) adverts: Vec<(Fingerprint, u16, Eligibility<S>)>,
}

impl<S: Silo, F> fmt::Debug for Exposed<S, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Exposed")
            .field("interfaces", &self.inbound.len())
            .field("adverts", &self.adverts.len())
            .finish()
    }
}

impl<S: Silo, F> Default for Exposed<S, F> {
    fn default() -> Self {
        Self::new()
    }
}

impl<S: Silo, F> Exposed<S, F> {
    /// No interface exposed yet.
    #[must_use]
    pub fn new() -> Self {
        Self {
            inbound: HashMap::new(),
            adverts: Vec::new(),
        }
    }
}

/// The grain behind the silo's [`IngressApi`]: links hand it every frame
/// they read. It files replies with the silo's calls grain, and hands each
/// request to a task of type `F` that delivers it to its grain, so a busy
/// grain never holds up the frames behind it. A call it cannot deliver is
/// answered with no reply.
pub struct Ingress<S: Silo, F> {
    pub(crate) inbound: HashMap<Fingerprint, Inbound<S, F>>,
    pub(crate) relocations: HashMap<Fingerprint, Relocate<S>>,
}

impl<S: Silo, F> fmt::Debug for Ingress<S, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Ingress")
            .field("interfaces", &self.inbound.len())
            .field("relocations", &self.relocations.len())
            .finish()
    }
}

impl<S: Silo, F: 'static> Grain for Ingress<S, F> {
    type Interface = IngressApi<BufferOf<S>, PeerOf<S>>;
    type Error = core::convert::Infallible;
}

impl<S: Silo, F: 'static> Pinned for Ingress<S, F> {}

macro_rules! flavor {
    (
        $flavor:ident,
        $dispatch:ident,
        $spawn:ident :: $method:ident,
        $task:ty,
        [$($send:tt)*],
        [$($bounds:tt)*],
        [$($inbound:tt)*],
        [$($network:tt)*]
    ) => {
        /// Exposing interfaces and joining a cluster, for this flavor.
        pub(crate) mod $flavor {
            use alloc::boxed::Box;
            use alloc::vec::Vec;
            use core::convert::Infallible;
            use core::future::{Future, poll_fn};
            use core::hash::Hash;
            use core::pin::pin;
            use core::time::Duration;

            use futures_util::future::{Either, select};
            use hashbrown::HashMap;

            use teatro::runtime::{Access, Decode, DecodeRequest, Fingerprint, Respond, $dispatch};
            use teatro::system::{
                Advertise, Frame, Header, IngressApi, Kind, Lapsed, Receive, Spawn as Run,
                SpawnApi, Transmit,
            };
            use teatro::GrainInterface;

            use super::{Exposed, Ingress};
            use crate::binding::{Binding as _, Capacity, Channels as _, Route, Silo, $spawn};
            use crate::cluster::{
                Answer, BufferOf, Calls, CodecOf, Encoded, Joining, Network, PeerOf, bound,
            };
            use crate::config::{ClusterSettings, HostConfig};
            use crate::context::{Cx, Responder};
            use crate::delivery::$flavor as delivery;
            use crate::host::{Boot, ChannelsOf, Continue, Envelope, Hooks, Host, Sink};
            use crate::placement::Placed;
            use crate::spawner::Refused;

            /// Run `task` through the silo's spawner grain, without waiting.
            fn spawn<S>(silo: &'static S, task: $task) -> bool
            where
                S: Route<SpawnApi<$task>>,
            {
                Route::<SpawnApi<$task>>::host(silo)
                    .try_deliver(silo, (), task, |key, task| Envelope {
                        key,
                        request: Run(task),
                        sink: Sink::ignore(),
                        deadline: None,
                    })
                    .is_ok()
            }

            /// A task handing `frame` to the link to `peer`.
            fn send_frame<S>(silo: &'static S, peer: PeerOf<S>, frame: Frame<BufferOf<S>, PeerOf<S>>) -> $task
            where
                S: Silo,
                $($bounds)*
            {
                Box::pin(async move {
                    let _refused_or_sent = delivery::to_pinned(
                        silo,
                        crate::cluster::links::<S>,
                        peer,
                        frame,
                        None,
                        |key, frame| Envelope {
                            key,
                            request: Transmit(frame),
                            sink: Sink::ignore(),
                            deadline: None,
                        },
                    )
                    .await;
                })
            }

            /// The frame answering call `id` described by `header`.
            fn answer_frame<S: Silo>(
                header: Header,
                id: u64,
                reply: Option<BufferOf<S>>,
            ) -> Frame<BufferOf<S>, PeerOf<S>> {
                let (kind, payload) = match reply {
                    Some(reply) => (Kind::Reply(id), reply),
                    None => (Kind::NoReply(id), BufferOf::<S>::from(Vec::new())),
                };
                Frame {
                    header: Header { kind, ttl: None, hops: 0, ..header },
                    key: BufferOf::<S>::from(Vec::new()),
                    payload,
                    continuation: None,
                    peer: None,
                }
            }

            /// The notice telling `to` that the grain `frame` names lives on
            /// `holder`.
            fn moved_frame<S: Silo>(
                frame: &Frame<BufferOf<S>, PeerOf<S>>,
                holder: PeerOf<S>,
            ) -> Frame<BufferOf<S>, PeerOf<S>> {
                Frame {
                    header: Header { kind: Kind::Moved, ttl: None, hops: 0, ..frame.header },
                    key: frame.key.clone(),
                    payload: BufferOf::<S>::from(Vec::new()),
                    continuation: None,
                    peer: Some(holder),
                }
            }

            /// Hand `frame` to the link to `peer` and wait until it took or
            /// refused it.
            async fn transmit<S>(
                silo: &'static S,
                peer: PeerOf<S>,
                frame: Frame<BufferOf<S>, PeerOf<S>>,
            ) -> bool
            where
                S: Silo,
                $($bounds)*
            {
                let (sender, receiver) = crate::host::ChannelsOf::<S>::channel(crate::binding::Capacity::ONE);
                let handed = delivery::to_pinned(
                    silo,
                    crate::cluster::links::<S>,
                    peer,
                    frame,
                    None,
                    |key, frame| Envelope {
                        key,
                        request: Transmit(frame),
                        sink: Sink::awaiting(sender),
                        deadline: None,
                    },
                )
                .await;
                handed.is_ok()
                    && crate::context::Awaiting::<S, Result<(), teatro::system::Refused>>::new(
                        silo, receiver,
                    )
                    .reply()
                    .await
                        == Ok(Ok(()))
            }

            /// Send on to `holder` a request whose grain moved there, unless
            /// it was forwarded too often already, and tell the silo that
            /// sent it first where the grain lives. Returns whether `holder`
            /// took it.
            async fn forward<S>(
                silo: &'static S,
                origin: PeerOf<S>,
                holder: PeerOf<S>,
                mut frame: Frame<BufferOf<S>, PeerOf<S>>,
            ) -> bool
            where
                S: Route<SpawnApi<$task>>,
                $($bounds)*
            {
                let limit = silo.network().map_or(0, |network| network.max_forwards);
                if frame.header.hops >= limit {
                    return false;
                }
                let notice = moved_frame::<S>(&frame, holder.clone());
                let _spawner_full = spawn(silo, send_frame(silo, origin.clone(), notice));
                frame.header.hops += 1;
                frame.peer = Some(origin);
                transmit(silo, holder, frame).await
            }

            /// Where the outcome of call `id` from `peer` goes: back across
            /// the link, as its encoded reply or as no reply.
            fn answer<S>(peer: PeerOf<S>, id: u64, header: Header) -> Continue<S>
            where
                S: Route<SpawnApi<$task>>,
                $($bounds)*
            {
                Box::new(move |silo: &'static S, outcome| {
                    let reply = outcome
                        .ok()
                        .and_then(|reply| reply.0.downcast::<Encoded<BufferOf<S>>>().ok())
                        .map(|encoded| encoded.0);
                    let frame = answer_frame::<S>(header, id, reply);
                    let _spawner_full = spawn(silo, send_frame(silo, peer, frame));
                })
            }

            /// Deliver a request for a grain of `I` that arrived from
            /// `peer`.
            fn inbound<I, S>(silo: &'static S, peer: PeerOf<S>, frame: Frame<BufferOf<S>, PeerOf<S>>) -> $task
            where
                I: DecodeRequest<CodecOf<S>> + GrainInterface<Key: Hash>,
                S: Route<I> + Route<SpawnApi<$task>>,
                CodecOf<S>: Decode<I::Key>,
                $($bounds)*
                $($inbound)*
            {
                Box::pin(async move {
                    let header = frame.header;
                    let origin = frame.peer.clone().unwrap_or(peer);
                    let deadline = header
                        .ttl
                        .map(|ttl| silo.binding().now().saturating_add(ttl));
                    let sink = match header.kind {
                        Kind::Call(id) => Sink::wire(silo, answer::<S>(origin.clone(), id, header)),
                        Kind::Send
                        | Kind::Reply(_)
                        | Kind::NoReply(_)
                        | Kind::Outcome
                        | Kind::NoOutcome
                        | Kind::Delivery
                        | Kind::Moved => Sink::ignore(),
                    };
                    let decoded = silo.network().and_then(|network| {
                        let key = network.codec.decode(frame.key.as_ref()).ok()?;
                        let request = I::decode_request(
                            &network.codec,
                            header.message,
                            frame.payload.as_ref(),
                        )
                        .ok()?;
                        Some((key, request))
                    });
                    let Some((key, request)) = decoded else {
                        return;
                    };
                    let delivered = delivery::deliver_to::<I, S, _>(
                        silo,
                        crate::cluster::routed::<I, S>,
                        key,
                        (request, sink),
                        deadline,
                        header.hops > 0,
                        move |key, (request, sink)| Envelope {
                            key,
                            request,
                            sink,
                            deadline,
                        },
                    )
                    .await;
                    if let Err(delivery::Refusal::Remote(holder, _, (_, sink))) = delivered {
                        if forward(silo, origin, holder, frame).await {
                            sink.release();
                        }
                    }
                })
            }

            /// Which grains of `I` silo `S` advertises it may host.
            fn eligible<I, S>(
                silo: &'static S,
                codec: &CodecOf<S>,
                limit: usize,
            ) -> Vec<teatro::system::Eligible<BufferOf<S>>>
            where
                I: GrainInterface<Placement: Placed<S, I>>,
                S: Silo,
            {
                <I::Placement as Placed<S, I>>::eligible(silo, codec, limit)
            }

            /// Serve grains of `I` to other silos: requests for them that
            /// links receive are decoded and delivered, and the silo
            /// advertises the grains of `I` it may host once it starts.
            pub fn expose<I, S>(exposed: &mut Exposed<S, $task>)
            where
                I: DecodeRequest<CodecOf<S>> + GrainInterface<Key: Hash, Placement: Placed<S, I>>,
                S: Route<I> + Route<SpawnApi<$task>>,
                CodecOf<S>: Decode<I::Key>,
                $($bounds)*
                $($inbound)*
            {
                let interface = Fingerprint::interface::<I>();
                exposed.inbound.insert(interface, inbound::<I, S>);
                exposed.adverts.push((interface, I::VERSION, eligible::<I, S>));
            }

            /// Join a cluster as `joining` describes, serving the
            /// interfaces in `exposed`: starts the silo's calls and ingress
            /// grains, and advertises the exposed interfaces once the silo
            /// starts.
            pub fn network<S, C>(
                boot: &mut Boot<S>,
                joining: Joining<S, C>,
                exposed: Exposed<S, $task>,
            ) -> Network<S>
            where
                S: Route<SpawnApi<$task>>,
                S::Binding: $spawn,
                C: ClusterSettings,
                $($bounds)*
                $($network)*
            {
                let Joining { me, codec, entropy, config, links, directory } = joining;
                let Exposed { inbound, adverts } = exposed;
                let calls = crate::$flavor::pin_all(
                    boot,
                    HostConfig::builder().mailbox(config.calls_mailbox()).build(),
                    Calls::<S>::new(bound(config.pending_calls())),
                );
                let (mailbox, inbox) = ChannelsOf::<S>::channel(config.ingress_mailbox());
                let ingress = Host::pinned(HashMap::new(), Some(mailbox));
                let (stop, stopped) = ChannelsOf::<S>::channel(Capacity::ONE);
                let membership = Membership {
                    adverts: adverts.clone(),
                    lease: config.lease(),
                    renew_every: config.renew_every(),
                };
                boot.join(move |silo, hooks| {
                    let Hooks { relocations, fences } = hooks;
                    let grain = Ingress::<S, $task> {
                        inbound,
                        relocations: relocations.into_iter().collect(),
                    };
                    silo.binding()
                        .$method(crate::$flavor::pinned_task(silo, grain, inbox))
                        .map_err(|_task| Refused)?;
                    let renewing: $task = Box::pin(membership.run(silo, fences, stopped));
                    silo.binding().$method(renewing).map_err(|_task| Refused)
                });
                boot.on_drain(move |silo| {
                    let _already_stopped = ChannelsOf::<S>::try_send(&stop, ());
                    withdraw(silo, adverts.clone())
                });
                Network {
                    me,
                    codec,
                    entropy,
                    frame_limit: config.frame_limit(),
                    max_forwards: config.max_forwards(),
                    links,
                    directory,
                    calls,
                    ingress,
                }
            }

            /// Send `msg` to the silo's directory and wait for its reply.
            async fn ask_directory<S, M>(silo: &'static S, msg: M) -> Option<M::Reply>
            where
                S: Silo,
                M: teatro::Message<Reply: Send> $($send)*,
                teatro::system::DirectoryRequest<BufferOf<S>, PeerOf<S>>: From<M>,
                $($bounds)*
            {
                let (sender, receiver) = ChannelsOf::<S>::channel(Capacity::ONE);
                delivery::to_pinned(silo, crate::cluster::directory::<S>, (), msg, None, |key, msg| {
                    Envelope { key, request: msg.into(), sink: Sink::awaiting(sender), deadline: None }
                })
                .await
                .ok()?;
                crate::context::Awaiting::<S, M::Reply>::new(silo, receiver).reply().await.ok()
            }

            /// Advertise every exposed interface for `lease`, and report
            /// how the directory answered.
            async fn advertise<S>(
                silo: &'static S,
                adverts: &[(Fingerprint, u16, crate::cluster::Eligibility<S>)],
                lease: Duration,
            ) -> Renewal
            where
                S: Silo,
                $($bounds)*
            {
                let mut renewal = Renewal::Confirmed;
                for &(interface, version, eligibility) in adverts {
                    let eligible = silo
                        .network()
                        .map(|network| eligibility(silo, &network.codec, network.frame_limit))
                        .unwrap_or_default();
                    for eligible in eligible {
                        let msg = Advertise { interface, version, eligible, lease };
                        renewal = match (ask_directory(silo, msg).await, renewal) {
                            (Some(Err(Lapsed)), _) | (_, Renewal::Lapsed) => Renewal::Lapsed,
                            (None, _) | (_, Renewal::Unconfirmed) => Renewal::Unconfirmed,
                            (Some(Ok(())), Renewal::Confirmed) => Renewal::Confirmed,
                        };
                    }
                }
                renewal
            }

            /// Withdraw every advertisement, as a draining silo does.
            async fn withdraw<S>(
                silo: &'static S,
                adverts: Vec<(Fingerprint, u16, crate::cluster::Eligibility<S>)>,
            ) where
                S: Silo,
                $($bounds)*
            {
                let _unconfirmed = advertise(silo, &adverts, Duration::ZERO).await;
            }

            /// How the directory answered a round of advertisements.
            #[derive(Debug, Clone, Copy, PartialEq, Eq)]
            enum Renewal {
                /// Every advertisement was confirmed.
                Confirmed,
                /// Some advertisement went unanswered.
                Unconfirmed,
                /// The silo's lease had lapsed.
                Lapsed,
            }

            /// Keeps a silo's advertisements alive in the directory.
            struct Membership<S: Silo> {
                adverts: Vec<(Fingerprint, u16, crate::cluster::Eligibility<S>)>,
                lease: Duration,
                renew_every: Duration,
            }

            impl<S: Silo> Membership<S> {
                /// Renew the advertisements every `renew_every` until a
                /// drain stops it. Once renewals failed for a whole lease,
                /// or the directory reports the lease lapsed, another silo
                /// may claim this silo's grains, so it fences its
                /// activations; renewing again lifts the fence.
                async fn run(
                    self,
                    silo: &'static S,
                    fences: Vec<crate::host::Fence<S>>,
                    mut stopped: crate::host::Finished<S>,
                ) where
                    $($bounds)*
                {
                    if self.adverts.is_empty() {
                        return;
                    }
                    let mut confirmed = silo.binding().now();
                    let mut fenced = false;
                    loop {
                        let renewal = advertise(silo, &self.adverts, self.lease).await;
                        let now = silo.binding().now();
                        if renewal == Renewal::Lapsed {
                            for fence in &fences {
                                fence(silo);
                            }
                            confirmed = now;
                            fenced = false;
                        } else if renewal == Renewal::Confirmed {
                            confirmed = now;
                            fenced = false;
                        } else if !fenced && now.saturating_sub(confirmed) >= self.lease {
                            for fence in &fences {
                                fence(silo);
                            }
                            fenced = true;
                        }
                        let wait = pin!(silo.binding().sleep(self.renew_every));
                        let stop = pin!(poll_fn(|cx| ChannelsOf::<S>::poll_recv(&mut stopped, cx)));
                        if let Either::Right(_) = select(wait, stop).await {
                            return;
                        }
                    }
                }
            }

            impl<S> Ingress<S, $task>
            where
                S: Route<SpawnApi<$task>>,
                $($bounds)*
            {
                /// File, deliver or refuse one frame from `from`.
                async fn receive(&self, silo: &'static S, from: PeerOf<S>, frame: Frame<BufferOf<S>, PeerOf<S>>) {
                    let answer = match frame.header.kind {
                        Kind::Reply(id) => Answer { id, reply: Some(frame.payload) },
                        Kind::NoReply(id) => Answer { id, reply: None },
                        Kind::Send | Kind::Call(_) => {
                            let header = frame.header;
                            let origin = frame.peer.clone().unwrap_or_else(|| from.clone());
                            let delivered = self
                                .inbound
                                .get(&header.interface)
                                .is_some_and(|inbound| spawn(silo, inbound(silo, from, frame)));
                            if let (false, Kind::Call(id)) = (delivered, header.kind) {
                                let refusal = answer_frame::<S>(header, id, None);
                                let _spawner_full = spawn(silo, send_frame(silo, origin, refusal));
                            }
                            return;
                        }
                        Kind::Moved => {
                            let relocate = self.relocations.get(&frame.header.interface);
                            if let (Some(relocate), Some(holder)) = (relocate, frame.peer) {
                                let _unread = relocate(silo, frame.key.as_ref(), holder);
                            }
                            return;
                        }
                        Kind::Outcome | Kind::NoOutcome | Kind::Delivery => return,
                    };
                    let _calls_gone = delivery::to_pinned(
                        silo,
                        crate::cluster::calls::<S>,
                        (),
                        answer,
                        None,
                        |key, answer| Envelope {
                            key,
                            request: answer.into(),
                            sink: Sink::ignore(),
                            deadline: None,
                        },
                    )
                    .await;
                }
            }

            impl<S> $dispatch<
                Cx<S, IngressApi<BufferOf<S>, PeerOf<S>>>,
                Responder<S, IngressApi<BufferOf<S>, PeerOf<S>>>,
            > for Ingress<S, $task>
            where
                S: Route<SpawnApi<$task>>,
                $($bounds)*
            {
                fn access(_: &Receive<BufferOf<S>, PeerOf<S>>) -> Access {
                    Access::Write
                }

                fn dispatch(
                    &mut self,
                    Receive { from, frame }: Receive<BufferOf<S>, PeerOf<S>>,
                    cx: &mut Cx<S, IngressApi<BufferOf<S>, PeerOf<S>>>,
                    responder: &mut Responder<S, IngressApi<BufferOf<S>, PeerOf<S>>>,
                ) -> impl Future<Output = Result<(), Infallible>> $($send)* {
                    Respond::<Receive<BufferOf<S>, PeerOf<S>>>::respond(responder, ());
                    let silo = cx.silo();
                    async move {
                        self.receive(silo, from, frame).await;
                        Ok(())
                    }
                }

                fn query(
                    &self,
                    request: Receive<BufferOf<S>, PeerOf<S>>,
                    _: &mut Cx<S, IngressApi<BufferOf<S>, PeerOf<S>>>,
                    _: &mut Responder<S, IngressApi<BufferOf<S>, PeerOf<S>>>,
                ) -> impl Future<Output = Result<Result<(), Infallible>, Receive<BufferOf<S>, PeerOf<S>>>> $($send)* {
                    core::future::ready(Err(request))
                }
            }
        }
    };
}

flavor!(
    local,
    LocalDispatch,
    SpawnLocal::spawn_local,
    crate::binding::LocalTask,
    [],
    [],
    [],
    []
);

flavor!(
    shared,
    Dispatch,
    Spawn::spawn,
    crate::binding::SendTask,
    [+ Send],
    [
        S: Sync,
        ChannelsOf<S>: crate::binding::SendChannels,
        <S::Binding as crate::binding::Binding>::Sleep: Send,
        crate::host::ReplySender<S>: Send,
        crate::host::ReplyReceiver<S>: Send,
        crate::host::Finished<S>: Send,
        crate::host::Mailbox<teatro::system::LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        Envelope<teatro::system::LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        crate::host::Mailbox<teatro::system::DirectoryApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        Envelope<teatro::system::DirectoryApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        crate::host::Mailbox<crate::cluster::CallsApi<S>, S>: Send,
        Envelope<crate::cluster::CallsApi<S>, S>: Send,
    ]
,
    [
        I::Key: Send,
        I::Request: Send,
        Envelope<I, S>: Send,
        Envelope<crate::ActivatorApi<I, S>, S>: Send,
        crate::host::Mailbox<I, S>: Send,
        crate::host::Mailbox<crate::ActivatorApi<I, S>, S>: Send,
        crate::host::Resolution<I, S>: Send,
        crate::host::Resolver<I, S>: Send,
    ]
,
    [
        crate::host::Inbox<crate::cluster::CallsApi<S>, S>: Send,
        crate::host::Inbox<IngressApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        crate::host::Mailbox<IngressApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        Host<crate::cluster::CallsApi<S>, S>: Sync,
        Host<IngressApi<BufferOf<S>, PeerOf<S>>, S>: Sync,
        Calls<S>: Send + Sync,
        crate::cluster::CallsRequest<S>: Send,
        crate::host::ReplyReceiver<S>: Send,
    ]
);
