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

/// Builds the task that delivers one incoming frame to its grain.
pub(crate) type Inbound<S, F> = fn(&'static S, PeerOf<S>, Frame<BufferOf<S>>) -> F;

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
}

impl<S: Silo, F> fmt::Debug for Ingress<S, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Ingress")
            .field("interfaces", &self.inbound.len())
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
            use core::future::Future;
            use core::hash::Hash;

            use teatro::runtime::{Access, Decode, DecodeRequest, Fingerprint, Respond, $dispatch};
            use teatro::system::{
                Advertise, Frame, Header, IngressApi, Kind, Receive, Spawn as Run, SpawnApi,
                Transmit,
            };
            use teatro::GrainInterface;

            use super::{Exposed, Ingress};
            use crate::binding::{Binding as _, Route, Silo, $spawn};
            use crate::cluster::{
                Answer, BufferOf, Calls, CodecOf, Encoded, Joining, Network, PeerOf, bound,
            };
            use crate::config::{ClusterSettings, HostConfig};
            use crate::context::{Cx, Responder};
            use crate::delivery::$flavor as delivery;
            use crate::host::{Boot, Continue, Envelope, Sink};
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
            fn send_frame<S>(silo: &'static S, peer: PeerOf<S>, frame: Frame<BufferOf<S>>) -> $task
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
            ) -> Frame<BufferOf<S>> {
                let (kind, payload) = match reply {
                    Some(reply) => (Kind::Reply(id), reply),
                    None => (Kind::NoReply(id), BufferOf::<S>::from(Vec::new())),
                };
                Frame {
                    header: Header { kind, ttl: None, ..header },
                    key: BufferOf::<S>::from(Vec::new()),
                    payload,
                    continuation: None,
                }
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
            fn inbound<I, S>(silo: &'static S, peer: PeerOf<S>, frame: Frame<BufferOf<S>>) -> $task
            where
                I: DecodeRequest<CodecOf<S>> + GrainInterface<Key: Hash>,
                S: Route<I> + Route<SpawnApi<$task>>,
                CodecOf<S>: Decode<I::Key>,
                $($bounds)*
                $($inbound)*
            {
                Box::pin(async move {
                    let header = frame.header;
                    let deadline = header
                        .ttl
                        .map(|ttl| silo.binding().now().saturating_add(ttl));
                    let sink = match header.kind {
                        Kind::Call(id) => Sink::wire(silo, answer::<S>(peer, id, header)),
                        Kind::Send
                        | Kind::Reply(_)
                        | Kind::NoReply(_)
                        | Kind::Outcome
                        | Kind::NoOutcome
                        | Kind::Delivery => Sink::ignore(),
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
                    let _answered_on_drop = delivery::deliver_to::<I, S, _>(
                        silo,
                        crate::cluster::routed::<I, S>,
                        key,
                        (request, sink),
                        deadline,
                        move |key, (request, sink)| Envelope {
                            key,
                            request,
                            sink,
                            deadline,
                        },
                    )
                    .await;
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
                let ingress = crate::$flavor::pin_all(
                    boot,
                    HostConfig::builder().mailbox(config.ingress_mailbox()).build(),
                    Ingress::<S, $task> { inbound },
                );
                let lease = config.lease();
                boot.defer(move |silo| {
                    let advertising: $task = Box::pin(advertise(silo, adverts, lease));
                    silo.binding().$method(advertising).map_err(|_task| Refused)
                });
                Network {
                    me,
                    codec,
                    entropy,
                    frame_limit: config.frame_limit(),
                    links,
                    directory,
                    calls,
                    ingress,
                }
            }

            /// Advertise every exposed interface to the directory.
            async fn advertise<S>(
                silo: &'static S,
                adverts: Vec<(Fingerprint, u16, crate::cluster::Eligibility<S>)>,
                lease: core::time::Duration,
            ) where
                S: Silo,
                $($bounds)*
            {
                for (interface, version, eligibility) in adverts {
                    let eligible = silo
                        .network()
                        .map(|network| eligibility(silo, &network.codec, network.frame_limit))
                        .unwrap_or_default();
                    for eligible in eligible {
                        let msg = Advertise { interface, version, eligible, lease };
                        let _directory_gone = delivery::to_pinned(
                            silo,
                            crate::cluster::directory::<S>,
                            (),
                            msg,
                            None,
                            |key, msg| Envelope {
                                key,
                                request: msg.into(),
                                sink: Sink::ignore(),
                                deadline: None,
                            },
                        )
                        .await;
                    }
                }
            }

            impl<S> Ingress<S, $task>
            where
                S: Route<SpawnApi<$task>>,
                $($bounds)*
            {
                /// File, deliver or refuse one frame from `from`.
                async fn receive(&self, silo: &'static S, from: PeerOf<S>, frame: Frame<BufferOf<S>>) {
                    let answer = match frame.header.kind {
                        Kind::Reply(id) => Answer { id, reply: Some(frame.payload) },
                        Kind::NoReply(id) => Answer { id, reply: None },
                        Kind::Send | Kind::Call(_) => {
                            let header = frame.header;
                            let delivered = self
                                .inbound
                                .get(&header.interface)
                                .is_some_and(|inbound| spawn(silo, inbound(silo, from.clone(), frame)));
                            if let (false, Kind::Call(id)) = (delivered, header.kind) {
                                let refusal = answer_frame::<S>(header, id, None);
                                let _spawner_full = spawn(silo, send_frame(silo, from, refusal));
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
        crate::host::ChannelsOf<S>: crate::binding::SendChannels,
        <S::Binding as crate::binding::Binding>::Sleep: Send,
        crate::host::ReplySender<S>: Send,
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
        crate::host::Host<crate::cluster::CallsApi<S>, S>: Sync,
        crate::host::Host<IngressApi<BufferOf<S>, PeerOf<S>>, S>: Sync,
        Calls<S>: Send + Sync,
        crate::cluster::CallsRequest<S>: Send,
        crate::host::ReplyReceiver<S>: Send,
    ]
);
