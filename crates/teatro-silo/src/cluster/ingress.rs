//! The silo's ingress grain, and the functions that expose interfaces to
//! other silos and join a cluster, stamped out for the local and the `Send`
//! dispatch traits.

use alloc::vec::Vec;
use core::fmt;

use hashbrown::HashMap;
use teatro::Grain;
use teatro::Pinned;
use teatro::runtime::Fingerprint;
use teatro::system::Continuation;
use teatro::system::Frame;
use teatro::system::Header;
use teatro::system::IngressApi;
use teatro::system::Kind;
use teatro::system::Receive;
use teatro::system::TraceContext;

use super::BufferOf;
use super::Eligibility;
use super::Loss;
use super::OnUndelivered;
use super::PeerOf;
use super::Undeliverable;
use crate::binding::Silo;
use crate::host::Envelope;
use crate::host::Relocate;

/// Builds the task that delivers one incoming frame to its grain, telling
/// the hooks given when it drops the frame.
pub(crate) type Inbound<S, F> =
    fn(&'static S, PeerOf<S>, Frame<BufferOf<S>, PeerOf<S>>, &'static [OnUndelivered<S>]) -> F;

/// Tell every hook in `hooks` that the frame described by `header`, sent
/// first by `origin`, was dropped for `loss`.
pub(crate) fn lose<S: Silo>(
    silo: &'static S,
    hooks: &[OnUndelivered<S>],
    header: Header,
    origin: &PeerOf<S>,
    loss: Loss,
) {
    #[cfg(feature = "tracing")]
    crate::trace::lost(&header, origin, loss);
    if hooks.is_empty() {
        return;
    }
    let undeliverable = Undeliverable {
        header,
        origin: origin.clone(),
        loss,
    };
    for hook in hooks {
        hook(silo, &undeliverable);
    }
}

/// The frame carrying the outcome of a call to the grain its
/// `continuation` names: the encoded `reply`, or no outcome. `trace` is where
/// it is traced to have been sent from.
pub(crate) fn outcome_frame<S: Silo>(
    continuation: Continuation<BufferOf<S>>,
    reply: Option<BufferOf<S>>,
    trace: Option<TraceContext>,
) -> Frame<BufferOf<S>, PeerOf<S>> {
    let (kind, payload) = match reply {
        Some(reply) => (Kind::Outcome, reply),
        None => (Kind::NoOutcome, BufferOf::<S>::from(Vec::new())),
    };
    Frame {
        header: Header {
            interface: continuation.interface,
            version: continuation.version,
            message: continuation.message,
            kind,
            ttl: None,
            hops: 0,
            trace,
        },
        key: continuation.key.clone(),
        payload,
        continuation: Some(continuation),
        peer: None,
    }
}

/// What frames sent from the current span tell whoever traces them.
#[cfg(feature = "tracing")]
pub(crate) fn sender<S: Silo>(silo: &S) -> Option<TraceContext> {
    silo.trace_context(&tracing::Span::current())
}

/// What frames tell whoever traces them: nothing, as this silo does not.
#[cfg(not(feature = "tracing"))]
pub(crate) const fn sender<S: Silo>(_: &S) -> Option<TraceContext> {
    None
}

/// Hand `frame` to the silo's own ingress, as if this silo had received
/// it, without waiting: from there it reaches its grain here, or the silo
/// holding it. `false` when the ingress could not take it now.
pub(crate) fn route<S: Silo>(silo: &'static S, frame: Frame<BufferOf<S>, PeerOf<S>>) -> bool {
    let Some(network) = silo.network() else {
        return false;
    };
    let from = network.me.clone();
    network
        .ingress
        .try_deliver(silo, (), Receive { from, frame }, |key, request| {
            Envelope::internal(key, request.into())
        })
        .is_ok()
}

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
    pub(crate) undelivered: &'static [OnUndelivered<S>],
}

impl<S: Silo, F> fmt::Debug for Ingress<S, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Ingress")
            .field("interfaces", &self.inbound.len())
            .field("relocations", &self.relocations.len())
            .field("undelivered", &self.undelivered.len())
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
                Advertise, Continuation, Frame, Header, IngressApi, IngressRequest, Kind, Lapsed,
                Locate, Receive, Spawn as Run, SpawnApi, Transmit, Undeliverable,
            };
            use teatro::GrainInterface;

            use super::{Exposed, Ingress, lose, outcome_frame, route};
            use crate::binding::{Binding as _, Capacity, Channels as _, Route, Silo, $spawn};
            use crate::cluster::{
                Answer, BufferOf, Calls, CodecOf, Encoded, Joining, Loss, Network, OnUndelivered,
                PeerOf,
            };
            use crate::config::HostConfig;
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
                    .try_deliver(silo, (), task, |key, task| Envelope::internal(key, Run(task)))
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
                        |key, frame| Envelope::internal(key, Transmit(frame)),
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
                    |key, frame| Envelope::new(key, Transmit(frame), Sink::awaiting(sender), None),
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
                hooks: &'static [OnUndelivered<S>],
            ) -> bool
            where
                S: Route<SpawnApi<$task>>,
                $($bounds)*
            {
                let header = frame.header;
                let limit = silo.network().map_or(0, |network| network.max_forwards);
                if header.hops >= limit {
                    lose(silo, hooks, header, &origin, Loss::Forwarded);
                    return false;
                }
                #[cfg(feature = "tracing")]
                tracing::trace!(
                    target: crate::trace::CLUSTER,
                    trace = header.trace.map(tracing::field::display),
                    ?holder,
                    "frame forwarded"
                );
                let notice = moved_frame::<S>(&frame, holder.clone());
                let _spawner_full = spawn(silo, send_frame(silo, origin.clone(), notice));
                frame.header.hops += 1;
                frame.peer = Some(origin.clone());
                let taken = transmit(silo, holder, frame).await;
                if !taken {
                    lose(silo, hooks, header, &origin, Loss::Unreachable);
                }
                taken
            }

            /// Send on a frame for a grain of an interface this silo does
            /// not serve to the silo the directory names for it.
            #[cfg_attr(feature = "tracing", tracing::instrument(
                target = "teatro::cluster",
                level = "debug",
                name = "relay",
                skip_all,
                fields(
                    kind = ?frame.header.kind,
                    trace = frame.header.trace.map(tracing::field::display),
                    from = ?from,
                ),
            ))]
            async fn relay<S>(
                silo: &'static S,
                from: PeerOf<S>,
                mut frame: Frame<BufferOf<S>, PeerOf<S>>,
                hooks: &'static [OnUndelivered<S>],
            ) where
                S: Silo,
                $($bounds)*
            {
                let header = frame.header;
                let origin = frame.peer.clone().unwrap_or(from);
                let Some((me, limit)) = silo
                    .network()
                    .map(|network| (network.me.clone(), network.max_forwards))
                else {
                    return;
                };
                if header.hops >= limit {
                    lose(silo, hooks, header, &origin, Loss::Forwarded);
                    return;
                }
                let locate = Locate::new(header.interface, header.version, frame.key.clone());
                let holder = ask_directory(silo, locate).await.flatten();
                let Some(holder) = holder.filter(|holder| *holder != me) else {
                    lose(silo, hooks, header, &origin, Loss::Unserved);
                    return;
                };
                frame.header.hops += 1;
                frame.peer = Some(origin.clone());
                if !transmit(silo, holder, frame).await {
                    lose(silo, hooks, header, &origin, Loss::Unreachable);
                }
            }

            /// Where the outcome of a request carrying `continuation` goes:
            /// as an outcome frame, encoded or empty, to the grain the
            /// continuation names.
            fn outcome<S: Silo>(
                continuation: Continuation<BufferOf<S>>,
                trace: Option<teatro::system::TraceContext>,
            ) -> Continue<S> {
                Box::new(move |silo: &'static S, outcome: Result<crate::host::Reply, teatro::NoReply>| {
                    let reply = outcome
                        .ok()
                        .and_then(|reply| reply.0.downcast::<Encoded<BufferOf<S>>>().ok())
                        .map(|encoded| encoded.0);
                    let _ingress_full = route(silo, outcome_frame::<S>(continuation, reply, trace));
                })
            }

            /// Where the outcome of call `id` from `peer` goes: back across
            /// the link, as its encoded reply or as no reply.
            fn answer<S>(peer: PeerOf<S>, id: u64, header: Header) -> Continue<S>
            where
                S: Route<SpawnApi<$task>>,
                $($bounds)*
            {
                Box::new(move |silo: &'static S, outcome: Result<crate::host::Reply, teatro::NoReply>| {
                    let reply = outcome
                        .ok()
                        .and_then(|reply| reply.0.downcast::<Encoded<BufferOf<S>>>().ok())
                        .map(|encoded| encoded.0);
                    let frame = answer_frame::<S>(header, id, reply);
                    let _spawner_full = spawn(silo, send_frame(silo, peer, frame));
                })
            }

            /// Deliver a request, outcome or topic item for a grain of `I`
            /// that arrived from `peer`.
            fn inbound<I, S>(
                silo: &'static S,
                peer: PeerOf<S>,
                frame: Frame<BufferOf<S>, PeerOf<S>>,
                hooks: &'static [OnUndelivered<S>],
            ) -> $task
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
                    let sink = match (header.kind, frame.continuation.clone()) {
                        (Kind::Call(id), _) => Sink::wire(silo, answer::<S>(origin.clone(), id, header)),
                        (Kind::Send, Some(continuation)) => Sink::wire(silo, outcome::<S>(continuation, header.trace)),
                        (
                            Kind::Send
                            | Kind::Reply(_)
                            | Kind::NoReply(_)
                            | Kind::Outcome
                            | Kind::NoOutcome
                            | Kind::Delivery
                            | Kind::Moved,
                            _,
                        ) => Sink::ignore(),
                    };
                    let decoded = silo.network().and_then(|network| {
                        let codec = &network.codec;
                        let key = codec.decode(frame.key.as_ref()).ok()?;
                        let payload = frame.payload.as_ref();
                        let to = frame.continuation.as_ref();
                        let request = match (header.kind, to) {
                            (Kind::Send | Kind::Call(_) | Kind::Delivery, _) => {
                                I::decode_request(codec, header.message, payload)
                            }
                            (Kind::Outcome, Some(to)) => {
                                I::decode_outcome(codec, header.message, to.context.as_ref(), Some(payload))
                            }
                            (Kind::NoOutcome, Some(to)) => {
                                I::decode_outcome(codec, header.message, to.context.as_ref(), None)
                            }
                            (
                                Kind::Outcome
                                | Kind::NoOutcome
                                | Kind::Reply(_)
                                | Kind::NoReply(_)
                                | Kind::Moved,
                                _,
                            ) => return None,
                        };
                        Some((key, request.ok()?))
                    });
                    let Some((key, request)) = decoded else {
                        lose(silo, hooks, header, &origin, Loss::Undecodable);
                        return;
                    };
                    #[cfg(feature = "tracing")]
                    let name = <I as DecodeRequest<CodecOf<S>>>::message_name(header.message);
                    #[cfg(feature = "tracing")]
                    let cause = crate::trace::Cause::frame(&header, &origin, name);
                    let delivered = delivery::deliver_to::<I, S, _>(
                        silo,
                        crate::cluster::routed::<I, S>,
                        key,
                        (request, sink),
                        deadline,
                        header.hops > 0,
                        move |key, (request, sink)| {
                            let envelope = Envelope::new(key, request, sink, deadline);
                            #[cfg(feature = "tracing")]
                            let envelope = envelope.because(cause);
                            envelope
                        },
                    )
                    .await;
                    match delivered {
                        Ok(()) => {}
                        Err(delivery::Refusal::Remote(holder, _, (_, sink))) => {
                            if forward(silo, origin, holder, frame, hooks).await {
                                sink.release();
                            }
                        }
                        Err(delivery::Refusal::Refused(_)) => {
                            lose(silo, hooks, header, &origin, Loss::Refused);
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
            pub fn network<S>(
                boot: &mut Boot<S>,
                joining: Joining<S>,
                exposed: Exposed<S, $task>,
            ) -> Network<S>
            where
                S: Route<SpawnApi<$task>>,
                S::Binding: $spawn,
                $($bounds)*
                $($network)*
            {
                let Joining { me, codec, entropy, config, links, directory } = joining;
                let Exposed { inbound, adverts } = exposed;
                let calls = crate::$flavor::pin_all(
                    boot,
                    HostConfig::builder().mailbox(config.calls_mailbox).build(),
                    Calls::<S>::new(config.pending_calls.limit()),
                );
                let (mailbox, inbox) = ChannelsOf::<S>::channel(config.ingress_mailbox);
                let ingress = Host::pinned(HashMap::new(), Some(mailbox));
                let (stop, stopped) = ChannelsOf::<S>::channel(Capacity::ONE);
                let membership = Membership {
                    adverts: adverts.clone(),
                    lease: config.lease,
                    renew_every: config.renew_every,
                };
                boot.join(move |silo, hooks| {
                    let Hooks { relocations, fences, undelivered } = hooks;
                    let grain = Ingress::<S, $task> {
                        inbound,
                        relocations: relocations.into_iter().collect(),
                        undelivered: undelivered.leak(),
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
                    frame_limit: config.frame_limit,
                    max_forwards: config.max_forwards,
                    links,
                    directory,
                    calls,
                    ingress,
                }
            }

            /// Send `msg` to the silo's directory and wait for its reply. No
            /// span records it: most are advertisements, renewed for as long
            /// as the silo runs.
            async fn ask_directory<S, M>(silo: &'static S, msg: M) -> Option<M::Reply>
            where
                S: Silo,
                M: teatro::Message<Reply: Send> $($send)*,
                teatro::system::DirectoryRequest<BufferOf<S>, PeerOf<S>>: From<M>,
                $($bounds)*
            {
                let (sender, receiver) = ChannelsOf::<S>::channel(Capacity::ONE);
                delivery::to_pinned(silo, crate::cluster::directory::<S>, (), msg, None, |key, msg| {
                    Envelope::new(key, msg.into(), Sink::awaiting(sender), None)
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
                        #[cfg(feature = "tracing")]
                        if renewal == Renewal::Unconfirmed {
                            tracing::warn!(
                                target: crate::trace::CLUSTER,
                                "advertisements not confirmed by the directory"
                            );
                        }
                        if renewal == Renewal::Lapsed {
                            #[cfg(feature = "tracing")]
                            tracing::warn!(target: crate::trace::CLUSTER, "silo fenced: its lease lapsed");
                            for fence in &fences {
                                fence(silo);
                            }
                            confirmed = now;
                            fenced = false;
                        } else if renewal == Renewal::Confirmed {
                            confirmed = now;
                            fenced = false;
                        } else if !fenced && now.saturating_sub(confirmed) >= self.lease {
                            #[cfg(feature = "tracing")]
                            tracing::warn!(
                                target: crate::trace::CLUSTER,
                                "silo fenced: its lease was not renewed in time"
                            );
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
                        Kind::Send | Kind::Call(_) | Kind::Outcome | Kind::NoOutcome | Kind::Delivery => {
                            let header = frame.header;
                            let origin = frame.peer.clone().unwrap_or_else(|| from.clone());
                            let continuation = frame.continuation.clone();
                            let hooks = self.undelivered;
                            let task: Option<$task> = match (self.inbound.get(&header.interface), header.kind) {
                                (Some(inbound), _) => Some(inbound(silo, from, frame, hooks)),
                                (None, Kind::Outcome | Kind::NoOutcome | Kind::Delivery) => {
                                    Some(Box::pin(relay(silo, from, frame, hooks)))
                                }
                                (
                                    None,
                                    Kind::Send
                                    | Kind::Call(_)
                                    | Kind::Reply(_)
                                    | Kind::NoReply(_)
                                    | Kind::Moved,
                                ) => None,
                            };
                            let loss = if task.is_some() { Loss::Refused } else { Loss::Unserved };
                            if task.is_some_and(|task| spawn(silo, task)) {
                                return;
                            }
                            lose(silo, hooks, header, &origin, loss);
                            match (header.kind, continuation) {
                                (Kind::Call(id), _) => {
                                    let refusal = answer_frame::<S>(header, id, None);
                                    let _spawner_full = spawn(silo, send_frame(silo, origin, refusal));
                                }
                                (Kind::Send, Some(continuation)) => {
                                    let _ingress_full = route(silo, outcome_frame::<S>(continuation, None, header.trace));
                                }
                                (
                                    Kind::Send
                                    | Kind::Reply(_)
                                    | Kind::NoReply(_)
                                    | Kind::Outcome
                                    | Kind::NoOutcome
                                    | Kind::Delivery
                                    | Kind::Moved,
                                    _,
                                ) => {}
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
                    };
                    let _calls_gone = delivery::to_pinned(
                        silo,
                        crate::cluster::calls::<S>,
                        (),
                        answer,
                        None,
                        |key, answer| Envelope::internal(key, answer.into()),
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
                fn access(_: &IngressRequest<BufferOf<S>, PeerOf<S>>) -> Access {
                    Access::Write
                }

                fn dispatch(
                    &mut self,
                    request: IngressRequest<BufferOf<S>, PeerOf<S>>,
                    cx: &mut Cx<S, IngressApi<BufferOf<S>, PeerOf<S>>>,
                    responder: &mut Responder<S, IngressApi<BufferOf<S>, PeerOf<S>>>,
                ) -> impl Future<Output = Result<(), Infallible>> $($send)* {
                    let silo = cx.silo();
                    let received = match request {
                        IngressRequest::Receive(Receive { from, frame }) => {
                            Respond::<Receive<BufferOf<S>, PeerOf<S>>>::respond(responder, ());
                            Some((from, frame))
                        }
                        IngressRequest::Undelivered(undeliverable) => {
                            Respond::<Undeliverable<PeerOf<S>>>::respond(responder, ());
                            #[cfg(feature = "tracing")]
                            crate::trace::lost(
                                &undeliverable.header,
                                &undeliverable.origin,
                                undeliverable.loss,
                            );
                            for hook in self.undelivered {
                                hook(silo, &undeliverable);
                            }
                            None
                        }
                    };
                    async move {
                        if let Some((from, frame)) = received {
                            self.receive(silo, from, frame).await;
                        }
                        Ok(())
                    }
                }

                fn query(
                    &self,
                    request: IngressRequest<BufferOf<S>, PeerOf<S>>,
                    _: &mut Cx<S, IngressApi<BufferOf<S>, PeerOf<S>>>,
                    _: &mut Responder<S, IngressApi<BufferOf<S>, PeerOf<S>>>,
                ) -> impl Future<Output = Result<Result<(), Infallible>, IngressRequest<BufferOf<S>, PeerOf<S>>>> $($send)* {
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
