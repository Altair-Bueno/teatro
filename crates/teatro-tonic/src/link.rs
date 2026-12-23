use core::convert::Infallible;
use core::error::Error as _;
use core::fmt;
use core::future::Future;
use core::future::ready;
use core::pin::pin;
use core::time::Duration;
use std::collections::HashMap;

use bytes::Bytes;
use duplicate::duplicate;
use futures_util::future::Either;
use futures_util::future::select;
use http_body_util::BodyExt as _;
use teatro::Activation as _;
use teatro::Grain;
use teatro::Handle;
use teatro::LocalHandle;
use teatro::Pinned;
use teatro::system::Fate;
use teatro::system::Frame;
use teatro::system::IngressApi;
use teatro::system::Kind;
use teatro::system::LinkApi;
use teatro::system::Loss;
use teatro::system::Refused;
use teatro::system::Transmit;
use teatro::system::Undeliverable;
use teatro_silo::Binding;
use teatro_silo::CallsApi;
use teatro_silo::Client;
use teatro_silo::Cluster;
use teatro_silo::Cx;
use teatro_silo::Declined;
use teatro_silo::Envelope;
use teatro_silo::Mailbox;
use teatro_silo::ReplyReceiver;
use teatro_silo::ReplySender;
use teatro_silo::SendChannels;
use teatro_silo::Silo;
use teatro_silo::Spawn;
use teatro_silo::SpawnLocal;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::mpsc::UnboundedSender;
use tokio::sync::mpsc::unbounded_channel;
use tonic::Code;
use tonic::ConnectError;
use tonic::Request;
use tonic::Status;
use tonic::body::Body;
use tonic::codegen::http::Response;
use tonic::transport::Channel;
use tonic::transport::Endpoint;
use tower::util::MapResponse;

use crate::config::TonicConfig;
use crate::proto::Delivery;
use crate::proto::link_client::LinkClient;
use crate::wire;
use crate::wire::Peer;

/// How a frame sent to the peer at `endpoint` fared.
#[derive(Debug)]
struct Report {
    endpoint: String,
    unreachable: bool,
}

/// A connection to a peer, whose answers are [`harmless`].
type Guarded = MapResponse<Channel, fn(Response<Body>) -> Response<Body>>;

/// The header with the details of a status, in base64. Tonic panics on one
/// that does not decode, wherever a server puts it.
const DETAILS: &str = "grpc-status-details-bin";

/// `response` without the details of its status, which the link does not
/// read, neither in its headers nor in its trailers.
fn harmless(mut response: Response<Body>) -> Response<Body> {
    response.headers_mut().remove(DETAILS);
    response.map(|body| {
        Body::new(body.map_frame(|mut frame| {
            if let Some(trailers) = frame.trailers_mut() {
                trailers.remove(DETAILS);
            }
            frame
        }))
    })
}

/// The connection to one peer.
#[derive(Debug)]
struct Route {
    client: LinkClient<Guarded>,
    unreachable_since: Option<Duration>,
}

/// How links reach their peers.
#[derive(Debug, Clone)]
struct Reach {
    max_message: usize,
    connect_timeout: Option<Duration>,
    keepalive: Option<Duration>,
    retry_after: Duration,
    #[cfg(feature = "tls")]
    tls: Option<tonic::transport::ClientTlsConfig>,
}

/// The links of a silo to its peers over gRPC: one pinned grain serving
/// every peer, connecting to each on first use.
///
/// A frame is handed to a task that delivers it, and [`Transmit`] is
/// answered as soon as that task started. Frames are refused for a while
/// after a peer could not be reached. The task tells the silo how the frame
/// fared once the peer answered, which it does once the grain's mailbox
/// took the frame. A frame is sent again only when connecting to the peer
/// failed, or the peer said it did not take it; one whose connection broke
/// may have arrived. When the peer restarted since the frame was addressed,
/// the silo also forgets that the grain lived there.
///
/// The border of another cluster, serving with `Listener::serve_outside`,
/// answers a call only once it has its reply, and brings the reply with that
/// answer. The link hands it to its silo, as one from that border. It takes
/// nothing but a reply, or that there is none, to the very call it sent: the
/// border may be hostile too. A call takes no place among those on their way
/// to a border, which
/// [`ClusterConfig::in_flight`](teatro_silo::ClusterConfig::in_flight) bounds
/// for one-way messages only. Its request ends once the message's time to
/// live ([`Message::TTL`](teatro::Message::TTL)) ran out, or, if it has
/// none, the silo's
/// [`response_timeout`](teatro_silo::SiloConfig::response_timeout): without
/// that limit, each unanswered call would keep its task and stream for ever.
/// A one-way message keeps its place until it is answered or its time to
/// live ran out. One without a time to live has no such limit: a border that
/// never answers it keeps its place for ever, and holds up the messages to
/// that border.
///
/// The outcome of a [`call_into`](teatro::LocalCallInto) comes the same way,
/// and goes to the grain that the frame named, whatever the border says. The
/// request of such a message has no limit even when the message has a time to
/// live, as the outcome comes once the grain made it: a border that never
/// answers holds its place. When a connection breaks, or a status is not
/// the router's, the grain hears that there is
/// [no reply](teatro::CallError::NoReply), and the
/// [undelivered](teatro_silo::Boot::on_undelivered) hooks hear of the
/// message. When this silo itself drains and stops, nobody hears: its
/// [drain](teatro_silo::Running::drain) does not wait for a request that is
/// still open, may report that it was clean, and the outcome is lost. An
/// outcome that arrives while this silo is fenced or draining is
/// sent to the grain again, as one from a member is.
///
/// Whether a call without a reply [was refused](teatro::CallError::Refused),
/// and so never ran, is for whoever hosts its grain to say, and nothing here
/// can check it: a border that says so of a call that ran has its caller make
/// it again.
///
/// A reply from a border is input from outside the cluster. So decoding the
/// reply types of the messages sent through one must not panic, whatever the
/// bytes, and a type that holds itself needs a limit to how deep it may nest.
///
/// Only the silo that made a call can take a reply that comes this way. A
/// silo outside must therefore call a border itself: a call that another
/// silo of its cluster sent on to the border may run, and its caller hears,
/// when the answer arrives, that it has no reply.
///
/// It serves silos hosting grains on any thread, pinned with
/// [`shared`](teatro_silo::shared), and silos keeping them on one, pinned
/// with [`local`](teatro_silo::local); both kinds reach each other.
#[derive(teatro::LocalDispatch, teatro::Dispatch)]
pub struct TonicLink {
    me: Peer,
    reach: Reach,
    routes: HashMap<String, Route>,
    reports: UnboundedReceiver<Report>,
    reporter: UnboundedSender<Report>,
}

impl fmt::Debug for TonicLink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TonicLink")
            .field("me", &self.me)
            .field("reach", &self.reach)
            .field("routes", &self.routes)
            .finish_non_exhaustive()
    }
}

impl Grain for TonicLink {
    type Interface = LinkApi<Bytes, Peer>;
    type Error = Infallible;
}

impl Pinned for TonicLink {}

impl TonicLink {
    /// The links of the silo `me`, reaching peers as `settings` say.
    #[must_use]
    pub fn new(me: Peer, settings: &TonicConfig) -> Self {
        let (reporter, reports) = unbounded_channel();
        Self {
            me,
            reach: Reach {
                max_message: settings.max_message,
                connect_timeout: settings.connect_timeout,
                keepalive: settings.keepalive,
                retry_after: settings.retry_after,
                #[cfg(feature = "tls")]
                tls: settings.tls.as_ref().map(|tls| tls.client.clone()),
            },
            routes: HashMap::new(),
            reports,
            reporter,
        }
    }

    fn settle(&mut self, now: Duration) {
        while let Ok(Report {
            endpoint,
            unreachable,
        }) = self.reports.try_recv()
        {
            if let Some(route) = self.routes.get_mut(&endpoint) {
                route.unreachable_since = unreachable.then_some(now);
            }
        }
    }

    fn connect(&self, endpoint: &str) -> Option<Route> {
        let mut target = Endpoint::from_shared(endpoint.to_owned()).ok()?;
        if let Some(connect_timeout) = self.reach.connect_timeout {
            target = target.connect_timeout(connect_timeout);
        }
        if let Some(keepalive) = self.reach.keepalive {
            target = target
                .http2_keep_alive_interval(keepalive)
                .keep_alive_while_idle(true);
        }
        #[cfg(feature = "tls")]
        if let Some(tls) = &self.reach.tls {
            target = target.tls_config(tls.clone()).ok()?;
        }
        let harmless: fn(Response<Body>) -> Response<Body> = harmless;
        let client = LinkClient::new(MapResponse::new(target.connect_lazy(), harmless))
            .max_decoding_message_size(self.reach.max_message)
            .max_encoding_message_size(self.reach.max_message);
        Some(Route {
            client,
            unreachable_since: None,
        })
    }

    /// Send `frame` to `to` through a task `start` runs; `start` answers
    /// whether the executor took it.
    fn transmit(
        &mut self,
        now: Duration,
        to: Peer,
        frame: Frame<Bytes, Peer>,
        start: impl FnOnce(Departure) -> bool,
    ) -> Result<(), Refused> {
        self.settle(now);
        if !self.routes.contains_key(&to.endpoint) {
            let route = self.connect(&to.endpoint).ok_or(Refused)?;
            self.routes.insert(to.endpoint.clone(), route);
        }
        let route = self.routes.get_mut(&to.endpoint).ok_or(Refused)?;
        if route
            .unreachable_since
            .is_some_and(|since| now.saturating_sub(since) < self.reach.retry_after)
        {
            return Err(Refused);
        }
        let departure = Departure {
            client: route.client.clone(),
            me: self.me.clone(),
            to,
            frame,
            reporter: self.reporter.clone(),
        };
        if start(departure) {
            Ok(())
        } else {
            Err(Refused)
        }
    }
}

/// What came of a frame that left.
struct Settled {
    fate: Fate,
    frame: Frame<Bytes, Peer>,
    elapsed: Duration,
    /// The reply the peer's answer brought to this silo's call.
    reply: Option<Frame<Bytes, Peer>>,
}

/// A frame about to leave for `to`.
struct Departure {
    client: LinkClient<Guarded>,
    me: Peer,
    to: Peer,
    frame: Frame<Bytes, Peer>,
    reporter: UnboundedSender<Report>,
}

impl Departure {
    /// Deliver the frame, and tell what came of it. A call without a time to
    /// live waits for its answer no longer than `patience`, and a message
    /// with an outcome as long as the peer takes.
    #[cfg_attr(feature = "tracing", tracing::instrument(
        target = "teatro::cluster",
        level = "debug",
        name = "transmit",
        skip_all,
        fields(
            to = %self.to.endpoint,
            kind = ?self.frame.header.kind,
            trace = self.frame.header.trace.map(tracing::field::display),
        ),
    ))]
    async fn deliver<B: Binding>(self, binding: &B, patience: Duration) -> Settled {
        let Self {
            mut client,
            me,
            to,
            frame,
            reporter,
        } = self;
        let header = frame.header;
        let started = binding.now();
        let kept = frame.clone();
        let local = me.clone();
        let sent_on = kept.peer.as_ref().is_some_and(|origin| *origin != me);
        let mut request = Request::new(Delivery {
            frame: Some(wire::frame(frame)),
            from: Some(me.into()),
            to: to.incarnation,
        });
        // The outcome comes with the answer, whenever the grain made it, which
        // may be after the time to live that the frame carries.
        let limit = if header.kind == Kind::Send && kept.continuation.is_some() {
            None
        } else {
            header
                .ttl
                .or_else(|| matches!(header.kind, Kind::Call(_)).then_some(patience))
        };
        let delivered = match limit {
            Some(ttl) => {
                // Longer than any frame can say, a timeout makes tonic panic.
                request.set_timeout(ttl.min(Duration::from_nanos(u64::MAX)));
                match select(pin!(client.deliver(request)), pin!(binding.sleep(ttl))).await {
                    Either::Left((answer, _)) => answer,
                    Either::Right(_) => Err(Status::deadline_exceeded("frame expired")),
                }
            }
            None => client.deliver(request).await,
        };
        let (status, brought) = match delivered {
            Ok(accepted) => (None, accepted.into_inner().reply),
            Err(status) => (Some(status), None),
        };
        let _link_gone = reporter.send(Report {
            endpoint: to.endpoint.clone(),
            unreachable: status
                .as_ref()
                .is_some_and(|status| status.code() == Code::Unavailable),
        });
        #[cfg(feature = "tracing")]
        if let Some(status) = status
            .as_ref()
            .filter(|status| wire::lapse(status).is_none())
        {
            tracing::warn!(
                target: "teatro::cluster",
                to = %to.endpoint,
                code = ?status.code(),
                reason = ?status.message(),
                "peer did not take a frame"
            );
        }
        let mut fate = status.as_ref().map_or(Fate::Arrived, fate_of);
        let mut reply = brought.and_then(|brought| wire::answer_to(&kept, brought, &local));
        if sent_on && matches!(header.kind, Kind::Call(_)) && reply.is_some() {
            // The call of another silo, under an id of that silo's: filed
            // here, the reply could complete a call of this one.
            reply = None;
            fate = Fate::Unknown;
        }
        Settled {
            fate,
            frame: kept,
            elapsed: binding.now().saturating_sub(started),
            reply,
        }
    }
}

/// How a frame answered with `status` fared. A code tells that the frame
/// certainly did not reach its grain only when the peer sent it, or when
/// connecting failed: the transport uses the same codes for a connection
/// that broke once the frame had left.
fn fate_of(status: &Status) -> Fate {
    if let Some(lapse_in) = wire::lapse(status) {
        return Fate::Fenced(lapse_in);
    }
    match status.code() {
        Code::Unavailable if never_connected(status) => Fate::Unreachable,
        Code::FailedPrecondition => Fate::Gone,
        Code::ResourceExhausted if status.source().is_none() => Fate::Declined,
        Code::Ok
        | Code::Cancelled
        | Code::Unknown
        | Code::InvalidArgument
        | Code::DeadlineExceeded
        | Code::NotFound
        | Code::AlreadyExists
        | Code::PermissionDenied
        | Code::ResourceExhausted
        | Code::Aborted
        | Code::OutOfRange
        | Code::Unimplemented
        | Code::Internal
        | Code::Unavailable
        | Code::DataLoss
        | Code::Unauthenticated => Fate::Unknown,
    }
}

/// Whether `status` came from failing to connect to the peer.
fn never_connected(status: &Status) -> bool {
    let mut source = status.source();
    while let Some(error) = source {
        if error.is::<ConnectError>() {
            return true;
        }
        source = error.source();
    }
    false
}

duplicate! {
[
    handle_trait spawn_trait spawn_method settle_method receive_method undelivered_method maybe_send shared_bounds;
    [LocalHandle] [SpawnLocal] [spawn_local] [settle_local] [receive_local] [undelivered_local] [] [];
    [Handle] [Spawn] [spawn] [settle] [receive] [undelivered] [+ Send] [
        S: Sync,
        S::Binding: Sync,
        <S::Binding as Binding>::Channels: SendChannels,
        <S::Binding as Binding>::Sleep: Send,
        Envelope<IngressApi<Bytes, Peer>, S>: Send,
        Mailbox<IngressApi<Bytes, Peer>, S>: Send,
        ReplySender<S>: Send,
        ReplyReceiver<S>: Send,
        Mailbox<CallsApi<S>, S>: Send,
        Envelope<CallsApi<S>, S>: Send,
        Mailbox<LinkApi<Bytes, Peer>, S>: Send,
        Envelope<LinkApi<Bytes, Peer>, S>: Send,
    ];
]
impl<S> handle_trait<Transmit<Bytes, Peer>, Cx<S, LinkApi<Bytes, Peer>>> for TonicLink
where
    S: Silo<Binding: spawn_trait, Cluster: Cluster<Buffer = Bytes, Peer = Peer>>,
    shared_bounds
{
    fn handle(
        &mut self,
        Transmit(frame): Transmit<Bytes, Peer>,
        cx: &mut Cx<S, LinkApi<Bytes, Peer>>,
    ) -> impl Future<Output = Result<Result<(), Refused>, Infallible>> maybe_send {
        let silo = cx.silo();
        let to = cx.id().key().clone();
        let sent = self.transmit(silo.binding().now(), to, frame, |departure| {
            let task = Box::pin(async move {
                let to = departure.to.clone();
                let settled = departure.deliver(silo.binding(), silo.config().response_timeout).await;
                let Settled { fate, frame, elapsed, reply } = settled;
                let silo = Client::new(silo);
                let brought = |kind| matches!(kind, Kind::Outcome | Kind::NoOutcome(_));
                if let Some(outcome) = reply.as_ref().filter(|reply| brought(reply.header.kind)) {
                    // For a grain of this silo, which is sent it again as a
                    // peer would: no time passed since it got here. It is
                    // then settled instead of the frame that asked for it,
                    // as the two have one place between them, which is held
                    // until the silo has the outcome.
                    let received = silo.receive_method(to.clone(), outcome.clone()).await;
                    let (settled, fate, elapsed) = match received {
                        Ok(()) => (frame, fate, elapsed),
                        Err(Declined::Fenced(lapse_in)) => {
                            (outcome.clone(), Fate::Fenced(lapse_in), Duration::ZERO)
                        }
                        Err(Declined::Busy) => (outcome.clone(), Fate::Declined, Duration::ZERO),
                        Err(Declined::Unknown) => (outcome.clone(), Fate::Unknown, Duration::ZERO),
                    };
                    silo.settle_method(to, settled, fate, elapsed).await;
                    return;
                }
                silo.settle_method(to.clone(), frame, fate, elapsed).await;
                let Some(reply) = reply else {
                    return;
                };
                let header = reply.header;
                if silo.receive_method(to.clone(), reply).await.is_err() {
                    let undeliverable = Undeliverable { header, origin: to, loss: Loss::Refused };
                    let _ingress_gone = silo.undelivered_method(undeliverable).await;
                }
            });
            silo.binding().spawn_method(task).is_ok()
        });
        ready(Ok(sent))
    }
}}

#[cfg(test)]
mod tests {
    extern crate alloc;

    use alloc::sync::Arc;
    use core::time::Duration;

    use teatro::system::Fate;
    use tonic::ConnectError;
    use tonic::Status;

    use super::fate_of;
    use crate::wire;

    #[derive(Debug)]
    struct Broken;

    impl core::fmt::Display for Broken {
        fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
            f.write_str("the connection broke")
        }
    }

    impl core::error::Error for Broken {}

    /// `status`, as the transport reports it when the connection broke.
    fn broken(mut status: Status) -> Status {
        status.set_source(Arc::new(Broken));
        status
    }

    #[test]
    fn frames_the_peer_answered_fare_as_it_says() {
        let lapse_in = Duration::from_millis(7);
        assert_eq!(fate_of(&Status::resource_exhausted("busy")), Fate::Declined);
        assert_eq!(fate_of(&Status::failed_precondition("gone")), Fate::Gone);
        assert_eq!(fate_of(&wire::fenced(lapse_in)), Fate::Fenced(lapse_in));
    }

    #[test]
    fn frames_whose_connection_never_opened_did_not_arrive() {
        let mut status = Status::unavailable("refused");
        status.set_source(Arc::new(ConnectError(Box::new(Broken))));
        assert_eq!(fate_of(&status), Fate::Unreachable);
    }

    #[test]
    fn frames_whose_connection_broke_may_have_arrived() {
        for status in [
            Status::unavailable("keep-alive timed out"),
            Status::resource_exhausted("enhance your calm"),
        ] {
            assert_eq!(fate_of(&broken(status)), Fate::Unknown);
        }
        let intermediary = Status::unavailable("upstream reset");
        assert_eq!(fate_of(&intermediary), Fate::Unknown);
    }
}
