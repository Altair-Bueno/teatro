use core::convert::Infallible;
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
use teatro::Activation as _;
use teatro::Grain;
use teatro::Handle;
use teatro::LocalHandle;
use teatro::Pinned;
use teatro::system::Fate;
use teatro::system::Frame;
use teatro::system::IngressApi;
use teatro::system::LinkApi;
use teatro::system::Refused;
use teatro::system::Transmit;
use teatro_silo::Binding;
use teatro_silo::CallsApi;
use teatro_silo::Client;
use teatro_silo::Cluster;
use teatro_silo::Cx;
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
use tonic::Request;
use tonic::Status;
use tonic::transport::Channel;
use tonic::transport::Endpoint;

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

/// The connection to one peer.
#[derive(Debug)]
struct Route {
    client: LinkClient<Channel>,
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
/// took the frame: when a call's frame turns out not to arrive, the silo
/// learns the call has no reply; when the peer restarted since the frame
/// was addressed, the silo also forgets that the grain lived there.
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
        let client = LinkClient::new(target.connect_lazy())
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

/// A frame about to leave for `to`.
struct Departure {
    client: LinkClient<Channel>,
    me: Peer,
    to: Peer,
    frame: Frame<Bytes, Peer>,
    reporter: UnboundedSender<Report>,
}

impl Departure {
    /// Deliver the frame, and tell how it fared, the frame, and how long
    /// that took.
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
    async fn deliver<B: Binding>(self, binding: &B) -> (Fate, Frame<Bytes, Peer>, Duration) {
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
        let mut request = Request::new(Delivery {
            frame: Some(wire::frame(frame)),
            from: Some(me.into()),
            to: to.incarnation,
        });
        let delivered = match header.ttl {
            Some(ttl) => {
                request.set_timeout(ttl);
                match select(pin!(client.deliver(request)), pin!(binding.sleep(ttl))).await {
                    Either::Left((answer, _)) => answer,
                    Either::Right(_) => Err(Status::deadline_exceeded("frame expired")),
                }
            }
            None => client.deliver(request).await,
        };
        let status = delivered.err();
        let code = status.as_ref().map(Status::code);
        let _link_gone = reporter.send(Report {
            endpoint: to.endpoint.clone(),
            unreachable: code == Some(Code::Unavailable),
        });
        let fate = match (code, status.as_ref().and_then(wire::lapse)) {
            (None, _) => Fate::Arrived,
            (Some(_), Some(lapse_in)) => Fate::Fenced(lapse_in),
            (Some(code), None) => {
                #[cfg(feature = "tracing")]
                tracing::warn!(
                    target: "teatro::cluster",
                    to = %to.endpoint,
                    ?code,
                    "peer did not take a frame"
                );
                match code {
                    Code::Unavailable => Fate::Unreachable,
                    Code::FailedPrecondition => Fate::Gone,
                    Code::ResourceExhausted => Fate::Declined,
                    Code::Ok
                    | Code::Cancelled
                    | Code::Unknown
                    | Code::InvalidArgument
                    | Code::DeadlineExceeded
                    | Code::NotFound
                    | Code::AlreadyExists
                    | Code::PermissionDenied
                    | Code::Aborted
                    | Code::OutOfRange
                    | Code::Unimplemented
                    | Code::Internal
                    | Code::DataLoss
                    | Code::Unauthenticated => Fate::Unknown,
                }
            }
        };
        (fate, kept, binding.now().saturating_sub(started))
    }
}

duplicate! {
[
    handle_trait spawn_trait spawn_method settle_method maybe_send shared_bounds;
    [LocalHandle] [SpawnLocal] [spawn_local] [settle_local] [] [];
    [Handle] [Spawn] [spawn] [settle] [+ Send] [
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
                let (fate, frame, elapsed) = departure.deliver(silo.binding()).await;
                Client::new(silo).settle_method(to, frame, fate, elapsed).await;
            });
            silo.binding().spawn_method(task).is_ok()
        });
        ready(Ok(sent))
    }
}}
