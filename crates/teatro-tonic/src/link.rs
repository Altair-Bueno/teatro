use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::future::ready;
use core::time::Duration;
use std::collections::HashMap;

use bytes::Bytes;
use teatro::Activation as _;
use teatro::Grain;
use teatro::Pinned;
use teatro::runtime::Access;
use teatro::runtime::Dispatch;
use teatro::runtime::Respond;
use teatro::system::Frame;
use teatro::system::IngressApi;
use teatro::system::Kind;
use teatro::system::LinkApi;
use teatro::system::Loss;
use teatro::system::Refused;
use teatro::system::Transmit;
use teatro::system::Undeliverable;
use teatro_silo::Binding;
use teatro_silo::Client;
use teatro_silo::Cluster;
use teatro_silo::Cx;
use teatro_silo::Envelope;
use teatro_silo::Mailbox;
use teatro_silo::Responder;
use teatro_silo::SendChannels;
use teatro_silo::Silo;
use teatro_silo::Spawn;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::mpsc::UnboundedSender;
use tokio::sync::mpsc::unbounded_channel;
use tonic::Code;
use tonic::Request;
use tonic::Status;
use tonic::transport::Channel;
use tonic::transport::Endpoint;

use crate::config::TonicSettings;
use crate::proto::Delivery;
use crate::proto::link_client::LinkClient;
use crate::wire::Peer;
use crate::wire::{self};

/// How a frame sent to the peer at `endpoint` fared.
#[derive(Debug)]
struct Report {
    endpoint: String,
    unreachable: bool,
}

/// The connection to one peer, and the frames on their way to it.
#[derive(Debug)]
struct Route {
    client: LinkClient<Channel>,
    in_flight: usize,
    unreachable_since: Option<Duration>,
}

/// How links reach their peers.
#[derive(Debug, Clone)]
struct Reach {
    in_flight: usize,
    max_message: usize,
    connect_timeout: Duration,
    keepalive: Duration,
    retry_after: Duration,
    #[cfg(feature = "tls")]
    tls: Option<tonic::transport::ClientTlsConfig>,
}

/// The links of a silo to its peers over gRPC: one pinned grain serving
/// every peer, connecting to each on first use.
///
/// A frame is handed to a task that delivers it, and [`Transmit`] is
/// answered as soon as that task started. Frames are refused while a peer
/// has as many frames on their way as its settings allow, and for a while
/// after it could not be reached. When a call's frame turns out not to
/// arrive, the silo learns the call has no reply; when the peer restarted
/// since the frame was addressed, the silo also forgets that the grain
/// lived there.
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
    pub fn new(me: Peer, settings: &impl TonicSettings) -> Self {
        let (reporter, reports) = unbounded_channel();
        Self {
            me,
            reach: Reach {
                in_flight: settings.in_flight(),
                max_message: settings.max_message(),
                connect_timeout: settings.connect_timeout(),
                keepalive: settings.keepalive(),
                retry_after: settings.retry_after(),
                #[cfg(feature = "tls")]
                tls: settings.tls().map(|tls| tls.client.clone()),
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
                route.in_flight = route.in_flight.saturating_sub(1);
                route.unreachable_since = unreachable.then_some(now);
            }
        }
    }

    fn connect(&self, endpoint: &str) -> Option<Route> {
        let mut target = Endpoint::from_shared(endpoint.to_owned()).ok()?;
        if !self.reach.connect_timeout.is_zero() {
            target = target.connect_timeout(self.reach.connect_timeout);
        }
        if !self.reach.keepalive.is_zero() {
            target = target
                .http2_keep_alive_interval(self.reach.keepalive)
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
            in_flight: 0,
            unreachable_since: None,
        })
    }

    fn transmit<S>(
        &mut self,
        silo: &'static S,
        to: Peer,
        frame: Frame<Bytes, Peer>,
    ) -> Result<(), Refused>
    where
        S: Silo<Binding: Spawn, Cluster: Cluster<Buffer = Bytes, Peer = Peer>> + Sync,
        <S::Binding as Binding>::Channels: SendChannels,
        <S::Binding as Binding>::Sleep: Send,
        Envelope<IngressApi<Bytes, Peer>, S>: Send,
        Mailbox<IngressApi<Bytes, Peer>, S>: Send,
    {
        let now = silo.binding().now();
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
        if self.reach.in_flight != 0 && route.in_flight >= self.reach.in_flight {
            return Err(Refused);
        }
        let task = deliver(
            silo,
            route.client.clone(),
            self.me.clone(),
            to,
            frame,
            self.reporter.clone(),
        );
        silo.binding()
            .spawn(Box::pin(task))
            .map_err(|_task| Refused)?;
        route.in_flight += 1;
        Ok(())
    }
}

/// Deliver `frame` to `to`, report how it fared, and tell this silo what
/// the failure means for the frame's call and grain: a call learns it has
/// no reply, and a one-way message comes back to this silo, to be delivered
/// wherever its grain lives now.
async fn deliver<S>(
    silo: &'static S,
    mut client: LinkClient<Channel>,
    me: Peer,
    to: Peer,
    frame: Frame<Bytes, Peer>,
    reporter: UnboundedSender<Report>,
) where
    S: Silo<Cluster: Cluster<Buffer = Bytes, Peer = Peer>> + Sync,
    <S::Binding as Binding>::Channels: SendChannels,
    <S::Binding as Binding>::Sleep: Send,
    Envelope<IngressApi<Bytes, Peer>, S>: Send,
    Mailbox<IngressApi<Bytes, Peer>, S>: Send,
{
    let header = frame.header;
    let key = frame.key.clone();
    let origin = frame.peer.clone();
    let started = silo.binding().now();
    let resend = matches!(header.kind, Kind::Send).then(|| frame.clone());
    let mut request = Request::new(Delivery {
        frame: Some(wire::frame(frame)),
        from: Some(me.clone().into()),
        to: to.incarnation,
    });
    let delivered = match header.ttl {
        Some(ttl) => {
            request.set_timeout(ttl);
            tokio::time::timeout(ttl, client.deliver(request))
                .await
                .unwrap_or_else(|_elapsed| Err(Status::deadline_exceeded("frame expired")))
        }
        None => client.deliver(request).await,
    };
    let code = delivered.err().map(|status| status.code());
    let _link_gone = reporter.send(Report {
        endpoint: to.endpoint.clone(),
        unreachable: code == Some(Code::Unavailable),
    });
    let Some(code) = code else {
        return;
    };
    let here = Client::new(silo);
    if code == Code::FailedPrecondition {
        let _ingress_full = here
            .receive(to.clone(), wire::forget(header, key, me.clone()))
            .await;
    }
    if let Kind::Call(id) = header.kind {
        let _ingress_full = here.receive(to, wire::no_reply(header, id)).await;
        return;
    }
    let undelivered = matches!(
        code,
        Code::Unavailable | Code::FailedPrecondition | Code::ResourceExhausted
    );
    let elapsed = silo.binding().now().saturating_sub(started);
    if let Some(frame) = resend.filter(|_| undelivered)
        && let Some(frame) = wire::resend(frame, elapsed)
    {
        let _ingress_full = here.receive(me, frame).await;
        return;
    }
    let lost = Undeliverable {
        header,
        origin: origin.unwrap_or(me),
        loss: Loss::Lost,
    };
    let _ingress_full = here.undelivered(lost).await;
}

impl<S> Dispatch<Cx<S, LinkApi<Bytes, Peer>>, Responder<S, LinkApi<Bytes, Peer>>> for TonicLink
where
    S: Silo<Binding: Spawn, Cluster: Cluster<Buffer = Bytes, Peer = Peer>> + Sync,
    <S::Binding as Binding>::Channels: SendChannels,
    <S::Binding as Binding>::Sleep: Send,
    Envelope<IngressApi<Bytes, Peer>, S>: Send,
    Mailbox<IngressApi<Bytes, Peer>, S>: Send,
    Responder<S, LinkApi<Bytes, Peer>>: Respond<Transmit<Bytes, Peer>> + Send,
{
    fn access(_: &Transmit<Bytes, Peer>) -> Access {
        Access::Write
    }

    fn dispatch(
        &mut self,
        Transmit(frame): Transmit<Bytes, Peer>,
        cx: &mut Cx<S, LinkApi<Bytes, Peer>>,
        responder: &mut Responder<S, LinkApi<Bytes, Peer>>,
    ) -> impl Future<Output = Result<(), Infallible>> + Send {
        let to = cx.id().key().clone();
        let sent = self.transmit(cx.silo(), to, frame);
        Respond::<Transmit<Bytes, Peer>>::respond(responder, sent);
        ready(Ok(()))
    }

    fn query(
        &self,
        request: Transmit<Bytes, Peer>,
        _: &mut Cx<S, LinkApi<Bytes, Peer>>,
        _: &mut Responder<S, LinkApi<Bytes, Peer>>,
    ) -> impl Future<Output = Result<Result<(), Infallible>, Transmit<Bytes, Peer>>> + Send {
        ready(Err(request))
    }
}
