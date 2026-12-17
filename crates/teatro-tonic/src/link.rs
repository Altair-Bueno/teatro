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
use teatro::runtime::LocalDispatch;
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
use teatro_silo::Capacity;
use teatro_silo::Client;
use teatro_silo::Cluster;
use teatro_silo::Cx;
use teatro_silo::Envelope;
use teatro_silo::Mailbox;
use teatro_silo::Responder;
use teatro_silo::SendChannels;
use teatro_silo::Silo;
use teatro_silo::Spawn;
use teatro_silo::SpawnLocal;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::mpsc::UnboundedSender;
use tokio::sync::mpsc::unbounded_channel;
use tokio::time::Instant;
use tonic::Code;
use tonic::Request;
use tonic::Status;
use tonic::transport::Channel;
use tonic::transport::Endpoint;

use crate::config::TonicConfig;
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
    in_flight: Capacity,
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
/// answered as soon as that task started. Frames are refused while a peer
/// has as many frames on their way as its settings allow, and for a while
/// after it could not be reached. When a call's frame turns out not to
/// arrive, the silo learns the call has no reply; when the peer restarted
/// since the frame was addressed, the silo also forgets that the grain
/// lived there.
///
/// It serves silos hosting grains on any thread, pinned with
/// [`shared`](teatro_silo::shared), and silos keeping them on one, pinned
/// with [`local`](teatro_silo::local); both kinds reach each other.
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
                in_flight: settings.in_flight,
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
                route.in_flight = route.in_flight.saturating_sub(1);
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
            in_flight: 0,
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
        if self
            .reach
            .in_flight
            .limit()
            .is_some_and(|most| route.in_flight >= most)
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
        if !start(departure) {
            return Err(Refused);
        }
        route.in_flight += 1;
        Ok(())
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

/// What this silo must hear of a frame that did not arrive: frames to
/// receive, each with its sender, then the loss to report.
#[derive(Default)]
struct Aftermath {
    forget: Option<(Peer, Frame<Bytes, Peer>)>,
    redeliver: Option<(Peer, Frame<Bytes, Peer>)>,
    lost: Option<Undeliverable<Peer>>,
}

impl Departure {
    /// Deliver the frame, report how it fared, and tell what the failure
    /// means for the frame's call and grain: a call learns it has no reply,
    /// and a one-way message comes back to this silo, to be delivered
    /// wherever its grain lives now.
    #[cfg_attr(feature = "tracing", tracing::instrument(
        target = "teatro::cluster",
        level = "debug",
        name = "transmit",
        skip_all,
        fields(
            to = %self.to.endpoint,
            kind = ?self.frame.header.kind,
            msg = self.frame.header.trace.map(|id| {
                tracing::field::display(format!("{id:016x}"))
            }),
        ),
    ))]
    async fn deliver(self) -> Aftermath {
        let Self {
            mut client,
            me,
            to,
            frame,
            reporter,
        } = self;
        let header = frame.header;
        let key = frame.key.clone();
        let origin = frame.peer.clone();
        let started = Instant::now();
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
        let mut aftermath = Aftermath::default();
        let Some(code) = code else {
            return aftermath;
        };
        #[cfg(feature = "tracing")]
        tracing::warn!(
            target: "teatro::cluster",
            to = %to.endpoint,
            ?code,
            "peer did not take a frame"
        );
        if code == Code::FailedPrecondition {
            aftermath.forget = Some((to.clone(), wire::forget(header, key, me.clone())));
        }
        if let Kind::Call(id) = header.kind {
            aftermath.redeliver = Some((to, wire::no_reply(header, id)));
            return aftermath;
        }
        let undelivered = matches!(
            code,
            Code::Unavailable | Code::FailedPrecondition | Code::ResourceExhausted
        );
        if let Some(frame) = resend.filter(|_| undelivered)
            && let Some(frame) = wire::resend(frame, started.elapsed())
        {
            aftermath.redeliver = Some((me, frame));
            return aftermath;
        }
        aftermath.lost = Some(Undeliverable {
            header,
            origin: origin.unwrap_or(me),
            loss: Loss::Lost,
        });
        aftermath
    }
}

macro_rules! dispatch {
    (
        $dispatch:ident, $spawn:ident :: $method:ident, $receive:ident, $undelivered:ident,
        [$($send:tt)*], [$($bounds:tt)*]
    ) => {
        impl<S> $dispatch<Cx<S, LinkApi<Bytes, Peer>>, Responder<S, LinkApi<Bytes, Peer>>> for TonicLink
        where
            S: Silo<Binding: $spawn, Cluster: Cluster<Buffer = Bytes, Peer = Peer>>,
            $($bounds)*
        {
            fn access(_: &Transmit<Bytes, Peer>) -> Access {
                Access::Write
            }

            fn dispatch(
                &mut self,
                Transmit(frame): Transmit<Bytes, Peer>,
                cx: &mut Cx<S, LinkApi<Bytes, Peer>>,
                responder: &mut Responder<S, LinkApi<Bytes, Peer>>,
            ) -> impl Future<Output = Result<(), Infallible>> $($send)* {
                let silo = cx.silo();
                let to = cx.id().key().clone();
                let sent = self.transmit(silo.binding().now(), to, frame, |departure| {
                    let task = Box::pin(async move {
                        let here = Client::new(silo);
                        let Aftermath { forget, redeliver, lost } = departure.deliver().await;
                        for (from, frame) in forget.into_iter().chain(redeliver) {
                            let _ingress_full = here.$receive(from, frame).await;
                        }
                        if let Some(lost) = lost {
                            let _ingress_full = here.$undelivered(lost).await;
                        }
                    });
                    silo.binding().$method(task).is_ok()
                });
                Respond::<Transmit<Bytes, Peer>>::respond(responder, sent);
                ready(Ok(()))
            }

            fn query(
                &self,
                request: Transmit<Bytes, Peer>,
                _: &mut Cx<S, LinkApi<Bytes, Peer>>,
                _: &mut Responder<S, LinkApi<Bytes, Peer>>,
            ) -> impl Future<Output = Result<Result<(), Infallible>, Transmit<Bytes, Peer>>> $($send)* {
                ready(Err(request))
            }
        }
    };
}

dispatch!(
    LocalDispatch,
    SpawnLocal::spawn_local,
    receive_local,
    undelivered_local,
    [],
    []
);
dispatch!(
    Dispatch,
    Spawn::spawn,
    receive,
    undelivered,
    [+ Send],
    [
        S: Sync,
        <S::Binding as Binding>::Channels: SendChannels,
        <S::Binding as Binding>::Sleep: Send,
        Envelope<IngressApi<Bytes, Peer>, S>: Send,
        Mailbox<IngressApi<Bytes, Peer>, S>: Send,
        Responder<S, LinkApi<Bytes, Peer>>: Send,
    ]
);
