use alloc::sync::Arc;
use alloc::sync::Weak;
#[cfg(feature = "tls")]
use core::convert::Infallible;
use core::convert::identity;
use core::fmt;
use core::future::Future;
use core::net::SocketAddr;
#[cfg(feature = "tls")]
use core::panic::AssertUnwindSafe;
#[cfg(feature = "tls")]
use core::pin::pin;
use core::time::Duration;
use std::io;

use bytes::Bytes;
#[cfg(feature = "tls")]
use futures_util::FutureExt as _;
#[cfg(feature = "tls")]
use futures_util::StreamExt as _;
#[cfg(feature = "tls")]
use futures_util::future::Either;
#[cfg(feature = "tls")]
use futures_util::future::select;
#[cfg(feature = "tls")]
use futures_util::stream::FuturesUnordered;
use teatro::system::Frame;
use teatro::system::Kind;
use teatro_silo::Answering;
use teatro_silo::Boot;
use teatro_silo::Client;
use teatro_silo::Cluster;
use teatro_silo::Declined;
use teatro_silo::Domain;
use teatro_silo::Replying;
use teatro_silo::Seed;
use teatro_silo::SharedSilo;
use teatro_silo::Silo;
use teatro_silo::SiloHandle;
use teatro_silo::SpawnLocal;
#[cfg(feature = "tls")]
use teatro_silo::fatal;
use tokio::io::AsyncRead;
use tokio::io::AsyncWrite;
use tokio::sync::mpsc::UnboundedSender;
use tokio::sync::mpsc::unbounded_channel;
use tokio::sync::oneshot;
use tokio_stream::Stream;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::Request;
use tonic::Response;
use tonic::Status;
use tonic::server::NamedService;
use tonic::transport::Server;
use tonic::transport::server::Connected;
use tonic_health::ServingStatus;
use tonic_health::pb::health_server::HealthServer;
use tonic_health::server::HealthReporter;
use tonic_health::server::HealthService;

#[cfg(feature = "tls")]
use crate::config::Senders;
use crate::config::TonicConfig;
#[cfg(feature = "tls")]
use crate::outside::Border;
#[cfg(feature = "tls")]
use crate::outside::NotTaken;
#[cfg(feature = "tls")]
use crate::outside::Outside;
#[cfg(feature = "tls")]
use crate::outside::OutsideConfig;
#[cfg(feature = "tls")]
use crate::outside::Severable;
use crate::proto::Accepted;
use crate::proto::Delivery;
use crate::proto::link_server::Link;
use crate::proto::link_server::LinkServer;
use crate::wire;
use crate::wire::Opened;
use crate::wire::Peer;

/// Why a silo's server stopped.
#[derive(Debug)]
pub enum ServeError {
    /// The listening socket failed.
    Io(io::Error),
    /// The gRPC server failed.
    Transport(tonic::transport::Error),
    /// The settings hold no TLS, without which nobody outside the cluster
    /// is served.
    #[cfg(feature = "tls")]
    Insecure,
}

impl fmt::Display for ServeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => write!(f, "listening failed: {error}"),
            Self::Transport(error) => write!(f, "serving failed: {error}"),
            #[cfg(feature = "tls")]
            Self::Insecure => f.write_str("peers outside the cluster are served over TLS only"),
        }
    }
}

impl core::error::Error for ServeError {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            Self::Transport(error) => Some(error),
            #[cfg(feature = "tls")]
            Self::Insecure => None,
        }
    }
}

/// A silo's gRPC server, bound but not yet serving: its address is known,
/// so that the silo's links and directory entries can name it before the
/// silo starts.
///
/// Besides the link service, the server answers the standard gRPC health
/// service, which Kubernetes probes; [`health`](Self::health) reports the
/// silo as not serving while it drains.
pub struct Listener {
    socket: std::net::TcpListener,
    me: Peer,
    reporter: HealthReporter,
    max_message: usize,
    answer_within: Option<Duration>,
    keepalive: Option<Duration>,
    #[cfg(feature = "tls")]
    tls: Option<tonic::transport::ServerTlsConfig>,
    gate: Gate,
}

impl fmt::Debug for Listener {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Listener")
            .field("socket", &self.socket)
            .field("me", &self.me)
            .field("max_message", &self.max_message)
            .field("answer_within", &self.answer_within)
            .field("keepalive", &self.keepalive)
            .finish_non_exhaustive()
    }
}

impl Listener {
    /// Listen where `settings` say, as the incarnation `seed` fixes: one
    /// no other silo and no other start of this one has, as long as each
    /// draws a seed of its own.
    ///
    /// # Errors
    ///
    /// When the address cannot be bound.
    pub fn bind(settings: &TonicConfig, seed: Seed) -> io::Result<Self> {
        let listener = std::net::TcpListener::bind(settings.bind)?;
        listener.set_nonblocking(true)?;
        let address = listener.local_addr()?;
        #[cfg(feature = "tls")]
        let scheme = if settings.tls.is_some() {
            "https"
        } else {
            "http"
        };
        #[cfg(not(feature = "tls"))]
        let scheme = "http";
        let endpoint = settings
            .advertise
            .clone()
            .unwrap_or_else(|| format!("{scheme}://{address}"));
        let reporter = HealthReporter::new();
        let incarnation = seed.mix(Domain::Incarnation, &[]);
        Ok(Self {
            socket: listener,
            me: Peer {
                endpoint,
                incarnation,
            },
            gate: Gate {
                incarnation,
                #[cfg(feature = "tls")]
                certified: settings.tls.is_some() && settings.senders == Senders::Certified,
            },
            reporter,
            max_message: settings.max_message,
            answer_within: settings.answer_within,
            keepalive: settings.keepalive,
            #[cfg(feature = "tls")]
            tls: settings.tls.as_ref().map(|tls| tls.server.clone()),
        })
    }

    /// The address of this silo, as its peers reach it.
    #[must_use]
    pub const fn me(&self) -> &Peer {
        &self.me
    }

    /// The address the server listens on.
    ///
    /// # Errors
    ///
    /// When the socket cannot tell.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.socket.local_addr()
    }

    /// The health the server reports for its services.
    #[must_use]
    pub fn health(&self) -> HealthReporter {
        self.reporter.clone()
    }

    /// Report the server as not serving, for the whole server and for its
    /// link service, as soon as the silo booted by `boot` drains, so that
    /// Kubernetes stops sending it traffic while its grains move away.
    pub fn report_drains<S: Silo>(&self, boot: &mut Boot<S>) {
        let reporter = self.reporter.clone();
        boot.on_drain(move |_silo| {
            let reporter = reporter.clone();
            async move {
                reporter
                    .set_service_status("", ServingStatus::NotServing)
                    .await;
                reporter.set_not_serving::<LinkServer<Forwarder>>().await;
            }
        });
    }

    /// Serve frames from peers to `silo` until `shutdown` resolves.
    ///
    /// Frames for an earlier incarnation of this silo are answered with
    /// `FAILED_PRECONDITION`. With TLS, and unless the settings say
    /// `Senders::Named`, frames over a connection
    /// whose client presented no certificate are answered with
    /// `UNAUTHENTICATED`, and frames naming a sender the certificate is not
    /// valid for with `PERMISSION_DENIED`. Every other frame is answered once
    /// the silo took it, a call possibly later as said below, as
    /// [`Client::receive`] says: once the mailbox of the grain it is for holds
    /// it, with `RESOURCE_EXHAUSTED` when the silo
    /// [declined](teatro_silo::Declined::Busy) it, saying so when it is
    /// [full](teatro_silo::Declined::Full), or with `ABORTED` and how long
    /// until its claims lapse when it is
    /// [fenced](teatro_silo::Declined::Fenced).
    ///
    /// The answer to a call brings its reply when that comes within
    /// [`TonicConfig::answer_within`] of the silo taking it, and fits a
    /// message; otherwise the answer is empty, and the reply is a request of
    /// its own to the caller's silo, as it is when the peer stopped waiting
    /// for the answer. A frame the silo declines is answered at once.
    ///
    /// A codec that panics on the key or the payload of a frame does not end
    /// the process, as the frame comes from a peer: the silo decodes each in
    /// a task of its own, and serves the others. The peer that sent a request
    /// or an outcome is answered with `UNKNOWN`; one that sent a reply or a
    /// notice that a grain moved was answered before that was decoded. Only a
    /// reminder started with an encoded message is decoded later in a grain's
    /// turn, where a panic ends the process.
    ///
    /// The server lets go of the silo as the returned future ends or is
    /// dropped, although connections may then still be open: only a request
    /// that a peer is waiting for keeps it, until that is answered.
    ///
    /// # Errors
    ///
    /// When the socket or the server fails.
    pub async fn serve<S>(
        self,
        silo: SiloHandle<S>,
        shutdown: impl Future<Output = ()> + Send,
    ) -> Result<(), ServeError>
    where
        S: SharedSilo + Silo<Cluster: Cluster<Buffer = Bytes, Peer = Peer>>,
    {
        // Connections outlive this future when it is dropped, and a peer may
        // keep one open for as long as it likes.
        let client = Arc::new(Client::new(&silo));
        drop(silo);
        let ingress = Ingress {
            client: Arc::downgrade(&client),
            gate: self.gate,
            answers: self.answers(),
        };
        // No limit on streams: offers to full grains keep theirs, and replies
        // need one.
        self.run(ingress, None, shutdown, identity).await
    }

    /// [`serve`](Self::serve), for a silo keeping its grains on the current
    /// thread. The server itself may share its runtime or not: frames reach
    /// the silo over a channel, read by the returned future, which stays on
    /// the thread of the silo. A codec that panics on a frame costs what it
    /// does in [`serve`](Self::serve).
    ///
    /// That future holds the silo until it ends or is dropped, and each frame
    /// it handed over holds it until it is answered.
    ///
    /// # Errors
    ///
    /// When the socket or the server fails.
    pub async fn serve_local<S>(
        self,
        silo: SiloHandle<S>,
        shutdown: impl Future<Output = ()> + Send,
    ) -> Result<(), ServeError>
    where
        S: Silo<Binding: SpawnLocal, Cluster: Cluster<Buffer = Bytes, Peer = Peer>>,
    {
        let (arrivals, mut arrived) = unbounded_channel();
        let gate = self.gate;
        let answers = self.answers();
        let client = Client::new(&silo);
        let hand_over = async {
            while let Some(arrival) = arrived.recv().await {
                let receiving = Box::pin(take_local(client.clone(), arrival, answers));
                let _executor_gone_is_cancelled = silo.binding().offer_local(receiving).await;
            }
        };
        let forwarder = Forwarder { arrivals, gate };
        let (served, ()) = tokio::join!(self.run(forwarder, None, shutdown, identity), hand_over);
        served
    }

    /// Serve frames from peers outside the cluster to `handler` until
    /// `shutdown` resolves: for the border of a cluster, whose peers are not
    /// silos of it. Nothing reaches the ingress of a silo this way.
    ///
    /// `handler` gets each frame with the certificates its client proved to
    /// hold and TLS verified against the `client_ca_root` of the settings,
    /// and says what became of it: taken, with the reply to a call if there
    /// is one, or [not](NotTaken). The reply travels in the answer to the
    /// peer's own request. So the server opens no connection to an address a
    /// peer names, peers behind a NAT are served too, and a graceful shutdown
    /// waits until the reply is written, as long as `config` allows. A peer
    /// that disconnects or stops waiting drops the future of `handler`.
    ///
    /// Of what a peer says about itself nothing is checked, and nothing is
    /// believed: `handler` gets the frame as it came, and neither its sender
    /// nor the incarnation it is addressed to. Only the certificates tell who
    /// the peer is, whatever [`Senders`] says, which is about silos of a
    /// cluster. Requests of clients without one, where the settings let them
    /// connect, are answered with `UNAUTHENTICATED`.
    ///
    /// No third party can replay a frame: TLS prevents it within a
    /// connection, and this server takes no TLS early data, as nothing in
    /// tonic enables it.
    ///
    /// `config` bounds what one connection may hold, and for how long clients
    /// may keep the server from ending. How many connections there are is not
    /// bounded here: limit that in front of the server. When the future is
    /// dropped, so are the connections.
    ///
    /// What `handler` owns, such as a handle of the silo, is let go once this
    /// returned; if the future is dropped, as soon as the tasks of its
    /// connections notice, which waits for no peer.
    ///
    /// A panic of `handler` does not end the process, as what it handles
    /// comes from a peer: it ends that request alone, whose peer is answered
    /// with `CANCELLED`, and other requests are served.
    ///
    /// # Errors
    ///
    /// [`ServeError::Insecure`] when the settings hold no TLS, before
    /// anything is served; otherwise when the socket or the server fails.
    #[cfg(feature = "tls")]
    pub async fn serve_outside<H, F>(
        mut self,
        handler: H,
        config: OutsideConfig,
        shutdown: impl Future<Output = ()> + Send,
    ) -> Result<(), ServeError>
    where
        H: Fn(Outside) -> F + Send + Sync + 'static,
        F: Future<Output = Result<Option<Frame<Bytes, Peer>>, NotTaken>> + Send,
    {
        let tls = self.tls.take().ok_or(ServeError::Insecure)?;
        self.tls = Some(match config.handshake_timeout {
            Some(timeout) => tls.timeout(timeout),
            None => tls,
        });
        let requests = config
            .requests_per_connection
            .limit()
            .map(|limit| u32::try_from(limit).unwrap_or(u32::MAX));
        let (began, begins) = oneshot::channel();
        let shutdown = async {
            shutdown.await;
            let _nobody_waits = began.send(());
        };
        let (cut, uncut) = oneshot::channel::<Infallible>();
        let uncut = uncut.shared();
        let serving = self.run(Border(handler), requests, shutdown, |accepted| {
            accepted.map(move |tcp| {
                let uncut = uncut.clone();
                Ok(Severable { tcp: tcp?, uncut })
            })
        });
        let cutting = async {
            if let (Ok(()), Some(grace)) = (begins.await, config.shutdown_grace) {
                tokio::time::sleep(grace).await;
                drop(cut);
            } else {
                let _uncut = cut;
                core::future::pending::<()>().await;
            }
        };
        match select(pin!(serving), pin!(cutting)).await {
            Either::Left((served, _)) => served,
            Either::Right(((), serving)) => serving.await,
        }
    }

    /// [`serve_outside`](Self::serve_outside), for a silo that keeps its
    /// grains on the current thread. The server itself may share its runtime
    /// or not: frames cross to the returned future over a channel, which runs
    /// `handler` for all of them side by side and stays on the thread of the
    /// silo. A peer that disconnects or stops waiting drops the future of
    /// `handler` here too. A panic of `handler` ends that request alone here
    /// too, whose peer is answered with `UNKNOWN`.
    ///
    /// `handler` and its futures are gone with the returned future, whether
    /// that ended or was dropped.
    ///
    /// # Errors
    ///
    /// As [`serve_outside`](Self::serve_outside).
    #[cfg(feature = "tls")]
    pub async fn serve_outside_local<H, F>(
        self,
        handler: H,
        config: OutsideConfig,
        shutdown: impl Future<Output = ()> + Send,
    ) -> Result<(), ServeError>
    where
        H: Fn(Outside) -> F,
        F: Future<Output = Result<Option<Frame<Bytes, Peer>>, NotTaken>>,
    {
        let (arrivals, mut arrived) = unbounded_channel::<Knocking>();
        let forward = move |outside| {
            let (answer, answered) = oneshot::channel();
            let knocked = arrivals.send(Knocking { outside, answer });
            async move {
                if knocked.is_err() {
                    return Err(NotTaken::Refused("closed"));
                }
                answered.await.unwrap_or(Err(NotTaken::Unknown))
            }
        };
        let handler = &handler;
        let answering = async {
            let mut open = FuturesUnordered::new();
            loop {
                tokio::select! {
                    Some(Knocking { outside, mut answer }) = arrived.recv() => {
                        let request = async move {
                            let told = tokio::select! {
                                told = handler(outside) => told,
                                () = answer.closed() => return,
                            };
                            let _peer_gone = answer.send(told);
                        };
                        // A panic ends this request alone, as one in the
                        // task of its own that `serve_outside` gives it does:
                        // dropping `answer` tells the peer so.
                        open.push(AssertUnwindSafe(request).catch_unwind());
                    }
                    Some(_panicked_or_not) = open.next() => {}
                    else => return core::future::pending().await,
                }
            }
        };
        let answering = fatal("the border's handler loop", answering);
        let serving = self.serve_outside(forward, config, shutdown);
        // The server is the one that ends: by then it wrote every answer it
        // owed, or cut its connections.
        match select(pin!(serving), pin!(answering)).await {
            Either::Left((served, _)) | Either::Right((served, _)) => served,
        }
    }

    const fn answers(&self) -> Answers {
        Answers {
            within: self.answer_within,
            max_message: self.max_message,
        }
    }

    async fn run<I, T>(
        self,
        link: impl Link,
        requests_per_connection: Option<u32>,
        shutdown: impl Future<Output = ()> + Send,
        accepted: impl FnOnce(TcpListenerStream) -> I,
    ) -> Result<(), ServeError>
    where
        I: Stream<Item = io::Result<T>> + Send,
        T: AsyncRead + AsyncWrite + Connected + Unpin + Send + 'static,
    {
        let listener = tokio::net::TcpListener::from_std(self.socket).map_err(ServeError::Io)?;
        let health = HealthServer::new(HealthService::from_health_reporter(self.reporter.clone()));
        let link = LinkServer::new(link)
            .max_decoding_message_size(self.max_message)
            .max_encoding_message_size(self.max_message);
        self.reporter.set_serving::<LinkServer<Forwarder>>().await;
        let mut server = Server::builder();
        server = server
            .http2_keepalive_interval(self.keepalive)
            .max_concurrent_streams(requests_per_connection);
        #[cfg(feature = "tls")]
        if let Some(tls) = self.tls {
            server = server.tls_config(tls).map_err(ServeError::Transport)?;
        }
        server
            .add_service(health)
            .add_service(link)
            .serve_with_incoming_shutdown(accepted(TcpListenerStream::new(listener)), shutdown)
            .await
            .map_err(ServeError::Transport)
    }
}

/// End the watches on what [`Listener::report_drains`] reports, which a server
/// that stops would wait for. What it reported last still reaches them.
pub(crate) async fn end_watches(mut reporter: HealthReporter) {
    for service in ["", <LinkServer<Forwarder> as NamedService>::NAME] {
        reporter.clear_service_status(service).await;
    }
}

/// What a silo's server checks of a frame before its ingress sees it.
#[derive(Debug, Clone, Copy)]
struct Gate {
    /// The incarnation of the silo frames must be addressed to.
    incarnation: u64,
    /// Whether a frame's sender must be one its client certificate is valid
    /// for.
    #[cfg(feature = "tls")]
    certified: bool,
}

/// How a silo's server answers a frame it took.
#[derive(Debug, Clone, Copy)]
struct Answers {
    /// How long the answer to a call waits for the reply, if it does.
    within: Option<Duration>,
    /// The largest answer the server can send.
    max_message: usize,
}

/// The sender and the frame of `request`, when `gate` lets it through.
fn open(request: Request<Delivery>, gate: Gate) -> Result<(Peer, Frame<Bytes, Peer>), Status> {
    #[cfg(feature = "tls")]
    let certificates = request.peer_certs();
    let Opened { from, to, frame } = wire::open(request);
    if to != gate.incarnation {
        return Err(Status::failed_precondition("the silo restarted"));
    }
    let from = from.ok_or_else(|| Status::invalid_argument("no sender"))?;
    #[cfg(feature = "tls")]
    if gate.certified {
        certified(certificates.as_deref().map(Vec::as_slice), &from)?;
    }
    Ok((from, frame?))
}

/// Whether the first of the client's `certificates` is valid for the host
/// of the endpoint of `from`.
#[cfg(feature = "tls")]
fn certified(
    certificates: Option<&[rustls_pki_types::CertificateDer<'static>]>,
    from: &Peer,
) -> Result<(), Status> {
    let leaf = certificates
        .and_then(<[_]>::first)
        .ok_or_else(|| Status::unauthenticated("no client certificate"))?;
    let refused = || Status::permission_denied("the client certificate does not name the sender");
    let endpoint = from
        .endpoint
        .parse::<tonic::codegen::http::Uri>()
        .map_err(|_unparsable| refused())?;
    let host = endpoint.host().ok_or_else(refused)?;
    let host = host
        .strip_prefix('[')
        .and_then(|bracketed| bracketed.strip_suffix(']'))
        .unwrap_or(host);
    let name = rustls_pki_types::ServerName::try_from(host).map_err(|_unnamable| refused())?;
    webpki::EndEntityCert::try_from(leaf)
        .and_then(|certificate| certificate.verify_is_valid_for_subject_name(&name))
        .map_err(|_unnamed| refused())
}

fn busy() -> Status {
    Status::resource_exhausted("the silo is busy")
}

/// The answer to a frame the silo declined.
fn declined(declined: Declined) -> Status {
    match declined {
        Declined::Busy => busy(),
        Declined::Full => wire::full(),
        Declined::Fenced(lapse_in) => wire::fenced(lapse_in),
        Declined::Unknown => Status::unknown("the silo cannot tell whether it took the frame"),
    }
}

/// A frame for a silo on another task, which says on `taken` what to answer
/// once its ingress took it, or why it did not.
struct Arrival {
    from: Peer,
    frame: Frame<Bytes, Peer>,
    taken: oneshot::Sender<Result<Accepted, Declined>>,
}

impl Answers {
    /// How long the answer to `frame` waits for a reply: only a call has one.
    /// At most half of the call's time to live, at whose end the caller's link
    /// gives up on the answer.
    fn wait(self, frame: &Frame<Bytes, Peer>) -> Option<Duration> {
        let within = self
            .within
            .filter(|_| matches!(frame.header.kind, Kind::Call(_)))?;
        Some(frame.header.ttl.map_or(within, |ttl| within.min(ttl / 2)))
    }

    /// The reply that comes `within` that time, and the answer that brings it.
    /// One that does not fit is dropped here, and so sent on its own.
    async fn replied<S>(
        self,
        answering: Answering<S>,
        within: Duration,
    ) -> Option<(Replying<S>, Accepted)>
    where
        S: Silo<Cluster: Cluster<Buffer = Bytes, Peer = Peer>>,
    {
        let replying = answering.reply(within).await?;
        let accepted = wire::accepted(replying.frame().clone(), self.max_message)?;
        Some((replying, accepted))
    }
}

/// Hand the frame that arrived to the ingress of the silo of `client`, which is
/// on this thread, and tell the server what to answer.
async fn take_local<S>(client: Client<S>, arrival: Arrival, answers: Answers)
where
    S: Silo<Binding: SpawnLocal, Cluster: Cluster<Buffer = Bytes, Peer = Peer>>,
{
    let Arrival { from, frame, taken } = arrival;
    let empty = Accepted { reply: None };
    let Some(within) = answers.wait(&frame) else {
        let received = client.receive_local(from, frame).await;
        let _peer_gone = taken.send(received.map(|()| empty));
        return;
    };
    let answering = match client.receive_answering_local(from, frame).await {
        Ok(answering) => answering,
        Err(declined) => {
            let _peer_gone = taken.send(Err(declined));
            return;
        }
    };
    match answers.replied(answering, within).await {
        // Dropped, and so sent on its own, when the server no longer waits.
        Some((replying, accepted)) => {
            if taken.send(Ok(accepted)).is_ok() {
                replying.sent();
            }
        }
        None => {
            let _peer_gone = taken.send(Ok(empty));
        }
    }
}

/// A frame from outside for a handler on another task, which says on `answer`
/// what became of it.
#[cfg(feature = "tls")]
struct Knocking {
    outside: Outside,
    answer: oneshot::Sender<Result<Option<Frame<Bytes, Peer>>, NotTaken>>,
}

/// The link service of a silo kept on one thread, handing frames to the
/// task that serves it.
struct Forwarder {
    arrivals: UnboundedSender<Arrival>,
    gate: Gate,
}

#[tonic::async_trait]
impl Link for Forwarder {
    async fn deliver(&self, request: Request<Delivery>) -> Result<Response<Accepted>, Status> {
        let (from, frame) = open(request, self.gate)?;
        let (taken, accepted) = oneshot::channel();
        self.arrivals
            .send(Arrival { from, frame, taken })
            .map_err(|_arrival| busy())?;
        let accepted = accepted
            .await
            .map_err(|_untold| Status::cancelled("the silo stopped taking the frame"))?
            .map_err(declined)?;
        Ok(Response::new(accepted))
    }
}

/// The link service, handing frames to the ingress of the silo of `client`,
/// until [`Listener::serve`] lets go of that.
struct Ingress<S: Silo> {
    client: Weak<Client<S>>,
    gate: Gate,
    answers: Answers,
}

#[tonic::async_trait]
impl<S> Link for Ingress<S>
where
    S: SharedSilo + Silo<Cluster: Cluster<Buffer = Bytes, Peer = Peer>>,
{
    async fn deliver(&self, request: Request<Delivery>) -> Result<Response<Accepted>, Status> {
        let (from, frame) = open(request, self.gate)?;
        let client = self.client.upgrade().ok_or_else(busy)?;
        let empty = Accepted { reply: None };
        let Some(within) = self.answers.wait(&frame) else {
            client.receive(from, frame).await.map_err(declined)?;
            return Ok(Response::new(empty));
        };
        // Should the peer stop waiting, tonic drops this future, and with it
        // what would have brought the reply, which is then sent on its own.
        let answering = client
            .receive_answering(from, frame)
            .await
            .map_err(declined)?;
        let replied = self.answers.replied(answering, within).await;
        let accepted = replied.map_or(empty, |(replying, accepted)| {
            replying.sent();
            accepted
        });
        Ok(Response::new(accepted))
    }
}

#[cfg(test)]
mod tests {
    use core::time::Duration;

    use bytes::Bytes;
    use rstest::rstest;
    use teatro::runtime::Fingerprint;
    use teatro::system::Frame;
    use teatro::system::Header;
    use teatro::system::Kind;
    use teatro_silo::Declined;
    use tonic::Request;
    use tonic::Status;

    use super::Answers;
    use super::Gate;
    use super::declined;
    use super::open;
    #[cfg(feature = "tls")]
    use crate::NotTaken;
    use crate::proto::Delivery;
    use crate::wire;
    use crate::wire::Peer;

    /// What a peer reads of a refusal: its code, and its metadata.
    fn read(status: &Status) -> String {
        let metadata = status.metadata().clone().into_headers();
        let mut metadata: Vec<String> = metadata
            .iter()
            .map(|(name, value)| format!(" {name}={}", String::from_utf8_lossy(value.as_bytes())))
            .collect();
        metadata.sort();
        format!("{:?}{}", status.code(), metadata.concat())
    }

    /// The sender of a frame tells from the code and metadata of a refusal
    /// whether its grain got it. Silos of another version would mistake a
    /// changed one, and lose a frame they should have sent again, or take
    /// one that may have arrived for one that did not.
    #[test]
    fn refusals_keep_their_code_and_metadata() {
        let restarted = Gate {
            incarnation: 1,
            #[cfg(feature = "tls")]
            certified: false,
        };
        let restarted = open(Request::new(Delivery::default()), restarted).unwrap_err();
        let refusals = [
            ("restarted", restarted),
            ("busy", declined(Declined::Busy)),
            ("full", declined(Declined::Full)),
            ("fenced", declined(Declined::Fenced(Duration::new(2, 7)))),
            ("unknown", declined(Declined::Unknown)),
        ];
        let refusals: Vec<String> = refusals
            .iter()
            .map(|(label, status)| format!("{label}: {}\n", read(status)))
            .collect();

        insta::assert_snapshot!(refusals.concat());
    }

    /// The caller's link gives up on an answer as the call's time to live ends,
    /// so the server waits for at most half of it.
    #[rstest]
    #[case::no_time_to_live(Kind::Call(4), None, Some(20))]
    #[case::a_long_one(Kind::Call(4), Some(1_000), Some(20))]
    #[case::a_short_one(Kind::Call(4), Some(10), Some(5))]
    #[case::none_left(Kind::Call(4), Some(0), Some(0))]
    #[case::no_call(Kind::Send, Some(1_000), None)]
    fn answers_wait_half_the_time_to_live_at_most(
        #[case] kind: Kind,
        #[case] ttl: Option<u64>,
        #[case] waits: Option<u64>,
    ) {
        let answers = Answers {
            within: Some(Duration::from_millis(20)),
            max_message: 1,
        };
        let mut frame = frame(kind);
        frame.header.ttl = ttl.map(Duration::from_millis);
        assert_eq!(answers.wait(&frame), waits.map(Duration::from_millis));
    }

    fn frame(kind: Kind) -> Frame<Bytes, Peer> {
        Frame {
            header: Header {
                interface: Fingerprint::from(1),
                version: 2,
                message: Fingerprint::from(3),
                kind,
                ttl: None,
                waits: None,
                leave: None,
                hops: 0,
                trace: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0be902b7-01"
                    .parse()
                    .ok(),
            },
            key: Bytes::from_static(b"key"),
            payload: Bytes::from_static(b"payload"),
            continuation: None,
            peer: None,
            id: None,
        }
    }

    /// The gate lets a frame through as its sender wrote it, the trace context
    /// in the metadata of its request included.
    #[test]
    fn frames_pass_the_gate_whole() {
        let gate = Gate {
            incarnation: 5,
            #[cfg(feature = "tls")]
            certified: false,
        };
        let from = Peer {
            endpoint: "http://peer.test:1".to_owned(),
            incarnation: 1,
        };
        let sent = frame(Kind::Call(4));
        assert!(sent.header.trace.is_some());
        let request = wire::request(sent.clone(), from.clone(), gate.incarnation);
        assert_eq!(open(request, gate).unwrap(), (from, sent));
    }

    /// What a border answers a silo outside its cluster, which tells from the
    /// code and metadata what became of its frame. A silo of another version
    /// takes a changed one for another fate: a refusal or a drain it no
    /// longer reads leaves its caller not knowing whether the call ran, with
    /// nothing sent to another border, and a frame that may have arrived,
    /// read as one of those, is reported as never run or sent twice.
    #[cfg(feature = "tls")]
    #[test]
    fn border_refusals_keep_their_code_and_metadata() {
        let refusals = [
            ("refused", NotTaken::Refused("not yours")),
            ("draining", NotTaken::Draining),
            ("unknown", NotTaken::Unknown),
        ]
        .map(|(label, why)| format!("{label}: {}\n", read(&Status::from(why))));

        insta::assert_snapshot!(refusals.concat());
    }
}
