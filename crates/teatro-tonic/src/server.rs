use core::fmt;
use core::future::Future;
use core::net::SocketAddr;
use core::time::Duration;
use std::io;

use bytes::Bytes;
use teatro::system::IngressApi;
use teatro_silo::Binding;
use teatro_silo::Boot;
use teatro_silo::Client;
use teatro_silo::Cluster;
use teatro_silo::Envelope;
use teatro_silo::Mailbox;
use teatro_silo::SendChannels;
use teatro_silo::Silo;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::Request;
use tonic::Response;
use tonic::Status;
use tonic::transport::Server;
use tonic_health::ServingStatus;
use tonic_health::pb::health_server::HealthServer;
use tonic_health::server::HealthReporter;
use tonic_health::server::HealthService;

use crate::config::TonicSettings;
use crate::proto::Accepted;
use crate::proto::Delivery;
use crate::proto::link_server::Link;
use crate::proto::link_server::LinkServer;
use crate::wire::Peer;
use crate::wire::{self};

/// Why a silo's server stopped.
#[derive(Debug)]
pub enum ServeError {
    /// The listening socket failed.
    Io(io::Error),
    /// The gRPC server failed.
    Transport(tonic::transport::Error),
}

impl fmt::Display for ServeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => write!(f, "listening failed: {error}"),
            Self::Transport(error) => write!(f, "serving failed: {error}"),
        }
    }
}

impl core::error::Error for ServeError {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            Self::Transport(error) => Some(error),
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
    keepalive: Duration,
    #[cfg(feature = "tls")]
    tls: Option<tonic::transport::ServerTlsConfig>,
}

impl fmt::Debug for Listener {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Listener")
            .field("socket", &self.socket)
            .field("me", &self.me)
            .field("max_message", &self.max_message)
            .field("keepalive", &self.keepalive)
            .finish_non_exhaustive()
    }
}

impl Listener {
    /// Listen where `settings` say, as a new incarnation drawn from
    /// `entropy`.
    ///
    /// # Errors
    ///
    /// When the address cannot be bound.
    pub fn bind(settings: &impl TonicSettings, entropy: fn() -> u64) -> io::Result<Self> {
        let listener = std::net::TcpListener::bind(settings.bind())?;
        listener.set_nonblocking(true)?;
        let address = listener.local_addr()?;
        #[cfg(feature = "tls")]
        let scheme = if settings.tls().is_some() {
            "https"
        } else {
            "http"
        };
        #[cfg(not(feature = "tls"))]
        let scheme = "http";
        let endpoint = settings
            .advertise()
            .map_or_else(|| format!("{scheme}://{address}"), ToOwned::to_owned);
        let reporter = HealthReporter::new();
        Ok(Self {
            socket: listener,
            me: Peer {
                endpoint,
                incarnation: entropy(),
            },
            reporter,
            max_message: settings.max_message(),
            keepalive: settings.keepalive(),
            #[cfg(feature = "tls")]
            tls: settings.tls().map(|tls| tls.server.clone()),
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
    pub fn report_drains<S>(&self, boot: &mut Boot<S>)
    where
        S: Silo<Cluster: Cluster<Buffer = Bytes, Peer = Peer>> + Sync,
        <S::Binding as Binding>::Channels: SendChannels,
        <S::Binding as Binding>::Sleep: Send,
        Envelope<IngressApi<Bytes, Peer>, S>: Send,
        Mailbox<IngressApi<Bytes, Peer>, S>: Send,
    {
        let reporter = self.reporter.clone();
        boot.on_drain(move |_silo: &'static S| {
            let reporter = reporter.clone();
            async move {
                reporter
                    .set_service_status("", ServingStatus::NotServing)
                    .await;
                reporter.set_not_serving::<LinkServer<Ingress<S>>>().await;
            }
        });
    }

    /// Serve frames from peers to `silo` until `shutdown` resolves.
    ///
    /// Frames for an earlier incarnation of this silo are answered with
    /// `FAILED_PRECONDITION`, and frames the silo cannot take in time with
    /// `RESOURCE_EXHAUSTED`.
    ///
    /// # Errors
    ///
    /// When the socket or the server fails.
    pub async fn serve<S>(
        self,
        silo: &'static S,
        shutdown: impl Future<Output = ()> + Send,
    ) -> Result<(), ServeError>
    where
        S: Silo<Cluster: Cluster<Buffer = Bytes, Peer = Peer>> + Sync,
        <S::Binding as Binding>::Channels: SendChannels,
        <S::Binding as Binding>::Sleep: Send,
        Envelope<IngressApi<Bytes, Peer>, S>: Send,
        Mailbox<IngressApi<Bytes, Peer>, S>: Send,
    {
        let listener = tokio::net::TcpListener::from_std(self.socket).map_err(ServeError::Io)?;
        let health = HealthServer::new(HealthService::from_health_reporter(self.reporter.clone()));
        let link = LinkServer::new(Ingress {
            silo,
            incarnation: self.me.incarnation,
        })
        .max_decoding_message_size(self.max_message)
        .max_encoding_message_size(self.max_message);
        self.reporter.set_serving::<LinkServer<Ingress<S>>>().await;
        let mut server = Server::builder();
        if !self.keepalive.is_zero() {
            server = server.http2_keepalive_interval(Some(self.keepalive));
        }
        #[cfg(feature = "tls")]
        if let Some(tls) = self.tls {
            server = server.tls_config(tls).map_err(ServeError::Transport)?;
        }
        server
            .add_service(health)
            .add_service(link)
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener), shutdown)
            .await
            .map_err(ServeError::Transport)
    }
}

/// The link service, handing frames to the ingress of `silo`.
struct Ingress<S: 'static> {
    silo: &'static S,
    incarnation: u64,
}

#[tonic::async_trait]
impl<S> Link for Ingress<S>
where
    S: Silo<Cluster: Cluster<Buffer = Bytes, Peer = Peer>> + Sync,
    <S::Binding as Binding>::Channels: SendChannels,
    <S::Binding as Binding>::Sleep: Send,
    Envelope<IngressApi<Bytes, Peer>, S>: Send,
    Mailbox<IngressApi<Bytes, Peer>, S>: Send,
{
    async fn deliver(&self, request: Request<Delivery>) -> Result<Response<Accepted>, Status> {
        let Delivery { frame, from, to } = request.into_inner();
        if to != self.incarnation {
            return Err(Status::failed_precondition("the silo restarted"));
        }
        let from = from.ok_or_else(|| Status::invalid_argument("no sender"))?;
        let frame = frame.ok_or_else(|| Status::invalid_argument("no frame"))?;
        let frame = wire::unframe(frame)?;
        Client::new(self.silo)
            .receive(Peer::from(from), frame)
            .await
            .map_err(|_frame| Status::resource_exhausted("the silo is busy"))?;
        Ok(Response::new(Accepted {}))
    }
}
