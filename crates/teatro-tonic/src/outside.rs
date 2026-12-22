use alloc::sync::Arc;
use core::convert::Infallible;
use core::future::Future;
use core::pin::Pin;
use core::task::Context;
use core::task::Poll;
use core::time::Duration;
use std::io;

use bytes::Bytes;
use futures_util::FutureExt as _;
use futures_util::future::Shared;
use rustls_pki_types::CertificateDer;
use teatro::system::Frame;
use teatro_silo::Capacity;
use tokio::io::AsyncRead;
use tokio::io::AsyncWrite;
use tokio::io::ReadBuf;
use tokio::net::TcpStream;
use tokio::sync::oneshot;
use tonic::Request;
use tonic::Response;
use tonic::Status;
use tonic::transport::server::Connected;

use crate::proto::Accepted;
use crate::proto::Delivery;
use crate::proto::link_server::Link;
use crate::wire;
use crate::wire::Peer;

/// Settings of [`Listener::serve_outside`](crate::Listener::serve_outside):
/// what one connection of a peer outside the cluster may hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq, bon::Builder)]
pub struct OutsideConfig {
    /// How many requests a connection may have open at once, and so, times
    /// [`TonicConfig::max_message`](crate::TonicConfig::max_message), how
    /// much a peer can make the server hold for it. The server tells the
    /// client as it connects, whose further requests wait. A client that has
    /// not heard yet may open more: those are refused, and the silo that sent
    /// them reports them lost. Clients on tonic open at most 100 before they
    /// hear, so a limit above that refuses none of theirs.
    #[builder(default = Capacity::from_const(128))]
    pub requests_per_connection: Capacity,
    /// How long the TLS handshake of a connection may take, in place of what
    /// the `ServerTlsConfig` of the settings says; `None` leaves it to that.
    #[builder(required, default = Some(Duration::from_secs(5)))]
    pub handshake_timeout: Option<Duration>,
    /// How long the server waits, once told to shut down, for clients to read
    /// the answers it owes them and to end their streams, before it cuts their
    /// connections; `None` waits for as long as they like. What was asked but
    /// not answered by then is not: drain the silo first, and only the writing
    /// is left.
    #[builder(required, default = Some(Duration::from_secs(10)))]
    pub shutdown_grace: Option<Duration>,
}

impl Default for OutsideConfig {
    fn default() -> Self {
        Self::builder().build()
    }
}

/// A connection that ends, for both sides, once the sender of `uncut` is gone.
/// The server reads from every connection all the time, and so hears of it.
pub(crate) struct Severable {
    pub(crate) tcp: TcpStream,
    pub(crate) uncut: Shared<oneshot::Receiver<Infallible>>,
}

impl Connected for Severable {
    type ConnectInfo = <TcpStream as Connected>::ConnectInfo;

    fn connect_info(&self) -> Self::ConnectInfo {
        self.tcp.connect_info()
    }
}

impl AsyncRead for Severable {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.uncut.poll_unpin(cx).is_ready() {
            return Poll::Ready(Err(io::ErrorKind::ConnectionAborted.into()));
        }
        Pin::new(&mut self.tcp).poll_read(cx, buf)
    }
}

impl AsyncWrite for Severable {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.tcp).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.tcp).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.tcp).poll_shutdown(cx)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.tcp).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.tcp.is_write_vectored()
    }
}

/// The certificates a client presented, which TLS verified: at least its own.
#[derive(Debug, Clone)]
pub struct ClientCertificates(
    #[expect(
        clippy::rc_buffer,
        reason = "tonic shares it among the requests of a connection"
    )]
    Arc<Vec<CertificateDer<'static>>>,
);

impl ClientCertificates {
    /// Each certificate in DER, the client's own first and then the
    /// intermediate ones, as it sent them.
    pub fn chain(&self) -> impl Iterator<Item = &[u8]> {
        self.0.iter().map(AsRef::as_ref)
    }

    /// The client's own certificate, in DER.
    #[must_use]
    pub fn leaf(&self) -> &[u8] {
        self.chain().next().unwrap_or_default()
    }
}

/// A frame from a peer outside the cluster.
#[derive(Debug, Clone)]
pub struct Outside {
    /// The frame, as the peer wrote it. Nothing in it can be believed.
    pub frame: Frame<Bytes, Peer>,
    /// The certificates that tell who the peer is.
    pub certificates: ClientCertificates,
}

/// Why a frame from outside the cluster was not taken: what the peer's silo
/// hears of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum NotTaken {
    /// It certainly never reached its grain, and its silo does not send it
    /// again: a call [was refused](teatro::CallError::Refused), and so was a
    /// one-way message. The peer is told the reason, which its link logs.
    Refused(&'static str),
    /// The border drains. It certainly never reached its grain, and its silo
    /// asks its directory again where the grain is, and sends it there, until
    /// its time runs out: another border may take it.
    Draining,
    /// Nobody knows whether it reached its grain.
    Unknown,
}

impl From<NotTaken> for Status {
    fn from(why: NotTaken) -> Self {
        match why {
            NotTaken::Refused(reason) => Self::resource_exhausted(reason),
            NotTaken::Draining => wire::fenced(Duration::ZERO),
            NotTaken::Unknown => Self::unknown("the frame may have arrived"),
        }
    }
}

/// The link service of a border, handing frames to its handler.
pub(crate) struct Border<H>(pub(crate) H);

#[tonic::async_trait]
impl<H, F> Link for Border<H>
where
    H: Fn(Outside) -> F + Send + Sync + 'static,
    F: Future<Output = Result<Option<Frame<Bytes, Peer>>, NotTaken>> + Send,
{
    async fn deliver(&self, request: Request<Delivery>) -> Result<Response<Accepted>, Status> {
        let certificates = request
            .peer_certs()
            .filter(|chain| !chain.is_empty())
            .map(ClientCertificates)
            .ok_or_else(|| Status::unauthenticated("no client certificate"))?;
        let Delivery { frame, .. } = request.into_inner();
        let frame = frame.ok_or_else(|| Status::invalid_argument("no frame"))?;
        let frame = wire::unframe(frame)?;
        let reply = self.0(Outside {
            frame,
            certificates,
        })
        .await?;
        Ok(Response::new(Accepted {
            reply: reply.map(wire::frame),
        }))
    }
}
