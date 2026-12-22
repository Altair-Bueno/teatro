//! The gRPC border binding: silos outside the domain reach it with the link
//! they use among themselves, over mutual TLS.
//!
//! See [`serve`] for what it takes and what it answers.

use alloc::vec::Vec;
use core::future::Future;

use bytes::Bytes;
use sha2::Digest as _;
use sha2::Sha256;
use teatro::GrainId;
use teatro::system::Continuation;
use teatro::system::Frame;
use teatro::system::Header;
use teatro::system::Kind;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_tonic::Listener;
use teatro_tonic::NotTaken;
use teatro_tonic::Outside;
use teatro_tonic::OutsideConfig;
use teatro_tonic::Peer;
use teatro_tonic::ServeError;

use crate::config::RouterConfig;
use crate::exports::Answer;
use crate::exports::ChannelsOf;
use crate::exports::Reach;
use crate::exports::Refusal;
use crate::identity::Credentials;
use crate::identity::Scheme;
use crate::session::Inbound;
use crate::session::OutsideFrame;
use crate::session::SessionKey;
use crate::session::SessionsApi;
use crate::session::shard_of;

/// The first byte of the key of a certificate's session. With it the key is
/// longer than one of the HTTP front-end, which is a digest alone, so that no
/// token names the session of a certificate.
const CERTIFICATE: u8 = 1;

/// The session of the peer whose own certificate is `leaf`, in DER: its
/// SHA-256 digest, in a space no token of the HTTP front-end reaches.
#[must_use]
pub fn session_of(leaf: &[u8]) -> SessionKey {
    let mut key = Vec::from([CERTIFICATE]);
    key.extend(Sha256::digest(leaf));
    SessionKey(key)
}

/// Serve silos outside the domain over gRPC, at the border silo `silo`, until
/// `shutdown` resolves: a border binding that hands each frame to the session
/// of the client certificate it came with.
///
/// Outside, a silo needs nothing but a
/// [`TonicLink`](teatro_tonic::TonicLink) with a certificate, and a directory
/// that names this border for the grains it may reach. It calls and sends as
/// to any silo. The reply to a call comes in the answer to its own request, so
/// the border opens no connection to a peer, whatever address the peer names.
/// A silo outside has to call the border itself: a call another silo sent on
/// for it may run, but its reply finds no way back, and its caller hears that
/// there is none when the answer comes.
///
/// # Who a peer is
///
/// `listener` verifies the client's certificate against the `client_ca_root`
/// of its settings, and turns away clients without one. The session gets it as
/// [`Credentials`] that the transport verified, for a plug such as
/// `CertificateAuthenticator`. They are also
/// [protected against replays](Credentials::replay_protected): TLS keeps third
/// parties from replaying a frame within a connection, and the server takes no
/// early data (0-RTT), as [`Listener::serve_outside`] says.
///
/// The session is keyed by the digest of the client's own certificate
/// ([`session_of`]). All connections with one certificate share it, and it does
/// not close with any of them: it ends once it was idle for
/// [`RouterConfig::session_idle`], or when the certificate expires. A peer that
/// renews its certificate gets another session as it connects with the new one,
/// and calls it made under the old one are still answered.
///
/// When a certificate expires is for the authentication plug to say, and so
/// for the clock that one reads. `CertificateAuthenticator` reads the
/// [`Clock`](teatro::Clock) of the silo, which must tell the time since the
/// Unix epoch. The session then counts the time that was left on the clock of
/// the silo's binding.
///
/// # What a peer can make the border hold
///
/// - Sessions, frames that wait for a plug, and messages admitted but not
///   answered: [`RouterConfig`] bounds each, per shard or per session.
/// - Requests open at once on a connection, handshakes that never end:
///   [`OutsideConfig`].
/// - The size of a frame:
///   [`TonicConfig::max_message`](teatro_tonic::TonicConfig::max_message).
/// - Connections are not bounded here. Limit them, for each source too, in
///   front of the border.
///
/// The time a peer gives its message ends its wait only: inside the domain a
/// message has its own time to live, counted from the border. A peer that
/// disconnects or stops waiting gets no answer. What the session
/// admitted still runs, and gives its place back when it ends.
///
/// # What the peer's silo hears
///
/// | The router's answer | At the peer's silo |
/// |---|---|
/// | a reply, or that there is none | the same |
/// | a one-way message was taken | nothing more |
/// | [`Refusal::Draining`] | it looks the grain up again and sends the message there, until its time runs out: another border may take it |
/// | any other [`Refusal`], or a call [undelivered](Answer::Undelivered) | the call [was refused](teatro::CallError::Refused), or the one-way message is reported [refused](teatro::system::Loss::Refused): it never ran, and is not sent again |
/// | a one-way message undelivered | it is reported [lost](teatro::system::Loss::Lost), since it may still arrive |
///
/// The caller cannot tell one refusal from another. Its silo's link logs which
/// it was, in one word.
///
/// # Stopping
///
/// [Drain](teatro_silo::Running::drain) the border silo while this still
/// serves, then resolve `shutdown`: the server ends once it wrote the answers
/// it owes. See [`pin_sessions`](crate::pin_sessions).
///
/// # Errors
///
/// [`ServeError::Insecure`] when the settings of `listener` hold no TLS: it
/// then serves nobody. Otherwise when the socket or the server fails.
pub async fn serve<S>(
    listener: Listener,
    silo: &'static S,
    router: RouterConfig,
    config: OutsideConfig,
    shutdown: impl Future<Output = ()> + Send,
) -> Result<(), ServeError>
where
    S: Reach<SessionsApi<ChannelsOf<S>>, Inbound<ChannelsOf<S>>>,
    <ChannelsOf<S> as Channels>::Sender<Answer>: Send + Sync,
    <ChannelsOf<S> as Channels>::Receiver<Answer>: Send,
{
    let handler = move |outside| handle(silo, router, outside);
    listener.serve_outside(handler, config, shutdown).await
}

/// Hand a frame to its session, wait for what becomes of it, and say so.
async fn handle<S>(
    silo: &'static S,
    router: RouterConfig,
    Outside {
        frame,
        certificates,
    }: Outside,
) -> Result<Option<Frame<Bytes, Peer>>, NotTaken>
where
    S: Reach<SessionsApi<ChannelsOf<S>>, Inbound<ChannelsOf<S>>>,
    <ChannelsOf<S> as Channels>::Sender<Answer>: Send + Sync,
    <ChannelsOf<S> as Channels>::Receiver<Answer>: Send,
{
    let header = frame.header;
    let session = session_of(certificates.leaf());
    let to = GrainId::new(shard_of(&session, router.session_shards));
    let (answer, mut answered) = ChannelsOf::<S>::channel(Capacity::ONE);
    let inbound = Inbound {
        session,
        credentials: Some(Credentials {
            scheme: Scheme::Certificate,
            presented: certificates.chain().flatten().copied().collect(),
            transport_verified: true,
            replay_protected: true,
        }),
        frame: outside(frame),
        answer,
    };
    if silo.tell(to, inbound).await.is_err() {
        return Err(NotTaken::Refused(BUSY));
    }
    verdict(header, ChannelsOf::<S>::recv(&mut answered).await)
}

/// `frame` as the sessions take it. The peer it names is left out: nobody
/// follows it.
fn outside(frame: Frame<Bytes, Peer>) -> OutsideFrame {
    Frame {
        header: frame.header,
        key: frame.key.into(),
        payload: frame.payload.into(),
        continuation: frame.continuation.map(|continuation| Continuation {
            interface: continuation.interface,
            version: continuation.version,
            key: continuation.key.into(),
            message: continuation.message,
            context: continuation.context.into(),
        }),
        peer: None,
    }
}

/// The word for a refusal for want of room.
const BUSY: &str = "busy";

/// What the peer's silo hears of a frame with `header` that the router
/// answered with `answer`: none when the task that proxied it ended without.
fn verdict(header: Header, answer: Option<Answer>) -> Result<Option<Frame<Bytes, Peer>>, NotTaken> {
    let call = if let Kind::Call(id) = header.kind {
        Some((id, Frame::no_reply(header, id, Bytes::new())))
    } else {
        None
    };
    match (answer, call) {
        (Some(Answer::Replied(payload)), Some((id, none))) => Ok(Some(Frame {
            header: Header {
                kind: Kind::Reply(id),
                ..none.header
            },
            payload: payload.into(),
            ..none
        })),
        (Some(Answer::NoReply) | None, Some((_, none))) => Ok(Some(none)),
        (Some(Answer::Taken), _) => Ok(None),
        (Some(Answer::Undelivered), Some(_)) => Err(NotTaken::Refused("undelivered")),
        (Some(Answer::Undelivered | Answer::NoReply | Answer::Replied(_)) | None, None) => {
            Err(NotTaken::Unknown)
        }
        (Some(Answer::Refused(refusal)), _) => Err(match refusal {
            Refusal::Draining => NotTaken::Draining,
            Refusal::Busy => NotTaken::Refused(BUSY),
            Refusal::Unauthenticated => NotTaken::Refused("unauthenticated"),
            Refusal::Denied => NotTaken::Refused("denied"),
            Refusal::Closed => NotTaken::Refused("closed"),
            Refusal::NotAccepted => NotTaken::Refused("not accepted"),
            Refusal::Malformed => NotTaken::Refused("malformed"),
        }),
    }
}
