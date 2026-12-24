//! The HTTP front-end of [`teatro-router`](teatro_router): a border binding
//! on `axum` that terminates bearer tokens.
//!
//! See [`front`] for the requests it takes and what it answers.
#![no_std]

extern crate alloc;

use alloc::string::String;
use alloc::sync::Arc;
use alloc::vec::Vec;

use axum::Router;
use axum::body::Bytes;
use axum::extract::DefaultBodyLimit;
use axum::extract::Path;
use axum::extract::State;
use axum::http::HeaderMap;
use axum::http::HeaderValue;
use axum::http::StatusCode;
use axum::http::header;
use axum::response::IntoResponse as _;
use axum::response::Response;
use axum::routing::post;
use sha2::Digest as _;
use sha2::Sha256;
use teatro::GrainId;
use teatro::system::Frame;
use teatro::system::Header;
use teatro::system::Kind;
use teatro_router::authenticate::Credentials;
use teatro_router::border::Exports;
use teatro_router::border::RouterConfig;
use teatro_router::border::SessionsApi;
use teatro_router::front::Answer;
use teatro_router::front::ChannelsOf;
use teatro_router::front::Inbound;
use teatro_router::front::Reach;
use teatro_router::front::Refresh;
use teatro_router::front::Refusal;
use teatro_router::front::SessionKey;
use teatro_router::front::shard_of;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Silo;

/// The header naming the token a request's token replaces.
pub const REFRESHES: &str = "teatro-refreshes";

/// The header marking a request that a proxy took from TLS early data.
const EARLY_DATA: &str = "early-data";

/// Settings of the HTTP front-end.
#[derive(Debug, Clone, Copy, PartialEq, Eq, bon::Builder)]
pub struct HttpConfig {
    /// The largest request body, in bytes. A larger one is refused with
    /// `413 Payload Too Large`.
    #[builder(default = teatro::system::DEFAULT_FRAME_LIMIT)]
    pub max_body: usize,
}

impl Default for HttpConfig {
    fn default() -> Self {
        Self::builder().build()
    }
}

/// A silo that can serve the HTTP front-end of the border `B`: it reaches the
/// session shards of that one from any thread, and its channels carry answers
/// between threads.
pub trait Front<B: 'static>:
    Reach<SessionsApi<ChannelsOf<Self>, B>, Inbound<ChannelsOf<Self>>>
    + Reach<SessionsApi<ChannelsOf<Self>, B>, Refresh<ChannelsOf<Self>>>
{
}

impl<S, B: 'static> Front<B> for S where
    S: Reach<SessionsApi<ChannelsOf<S>, B>, Inbound<ChannelsOf<S>>>
        + Reach<SessionsApi<ChannelsOf<S>, B>, Refresh<ChannelsOf<S>>>
{
}

struct Shared<S: Silo> {
    silo: &'static S,
    router: RouterConfig,
    exports: Arc<Exports<S>>,
}

/// The session of `token`: its SHA-256 digest, so that two tokens never
/// share a session, and the shards hold no token.
#[must_use]
pub fn session_of(token: &[u8]) -> SessionKey {
    SessionKey(Sha256::digest(token).to_vec())
}

/// The HTTP front-end of the border `B` of the silo `silo`: a border binding
/// that terminates bearer tokens and hands each request to its session as a
/// frame. Serve it with any `axum` server, behind TLS.
///
/// TLS is what keeps a third party from replaying requests, so plain HTTP
/// does not qualify, and neither does TLS early data (0-RTT). Whatever
/// terminates TLS has to refuse early data, or mark each request it takes
/// from it with `Early-Data: 1`
/// ([RFC 8470](https://www.rfc-editor.org/rfc/rfc8470)). Such a request
/// reaches no session, and its client sends it again once the handshake is
/// complete.
///
/// To stop a border, [drain](teatro_silo::Running::drain) its silo while the
/// HTTP server still runs, then shut the server down gracefully. The drain
/// ends once the requests that the sessions took before they heard of it
/// have their answers. The server still has to write those, and the `503` of
/// requests refused since, which may come just after the drain ended. See
/// [`pin_sessions`](teatro_router::border::pin_sessions).
///
/// Two endpoints, both `POST`, with the body the message's payload in the
/// codec of `exports`:
///
/// - `/call/{interface}/{message}/{key}` calls the message and answers `200 OK`
///   with its encoded reply;
/// - `/send/{interface}/{message}/{key}` sends it one way and answers `202
///   Accepted` once the silo took it.
///
/// `interface` and `message` are the wire names of the exported message,
/// such as `hvac.device` and `hvac.device.switch`, and `key` is the grain's
/// encoded key in hexadecimal.
///
/// Every request carries its token as `Authorization: Bearer <token>`. Its
/// session is keyed by the digest of the token ([`session_of`]), so tokens
/// with different grants never share a session. A request whose token
/// replaces an earlier one names that one in the `teatro-refreshes`
/// header: the earlier token's session then takes the new token's subject
/// before the request runs, so narrower grants hold at once for both
/// tokens; a refresh as another identity is refused.
///
/// The header is a service to honest clients, not a way to enforce
/// narrower grants: a client that leaves it out keeps what the earlier
/// token grants. To take that away before the token expires, have the
/// authentication plug refuse the token, as the `TokenAuthenticator` of
/// `teatro-router-token` tells, and call
/// [`reauthenticate`](teatro_router::border::reauthenticate).
///
/// A replaced token is served, with the narrower grants, only until its
/// session has to authenticate again, at the latest after
/// [`RouterConfig::reauthenticate_every`]. From then on it answers `401`, so a
/// client goes on with the new token.
///
/// What else it answers:
///
/// | Status | When |
/// |---|---|
/// | `400 Bad Request` | the key is not hexadecimal, or the key or payload does not decode |
/// | `401 Unauthorized` | no bearer token, a token refused, or a session that closed, as when its token expired or was replaced |
/// | `401 Unauthorized` with `error="insufficient_user_authentication"` in `WWW-Authenticate` | the token may do this only after a person confirms ([RFC 9470](https://www.rfc-editor.org/rfc/rfc9470)); the same token is challenged again while its session keeps that answer |
/// | `403 Forbidden` | the message is not exported, or the token does not grant it for this key |
/// | `425 Too Early` | the request came in TLS early data, as its `Early-Data` header says |
/// | `502 Bad Gateway` | the message may have run: the turn of a call failed, the response timeout passed, or nobody knows whether the message, a one-way one included, reached the grain |
/// | `503 Service Unavailable` | the border silo drains, a capacity of the router was reached, no grain could be reached, or the grain had no room, on any silo of the domain: the message never ran, so sending it again is safe |
pub fn front<B: 'static, S: Front<B>>(
    silo: &'static S,
    router: RouterConfig,
    exports: Arc<Exports<S>>,
    config: HttpConfig,
) -> Router
where
    <ChannelsOf<S> as Channels>::Sender<Answer>: Send + Sync,
    <ChannelsOf<S> as Channels>::Receiver<Answer>: Send,
{
    let shared = Arc::new(Shared {
        silo,
        router,
        exports,
    });
    Router::new()
        .route("/call/{interface}/{message}/{key}", post(call::<B, S>))
        .route("/send/{interface}/{message}/{key}", post(send::<B, S>))
        .layer(DefaultBodyLimit::max(config.max_body))
        .with_state(shared)
}

type Named = Path<(String, String, String)>;

async fn call<B: 'static, S: Front<B>>(
    state: State<Arc<Shared<S>>>,
    path: Named,
    headers: HeaderMap,
    body: Bytes,
) -> Response
where
    <ChannelsOf<S> as Channels>::Sender<Answer>: Send + Sync,
    <ChannelsOf<S> as Channels>::Receiver<Answer>: Send,
{
    handle::<B, S>(state, path, &headers, body, Kind::Call(0)).await
}

async fn send<B: 'static, S: Front<B>>(
    state: State<Arc<Shared<S>>>,
    path: Named,
    headers: HeaderMap,
    body: Bytes,
) -> Response
where
    <ChannelsOf<S> as Channels>::Sender<Answer>: Send + Sync,
    <ChannelsOf<S> as Channels>::Receiver<Answer>: Send,
{
    handle::<B, S>(state, path, &headers, body, Kind::Send).await
}

fn unauthorized() -> Response {
    (
        StatusCode::UNAUTHORIZED,
        [(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"))],
    )
        .into_response()
}

/// The answer of RFC 9470 to a token whose user has to sign in anew.
fn challenged() -> Response {
    let step_up = r#"Bearer error="insufficient_user_authentication""#;
    (
        StatusCode::UNAUTHORIZED,
        [(header::WWW_AUTHENTICATE, HeaderValue::from_static(step_up))],
    )
        .into_response()
}

fn status(answer: Option<Answer>) -> Response {
    match answer {
        Some(Answer::Replied(reply)) => (StatusCode::OK, reply).into_response(),
        Some(Answer::Taken) => StatusCode::ACCEPTED.into_response(),
        Some(Answer::NoReply) => StatusCode::BAD_GATEWAY.into_response(),
        Some(Answer::Refused(Refusal::Unauthenticated | Refusal::Closed)) => unauthorized(),
        Some(Answer::Refused(Refusal::Challenged)) => challenged(),
        Some(Answer::Refused(Refusal::Denied | Refusal::NotAccepted)) => {
            StatusCode::FORBIDDEN.into_response()
        }
        Some(Answer::Refused(Refusal::Malformed)) => StatusCode::BAD_REQUEST.into_response(),
        Some(Answer::Undelivered | Answer::Refused(Refusal::Busy | Refusal::Draining)) | None => {
            StatusCode::SERVICE_UNAVAILABLE.into_response()
        }
    }
}

/// The bearer token of `headers`.
fn bearer(headers: &HeaderMap) -> Option<&[u8]> {
    let value = headers.get(header::AUTHORIZATION)?.as_bytes();
    let token = value.strip_prefix(b"Bearer ")?;
    (!token.is_empty()).then_some(token)
}

async fn handle<B: 'static, S: Front<B>>(
    State(shared): State<Arc<Shared<S>>>,
    Path((interface, message, key)): Named,
    headers: &HeaderMap,
    body: Bytes,
    kind: Kind,
) -> Response
where
    <ChannelsOf<S> as Channels>::Sender<Answer>: Send + Sync,
    <ChannelsOf<S> as Channels>::Receiver<Answer>: Send,
{
    // Whatever its value: RFC 8470 has a server take an invalid one for `1`.
    if headers.contains_key(EARLY_DATA) {
        return StatusCode::TOO_EARLY.into_response();
    }
    let Some(token) = bearer(headers) else {
        return unauthorized();
    };
    let shards = shared.router.session_shards;
    let (silo, token) = (shared.silo, token.to_vec());
    if let Some(previous) = headers.get(REFRESHES) {
        let session = session_of(previous.as_bytes());
        let (answer, mut answered) = ChannelsOf::<S>::channel(Capacity::ONE);
        let to = GrainId::<SessionsApi<ChannelsOf<S>, B>>::new(shard_of(&session, shards));
        let refresh = Refresh {
            session,
            credentials: Credentials::bearer(token.clone()),
            extends: false,
            answer,
        };
        if silo.tell(to, refresh).await.is_err() {
            return status(None);
        }
        match ChannelsOf::<S>::recv(&mut answered).await {
            Some(Answer::Taken) => {}
            refused => return status(refused),
        }
    }
    let Some(exported) = shared.exports.named(&interface, &message) else {
        return StatusCode::FORBIDDEN.into_response();
    };
    let Ok(key) = hex::decode(key) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let frame = Frame {
        header: Header {
            interface: exported.interface,
            version: exported.version,
            message: exported.message,
            kind,
            ttl: None,
            waits: None,
            leave: None,
            hops: 0,
            trace: None,
        },
        key,
        payload: Vec::from(body),
        continuation: None,
        peer: None,
        id: None,
    };
    let session = session_of(&token);
    let to = GrainId::<SessionsApi<ChannelsOf<S>, B>>::new(shard_of(&session, shards));
    let (answer, mut answered) = ChannelsOf::<S>::channel(Capacity::ONE);
    let inbound = Inbound {
        session,
        credentials: Some(Credentials::bearer(token)),
        frame,
        interactive: false,
        answer,
    };
    if silo.tell(to, inbound).await.is_err() {
        return status(None);
    }
    let answer = ChannelsOf::<S>::recv(&mut answered).await;
    status(answer.or(Some(Answer::NoReply)))
}
