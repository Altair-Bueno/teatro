//! The HTTP front-end of [`teatro-router`](teatro_router): it lets programs
//! that are not silos call grains over HTTP, with a bearer token.
//!
//! Pick it for clients such as web pages, scripts and phones. Silos outside
//! the domain (the cluster whose silos trust each other) use
//! `teatro-router-tonic` instead.
//!
//! # Opening the front
//!
//! A border silo hosts the router's sessions and plugs next to its grains.
//! [`front`] then makes an `axum` router of what it exports. This one lets the
//! holder of a JSON Web Token with the scope `counter:add` add to any counter.
//!
//! ```no_run
//! use core::time::Duration;
//! use std::sync::Arc;
//!
//! use jsonwebtoken::Algorithm;
//! use jsonwebtoken::DecodingKey;
//! use serde::Deserialize;
//! use serde::Serialize;
//! use teatro::LocalDispatch;
//! use teatro::grain::Grain;
//! use teatro::grain::LocalHandle;
//! use teatro::grain::Virtual;
//! use teatro::messaging::NoReply;
//! use teatro::placement::Anywhere;
//! use teatro::system::spawn::SpawnApi;
//! use teatro::time::Clock;
//! use teatro_postcard::Postcard;
//! use teatro_router::authenticate::AuthenticateApi;
//! use teatro_router::authorize::AttributeTable;
//! use teatro_router::authorize::AttributesApi;
//! use teatro_router::authorize::AuthorizeApi;
//! use teatro_router::authorize::Grant;
//! use teatro_router::authorize::GrantsFromSubject;
//! use teatro_router::authorize::KeyRule;
//! use teatro_router::border::Exports;
//! use teatro_router::border::RouterConfig;
//! use teatro_router::border::SessionsApi;
//! use teatro_router::border::pin_sessions;
//! use teatro_router_http::HttpConfig;
//! use teatro_router_http::front;
//! use teatro_router_token::GrantTable;
//! use teatro_router_token::TokenAuthenticator;
//! use teatro_router_token::TokenAuthenticatorConfig;
//! use teatro_router_token::TokenKey;
//! use teatro_silo::Binding;
//! use teatro_silo::Boot;
//! use teatro_silo::Host;
//! use teatro_silo::HostConfig;
//! use teatro_silo::MemoryStores;
//! use teatro_silo::SendTask;
//! use teatro_silo::Silo;
//! use teatro_silo::SiloConfig;
//! use teatro_silo::Standalone;
//! use teatro_silo::Stored;
//! use teatro_silo::StoredConfig;
//! use teatro_silo::shared;
//! use teatro_tokio::Tokio;
//! use teatro_tokio::TokioChannels;
//!
//! #[teatro::interface(
//!     name = "doc.counter",
//!     version = 1,
//!     key = u32,
//!     placement = Anywhere,
//!     derive(Serialize, Deserialize),
//! )]
//! trait CounterApi {
//!     fn add(n: u32) -> u32;
//! }
//!
//! #[derive(Clone, Default, LocalDispatch)]
//! struct Counter {
//!     total: u32,
//! }
//!
//! impl Grain for Counter {
//!     type Interface = CounterApi;
//!     type Error = NoReply;
//! }
//!
//! impl Virtual for Counter {}
//!
//! impl<C> LocalHandle<Add, C> for Counter {
//!     async fn handle(&mut self, add: Add, _: &mut C) -> Result<u32, NoReply> {
//!         self.total += add.n;
//!         Ok(self.total)
//!     }
//! }
//!
//! /// Names this border, apart from any other of the same silo.
//! struct Plant;
//!
//! struct Edge {
//!     binding: Tokio,
//!     config: SiloConfig,
//!     spawner: Host<SpawnApi<SendTask>, Self>,
//!     counters: Stored<Counter, Self>,
//!     authenticate: Host<AuthenticateApi<Plant>, Self>,
//!     authorize: Host<AuthorizeApi<Plant>, Self>,
//!     attributes: Host<AttributesApi<Plant>, Self>,
//!     sessions: Host<SessionsApi<TokioChannels, Plant>, Self>,
//! }
//!
//! impl Silo for Edge {
//!     type Binding = Tokio;
//!     type Flavor = teatro_silo::binding::Shared;
//!     type Cluster = Standalone;
//!
//!     fn binding(&self) -> &Tokio {
//!         &self.binding
//!     }
//!
//!     fn config(&self) -> &SiloConfig {
//!         &self.config
//!     }
//! }
//!
//! // Tokens expire, so the authenticator reads the time since the Unix epoch.
//! impl Clock for Edge {
//!     type Instant = Duration;
//!
//!     fn now(&self) -> Duration {
//!         self.binding.since_epoch().unwrap_or_default()
//!     }
//! }
//!
//! teatro_silo::routes!(Edge {
//!     SpawnApi<SendTask> => spawner,
//!     stored CounterApi = Counter => counters,
//!     AuthenticateApi<Plant> => authenticate,
//!     AuthorizeApi<Plant> => authorize,
//!     AttributesApi<Plant> => attributes,
//!     SessionsApi<TokioChannels, Plant> => sessions,
//! });
//! teatro_silo::tasks!(Edge {
//!     virtual Counter,
//!     pinned TokenAuthenticator<Plant>,
//!     pinned GrantsFromSubject<Plant>,
//!     pinned AttributeTable<Plant>,
//! });
//!
//! fn authenticator(
//!     secret: &[u8],
//! ) -> Result<TokenAuthenticator<Plant>, jsonwebtoken::errors::Error> {
//!     let add = Grant::call::<CounterApi, Add>(KeyRule::Any);
//!     let config = TokenAuthenticatorConfig::builder()
//!         .keys(vec![TokenKey {
//!             id: None,
//!             algorithm: Algorithm::HS256,
//!             key: DecodingKey::from_secret(secret)?,
//!         }])
//!         .issuers(vec!["https://issuer.example".into()])
//!         .audiences(vec!["plant".into()])
//!         .grants(GrantTable::new().scope("counter:add", add))
//!         .build();
//!     Ok(TokenAuthenticator::new(config))
//! }
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     let router = RouterConfig::default();
//!     let exports = Arc::new(Exports::new().call::<CounterApi, Add, _>(Postcard));
//!     let config = HostConfig::default;
//!     let mut boot = Boot::new();
//!     let silo: &'static Edge = Box::leak(Box::new(Edge {
//!         binding: Tokio::new(tokio::runtime::Handle::current()),
//!         config: SiloConfig::default(),
//!         spawner: shared::spawner(&mut boot, config()),
//!         counters: shared::host_stored(&mut boot, StoredConfig::default(), MemoryStores),
//!         authenticate: shared::pin_all(&mut boot, config(), authenticator(b"secret")?),
//!         authorize: shared::pin_all(&mut boot, config(), GrantsFromSubject::new()),
//!         attributes: shared::pin_all(&mut boot, config(), AttributeTable::new()),
//!         sessions: pin_sessions::<Plant, _>(&mut boot, config(), router, &exports),
//!     }));
//!     let _running = boot.start(silo)?;
//!
//!     // Plain HTTP on the loopback interface, for a proxy that ends TLS.
//!     let app = front::<Plant, _>(silo, router, exports, HttpConfig::default());
//!     let listener = tokio::net::TcpListener::bind("127.0.0.1:8080").await?;
//!     axum::serve(listener, app).await?;
//!     Ok(())
//! }
//! ```
//!
//! # Requests
//!
//! Two endpoints, both `POST`, with the message's payload as the body, in the
//! codec of the [`Exports`]:
//!
//! - `/call/{interface}/{message}/{key}` calls the message and answers `200 OK`
//!   with its encoded reply;
//! - `/send/{interface}/{message}/{key}` sends it one way and answers `202
//!   Accepted` once the silo took it.
//!
//! `interface` and `message` are the wire names of the exported message, such
//! as `doc.counter` and `doc.counter.add`, and `key` is the grain's
//! encoded key in hexadecimal.
//!
//! # Tokens and sessions
//!
//! Every request carries its token as `Authorization: Bearer <token>`. The
//! border's authentication plug says whether it is good, such as the
//! `TokenAuthenticator` of `teatro-router-token`. The session of a request is
//! keyed by the digest of its token ([`session_of`]), so tokens with different
//! grants never share a session.
//!
//! A request whose token replaces an earlier one names that one in the
//! [`teatro-refreshes`](REFRESHES) header. The earlier token's session then
//! takes the new token's subject before the request runs, so narrower grants
//! hold at once for both tokens. A refresh as another identity is refused. The
//! border silo must still hold a session for the earlier token. If it holds
//! none, as after that session idled out, the request answers `401` and does
//! not run, and the client sends it again without the header. The replaced
//! token is served, with the narrower grants, only until its session has to
//! authenticate again, at the latest after
//! [`RouterConfig::reauthenticate_every`].
//! From then on it answers `401`.
//!
//! The header is a service to honest clients, not a way to enforce narrower
//! grants: a client that leaves it out keeps what the earlier token grants. To
//! take that away before the token expires, have the authentication plug
//! refuse the token, which takes a plug of your own, as the
//! `TokenAuthenticator` of `teatro-router-token` tells, and call
//! [`reauthenticate`](teatro_router::border::reauthenticate).
//!
//! # Responses
//!
//! | Status | When |
//! |---|---|
//! | `400 Bad Request` | the key is not hexadecimal, or the key or payload does not decode |
//! | `401 Unauthorized` | no bearer token, a token refused, or a session that closed, as when its token expired or was replaced |
//! | `401 Unauthorized` with `error="insufficient_user_authentication"` in `WWW-Authenticate` | the token may do this only after a person confirms ([RFC 9470](https://www.rfc-editor.org/rfc/rfc9470)); the same token is challenged again while its session keeps that answer |
//! | `403 Forbidden` | the message is not exported, or the token does not grant it for this key |
//! | `413 Payload Too Large` | the body is longer than [`HttpConfig::max_body`] |
//! | `425 Too Early` | the request came in TLS early data, as its `Early-Data` header says |
//! | `502 Bad Gateway` | the message may have run: the turn of a call failed, the response timeout passed, or nobody knows whether the message, a one-way one included, reached the grain |
//! | `503 Service Unavailable` | the border silo drains, a capacity of the router was reached, no grain could be reached, or the grain had no room, on any silo of the domain: the message never ran, so sending it again is safe |
//!
//! # What the front does not do
//!
//! - **It ends no TLS.** Serve it behind TLS, which keeps a third party from
//!   replaying requests, so plain HTTP does not qualify, and neither does TLS
//!   early data (0-RTT). Whatever ends TLS has to refuse early data, or mark
//!   each request it takes from it with `Early-Data: 1`
//!   ([RFC 8470](https://www.rfc-editor.org/rfc/rfc8470)). Such a request
//!   reaches no session, and its client sends it again once the handshake is
//!   complete.
//! - It verifies no token and grants nothing itself. The border's plugs do.
//! - It limits no connections and no request rate. Do that in front of it.
//!   [`RouterConfig`] bounds what the sessions hold.
//!
//! # Stopping
//!
//! [Drain](teatro_silo::Running::drain) the border silo while the HTTP server
//! still runs, then shut the server down gracefully. The drain ends once the
//! requests that the sessions took before they heard of it have their answers.
//! The server still has to write those, and the `503` of requests refused
//! since, which may come just after the drain ended. See
//! [`pin_sessions`](teatro_router::border::pin_sessions).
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

/// The routes of the front of the border `B` of `silo`, to serve with any
/// `axum` server behind TLS.
///
/// The [crate page](crate) shows how to open it, and says what it takes and
/// what it answers.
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
