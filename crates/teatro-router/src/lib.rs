//! The border router of a teatro domain.
//!
//! # Trust
//!
//! A domain is a cluster whose silos trust each other: inside it, frames
//! travel as they always do and the router costs nothing. Peers outside it,
//! such as an HTTP client, a tenant's gateway or another operator's
//! cluster, are not trusted, and reach the domain only through the router,
//! which runs as ordinary grains on the silos at its border. They get no
//! access to the directory, and see the domain only as the messages the
//! border exports.
//!
//! The router keeps a session for each peer. A border binding, such as the
//! HTTP front-end of the `http` feature, hands each frame it reads to the
//! session with the [`Credentials`] the peer presented, saying who already
//! [vouched](Vouched) for them. Then:
//!
//! - **Authentication** turns the credentials into a [`Subject`]: an opaque
//!   [`Identity`], [`Attributes`], and the [`Grant`]s the credential carries,
//!   if any. The [`AuthenticateApi`] plug does it once per session, once per
//!   refresh and once per [`RouterConfig::reauthenticate_every`], never per
//!   message.
//! - **Authorisation** decides what the subject may do. The [`AuthorizeApi`]
//!   plug is asked the first time a session uses a message, and its
//!   [`Decision`] is kept for the session; the [`KeyRule`] of a permit is
//!   checked by the router on every message. A plug may instead have itself
//!   asked about [each message](Decision::AskEach), and may
//!   [challenge](Decision::Challenge) what a person has to confirm first.
//!   Credentials that carry their own authorisation, such as the scopes of a
//!   token, decide through [`GrantsFromSubject`].
//! - **Default deny.** A message is proxied only if the border [`Exports`] it,
//!   and a plug permits it for its key. No answer from a plug within
//!   [`RouterConfig::plug_timeout`] is a refusal. This cannot be configured
//!   away.
//! - **Proxying.** The router takes only calls and one-way messages from
//!   outside. It calls or sends each from the border silo, as a client of its
//!   own, so the domain sees a call id this silo minted and answers this silo,
//!   and the reply goes back only on the session's channel for that frame.
//!   Replies, outcomes, continuations, notices that a grain moved and the peer
//!   a frame names are never taken from outside. A border binding whose peers
//!   may wait for an outcome, as the gRPC one of the `tonic` feature, keeps the
//!   continuation to itself and hands the message over as a call.
//! - **Replay.** Keeping third parties from replaying a peer's frames is up to
//!   the transport or its border binding, the only ones that can authenticate a
//!   frame. The router refuses credentials that come without that protection:
//!   see [`Credentials::replay_protected`].
//! - **Expiry.** A subject's credentials are good for [`Subject::renew_after`].
//!   When that passes without a refresh, plus [`RouterConfig::refresh_grace`],
//!   the session closes: what it admitted is still answered, nothing new is
//!   admitted. A refresh replaces the subject and drops the session's
//!   decisions, so narrower grants take effect at once.
//! - **Revocation.** An operator who takes a peer's rights away in what the
//!   plugs read then calls [`reauthenticate`] for the border on each border
//!   silo. Once that returned, the peer's sessions admit nothing before the
//!   plug accepted their credentials again, with the rights the peer has now.
//!   [`RouterConfig::reauthenticate_every`] does the same in time when nobody
//!   calls it. None of this reaches a `LocalBorder`: it has no sessions, and
//!   the peers it lets in are fixed as it is pinned, so cutting one off there
//!   takes a restart of the silo.
//! - **Draining.** A drain of the border silo waits for the answers to what the
//!   sessions took before they heard of it. From then on they refuse new
//!   messages: see [`pin_sessions`].
//! - **Crowding.** Sessions still being authenticated have places of their own,
//!   so peers who never authenticate take none from those who did.
//!   [`RouterConfig::authenticating_per_shard`] says what that does not
//!   prevent.
//!
//! Some transports already authenticate or authorise their peers, as TLS
//! does with client certificates, and so may a system in front of the border,
//! such as a message bus, a broker or a proxy. The router takes what they
//! provide, and adds its own checks only where they do not. A plug is told the
//! [`Scheme`] and who vouched, so it can refuse the wrong one.
//!
//! # Several borders
//!
//! A silo may have several borders, such as one for devices that certificates
//! name and one for operators with tokens. A marker type of the application's
//! names each: it is the `B` of [`AuthenticateApi<B>`], [`AuthorizeApi<B>`]
//! and [`SessionsApi<K, B>`](SessionsApi), and what starts or serves a border
//! takes it. A silo that has one border names it too. See [`Border`].
//!
//! Apart between the borders of a silo are the plugs, the sessions with their
//! capacities, the [`Exports`] given to each, and the `AttributeTable` of the
//! certificate plugs. So neither goes by the subject or the decisions of the
//! other, and taking a peer's rights away at both takes a change to what each
//! one's plugs read and a [`reauthenticate`] for each. They share the silo:
//! the grains behind the router, what runs its tasks, and its drain. Plugs of
//! the application's own are apart only as far as what they read is.
//!
//! # Edges
//!
//! An untrusted edge is a domain of its own, however small, and no member of
//! its cloud's cluster. Each side reaches the other as a peer outside does, at
//! addresses its own operator configured:
//!
//! - **The edge calls the cloud** through the cloud's border and its sessions.
//!   In a [`Beyond`], its silo names that border for the cloud's grains. It
//!   publishes on a topic of the cloud where [`Exports::publish`] lets it.
//! - **The cloud calls the edge** through a border of the edge. In a [`Beyond`]
//!   of their own, the cloud's silos name it for the keys of the edge's
//!   devices. An edge that keeps its grains on one thread has a `LocalBorder`
//!   for that (feature `certificate`), which trusts whom it lets in.
//!
//! Each silo's routes are in its [`RouteTable`], which its operator's code
//! replaces while the silo runs: see [`Beyond`](Beyond#changing-routes).
//!
//! Neither writes into the other's directory, so an edge can claim, fence or
//! forge nothing in the cloud. In return, the cloud has to be able to dial the
//! edge at an address it knows, and is not told whether an edge is there.
//!
//! # Plugs
//!
//! Each plug is an ordinary grain interface placed
//! [`SiloOnly`](teatro::SiloOnly), as stores and links are: the border silo
//! routes it to the grain it picks, one of these or a grain of the
//! application's own. They are pinned grains of the border silo: the router
//! never asks a plug on another silo. **A plug that panics on what a peer sent
//! ends the border's process**, as
//! [any grain does](teatro_silo::Boot::start).
//!
//! - For authentication, `TokenAuthenticator` verifies JSON Web Tokens, and
//!   `CertificateAuthenticator` knows a peer by the client certificate that its
//!   transport, or a front it was told to trust, verified, and what it is from
//!   the `AttributeTable` of its border, which the operator's code replaces
//!   while the border runs.
//! - For authorisation, [`GrantsFromSubject`] enforces what the credential
//!   itself grants, as a token does, and [`RulePolicy`] decides by rules over
//!   the subject's attributes, as for a certificate, which grants nothing.
//!   [`PermitExported`] permits whatever is exported to whom it lists, where a
//!   system in front already decided.
//!
//! # Features
//!
//! All are on by default.
//!
//! - `certificate`: `CertificateAuthenticator` and `LocalBorder`, which read
//!   the identity of a verified client certificate with the `x509-parser`
//!   crate.
//! - `token`: `TokenAuthenticator`, which verifies JSON Web Tokens with the
//!   `jsonwebtoken` crate and maps their claims to attributes and grants.
//! - `http`: an HTTP front-end on `axum` that terminates bearer tokens.
//! - `tonic`: a gRPC border binding for silos outside the domain that use the
//!   links of `teatro-tonic`, known by their client certificates.
#![no_std]
#![expect(
    clippy::redundant_pub_crate,
    reason = "rustc's unreachable_pub asks for pub(crate) on crate-internal items"
)]

extern crate alloc;

mod authorize;
mod beyond;
#[cfg(feature = "certificate")]
mod certificate;
mod config;
mod exports;
#[cfg(feature = "http")]
pub mod http;
mod identity;
#[cfg(feature = "certificate")]
mod local;
mod routes;
mod rules;
mod session;
#[cfg(feature = "token")]
mod token;
#[cfg(feature = "tonic")]
pub mod tonic;

pub use authorize::Action;
pub use authorize::AuthorizeApi;
pub use authorize::Context;
pub use authorize::Decide;
pub use authorize::Decision;
pub use authorize::Grant;
pub use authorize::GrantsFromSubject;
pub use authorize::KeyRule;
pub use authorize::PermitExported;
pub use authorize::Resource;
pub use beyond::Alone;
pub use beyond::Beyond;
#[cfg(feature = "certificate")]
pub use certificate::AttributeTable;
#[cfg(feature = "certificate")]
pub use certificate::AttributesApi;
#[cfg(feature = "certificate")]
pub use certificate::CertificateAuthenticator;
#[cfg(feature = "certificate")]
pub use certificate::CertificateAuthenticatorConfig;
#[cfg(feature = "certificate")]
pub use certificate::FindAttributes;
#[cfg(feature = "certificate")]
pub use certificate::ReplaceAttributes;
pub use config::RouterConfig;
pub use exports::Answer;
pub use exports::ChannelsOf;
pub use exports::Exported;
pub use exports::Exports;
pub use exports::Reach;
pub use exports::Refusal;
pub use exports::encoded_key;
pub use identity::Attributes;
pub use identity::Authenticate;
pub use identity::AuthenticateApi;
pub use identity::Credentials;
pub use identity::FrontName;
pub use identity::Identity;
pub use identity::Refused;
pub use identity::Scheme;
pub use identity::Subject;
pub use identity::Vouched;
#[cfg(feature = "certificate")]
pub use local::Arrived;
#[cfg(feature = "certificate")]
pub use local::LocalBorder;
#[cfg(feature = "certificate")]
pub use local::LocalBorderApi;
#[cfg(feature = "certificate")]
pub use local::LocalBorderConfig;
#[cfg(feature = "certificate")]
pub use local::LocalExports;
#[cfg(feature = "certificate")]
pub use local::pin_border;
pub use routes::FindRoute;
pub use routes::ReplaceRoutes;
pub use routes::RouteTable;
pub use routes::Routes;
pub use routes::RoutesApi;
pub use rules::Rule;
pub use rules::RulePolicy;
pub use rules::RulePolicyConfig;
pub use session::Border;
pub use session::Close;
pub use session::Inbound;
pub use session::OutsideFrame;
pub use session::Reauthenticate;
pub use session::Refresh;
pub use session::Report;
pub use session::Reported;
pub use session::SessionKey;
pub use session::SessionsApi;
pub use session::pin_sessions;
pub use session::reauthenticate;
pub use session::shard_of;
#[cfg(feature = "token")]
pub use token::ClaimAttribute;
#[cfg(feature = "token")]
pub use token::GrantTable;
#[cfg(feature = "token")]
pub use token::TokenAuthenticator;
#[cfg(feature = "token")]
pub use token::TokenAuthenticatorConfig;
#[cfg(feature = "token")]
pub use token::TokenKey;
