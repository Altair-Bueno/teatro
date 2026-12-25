//! The border router of a teatro domain.
//!
//! A domain is a cluster whose silos trust each other. Add a router when a
//! silo also takes messages from peers it does not trust, such as an HTTP
//! client, a tenant's gateway or another operator's cluster. Inside the
//! domain the router costs nothing.
//!
//! At a border each peer is authenticated, each message is checked, and only
//! what the border exports gets through. Everything else is refused.
//!
//! # A border that reaches one grain
//!
//! Peers present a JSON Web Token. One whose token has the scope
//! `thermometer:read` may call `Temperature`, and nothing else.
//!
//! ```
//! # use std::convert::Infallible;
//! # use std::sync::Arc;
//! use std::time::{Duration, SystemTime};
//! use jsonwebtoken::{Algorithm, DecodingKey};
//! use teatro_postcard::Postcard;
//! use teatro_router::authenticate::AuthenticateApi;
//! use teatro_router::authorize::{AuthorizeApi, Grant, GrantsFromSubject, KeyRule};
//! use teatro_router::border::{Exports, RouterConfig, SessionsApi};
//! use teatro_router::part::Sessions;
//! use teatro_router_token::{GrantTable, TokenAuthenticator, TokenAuthenticatorConfig, TokenKey};
//! # use teatro::Dispatch;
//! # use teatro::grain::{Grain, Query};
//! use teatro::time::Clock;
//! use teatro_silo::part::{Pinned, SiloOf, Stateless};
//! use teatro_tokio::{Tokio, TokioChannels};
//!
//! #[teatro::interface(name = "doc.thermometer", version = 1, key = u8, placement = teatro::placement::Worker, derive(serde::Serialize, serde::Deserialize))]
//! trait ThermometerApi {
//!     #[query]
//!     fn temperature() -> i32;
//! }
//! # #[derive(Default, Dispatch)]
//! # struct Thermometer;
//! # impl Grain for Thermometer {
//! #     type Interface = ThermometerApi;
//! #     type Error = Infallible;
//! # }
//! # impl teatro::grain::Stateless for Thermometer {}
//! # impl<C> Query<Temperature, C> for Thermometer {
//! #     fn query(&self, _: Temperature, _: &mut C) -> impl Future<Output = Result<i32, Infallible>> {
//! #         std::future::ready(Ok(21))
//! #     }
//! # }
//!
//! /// Names the border.
//! struct Home;
//!
//! teatro_silo::silo! {
//!     struct Node on Tokio {
//!         thermometers: stateless ThermometerApi => Thermometer,
//!         authenticate: pinned AuthenticateApi<Home> => TokenAuthenticator<Home>,
//!         authorize: pinned AuthorizeApi<Home> => GrantsFromSubject<Home>,
//!         sessions: hosted SessionsApi<TokioChannels, Home> by Sessions<SiloOf<Node>, Home>,
//!     }
//! }
//!
//! // The plug reads the time of day here, to tell an expired token.
//! impl Clock for SiloOf<Node> {
//!     type Instant = Duration;
//!     fn now(&self) -> Duration {
//!         SystemTime::UNIX_EPOCH.elapsed().unwrap_or_default()
//!     }
//! }
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() {
//! let exports = Arc::new(Exports::new().call::<ThermometerApi, Temperature, _>(Postcard));
//! let tokens = TokenAuthenticatorConfig::builder()
//!     .keys(vec![TokenKey {
//!         id: None,
//!         algorithm: Algorithm::HS256,
//!         key: DecodingKey::from_secret(b"a secret shared with the issuer").unwrap(),
//!     }])
//!     .issuers(vec!["https://issuer.example".into()])
//!     .audiences(vec!["home".into()])
//!     .grants(GrantTable::new().scope(
//!         "thermometer:read",
//!         Grant::call::<ThermometerApi, Temperature>(KeyRule::Any),
//!     ))
//!     .build();
//!
//! let node = Node {
//!     thermometers: Stateless::default(),
//!     authenticate: Pinned::new(TokenAuthenticator::new(tokens)),
//!     authorize: Pinned::new(GrantsFromSubject::new()),
//!     sessions: Sessions::new(RouterConfig::default(), &exports),
//! };
//! let binding = Tokio::new(tokio::runtime::Handle::current());
//! let _running = node.start(binding).expect("the silo starts");
//! # }
//! ```
//!
//! The border then waits for a front, which speaks a protocol with peers, to
//! hand it frames: `teatro-router-tonic` serves gRPC, `teatro-router-http`
//! serves HTTP.
//!
//! # Modules
//!
//! - [`border`]: trust, what a border exports, its sessions, cutting a peer
//!   off, several borders. Start here.
//! - [`authenticate`]: who a peer is.
//! - [`authorize`]: what a peer may do.
//! - [`local`]: the border of a silo on one thread, such as an edge.
//! - [`front`]: writing a front for another protocol.
//! - [`beyond`]: reaching grains of another domain.
//! - [`part`]: the borders as fields of a `silo!`.
//!
//! The plug for JSON Web Tokens is `teatro-router-token`, the one for client
//! certificates `teatro-router-certificate`.
#![no_std]
#![expect(
    clippy::redundant_pub_crate,
    reason = "rustc's unreachable_pub asks for pub(crate) on crate-internal items"
)]

extern crate alloc;

pub mod authenticate;
pub mod authorize;
pub mod beyond;
pub mod border;
pub mod front;
pub mod local;
pub mod part;

mod attributes;
mod config;
mod exports;
mod identity;
mod routes;
mod rules;
mod session;
