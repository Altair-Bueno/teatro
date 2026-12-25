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
//! use teatro_router::border::{Exports, RouterConfig, SessionsApi, pin_sessions};
//! use teatro_router_token::{GrantTable, TokenAuthenticator, TokenAuthenticatorConfig, TokenKey};
//! # use teatro::Dispatch;
//! # use teatro::grain::{Grain, Query, Stateless};
//! # use teatro::system::SpawnApi;
//! use teatro::time::Clock;
//! # use teatro_silo::{Boot, Host, HostConfig, SendTask, Silo, SiloConfig, Standalone, shared};
//! # use teatro_tokio::{Tokio, TokioChannels};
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
//! # impl Stateless for Thermometer {}
//! # impl<C> Query<Temperature, C> for Thermometer {
//! #     fn query(&self, _: Temperature, _: &mut C) -> impl Future<Output = Result<i32, Infallible>> {
//! #         std::future::ready(Ok(21))
//! #     }
//! # }
//!
//! /// Names the border.
//! struct Home;
//!
//! struct Node {
//!     thermometers: Host<ThermometerApi, Self>,
//!     authenticate: Host<AuthenticateApi<Home>, Self>,
//!     authorize: Host<AuthorizeApi<Home>, Self>,
//!     sessions: Host<SessionsApi<TokioChannels, Home>, Self>,
//! #     spawner: Host<SpawnApi<SendTask>, Self>,
//! #     binding: Tokio,
//! #     config: SiloConfig,
//! }
//! # impl Silo for Node {
//! #     type Binding = Tokio;
//! #     type Flavor = teatro_silo::binding::Shared;
//! #     type Cluster = Standalone;
//! #     fn binding(&self) -> &Tokio { &self.binding }
//! #     fn config(&self) -> &SiloConfig { &self.config }
//! # }
//!
//! // The plug reads the time of day here, to tell an expired token.
//! impl Clock for Node {
//!     type Instant = Duration;
//!     fn now(&self) -> Duration {
//!         SystemTime::UNIX_EPOCH.elapsed().unwrap_or_default()
//!     }
//! }
//! # teatro_silo::routes!(Node {
//! #     SpawnApi<SendTask> => spawner,
//! #     ThermometerApi => thermometers,
//! #     AuthenticateApi<Home> => authenticate,
//! #     AuthorizeApi<Home> => authorize,
//! #     SessionsApi<TokioChannels, Home> => sessions,
//! # });
//! # teatro_silo::tasks!(Node {
//! #     stateless Thermometer,
//! #     pinned TokenAuthenticator<Home>,
//! #     pinned GrantsFromSubject<Home>,
//! # });
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() {
//! let exports = Exports::<Node>::new().call::<ThermometerApi, Temperature, _>(Postcard);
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
//! let mut boot = Boot::new();
//! let config = HostConfig::default;
//! let node = Box::leak(Box::new(Node {
//!     thermometers: shared::host_stateless::<Thermometer, _>(&mut boot, config()),
//!     authenticate: shared::pin_all(&mut boot, config(), TokenAuthenticator::<Home>::new(tokens)),
//!     authorize: shared::pin_all(&mut boot, config(), GrantsFromSubject::<Home>::new()),
//!     sessions: pin_sessions::<Home, _>(&mut boot, config(), RouterConfig::default(), &Arc::new(exports)),
//! #     spawner: shared::spawner(&mut boot, config()),
//! #     binding: Tokio::new(tokio::runtime::Handle::current()),
//! #     config: SiloConfig::default(),
//! }));
//! let _running = boot.start(node).expect("the silo starts");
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
