//! Who a peer is.
//!
//! A [front](crate::front) hands the router what a peer presented, as
//! [`Credentials`]. The authentication plug turns them into a [`Subject`]: an
//! opaque [`Identity`], [`Attributes`], and the
//! [`Grant`](crate::authorize::Grant)s the credential carries, if any.
//!
//! # Ready plugs
//!
//! - `TokenAuthenticator` of `teatro-router-token` verifies JSON Web Tokens.
//! - `CertificateAuthenticator` of `teatro-router-certificate` knows a peer by
//!   the client certificate that its transport, or a front it was told to
//!   trust, verified.
//!
//! A plug whose credentials carry no attributes may ask what the peer is from
//! the [`AttributeTable`](crate::authorize::AttributeTable) of its border.
//!
//! # Writing a plug
//!
//! A plug is an ordinary grain that serves [`AuthenticateApi<B>`], where `B`
//! [names the border](crate::border#several-borders). Pin it on the border
//! silo and route the interface to it. The router never asks a plug on another
//! silo. A plug that panics on what a peer sent, this one or the
//! [authorisation plug](crate::authorize), ends the border's process, as
//! [any grain does](teatro_silo::Boot::start).
//!
//! This one believes the user name a message bus vouches for:
//!
//! ```
//! use std::convert::Infallible;
//! use std::future::ready;
//!
//! use teatro::LocalDispatch;
//! use teatro::grain::{Grain, LocalQuery, Pinned};
//! use teatro_router::authenticate::{
//!     Attributes, Authenticate, AuthenticateApi, Credentials, FrontName, Identity, Refused,
//!     Scheme, Subject, Vouched,
//! };
//!
//! /// The name of a user of the bus, in UTF-8.
//! const USER: Scheme = Scheme("example-bus.user");
//!
//! struct Home;
//!
//! #[derive(LocalDispatch)]
//! struct BusUsers {
//!     bus: FrontName,
//! }
//!
//! impl BusUsers {
//!     fn subject(&self, credentials: Credentials) -> Result<Subject, Refused> {
//!         if credentials.scheme != USER || credentials.vouched != Vouched::Front(self.bus.clone()) {
//!             return Err(Refused);
//!         }
//!         Ok(Subject {
//!             identity: Identity(credentials.presented),
//!             attributes: Attributes::default(),
//!             grants: None,
//!             revision: 0,
//!             renew_after: None,
//!         })
//!     }
//! }
//!
//! impl Grain for BusUsers {
//!     type Interface = AuthenticateApi<Home>;
//!     type Error = Infallible;
//! }
//!
//! impl Pinned for BusUsers {}
//!
//! impl<C> LocalQuery<Authenticate, C> for BusUsers {
//!     fn query(
//!         &self,
//!         message: Authenticate,
//!         _: &mut C,
//!     ) -> impl Future<Output = Result<Result<Subject, Refused>, Infallible>> {
//!         ready(Ok(self.subject(message.credentials)))
//!     }
//! }
//! ```
//!
//! # When a plug is asked
//!
//! Once per session, once per refresh, and again every
//! [`RouterConfig::reauthenticate_every`](crate::border::RouterConfig::reauthenticate_every)
//! or on [`reauthenticate`](crate::border::reauthenticate), never per message.
//! A [`local`](crate::local) border asks about every frame.
//!
//! The answer decides whether a peer goes on: the new attributes and grants
//! replace the old ones, and a refused peer is cut off. So a plug that can
//! take a peer's rights away looks them up for each question.
//!
//! # Bounding a plug's work
//!
//! The router stops waiting after
//! [`RouterConfig::plug_timeout`](crate::border::RouterConfig::plug_timeout),
//! or sooner when the session closes or
//! [yields](crate::border::RouterConfig::authenticating_yields_after). Nothing
//! tells the plug: a query it took runs to its end, and one still in its
//! mailbox runs when its turn comes, for an answer nobody reads. A pinned
//! grain runs its queries alongside each other, so more of them may run than
//! [`RouterConfig::authenticating_per_shard`](crate::border::RouterConfig::authenticating_per_shard)
//! admits, which does not count open sessions that authenticate again either.
//!
//! So a plug that asks another service needs a timeout of its own, and a limit
//! on its open requests. A [drain](teatro_silo::Running::drain) of the border
//! silo waits for its queries too: see [draining](crate::border#draining).
//!
//! # What a front vouches for
//!
//! A plug adds only what nobody checked yet, so it has to tell:
//!
//! - [`Scheme`] says how [`Credentials::presented`] is written. Refuse the
//!   schemes the plug does not know.
//! - [`Vouched`] says who already verified it. Only the front says so, and it
//!   must not say more than it checked. It reports a [`Vouched::Front`] only
//!   once it verified that this request came through that system, as by that
//!   system's own certificate or a socket only it can write to. From every
//!   other request it drops whatever looks like that system's headers or
//!   fields: a peer on another path can write them itself.
//! - [`Credentials::replay_protected`] says that nobody can replay the peer's
//!   frames. Without it the router refuses them.
//!
//! A front that reports a [`Vouched::Front`] it did not verify lets any peer
//! name itself, and one that marks replayable frames as protected lets recorded
//! frames run again.
//!
//! A transport or a system in front of the border may authenticate or authorise
//! peers already, as TLS with client certificates, a broker or a proxy does.
//! The router takes what they provide, and adds its own checks only where they
//! do not. A plug is told the [`Scheme`] and who vouched, so it can refuse the
//! wrong one.

pub use crate::identity::Attributes;
pub use crate::identity::Authenticate;
pub use crate::identity::AuthenticateApi;
pub use crate::identity::AuthenticateRef;
pub use crate::identity::Credentials;
pub use crate::identity::FrontName;
pub use crate::identity::Identity;
pub use crate::identity::Refused;
pub use crate::identity::Scheme;
pub use crate::identity::Subject;
pub use crate::identity::Vouched;
