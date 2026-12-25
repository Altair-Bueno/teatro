//! Opening a silo to the outside.
//!
//! [`Exports`] lists what peers may reach, [`pin_sessions`] keeps a session for
//! each peer, and [`reauthenticate`] cuts one off. The
//! [crate page](crate#a-border-that-reaches-one-grain) shows them together.
//!
//! # Trust
//!
//! The silos of a domain trust each other: between them frames travel as they
//! always do. A peer outside gets no access to the directory, and sees the
//! domain only as the messages the border exports. The router runs as ordinary
//! grains on the silos at its border.
//!
//! Refused by default:
//!
//! - A message the border does not export. [`Exports::new`] exports nothing.
//! - A message no [authorisation plug](crate::authorize) permits for its key.
//! - A peer the [authentication plug](crate::authenticate) does not accept.
//! - A question a plug does not answer within [`RouterConfig::plug_timeout`],
//!   or [`RouterConfig::person_timeout`] when it may ask a person. No setting
//!   turns this off.
//! - Credentials that are not [replay
//!   protected](crate::authenticate::Credentials::replay_protected).
//! - Every frame that is not a call or a one-way message. Replies, outcomes,
//!   continuations, notices that a grain moved and the peer a frame names are
//!   never taken from outside.
//!
//! The router calls or sends each message from the border silo, as a client of
//! its own. So the domain sees a call id this silo minted and answers this
//! silo, and the reply goes back only on the channel of that frame.
//!
//! Not checked, so a [front](crate::front) or a plug has to:
//!
//! - That a later frame of a session comes from the peer that opened it: see
//!   [session keys](crate::front#session-keys).
//! - That a frame is not replayed. The transport or the front does that; the
//!   router only takes their word, and a frame without credentials carries
//!   none.
//! - That what [`Vouched`](crate::authenticate::Vouched) says is true.
//! - How often one source sends or opens sessions.
//!
//! What a wrong setting opens:
//!
//! - A [rule](crate::authorize::Rule) that lists no attributes, or
//!   [`PermitExported::to_every_authenticated_peer`](crate::authorize::PermitExported::to_every_authenticated_peer),
//!   lets in every peer the authentication plug accepts.
//! - With [`RouterConfig::reauthenticate_every`] set to `None`, a revoked peer
//!   keeps its session until [`reauthenticate`] or the end of its credentials.
//! - A message both exported and [routed](crate::beyond) back to that peer goes
//!   round for ever.
//! - A codec without a limit on depth lets one frame abort the process: see
//!   [what a codec must bear](#codecs-and-hostile-input).
//!
//! # Exporting messages
//!
//! [`Exports`] lists each message with the codec its key, payload and reply
//! travel in. [`Exports::call`] lets peers call it, [`Exports::send`] send it
//! one way, and [`Exports::publish`] publish on the streams of a topic. Nothing
//! else crosses, whatever a plug permits.
//!
//! ```
//! use teatro_postcard::Postcard;
//! use teatro_router::border::Exports;
//! # use teatro_silo::{Host, Silo, SiloConfig, Standalone};
//! # use teatro_tokio::Tokio;
//!
//! #[teatro::interface(name = "doc.lamp", version = 1, key = u8, placement = teatro::placement::Anywhere, derive(serde::Serialize, serde::Deserialize))]
//! trait LampApi {
//!     fn switch(on: bool);
//! }
//! # struct Node {
//! #     binding: Tokio,
//! #     config: SiloConfig,
//! #     lamps: Host<LampApi, Self>,
//! # }
//! # impl Silo for Node {
//! #     type Binding = Tokio;
//! #     type Flavor = teatro_silo::binding::Shared;
//! #     type Cluster = Standalone;
//! #     fn binding(&self) -> &Tokio { &self.binding }
//! #     fn config(&self) -> &SiloConfig { &self.config }
//! # }
//! # teatro_silo::routes!(Node { LampApi => lamps });
//! # fn main() {
//! let exports = Exports::<Node>::new().send::<LampApi, Switch, _>(Postcard);
//! # }
//! ```
//!
//! Only messages that may cross silos can be exported: `#[silo_only]` messages
//! and capabilities never can. So a peer cannot set a reminder itself: it calls
//! a message of the grain whose turn sets it.
//!
//! ## teatro's own interfaces
//!
//! An interface whose name starts with `_teatro.` or `teatro.router.` is
//! teatro's own, as is a topic whose namespace starts with `_teatro.`.
//! Exporting one does not build, as its messages do what a peer must not: one
//! allowed to send [`ArmEncoded`](teatro_silo::ArmEncoded) to the reminders,
//! say, could have a grain sent any message it decodes. The check comes with
//! code generation, so `cargo check` passes and a build fails. There is no way
//! round it: what teatro means for peers has an export of its own, as
//! [`Exports::publish`] is for topics.
//!
//! ```compile_fail,E0080
//! # use teatro_postcard::Postcard;
//! # use teatro_router::border::Exports;
//! # use teatro_silo::{Host, Silo, SiloConfig, Standalone};
//! # use teatro_tokio::Tokio;
//! #[teatro::interface(name = "_teatro.lamp", version = 1, key = u8, placement = teatro::placement::Anywhere, derive(serde::Serialize, serde::Deserialize))]
//! trait LampApi {
//!     fn switch(on: bool);
//! }
//! # struct Node {
//! #     binding: Tokio,
//! #     config: SiloConfig,
//! #     lamps: Host<LampApi, Self>,
//! # }
//! # impl Silo for Node {
//! #     type Binding = Tokio;
//! #     type Flavor = teatro_silo::binding::Shared;
//! #     type Cluster = Standalone;
//! #     fn binding(&self) -> &Tokio { &self.binding }
//! #     fn config(&self) -> &SiloConfig { &self.config }
//! # }
//! # teatro_silo::routes!(Node { LampApi => lamps });
//! # fn main() {
//! let _ = Exports::<Node>::new().send::<LampApi, Switch, _>(Postcard);
//! # }
//! ```
//!
//! ```compile_fail,E0080
//! # use teatro_postcard::Postcard;
//! # use teatro_router::border::Exports;
//! # use teatro_silo::{Host, Silo, SiloConfig, Standalone};
//! # use teatro_tokio::Tokio;
//! #[teatro::interface(name = "teatro.router.lamp", version = 1, key = u8, placement = teatro::placement::Anywhere, derive(serde::Serialize, serde::Deserialize))]
//! trait LampApi {
//!     fn switch(on: bool);
//! }
//! # struct Node {
//! #     binding: Tokio,
//! #     config: SiloConfig,
//! #     lamps: Host<LampApi, Self>,
//! # }
//! # impl Silo for Node {
//! #     type Binding = Tokio;
//! #     type Flavor = teatro_silo::binding::Shared;
//! #     type Cluster = Standalone;
//! #     fn binding(&self) -> &Tokio { &self.binding }
//! #     fn config(&self) -> &SiloConfig { &self.config }
//! # }
//! # teatro_silo::routes!(Node { LampApi => lamps });
//! # fn main() {
//! let _ = Exports::<Node>::new().send::<LampApi, Switch, _>(Postcard);
//! # }
//! ```
//!
//! ## Publishing on topics
//!
//! [`Exports::publish`] lets a silo outside the domain publish on the streams
//! of a topic, which its own [`Publisher`](teatro_silo::Publisher) reaches
//! through the border. [`Grant::publish`](crate::authorize::Grant::publish)
//! lets a peer do it, and its [`KeyRule`](crate::authorize::KeyRule) ties the
//! peer to streams of its own. The border takes
//! [`Publish`](teatro::system::topic::Publish) to a stream one way and nothing
//! else a stream takes: no peer adds or removes types of subscriber. It
//! [names](Exports::named) it by the topic's
//! [`NAMESPACE`](teatro::system::topic::Topic::NAMESPACE) and the name of
//! `Publish`.
//!
//! **An item does not tell who published it.** Every silo of the domain may
//! publish on every stream, and so may each peer that some grant covers. So a
//! subscriber may take the key of a stream for the peer it stands for only if
//! nothing in the domain publishes there for others, and no other peer has a
//! grant for that key.
//!
//! A topic of teatro's own does not build. With
//! [`Silos`](teatro::system::Silos) a peer could make silos appear and vanish:
//!
//! ```compile_fail,E0080
//! # use teatro_postcard::Postcard;
//! # use teatro_router::border::Exports;
//! # use teatro_silo::{Host, Silo, SiloConfig, Standalone};
//! # use teatro_tokio::Tokio;
//! use teatro::system::{Silos, StreamApi};
//! # struct Node {
//! #     binding: Tokio,
//! #     config: SiloConfig,
//! #     streams: Host<StreamApi<Silos<u32>>, Self>,
//! # }
//! # impl Silo for Node {
//! #     type Binding = Tokio;
//! #     type Flavor = teatro_silo::binding::Shared;
//! #     type Cluster = Standalone;
//! #     fn binding(&self) -> &Tokio { &self.binding }
//! #     fn config(&self) -> &SiloConfig { &self.config }
//! # }
//! # teatro_silo::routes!(Node { StreamApi<Silos<u32>> => streams });
//! # fn main() {
//! let _ = Exports::<Node>::new().publish::<Silos<u32>, _>(Postcard);
//! # }
//! ```
//!
//! ## Codecs and hostile input
//!
//! A codec decodes bytes a stranger wrote. It runs in the task that proxies one
//! message, never in the turn of a session shard. So one that panics costs that
//! message alone: its peer gets no reply, and its session goes on.
//!
//! An overflow of the stack is not held back like that. A type that contains
//! itself recurses as deep as the bytes say under a codec without a limit on
//! depth, such as `Postcard` of teatro-postcard, and that aborts the process:
//! one frame ends the border. Such a type must bound its own depth while it is
//! deserialized, or be exported with a codec that has a limit, such as one over
//! `serde_json`, which stops at 128 levels by default, chosen per export.
//!
//! A [`local`](crate::local) border is stricter: there a panic ends the process.
//!
//! # Sessions
//!
//! A front hands each frame to the session shard of its
//! [`SessionKey`](crate::front::SessionKey), and the shard holds what the plugs
//! said:
//!
//! - How often the plugs are asked is in [when a plug is
//!   asked](crate::authenticate#when-a-plug-is-asked) and
//!   [decisions](crate::authorize#decisions).
//! - Credentials are good for
//!   [`Subject::renew_after`](crate::authenticate::Subject::renew_after). When
//!   that passes without a refresh, plus [`RouterConfig::refresh_grace`], the
//!   session closes: what it admitted is still answered, nothing new is
//!   admitted.
//! - A refresh drops the decisions, so narrower grants take effect at once.
//!
//! ## Limits
//!
//! [`RouterConfig`] bounds what a shard holds: its sessions, those being
//! authenticated, and the messages and frames of each. Its fields say what
//! counts and what happens at each bound. What goes beyond is refused as
//! [busy](crate::front::Refusal::Busy).
//!
//! **There is no bound per source**, as only the front knows where a peer comes
//! from. Peers who open sessions faster than about `authenticating_per_shard /
//! authenticating_yields_after` on a shard, 512 a second by default, can keep
//! others from authenticating there for as long as they keep it up. A front
//! that faces such peers has to limit each source itself.
//!
//! # Cutting a peer off
//!
//! An operator who takes a peer's rights away changes what the plugs read,
//! waits until that holds, and then calls [`reauthenticate`], on each border
//! silo of the domain. The other way round, a session may authenticate in
//! between, by what the plug still read.
//!
//! ```
//! use teatro::messaging::CallError;
//! use teatro_router::authenticate::Identity;
//! use teatro_router::border::{Reauthenticate, RouterConfig, SessionsApi, reauthenticate};
//! use teatro_router::front::{ChannelsOf, Reach};
//!
//! struct Home;
//!
//! async fn cut_off<S>(silo: &'static S, router: &RouterConfig, peer: Identity) -> Result<(), CallError>
//! where
//!     S: Reach<SessionsApi<ChannelsOf<S>, Home>, Reauthenticate>,
//! {
//!     // What the plugs read has changed by now.
//!     reauthenticate::<Home, S>(silo, router, Reauthenticate::Peer(peer)).await
//! }
//! ```
//!
//! Once it returned `Ok`, no session of that peer at this border of this silo
//! admits a frame before the authentication plug accepted its credentials anew,
//! in answer to a question asked since. [`reauthenticate`] says what becomes of
//! the session and of its frames.
//!
//! [`RouterConfig::reauthenticate_every`] does the same in time when nobody
//! calls it, or when the call fails. It is on by default, 5 minutes, counted
//! from the question to the authentication plug. A frame that came sooner and
//! waits for the authorisation plug may still be admitted up to
//! [`RouterConfig::plug_timeout`] later for each question, or
//! [`RouterConfig::person_timeout`] later when a person is asked, if no later
//! frame has the session authenticate again first.
//!
//! The first frame after that time has the plug asked again. Each period costs
//! one question to it per session, and one to the authorisation plug for each
//! message type in use. Set it well above what both take to answer, or a busy
//! session is asked again before its frames had their decision.
//!
//! A [`local`](crate::local) border needs neither: it asks about every frame.
//!
//! # Draining
//!
//! A [drain](teatro_silo::Running::drain) of the silo waits until the shards
//! answered everything they took before they heard of it: messages they
//! admitted, refreshes, and frames that wait for a plug, which are still
//! proxied if it lets them, also those of a session that authenticates again.
//! From the moment a shard hears of the drain it refuses all else as
//! [draining](crate::front::Refusal::Draining), also on open sessions and also
//! what waited in its mailbox. It never goes back, even when the drain's future
//! is dropped.
//!
//! The drain does not wait for the answer to a frame it had refused, and every
//! answer still has to be written to its peer. So drain the silo first, with
//! the front still running, and then stop the front gracefully.
//!
//! What a drain does with a plug that is slow or asks a person is in
//! [when nobody waits any more](crate::authorize#when-nobody-waits-any-more).
//!
//! # Several borders
//!
//! A silo may have several borders, such as one for devices that certificates
//! name and one for operators with tokens. A marker type of the application's
//! names each: the `B` of [`AuthenticateApi`](crate::authenticate::AuthenticateApi),
//! [`AuthorizeApi`](crate::authorize::AuthorizeApi) and [`SessionsApi`]. A silo
//! with one border names it too.
//!
//! Apart between borders are the plugs, the sessions with their capacities, the
//! [`Exports`] and the [`AttributeTable`](crate::authorize::AttributeTable). So
//! taking a peer's rights away at both takes a change to what each one's plugs
//! read and a [`reauthenticate`] for each. They share the grains behind the
//! router, what runs the tasks, and the drain. Plugs of the application's own
//! are apart only as far as what they read is.

pub use crate::config::RouterConfig;
pub use crate::exports::Exports;
pub use crate::exports::encoded_key;
pub use crate::session::Reauthenticate;
pub use crate::session::SessionsApi;
pub use crate::session::SessionsRef;
pub use crate::session::pin_sessions;
pub use crate::session::reauthenticate;
