//! Writing a front for another protocol.
//!
//! A front, also called a border binding, speaks a protocol with peers. It
//! reads each frame, names its session, hands it to the router as an
//! [`Inbound`] with the peer's
//! [`Credentials`](crate::authenticate::Credentials), and writes the
//! [`Answer`] back. `teatro-router-tonic` (gRPC, peers known by client
//! certificates) and `teatro-router-http` (HTTP, bearer tokens) are fronts.
//!
//! # Handing over a frame
//!
//! The [sessions](crate::border::SessionsApi) of a border are spread over
//! shards. [`shard_of`] says which one keeps a session. The answer comes back
//! on the channel the frame came with, once.
//!
//! A front whose peers may wait for an outcome, as the gRPC one of
//! `teatro-router-tonic`, keeps the continuation to itself and hands the
//! message over as a call.
//!
//! ```
//! use teatro::grain::GrainId;
//! use teatro_router::authenticate::Credentials;
//! use teatro_router::border::{RouterConfig, SessionsApi};
//! use teatro_router::front::{
//!     Answer, Border, ChannelsOf, Inbound, OutsideFrame, Reach, SessionKey, shard_of,
//! };
//! use teatro_silo::{Capacity, Channels, SiloHandle};
//!
//! /// Names the border.
//! struct Home;
//!
//! async fn hand_over<S>(
//!     silo: &SiloHandle<S>,
//!     router: &RouterConfig,
//!     session: SessionKey,
//!     token: Vec<u8>,
//!     frame: OutsideFrame,
//! ) -> Option<Answer>
//! where
//!     S: Border<Home> + Reach<SessionsApi<ChannelsOf<S>, Home>, Inbound<ChannelsOf<S>>>,
//! {
//!     let (answer, mut answered) = ChannelsOf::<S>::channel(Capacity::ONE);
//!     let shard = GrainId::new(shard_of(&session, router.session_shards));
//!     let inbound = Inbound {
//!         session,
//!         credentials: Some(Credentials::bearer(token)),
//!         frame,
//!         interactive: false,
//!         answer,
//!     };
//!     S::tell(silo, shard, inbound).await.ok()?;
//!     ChannelsOf::<S>::recv(&mut answered).await
//! }
//! ```
//!
//! A [`local`](crate::local) border has no shards: a front sends it
//! [`Arrived`](crate::local::Arrived).
//!
//! # Session keys
//!
//! A [`SessionKey`] is the link to the peer, or a digest of the token for a
//! front without connections, such as HTTP. Frames under one key share one
//! subject and its grants. The router does not compare the credentials of a
//! later frame with those the session was opened with: it takes whoever sends
//! under the key for that peer. So a key has to cover
//! [who vouched](crate::authenticate::Credentials::vouched) and for whom. **Two
//! peers behind one front must never share a key**, such as one named after the
//! link to a bus or a proxy that several of them go through.
//!
//! # What a front has to do
//!
//! The router takes the front's word for what it does not check, as
//! [trust](crate::border#trust) tells. So a front
//!
//! - keeps third parties from replaying frames, or reports credentials as not
//!   [replay protected](crate::authenticate::Credentials::replay_protected). It
//!   leaves credentials out of an [`Inbound`] only for a frame that cannot be
//!   replayed;
//! - says who [vouched](crate::authenticate#what-a-front-vouches-for), and no
//!   more than it checked;
//! - refuses TLS early data for bearer tokens;
//! - limits how much one source sends and how often it opens sessions;
//! - on shutdown, lets the silo [drain](crate::border#draining) first, and only
//!   then stops.
//!
//! # Refreshing and closing
//!
//! Send [`Refresh`] when a peer brings fresh credentials, and [`Close`] when it
//! disconnects. A refresh keeps the identity, drops the session's decisions and
//! is answered with [`Answer::Taken`]. A refused one leaves the session as it
//! was. A session asks the authentication plug one thing at a time, so a
//! refresh is refused as busy while another is under way, or while the session
//! authenticates again.
//!
//! [`Refresh::extends`] says whether the peer goes on under the same session
//! key, as on a connection, or whether its old credentials keep naming the
//! session, as a token over HTTP does. With `true`, later frames bring the
//! fresh credentials or none: a session authenticates again with what its
//! frames bring, so old ones would undo the refresh. With `false` the session
//! never outlives the old credentials.
//!
//! # Answers
//!
//! [`Answer::Undelivered`] and [`Refusal::Draining`] mean that the message did
//! not run. After [`Answer::NoReply`] it may have. Tell a peer a
//! [`Refusal`] as your protocol does, and no more than it says.

pub use crate::exports::Answer;
pub use crate::exports::ChannelsOf;
#[doc(hidden)]
pub use crate::exports::Exported;
pub use crate::exports::Reach;
pub use crate::exports::Refusal;
pub use crate::session::Border;
pub use crate::session::Close;
pub use crate::session::Inbound;
pub use crate::session::OutsideFrame;
pub use crate::session::Refresh;
pub use crate::session::Report;
#[doc(hidden)]
pub use crate::session::Reported;
pub use crate::session::SessionKey;
pub use crate::session::shard_of;
