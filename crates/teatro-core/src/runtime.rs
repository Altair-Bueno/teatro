//! The contract between grains and the runtimes that host them.
//!
//! Application code does not use this module directly: [`LocalDispatch`] and
//! [`DecodeRequest`] are generated for each grain and interface, codecs
//! implement [`Encode`] and [`Decode`], and the rest is implemented by
//! runtimes.
//!
//! # Rules every runtime follows
//!
//! - **Activation.** A virtual grain is activated from [`Default`] only when
//!   its store answers that it was never stored. A store that cannot read what
//!   it holds fails its turn, and the runtime never activates a grain whose
//!   load produced [`NoReply`](crate::NoReply): saving a default over
//!   unreadable state would erase it.
//! - **Response timeout.** Every awaited reply resolves to
//!   [`CallError::NoReply`](crate::CallError::NoReply) once a configured
//!   timeout passed since the call was made, including calls to capabilities:
//!   the call's wait for room counts. This also ends call cycles between grains
//!   in write turns, which can never be let in.
//! - **Refusals.** A call resolves to
//!   [`CallError::Refused`](crate::CallError::Refused), or comes back as
//!   [`Undelivered`](crate::Undelivered), only when its turn certainly never
//!   started and never will, whichever silos it passed through. When the
//!   runtime cannot tell, the call got no reply.
//! - **Time to live.** The remaining [`Message::TTL`](crate::Message::TTL) is
//!   decremented on the silo's monotonic clock while a request waits. A link
//!   bounds a frame's transit by it, but the receiving silo restarts the
//!   countdown from what was left when the frame left. Expired requests are
//!   answered with [`CallError::Refused`](crate::CallError::Refused), and never
//!   handled.
//! - **Versions.** A silo serves every message its interfaces know, whatever
//!   the version in the frame, and answers the rest with
//!   [`CallError::Refused`](crate::CallError::Refused). Given a choice of
//!   silos, the directory prefers one advertising a version at or above the
//!   caller's.

pub use crate::dispatch::Access;
#[doc(hidden)]
pub use crate::dispatch::After;
#[doc(hidden)]
pub use crate::dispatch::Also;
#[doc(hidden)]
pub use crate::dispatch::Declared;
pub use crate::dispatch::Dispatch;
#[doc(hidden)]
pub use crate::dispatch::Embed;
#[doc(hidden)]
pub use crate::dispatch::First;
#[doc(hidden)]
pub use crate::dispatch::Holds;
pub use crate::dispatch::LocalDispatch;
#[doc(hidden)]
pub use crate::dispatch::LocalServe;
pub use crate::dispatch::Mailboxes;
#[doc(hidden)]
pub use crate::dispatch::Pick;
#[doc(hidden)]
pub use crate::dispatch::Reads;
pub use crate::dispatch::Respond;
#[doc(hidden)]
pub use crate::dispatch::Serve;
#[doc(hidden)]
pub use crate::dispatch::Writes;
use crate::grain::Activated;
use crate::grain::GrainId;
use crate::grain::GrainInterface;
#[doc(hidden)]
pub use crate::mail::DecodeMail;
#[doc(hidden)]
pub use crate::mail::DecodeRequest;
#[doc(hidden)]
pub use crate::mail::Decodes;
#[doc(hidden)]
pub use crate::mail::EncodeMail;
#[doc(hidden)]
pub use crate::mail::EncodeRequest;
use crate::placement::Capability;
#[doc(hidden)]
pub use crate::wire::Acknowledgement;
#[doc(hidden)]
pub use crate::wire::Catalog;
#[doc(hidden)]
pub use crate::wire::Codec;
#[doc(hidden)]
pub use crate::wire::Crosses;
#[doc(hidden)]
pub use crate::wire::Decode;
#[doc(hidden)]
pub use crate::wire::DecodeError;
#[doc(hidden)]
pub use crate::wire::Encode;
#[doc(hidden)]
pub use crate::wire::Fingerprint;
#[doc(hidden)]
pub use crate::wire::MessageInfo;
#[doc(hidden)]
pub use crate::wire::Reach;

/// What a silo hosts, as seen by placement.
pub trait Capabilities {
    /// Whether the silo hosts the capability grain `id`.
    fn hosts<C: Capability>(&self, id: &GrainId<C>) -> bool;

    /// Whether the grain `id` may live on the silo: it hosts the interface,
    /// rather than only reaching grains of it on other silos, and the
    /// placement of the interface allows `id` there.
    fn may_host<J: GrainInterface>(&self, id: &GrainId<J>) -> bool;
}

/// The [`Activated`] message, delivered as the first turn of an activation
/// of a grain whose interface accepts it.
#[must_use]
pub const fn activated() -> Activated {
    Activated::new()
}
