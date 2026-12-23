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

use core::error::Error;
use core::fmt;

use crate::Activated;
pub use crate::capability::Capabilities;
pub use crate::grain::Access;
pub use crate::grain::After;
pub use crate::grain::Also;
pub use crate::grain::Declared;
pub use crate::grain::Dispatch;
pub use crate::grain::Embed;
pub use crate::grain::First;
pub use crate::grain::Holds;
pub use crate::grain::LocalDispatch;
pub use crate::grain::LocalServe;
pub use crate::grain::Mailboxes;
pub use crate::grain::Pick;
pub use crate::grain::Reads;
pub use crate::grain::Respond;
pub use crate::grain::Serve;
pub use crate::grain::Writes;
pub use crate::identity::Catalog;
pub use crate::identity::Fingerprint;
pub use crate::identity::MessageInfo;
pub use crate::identity::Reach;
#[cfg(feature = "postcard")]
pub use crate::postcard::Postcard;
pub use crate::wire::Acknowledgement;
pub use crate::wire::Codec;
pub use crate::wire::Crosses;
pub use crate::wire::Decode;
pub use crate::wire::DecodeMail;
pub use crate::wire::DecodeRequest;
pub use crate::wire::Decodes;
pub use crate::wire::Encode;
pub use crate::wire::EncodeMail;
pub use crate::wire::EncodeRequest;

/// The [`Activated`] message, delivered as the first turn of an activation
/// of a grain whose interface accepts it.
#[must_use]
pub const fn activated() -> Activated {
    Activated::new()
}

/// Why an incoming frame could not become a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DecodeError<E> {
    /// The interface does not accept a message with this fingerprint.
    UnknownMessage,
    /// The payload is not a valid encoding of the message.
    Codec(E),
}

impl<E: fmt::Display> fmt::Display for DecodeError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownMessage => f.write_str("unknown message"),
            Self::Codec(e) => write!(f, "invalid payload: {e}"),
        }
    }
}

impl<E: Error + 'static> Error for DecodeError<E> {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::UnknownMessage => None,
            Self::Codec(e) => Some(e),
        }
    }
}
