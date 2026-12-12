//! The contract between grains and the runtimes that host them.
//!
//! Application code does not use this module directly: [`LocalDispatch`] and
//! [`DecodeRequest`] are generated for each grain and interface, codecs
//! implement [`Encode`] and [`Decode`], and the rest is implemented by
//! runtimes.

use core::error::Error;
use core::fmt;

pub use crate::capability::Capabilities;
pub use crate::grain::{Access, Dispatch, LocalDispatch, Respond};
pub use crate::identity::Fingerprint;
pub use crate::wire::{Codec, Decode, DecodeRequest, Encode};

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
