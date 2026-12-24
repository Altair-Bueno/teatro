//! Codecs, and the identities of interfaces and messages on the wire.

use core::error::Error;
use core::fmt;

use crate::grain::GrainInterface;
use crate::grain::Message;
pub use crate::identity::Catalog;
pub use crate::identity::Fingerprint;
pub use crate::identity::InterfaceId;
pub use crate::identity::MessageInfo;
pub use crate::identity::Reach;
use crate::mail::Decodes;
use crate::messaging::CallError;

/// A wire format. Its failures stay inside the runtime: grains only ever see
/// [`Undelivered`](crate::Undelivered), [`CallError`] or
/// [`NoReply`](crate::NoReply).
pub trait Codec {
    /// Why encoding or decoding failed.
    type Error;
}

/// Encodes values of type `T` into a caller-supplied buffer.
///
/// Codecs implement it for every type they support, typically with a blanket
/// impl over their serialisation trait. A runtime's messaging context
/// requires it for the messages and keys it sends, so a silo whose codec
/// cannot encode a message cannot register a grain that sends it:
///
/// ```compile_fail,E0277
/// use teatro_core::runtime::{Codec, Encode};
///
/// struct Bytes;
/// impl Codec for Bytes {
///     type Error = ();
/// }
/// impl Encode<[u8]> for Bytes {
///     fn encode(&self, value: &[u8], buf: &mut [u8]) -> Result<usize, ()> {
///         buf.get_mut(..value.len()).ok_or(())?.copy_from_slice(value);
///         Ok(value.len())
///     }
/// }
///
/// // What a messaging context does with every message it sends remotely.
/// fn over_the_wire<D: Encode<M>, M>(codec: &D, msg: &M) {
///     let _ = codec.encode(msg, &mut [0; 64]);
/// }
///
/// // A handle to an in-process resource has no encoding.
/// struct Handoff(std::rc::Rc<()>);
/// over_the_wire(&Bytes, &Handoff(std::rc::Rc::new(())));
/// ```
pub trait Encode<T: ?Sized>: Codec {
    /// Write `value` into `buf` and return the number of bytes written.
    ///
    /// # Errors
    ///
    /// Fails if `value` cannot be represented or `buf` is too small.
    fn encode(&self, value: &T, buf: &mut [u8]) -> Result<usize, Self::Error>;
}

/// Decodes values of type `T` from a byte slice.
///
/// A type that contains itself can overflow the stack while it is decoded,
/// which aborts the process, unless it or the codec bounds its depth.
pub trait Decode<T>: Codec {
    /// Read a `T` from `bytes`.
    ///
    /// # Errors
    ///
    /// Fails if `bytes` is not a valid encoding of `T`.
    fn decode(&self, bytes: &[u8]) -> Result<T, Self::Error>;
}

/// What becomes known of a request whose sender asked only whether it was
/// handled, once a turn took it: it stands for the turn's reply, which is
/// dropped where the turn ran, so that neither its size nor its encoding
/// matters.
///
/// A request no turn took gets a [`CallError`] instead, which tells whether
/// that is certain. An interface reads one from the outcome of such a request
/// with `#[outcome(M, acknowledged)]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Acknowledgement {
    /// The turn handled it.
    Handled,
    /// The turn ended without that: it failed, or what it changed could not
    /// be saved, or was saved too late to count. It runs no more.
    Failed,
}

impl Acknowledgement {
    /// How it crosses silos, whatever their codec.
    #[must_use]
    pub const fn as_bytes(self) -> &'static [u8] {
        match self {
            Self::Handled => &[0],
            Self::Failed => &[1],
        }
    }

    /// The acknowledgement `bytes` carried; [`CallError::NoReply`] when they
    /// are none, as nobody can tell then what became of the request.
    ///
    /// # Errors
    ///
    /// [`CallError::NoReply`], when `bytes` are not from
    /// [`as_bytes`](Self::as_bytes).
    pub const fn from_bytes(bytes: &[u8]) -> Result<Self, CallError> {
        match bytes {
            [0] => Ok(Self::Handled),
            [1] => Ok(Self::Failed),
            _ => Err(CallError::NoReply),
        }
    }
}

/// Message `Self` may reach a grain of interface `I` on another silo:
/// [`Decodes`] seen from the message. A bound on the message rather than
/// the interface, so that the interface's messages do not decide which
/// message a call sends before its argument does.
pub trait Crosses<I: GrainInterface>: Message {}

impl<M: Message, I: Decodes<M>> Crosses<I> for M {}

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
