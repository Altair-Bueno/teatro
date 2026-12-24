//! How messages cross from one silo to another.
//!
//! Grains need nothing from here. Open this module to write a codec, to check
//! what your interfaces show on the wire, or to write a runtime.
//!
//! # Writing a codec
//!
//! A codec turns messages, replies and keys into bytes and back.
//! teatro-postcard has one for types with serde. For another format, implement
//! [`Codec`], and [`Encode`] and [`Decode`] for every type it supports:
//!
//! ```
//! use teatro::wire::{Codec, Decode, Encode};
//!
//! pub struct LittleEndian;
//!
//! #[derive(Debug)]
//! pub struct WrongSize;
//!
//! impl Codec for LittleEndian {
//!     type Error = WrongSize;
//! }
//!
//! impl Encode<u32> for LittleEndian {
//!     fn encode(&self, value: &u32, buf: &mut [u8]) -> Result<usize, WrongSize> {
//!         *buf.first_chunk_mut().ok_or(WrongSize)? = value.to_le_bytes();
//!         Ok(4)
//!     }
//! }
//!
//! impl Decode<u32> for LittleEndian {
//!     fn decode(&self, bytes: &[u8]) -> Result<u32, WrongSize> {
//!         bytes.try_into().map(u32::from_le_bytes).map_err(|_| WrongSize)
//!     }
//! }
//!
//! let mut buf = [0; 8];
//! let written = LittleEndian.encode(&7, &mut buf).unwrap();
//! assert_eq!(LittleEndian.decode(&buf[..written]).unwrap(), 7);
//! ```
//!
//! Its errors stay in the runtime. Grains see the failures of
//! [`messaging`](crate::messaging#what-a-failure-means) instead.
//!
//! # What names a message
//!
//! Silos know interfaces and messages by a [`Fingerprint`], a hash of their
//! names. The name of a message is that of its interface and its method, such
//! as `doc.lamp.switch`, unless you give it another. So renaming either one is
//! a new message to the other silos, and renaming a field is not, though the
//! codec may mind.
//!
//! [`Catalog`] lists the messages of an interface, for a test that notices such
//! a change. teatro-test makes a snapshot of it.
//!
//! ```
//! use teatro::wire::{Catalog, Reach};
//!
//! #[teatro::interface(name = "doc.lamp", version = 1, key = u8, placement = teatro::placement::Anywhere)]
//! pub trait LampApi {
//!     fn switch(on: bool);
//!     #[query]
//!     fn lit() -> bool;
//! }
//!
//! let lit = &LampApi::MESSAGES[1];
//! assert_eq!(lit.name(), "doc.lamp.lit");
//! assert_eq!(lit.reach(), Reach::Request);
//! assert!(lit.read() && lit.replies());
//! ```
//!
//! The version of an interface is not part of its fingerprint. Silos with
//! different versions of it still understand the messages that both know.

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

/// A wire format. It says which types it supports with [`Encode`] and
/// [`Decode`].
///
/// See [writing a codec](crate::wire#writing-a-codec).
pub trait Codec {
    /// Why it could not encode or decode a value. Grains never see it.
    type Error;
}

/// Writes values of type `T` into a buffer.
///
/// A silo can only host a grain that sends messages to other silos if its codec
/// encodes them. A type without an encoding does not compile there:
///
/// ```compile_fail,E0277
/// use teatro::wire::{Codec, Encode};
///
/// struct Bytes;
///
/// impl Codec for Bytes {
///     type Error = ();
/// }
///
/// impl Encode<[u8]> for Bytes {
///     fn encode(&self, value: &[u8], buf: &mut [u8]) -> Result<usize, ()> {
///         buf.get_mut(..value.len()).ok_or(())?.copy_from_slice(value);
///         Ok(value.len())
///     }
/// }
///
/// fn send<M>(codec: &impl Encode<M>, msg: &M) {
///     let _ = codec.encode(msg, &mut [0; 64]);
/// }
///
/// struct Handle(std::rc::Rc<()>);
/// send(&Bytes, &Handle(std::rc::Rc::new(())));
/// ```
pub trait Encode<T: ?Sized>: Codec {
    /// Write `value` at the start of `buf`, and return the number of bytes
    /// written.
    ///
    /// # Errors
    ///
    /// Fails if `value` cannot be represented or `buf` is too small.
    fn encode(&self, value: &T, buf: &mut [u8]) -> Result<usize, Self::Error>;
}

/// Reads values of type `T` from bytes.
///
/// The bytes come from other silos. Bound the depth of a type that contains
/// itself, in the type or the codec: decoding one too deep overflows the stack,
/// which aborts the process.
pub trait Decode<T>: Codec {
    /// Read a `T` from `bytes`.
    ///
    /// # Errors
    ///
    /// Fails if `bytes` is not a valid encoding of `T`.
    fn decode(&self, bytes: &[u8]) -> Result<T, Self::Error>;
}

/// Whether a turn handled a request, for a sender that does not want its reply.
///
/// The reply is dropped on the silo that ran the turn, so it need not have an
/// encoding. An interface takes one with `#[outcome(M, acknowledged)]`. If no
/// turn took the request, the sender gets a [`CallError`] instead.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Acknowledgement {
    /// The turn handled it.
    Handled,
    /// The turn ended without handling it: it failed, or its change could not
    /// be saved, or not in time. It does not run again.
    Failed,
}

impl Acknowledgement {
    /// Its bytes on the wire, the same with every codec.
    #[must_use]
    pub const fn as_bytes(self) -> &'static [u8] {
        match self {
            Self::Handled => &[0],
            Self::Failed => &[1],
        }
    }

    /// The acknowledgement with these bytes.
    ///
    /// # Errors
    ///
    /// [`CallError::NoReply`] if `bytes` are not from
    /// [`as_bytes`](Self::as_bytes), as nobody can tell then what became of the
    /// request.
    pub const fn from_bytes(bytes: &[u8]) -> Result<Self, CallError> {
        match bytes {
            [0] => Ok(Self::Handled),
            [1] => Ok(Self::Failed),
            _ => Err(CallError::NoReply),
        }
    }
}

/// A message that may reach a grain of `I` on another silo.
///
/// Those marked `#[silo_only]`, and private ones without a `#[message(name)]`,
/// may not. For runtimes, which bound the messages they send with it.
pub trait Crosses<I: GrainInterface>: Message {}

impl<M: Message, I: Decodes<M>> Crosses<I> for M {}

/// Why a frame from another silo is not a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DecodeError<E> {
    /// The interface has no message with this fingerprint that other silos may
    /// send.
    UnknownMessage,
    /// The codec could not read the message.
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
