//! The [`Serde`] codec: the messages, keys and stored grains of teatro in any
//! format that serde has a serializer and a deserializer for.
//!
//! teatro re-exports no codec. Add this crate next to `teatro`, and name a
//! [`Serde`] where a codec is asked for, such as a cluster's `Codec` or a
//! store that writes bytes. Pick it for a format you already use, one that
//! writes field names such as JSON, or one that limits how deeply a value
//! nests. `teatro-postcard` is smaller, and `no_std`; this crate needs `std`.
//!
//! # Plugging in a format
//!
//! Give [`Serde::new`] a function that makes the format's serializer and one
//! that makes its deserializer. For JSON:
//!
//! ```
//! use std::io::Write;
//!
//! use teatro::wire::Decode as _;
//! use teatro::wire::Encode as _;
//! use teatro_serde::Serde;
//!
//! /// The codec's type, for where one has to be named.
//! type Json = Serde<
//!     fn(&mut dyn Write) -> serde_json::Serializer<&mut dyn Write>,
//!     fn(&[u8]) -> serde_json::Deserializer<serde_json::de::SliceRead<'_>>,
//! >;
//!
//! const JSON: Json = Serde::new(
//!     |out| serde_json::Serializer::new(out),
//!     |bytes| serde_json::Deserializer::from_slice(bytes),
//! );
//!
//! let mut buf = [0; 32];
//! let written = JSON.encode(&(7, "seven"), &mut buf)?;
//! let read: (u8, String) = JSON.decode(&buf[..written])?;
//! assert_eq!(read, (7, String::from("seven")));
//! # Ok::<(), teatro_serde::Error<serde_json::Error, serde_json::Error>>(())
//! ```
//!
//! Closures will do where the codec's type is written down, as it is for
//! `JSON`; where none is, write plain functions. `serde_json::Serializer::new`
//! itself does not fit, since each function must work for a buffer of any
//! lifetime.
//!
//! [`ToSerializer`] and [`ToDeserializer`] are the bounds on those two
//! functions, and [`Error`] says which side of the codec failed.
//!
//! # What a format has to do
//!
//! - **Serializers.** Those that serde drives through `&mut S` and that write
//!   to an [`io::Write`](std::io::Write) fit.
//! - **Deserializers.** Those that serde drives through `&mut D` and that read
//!   from a byte slice fit.
//! - **Writing everything at once.** Nothing is flushed or finished after the
//!   value is serialized, so the serializer must have written all of it by
//!   then.
//! - **Leftover bytes** after the value are ignored, as teatro-postcard does.
//! - **Depth.** How deeply a value may nest is up to the format: `serde_json`
//!   stops at 128 levels by default. A format without a limit can overflow the
//!   stack on a type that contains itself, which aborts the process.
//!
//! # Reading values of another version
//!
//! A silo of another version reads your messages during a rolling deployment,
//! and a newer build reads what an older one stored. teatro promises nothing
//! about either: it is up to the format and the types.
//!
//! - In a format that writes field names, such as JSON, serde's rules apply. An
//!   unknown field is ignored unless the type says `deny_unknown_fields`. A
//!   missing field fails, unless it is an `Option` or has `default`.
//! - A format that writes no names reads fields by position, as `rmp-serde`
//!   does with its default settings. Removing, reordering or retyping a field
//!   can then give a wrong value without an error.
//!
//! `Encodings` of `teatro-test` turns a change of the bytes of sample values
//! into a failing snapshot test.

use core::fmt;
use std::io::Write;

use serde::Deserializer;
use serde::Serialize;
use serde::Serializer;
use serde::de::DeserializeOwned;
use teatro_core::runtime::Codec;
use teatro_core::runtime::Decode;
use teatro_core::runtime::Encode;

/// A function that makes a serializer writing to an output of lifetime `'a`.
///
/// Every function of that shape implements it. Generic code names it to bound
/// a [`Serde`].
pub trait ToSerializer<'a> {
    /// Why the serializer fails.
    type Error;

    /// Serializes `value` into `out`.
    ///
    /// # Errors
    ///
    /// Fails as the serializer does.
    fn serialize_into<T>(&self, value: &T, out: &'a mut dyn Write) -> Result<(), Self::Error>
    where
        T: Serialize + ?Sized;
}

impl<'a, E, F, S> ToSerializer<'a> for F
where
    F: Fn(&'a mut dyn Write) -> S,
    for<'s> &'s mut S: Serializer<Error = E>,
{
    type Error = E;

    fn serialize_into<T>(&self, value: &T, out: &'a mut dyn Write) -> Result<(), E>
    where
        T: Serialize + ?Sized,
    {
        value.serialize(&mut self(out)).map(drop)
    }
}

/// A function that makes a deserializer reading bytes of lifetime `'a`.
///
/// Every function of that shape implements it. Generic code names it to bound
/// a [`Serde`].
pub trait ToDeserializer<'a> {
    /// Why the deserializer fails.
    type Error;

    /// Deserializes a `T` from `bytes`.
    ///
    /// # Errors
    ///
    /// Fails as the deserializer does.
    fn deserialize_from<T: DeserializeOwned>(&self, bytes: &'a [u8]) -> Result<T, Self::Error>;
}

impl<'a, E, F, D> ToDeserializer<'a> for F
where
    F: Fn(&'a [u8]) -> D,
    for<'d> &'d mut D: Deserializer<'a, Error = E>,
{
    type Error = E;

    fn deserialize_from<T: DeserializeOwned>(&self, bytes: &'a [u8]) -> Result<T, E> {
        T::deserialize(&mut self(bytes))
    }
}

/// Why a [`Serde`] failed: which side did, with the format's own error as the
/// [`source`](core::error::Error::source).
#[derive(Debug)]
pub enum Error<SE, DE> {
    /// The value could not be encoded, for example because the format cannot
    /// hold it or the buffer is too small.
    Encode(SE),
    /// The bytes could not be decoded.
    Decode(DE),
}

impl<SE, DE> fmt::Display for Error<SE, DE> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Encode(_) => "could not encode",
            Self::Decode(_) => "could not decode",
        })
    }
}

impl<SE, DE> core::error::Error for Error<SE, DE>
where
    SE: core::error::Error + 'static,
    DE: core::error::Error + 'static,
{
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::Encode(error) => Some(error),
            Self::Decode(error) => Some(error),
        }
    }
}

/// Encodes with the serializer that `S` makes and decodes with the
/// deserializer that `D` makes.
///
/// The [crate docs](crate#plugging-in-a-format) show how to make one and name
/// its type.
#[derive(Clone, Copy)]
pub struct Serde<S, D> {
    serializer: S,
    deserializer: D,
}

impl<S, D> Serde<S, D>
where
    S: for<'a> ToSerializer<'a>,
    D: for<'a> ToDeserializer<'a>,
{
    /// The codec of the format whose serializer `serializer` makes and whose
    /// deserializer `deserializer` makes.
    pub const fn new(serializer: S, deserializer: D) -> Self {
        Self {
            serializer,
            deserializer,
        }
    }
}

// Not derived, since function items are not `Debug`.
impl<S, D> fmt::Debug for Serde<S, D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Serde").finish_non_exhaustive()
    }
}

impl<S, D> Codec for Serde<S, D>
where
    S: ToSerializer<'static>,
    D: ToDeserializer<'static>,
{
    type Error = Error<<S as ToSerializer<'static>>::Error, <D as ToDeserializer<'static>>::Error>;
}

impl<S, D, SE, DE, T> Encode<T> for Serde<S, D>
where
    S: for<'a> ToSerializer<'a, Error = SE>,
    D: ToDeserializer<'static, Error = DE>,
    T: Serialize + ?Sized,
{
    fn encode(&self, value: &T, buf: &mut [u8]) -> Result<usize, Self::Error> {
        let room = buf.len();
        // Writing to a slice moves it past what was written.
        let mut left = buf;
        self.serializer
            .serialize_into(value, &mut left)
            .map_err(Error::Encode)?;
        Ok(room - left.len())
    }
}

impl<S, D, SE, DE, T> Decode<T> for Serde<S, D>
where
    S: ToSerializer<'static, Error = SE>,
    D: for<'a> ToDeserializer<'a, Error = DE>,
    T: DeserializeOwned,
{
    fn decode(&self, bytes: &[u8]) -> Result<T, Self::Error> {
        self.deserializer
            .deserialize_from(bytes)
            .map_err(Error::Decode)
    }
}
