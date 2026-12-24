//! The [`Postcard`] codec: a small binary format for the messages, keys and
//! stored grains of teatro.
//!
//! teatro re-exports no codec. Add this crate next to `teatro`, and name
//! [`Postcard`] where a codec is asked for, such as a cluster's `Codec` or a
//! store that writes bytes. It is `no_std` and takes any type that serde can
//! encode and that needs no field names to be read back. Pick `teatro-serde`
//! instead for a format that writes field names, such as JSON, or one that
//! limits how deeply a value nests.
//!
//! # Example
//!
//! ```
//! use serde::Deserialize;
//! use serde::Serialize;
//! use teatro::wire::Decode as _;
//! use teatro::wire::Encode as _;
//! use teatro_postcard::Postcard;
//!
//! #[derive(Serialize, Deserialize, Debug, PartialEq)]
//! struct Reading {
//!     sensor: u32,
//!     celsius: i16,
//! }
//!
//! let sent = Reading { sensor: 7, celsius: -3 };
//! let mut buf = [0; 16];
//! let written = Postcard.encode(&sent, &mut buf).unwrap();
//! let read: Reading = Postcard.decode(&buf[..written]).unwrap();
//! assert_eq!(read, sent);
//! ```
//!
//! # Reading values of another version
//!
//! A silo of another version reads your messages during a rolling deployment,
//! and a newer build reads what an older one stored. teatro promises nothing
//! about either: it is up to the types and this format. Postcard writes the
//! values in order, without names or tags, so:
//!
//! - Removing, reordering or retyping a field or an enum variant changes what
//!   the bytes mean. They may decode into a wrong value without an error.
//! - A field added after everything else in the value is skipped by an older
//!   reader. A newer reader fails to decode the older bytes.
//! - A variant added at the end of an enum fails to decode in an older reader.
//!
//! `Encodings` of `teatro-test` turns a change of the bytes of sample values
//! into a failing snapshot test.
//!
//! # Limits
//!
//! - Types that need the format to describe itself do not work: serde's
//!   untagged and internally tagged enums, and `flatten`.
//! - There is no limit on depth, see [`Postcard`].
#![no_std]

use serde::Serialize;
use serde::de::DeserializeOwned;
use teatro_core::runtime::Codec;
use teatro_core::runtime::Decode;
use teatro_core::runtime::Encode;

/// The [postcard] format as a teatro codec, see the [crate docs](crate).
///
/// # Types that contain themselves
///
/// Postcard has no limit on depth, so a type that contains itself, such as a
/// list of `Option<Box<Self>>`, recurses as deep as the bytes say, and a
/// small frame can overflow the stack. That aborts the process, and nothing
/// can catch it. A recursive type must bound its own depth while it is
/// deserialized, or travel in a codec that has a limit, such as one over
/// `serde_json`, which stops at 128 levels by default.
#[derive(Debug, Clone, Copy, Default)]
pub struct Postcard;

impl Codec for Postcard {
    type Error = ::postcard::Error;
}

impl<T: Serialize + ?Sized> Encode<T> for Postcard {
    fn encode(&self, value: &T, buf: &mut [u8]) -> Result<usize, ::postcard::Error> {
        ::postcard::to_slice(value, buf).map(|written| written.len())
    }
}

impl<T: DeserializeOwned> Decode<T> for Postcard {
    fn decode(&self, bytes: &[u8]) -> Result<T, ::postcard::Error> {
        ::postcard::from_bytes(bytes)
    }
}
