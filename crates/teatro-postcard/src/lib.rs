//! The [`Postcard`] codec for teatro: a compact binary format for frames, keys
//! and stored grains, for any type serde can encode.
//!
//! A protocol is a choice of the user, so teatro re-exports no codec: add this
//! crate next to `teatro`, and name [`Postcard`] where a codec is asked for.
#![no_std]

use serde::Serialize;
use serde::de::DeserializeOwned;
use teatro_core::runtime::Codec;
use teatro_core::runtime::Decode;
use teatro_core::runtime::Encode;

/// Encodes with [postcard] whatever serde can: frames, keys and
/// stored grains.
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
