use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::wire::Codec;
use crate::wire::Decode;
use crate::wire::Encode;

/// Encodes with [postcard](::postcard) whatever serde can: frames, keys and
/// stored grains.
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
