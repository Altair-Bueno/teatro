//! What every silo of the cluster agrees on to read each other's frames.

use bytes::Bytes;
use serde::Serialize;
use serde::de::DeserializeOwned;
use teatro::runtime::Codec;
use teatro::runtime::Decode;
use teatro::runtime::Encode;
use teatro_silo::Cluster;
use teatro_tonic::Peer;

/// Encodes with postcard whatever serde can: frames and stored grains.
#[derive(Debug, Clone, Copy, Default)]
pub struct Postcard;

impl Codec for Postcard {
    type Error = postcard::Error;
}

impl<T: Serialize + ?Sized> Encode<T> for Postcard {
    fn encode(&self, value: &T, buf: &mut [u8]) -> Result<usize, postcard::Error> {
        postcard::to_slice(value, buf).map(|written| written.len())
    }
}

impl<T: DeserializeOwned> Decode<T> for Postcard {
    fn decode(&self, bytes: &[u8]) -> Result<T, postcard::Error> {
        postcard::from_bytes(bytes)
    }
}

/// The cluster of the example: postcard over gRPC.
#[derive(Debug)]
pub enum Hvac {}

impl Cluster for Hvac {
    type Codec = Postcard;
    type Buffer = Bytes;
    type Peer = Peer;
}
