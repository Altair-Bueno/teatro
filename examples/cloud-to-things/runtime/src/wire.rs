//! What every silo of the cluster agrees on to read each other's frames.

use bytes::Bytes;
use teatro_postcard::Postcard;
use teatro_silo::Cluster;
use teatro_tonic::Peer;

/// The cluster of the example: postcard over gRPC.
#[derive(Debug)]
pub enum Hvac {}

impl Cluster for Hvac {
    type Codec = Postcard;
    type Buffer = Bytes;
    type Peer = Peer;
}
