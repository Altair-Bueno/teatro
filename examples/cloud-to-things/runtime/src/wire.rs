//! What every silo of the cluster agrees on to read each other's frames.

use bytes::Bytes;
use teatro_postcard::Postcard;
use teatro_silo::cluster::Framed;
use teatro_tonic::Peer;

/// The cluster of the example: postcard over gRPC.
pub type Hvac = Framed<Postcard, Bytes, Peer>;
