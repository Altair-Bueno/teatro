//! A persistent channel with a codec of its own in a silo of a cluster.
#[path = "grains/mod.rs"]
mod grains;
use grains::*;

teatro_silo::silo! {
    struct Node on TokioLocal in NatsCluster<Postcard> {
        outbox: channel in Postcard,
    }
}

fn main() {}
