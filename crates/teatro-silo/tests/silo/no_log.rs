//! A persistent channel without a log.
#[path = "grains/mod.rs"]
mod grains;
use grains::*;

teatro_silo::silo! {
    struct Node on TokioLocal {
        outbox: channel in teatro_silo::cluster::Unencoded,
    }
}

fn main() {}
