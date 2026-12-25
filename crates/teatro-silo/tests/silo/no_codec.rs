//! A persistent channel that does not say how it encodes what it keeps.
#[path = "grains/mod.rs"]
mod grains;
use grains::*;

teatro_silo::silo! {
    struct Node on TokioLocal {
        outbox: channel,
    }
}

fn main() {}
