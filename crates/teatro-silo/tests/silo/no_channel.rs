//! A field that goes through a channel the silo has not.
#[path = "grains/mod.rs"]
mod grains;
use grains::*;

teatro_silo::silo! {
    struct Node on TokioLocal {
        hellos: stored HelloApi => Hello in MemoryStores through outbox,
    }
}

fn main() {}
