//! Two fields of one interface.
#[path = "grains/mod.rs"]
mod grains;
use grains::*;

teatro_silo::silo! {
    struct Node on TokioLocal {
        hellos: stored HelloApi => Hello in MemoryStores,
        others: remote HelloApi,
    }
}

fn main() {}
