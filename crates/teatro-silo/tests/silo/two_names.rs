//! Two fields of one interface, under two names.
#[path = "grains/mod.rs"]
mod grains;
use grains::*;

type Alias = HelloApi;

teatro_silo::silo! {
    struct Node on TokioLocal {
        hellos: stored HelloApi => Hello in MemoryStores,
        others: remote Alias,
    }
}

fn main() {}
