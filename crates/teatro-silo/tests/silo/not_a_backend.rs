//! A cluster that is joined with what joins none.
#[path = "grains/mod.rs"]
mod grains;
use grains::*;

teatro_silo::silo! {
    struct Node on TokioLocal in MemoryStores {
        hellos: stored HelloApi => Hello in MemoryStores,
    }
}

fn main() {}
