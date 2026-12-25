//! A field without a part.
#[path = "grains/mod.rs"]
mod grains;
use grains::*;

teatro_silo::silo! {
    struct Node on TokioLocal {
        hellos: stored HelloApi => Hello in MemoryStores,
        far: remote FarApi,
    }
}

fn main() {
    let _ = Node {
        hellos: Stored::new(MemoryStores),
    };
}
