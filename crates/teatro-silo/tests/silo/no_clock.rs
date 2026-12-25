//! Reminders without a clock to wait on.
#[path = "grains/mod.rs"]
mod grains;
use grains::*;

teatro_silo::silo! {
    struct Node on TokioLocal {
        hellos: stored HelloApi => Hello in MemoryStores,
        greetings: reminders HelloApi in MemoryStores,
    }
}

fn main() {}
