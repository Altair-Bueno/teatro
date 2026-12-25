//! Two fields, each with the grain of the other.
#[path = "grains/mod.rs"]
mod grains;
use grains::*;

#[teatro::interface(name = "lamp", version = 1, key = u8, placement = Anywhere)]
trait LampApi {}

#[derive(teatro::LocalDispatch)]
struct Lamp;

impl Grain for Lamp {
    type Interface = LampApi;
    type Error = NoReply;
}

impl teatro::grain::Pinned for Lamp {}

#[teatro::interface(name = "horn", version = 1, key = u8, placement = Anywhere)]
trait HornApi {}

#[derive(teatro::LocalDispatch)]
struct Horn;

impl Grain for Horn {
    type Interface = HornApi;
    type Error = NoReply;
}

impl teatro::grain::Pinned for Horn {}

teatro_silo::silo! {
    struct Node on TokioLocal {
        lamps: pinned LampApi => Horn,
        horns: pinned HornApi => Lamp,
    }
}

fn main() {}
