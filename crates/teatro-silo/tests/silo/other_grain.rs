//! Fields that name another grain than their part hosts, or none.
#[path = "grains/mod.rs"]
mod grains;
use grains::*;
use teatro_silo::part::Keyed;

#[teatro::interface(name = "lamp", version = 1, key = u8, placement = Anywhere)]
trait LampApi {}

#[derive(teatro::LocalDispatch)]
struct Lamp;

impl Grain for Lamp {
    type Interface = LampApi;
    type Error = NoReply;
}

impl teatro::grain::Pinned for Lamp {}

#[derive(teatro::LocalDispatch)]
struct Torch;

impl Grain for Torch {
    type Interface = LampApi;
    type Error = NoReply;
}

impl teatro::grain::Pinned for Torch {}

teatro_silo::silo! {
    struct Other on TokioLocal {
        lamps: pinned LampApi => Torch by Keyed<Lamp>,
    }
}

teatro_silo::silo! {
    struct Unnamed on TokioLocal {
        lamps: hosted LampApi by Keyed<Lamp>,
    }
}

fn main() {}
