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

struct Torch;

teatro_silo::silo! {
    struct Other on TokioLocal {
        lamps: hosted LampApi => Torch by Keyed<Lamp>,
    }
}

teatro_silo::silo! {
    struct Unnamed on TokioLocal {
        lamps: hosted LampApi by Keyed<Lamp>,
    }
}

fn main() {}
