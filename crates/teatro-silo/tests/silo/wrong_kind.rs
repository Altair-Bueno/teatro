//! A field whose part hosts its grain in another way than the kind says.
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

teatro_silo::silo! {
    struct Node on TokioLocal {
        lamps: stateless LampApi => Lamp by Keyed<Lamp>,
    }
}

fn main() {}
