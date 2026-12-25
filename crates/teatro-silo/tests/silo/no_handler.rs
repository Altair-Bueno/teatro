//! A grain without the handler of a message.
#[path = "grains/mod.rs"]
mod grains;
use grains::*;

#[teatro::interface(name = "lamp", version = 1, key = u8, placement = Anywhere)]
trait LampApi {
    fn switch(on: bool);
}

#[derive(Clone, Default, teatro::LocalDispatch)]
struct Lamp;

impl Grain for Lamp {
    type Interface = LampApi;
    type Error = NoReply;
}

impl teatro::grain::Virtual for Lamp {}

teatro_silo::silo! {
    struct Node on TokioLocal {
        hellos: stored HelloApi => Hello in MemoryStores,
        lamps: stored LampApi => Lamp in MemoryStores,
    }
}

fn main() {}
