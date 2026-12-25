//! A grain that sends to one the silo does not host.
#[path = "grains/mod.rs"]
mod grains;
use grains::*;
use teatro::messaging::LocalCaller;

#[teatro::interface(name = "asker", version = 1, key = u8, placement = Anywhere)]
trait AskerApi {
    fn ask();
}

#[derive(Default, teatro::LocalDispatch)]
struct Asker;

impl Grain for Asker {
    type Interface = AskerApi;
    type Error = NoReply;
}

impl teatro::grain::Pinned for Asker {}

impl<C: LocalCaller<FarApi, Ring>> LocalHandle<Ask, C> for Asker {
    async fn handle(&mut self, _: Ask, _: &mut C) -> Result<(), NoReply> {
        Ok(())
    }
}

teatro_silo::silo! {
    struct Node on TokioLocal {
        hellos: stored HelloApi => Hello in MemoryStores,
        askers: pinned AskerApi => Asker,
    }
}

fn main() {}
