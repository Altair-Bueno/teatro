//! A handler that keeps an `Rc` while it waits, on a silo of several threads.
#[path = "grains/mod.rs"]
mod grains;
use grains::*;
use std::rc::Rc;
use teatro_tokio::Tokio;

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

impl<C> LocalHandle<Ask, C> for Asker {
    async fn handle(&mut self, _: Ask, _: &mut C) -> Result<(), NoReply> {
        let counted = Rc::new(1);
        core::future::ready(()).await;
        drop(counted);
        Ok(())
    }
}

teatro_silo::silo! {
    struct Node on Tokio {
        hellos: stored HelloApi => Hello in MemoryStores,
        askers: pinned AskerApi => Asker,
    }
}

fn main() {}
