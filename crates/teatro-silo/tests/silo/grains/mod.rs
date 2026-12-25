#![allow(dead_code, unused_imports)]

pub use teatro::grain::{Grain, GrainId, LocalHandle};
pub use teatro::messaging::NoReply;
pub use teatro::placement::Anywhere;
pub use teatro_silo::part::{Pinned, Remote, SiloOf, Stored};
pub use teatro_silo::store::MemoryStores;
pub use teatro_tokio::TokioLocal;

#[teatro::interface(name = "hello", version = 1, key = u8, placement = Anywhere)]
pub trait HelloApi {
    fn greet() -> u32;
}

#[derive(Clone, Default, teatro::LocalDispatch)]
pub struct Hello;

impl Grain for Hello {
    type Interface = HelloApi;
    type Error = NoReply;
}

impl teatro::grain::Virtual for Hello {}

impl<C> LocalHandle<Greet, C> for Hello {
    async fn handle(&mut self, _: Greet, _: &mut C) -> Result<u32, NoReply> {
        Ok(1)
    }
}

#[teatro::interface(name = "far", version = 1, key = u8, placement = Anywhere)]
pub trait FarApi {
    fn ring() -> u32;
}
