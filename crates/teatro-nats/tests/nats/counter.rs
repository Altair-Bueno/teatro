use core::future::Future;
use core::future::ready;

use serde::Deserialize;
use serde::Serialize;
use teatro::Anywhere;
use teatro::Grain;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::NoReply;
use teatro::Virtual;

/// A counter that silos reach by its name.
#[teatro::interface(
    name = "nats.counter",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize),
    mailbox(derive(Debug)),
)]
pub(crate) trait CounterApi {
    /// Count by `by`, and tell the count.
    fn add(by: u32) -> u32;
}

#[derive(Debug, Default, Clone, Serialize, Deserialize, LocalDispatch)]
pub(crate) struct Counter(u32);

impl Grain for Counter {
    type Interface = CounterApi;
    type Error = NoReply;
}

impl Virtual for Counter {}

impl<C> LocalHandle<Add, C> for Counter {
    fn handle(&mut self, Add { by }: Add, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> {
        self.0 += by;
        ready(Ok(self.0))
    }
}
