use core::fmt;
use core::future::Future;

use teatro_core::Message;
use teatro_core::SiloOnly;

/// Runs detached tasks of type `F` on the silo's executor: a work-stealing
/// pool when `F: Send`, the current thread otherwise.
#[teatro_macros::interface(
    crate = ::teatro_core,
    name = "_teatro.spawn",
    version = 1,
    key = (),
    placement = SiloOnly,
)]
pub trait SpawnApi<F: Future<Output = ()> + 'static> {
    #[accepts]
    #[local]
    fn spawn(_: Spawn<F>);
}

/// Run the future to completion, detached from the turn that spawned it.
pub struct Spawn<F>(pub F);

impl<F> fmt::Debug for Spawn<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Spawn")
    }
}

impl<F: Future<Output = ()> + 'static> Message for Spawn<F> {
    const NAME: &'static str = "_teatro.spawn.spawn";
    type Reply = ();
}
