//! Tasks that a silo runs outside grain turns.

use core::future::Future;

use derive_where::derive_where;
use teatro_core::Message;
use teatro_core::SiloOnly;

/// Runs detached tasks of type `F` on the silo's executor: a work-stealing
/// pool when `F: Send`, the current thread otherwise.
///
/// Whichever grain a silo pins for it has a
/// [lane](teatro_core::GrainInterface::LANE) for the tasks that carry outcomes.
#[teatro_macros::interface(
    crate = ::teatro_core,
    name = "_teatro.spawn",
    version = 1,
    key = (),
    placement = SiloOnly,
    lane,
)]
pub trait SpawnApi<F: Future<Output = ()> + 'static> {
    #[accepts]
    #[silo_only]
    fn spawn(_: Spawn<F>);
}

/// Run the future to completion, detached from the turn that spawned it.
#[derive_where(Debug)]
#[derive_where(skip_inner)]
pub struct Spawn<F>(pub F);

impl<F: Future<Output = ()> + 'static> Message for Spawn<F> {
    const NAME: &'static str = "_teatro.spawn.spawn";
    type Reply = ();
}
