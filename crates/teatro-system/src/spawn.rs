use core::fmt;
use core::future::Future;
use core::marker::PhantomData;

use teatro_core::Accepts;
use teatro_core::GrainInterface;
use teatro_core::Message;
use teatro_core::SiloOnly;

/// Runs detached tasks of type `F` on the silo's executor: a work-stealing
/// pool when `F: Send`, the current thread otherwise.
pub struct SpawnApi<F>(PhantomData<fn(F)>);

impl<F> fmt::Debug for SpawnApi<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SpawnApi")
    }
}

impl<F: Future<Output = ()> + 'static> GrainInterface for SpawnApi<F> {
    const NAME: &'static str = "teatro.spawn";
    const VERSION: u16 = 1;
    type Key = ();
    type Request = Spawn<F>;
    type Placement = SiloOnly;
}

/// Run the future to completion, detached from the turn that spawned it.
pub struct Spawn<F>(pub F);

impl<F> fmt::Debug for Spawn<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Spawn")
    }
}

impl<F: Future<Output = ()> + 'static> Message for Spawn<F> {
    const NAME: &'static str = "teatro.spawn.spawn";
    type Reply = ();
}

impl<F: Future<Output = ()> + 'static> Accepts<Spawn<F>> for SpawnApi<F> {}
