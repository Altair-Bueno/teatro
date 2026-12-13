use core::hash::Hash;

use teatro::{Anywhere, Capability, GrainInterface, NextTo, Worker};

use crate::binding::{Route, Silo};

/// A [`Placement`](teatro::Placement) the engine can evaluate on silo `S`
/// for grains of interface `I`, before it activates one.
pub trait Placed<S: Silo, I: GrainInterface> {
    /// Whether `silo` may host the grain `key`.
    fn allows(silo: &'static S, key: &I::Key) -> bool;
}

impl<S: Silo, I: GrainInterface> Placed<S, I> for Anywhere {
    fn allows(_: &'static S, _: &I::Key) -> bool {
        true
    }
}

impl<S: Silo, I: GrainInterface> Placed<S, I> for Worker {
    fn allows(_: &'static S, _: &I::Key) -> bool {
        true
    }
}

impl<S, I, C> Placed<S, I> for NextTo<C>
where
    S: Route<C>,
    I: GrainInterface,
    C: Capability<Key = I::Key>,
    C::Key: Hash,
{
    fn allows(silo: &'static S, key: &I::Key) -> bool {
        Route::<C>::host(silo).pins(key)
    }
}
