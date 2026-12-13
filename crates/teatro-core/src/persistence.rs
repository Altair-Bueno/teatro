use crate::{Activation, GrainInterface, SingleActivation};

/// What the runtime does with a [`Virtual`](crate::Virtual) grain once a
/// write turn ends.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Persistence {
    /// Save the grain before the reply leaves.
    #[default]
    Save,
    /// The turn changed nothing that must be stored: reply without saving.
    ///
    /// It is a promise, not a rollback. A change made anyway stays in the
    /// activation and is stored by the next saved turn, or lost when the
    /// activation ends before one. A turn that fails is saved regardless.
    Skip,
}

/// Context capability: choose how the runtime persists the running write
/// turn. Turns that never call it are saved; the last call of a turn wins.
pub trait Persist: Activation<Interface: GrainInterface<Placement: SingleActivation>> {
    /// Persist the running turn as `persistence` says.
    fn persist(&mut self, persistence: Persistence);
}
