use crate::Activation;
use crate::GrainInterface;
use crate::SingleActivation;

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
    /// Reply before the grain is saved, and save it later with other
    /// turns: once the runtime's bound on unsaved turns or on how long they
    /// wait is reached, when a later turn saves, or before the activation
    /// ends. A crash or a failed save loses the deferred turns, although
    /// their callers saw them succeed. A runtime with no such bounds, or one
    /// that knows it may soon lose the grain to another, saves the turn as
    /// [`Save`](Self::Save) does.
    Defer,
    /// Delete the stored grain before the reply leaves.
    ///
    /// The activation keeps running with the grain as the turn left it, as
    /// one never stored: a later turn that saves, deferred or not, stores
    /// it again as a new grain, and an activation that ends before one
    /// leaves nothing stored, so the next activation starts from
    /// [`Default`] as for a key never stored, its
    /// [`Activated`](crate::Activated) turn included. A grain meant to stay
    /// unstored must therefore not save that turn.
    ///
    /// A grain that [settled](crate::Virtual::settled) messages of persistent
    /// channels is not deleted, as they would then take effect again: its
    /// [`Default`] is stored in its place, with what it settled, and the
    /// activation goes on as one that was stored. The next activation starts
    /// from that, as it would from the plain [`Default`].
    ///
    /// The clear supersedes the deferred turns before it, which are never
    /// saved. Clearing a grain that was never stored, or cleared since,
    /// asks the store too, which refuses if it holds the grain after all: an
    /// older activation that stalled may have saved it meanwhile. A clear the
    /// store refuses fails as a refused save does: the caller gets no reply
    /// and the activation ends, leaving the stored grain as it was. Such
    /// a save may still undo a clear that succeeded, if it lands after it and
    /// expects nothing stored. A turn that fails is saved regardless, and a
    /// read turn, which is never saved, never clears either.
    Clear,
}

/// Context capability: choose how the runtime persists the running write
/// turn. Turns that never call it are saved; the last call of a turn wins.
pub trait Persist: Activation<Interface: GrainInterface<Placement: SingleActivation>> {
    /// Persist the running turn as `persistence` says.
    fn persist(&mut self, persistence: Persistence);
}
