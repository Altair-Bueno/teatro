//! What a runtime keeps of a grain, and what a grain says about it.

use alloc::vec::Vec;

use crate::grain::Activation;
use crate::grain::GrainInterface;
use crate::placement::SingleActivation;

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

/// Identity of a persistent channel: of its log, not of the silo that reads
/// it.
///
/// A log keeps it for as long as its positions go on. One created anew, or
/// restored from a backup, takes a new one, as its positions would otherwise
/// count as [`Settled`] and its messages be dropped.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ChannelId([u8; 16]);

impl ChannelId {
    /// The channel known by `bytes`, drawn at random when its log was
    /// created.
    #[must_use]
    pub const fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(bytes)
    }

    /// What [`from_bytes`](Self::from_bytes) made this from.
    #[must_use]
    pub const fn to_bytes(self) -> [u8; 16] {
        self.0
    }
}

/// Which messages of persistent channels a grain settled: for each channel,
/// the highest position whose turn is part of the grain's state.
///
/// A [`Virtual`](crate::Virtual) grain that takes messages from persistent
/// channels keeps one in its state and hands it out in
/// [`Virtual::settled`](crate::Virtual::settled). The runtime keeps it up to
/// date, so whatever saves the grain saves both together, and each message
/// takes effect once: one that comes again is recognised, and one whose turn
/// was not saved runs again from the state before it.
///
/// It grows by one position for each channel that ever sent to the grain, and
/// allocates nothing before the first. In a grain stored before it had one,
/// the field needs a default, such as `#[serde(default)]`, in a codec that can
/// tell that a field is missing.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Settled(Vec<(ChannelId, u64)>);

impl Settled {
    /// Nothing settled yet.
    #[must_use]
    pub const fn new() -> Self {
        Self(Vec::new())
    }

    /// Whether no channel sent anything that was settled.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The highest position of `channel` that is settled: so is every one
    /// before it.
    #[must_use]
    pub fn position(&self, channel: ChannelId) -> Option<u64> {
        self.0
            .iter()
            .find(|(settled, _)| *settled == channel)
            .map(|(_, position)| *position)
    }

    /// Settle every message of `channel` up to `position`, for runtimes. One
    /// that is settled already stays so.
    pub fn settle(&mut self, channel: ChannelId, position: u64) {
        match self.0.iter_mut().find(|(settled, _)| *settled == channel) {
            Some((_, settled)) => *settled = position.max(*settled),
            None => self.0.push((channel, position)),
        }
    }
}
