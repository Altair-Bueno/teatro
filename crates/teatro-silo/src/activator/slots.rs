//! What an activator knows about each key, and how many of the keys are
//! locations on other silos.

use core::hash::Hash;

use hashbrown::HashMap;
use teatro::GrainInterface;

use super::Slot;
use crate::binding::Silo;

/// The slots of an activator by key. It counts the locations among them, so
/// that bounding how many are remembered walks nothing. That holds as long as
/// no slot becomes a location, or stops being one, in place.
pub(super) struct Slots<I: GrainInterface, S: Silo, Q: 'static> {
    by_key: HashMap<I::Key, Slot<I, S, Q>>,
    remembered: usize,
}

impl<I: GrainInterface, S: Silo, Q: 'static> Slots<I, S, Q> {
    pub(super) fn new() -> Self {
        Self {
            by_key: HashMap::new(),
            remembered: 0,
        }
    }

    pub(super) fn len(&self) -> usize {
        self.by_key.len()
    }

    /// How many of them are [`Slot::Elsewhere`].
    pub(super) const fn remembered(&self) -> usize {
        self.remembered
    }

    pub(super) fn values(&self) -> impl Iterator<Item = &Slot<I, S, Q>> {
        self.by_key.values()
    }

    pub(super) fn values_mut(&mut self) -> impl Iterator<Item = &mut Slot<I, S, Q>> {
        self.by_key.values_mut()
    }

    /// Keep the slots that `keep` says to.
    pub(super) fn retain(&mut self, mut keep: impl FnMut(&mut Slot<I, S, Q>) -> bool) {
        let mut remembered = 0;
        self.by_key.retain(|_, slot| {
            let kept = keep(slot);
            remembered += usize::from(kept && slot.is_elsewhere());
            kept
        });
        self.remembered = remembered;
    }
}

impl<I: GrainInterface<Key: Hash>, S: Silo, Q: 'static> Slots<I, S, Q> {
    pub(super) fn get(&self, key: &I::Key) -> Option<&Slot<I, S, Q>> {
        self.by_key.get(key)
    }

    pub(super) fn get_mut(&mut self, key: &I::Key) -> Option<&mut Slot<I, S, Q>> {
        self.by_key.get_mut(key)
    }

    pub(super) fn insert(&mut self, key: I::Key, slot: Slot<I, S, Q>) {
        self.remembered += usize::from(slot.is_elsewhere());
        let replaced = self.by_key.insert(key, slot);
        self.remembered -= usize::from(replaced.is_some_and(|slot| slot.is_elsewhere()));
    }

    pub(super) fn remove(&mut self, key: &I::Key) -> Option<Slot<I, S, Q>> {
        let removed = self.by_key.remove(key)?;
        self.remembered -= usize::from(removed.is_elsewhere());
        Some(removed)
    }

    /// Forget any one of the locations.
    pub(super) fn forget_one(&mut self) {
        let mut slots = self.by_key.iter();
        let location = slots.find(|(_, slot)| slot.is_elsewhere());
        if let Some(key) = location.map(|(key, _)| key.clone()) {
            self.remove(&key);
        }
    }
}
