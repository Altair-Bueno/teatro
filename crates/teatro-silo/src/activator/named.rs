//! What an activator keeps for an interface whose grains can be found by name:
//! which of them the silo has the interface's grain link listen for, and to
//! which of them a message may have been lost.

use alloc::collections::BTreeMap;
use core::hash::Hash;
use core::time::Duration;

use hashbrown::HashMap;

/// What the grain link is told of a grain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Hint {
    /// Have what is sent to the grain come here.
    Listen,
    /// Have it come here no more.
    Cease,
}

/// Which grains the grain link was told to listen for, so that it hears of each
/// change once, and which are in doubt.
///
/// Nobody waits for room in the link's mailbox. A [`Listen`](Hint::Listen)
/// without room is left out: senders then ask the directory, and the grain's
/// next activation tries again. A [`Cease`](Hint::Cease) without room is owed,
/// and tried again in each later turn of the activator. As a message that
/// still arrives for the grain brings such a turn, the link hears of it before
/// long if it is of any consequence. Only grains the link took a `Listen` for
/// are owed one, so a link that hangs lets none pile up.
pub(super) struct Named<K> {
    /// What the link was told to listen for, and not yet to cease; with its
    /// place in `owed` if it is owed that.
    told: HashMap<K, Option<u64>>,
    /// Those of `told` that it is to cease listening for, in the order in
    /// which that came up. The last is told first.
    owed: BTreeMap<u64, K>,
    /// Since when nobody knows whether a message to the grain arrived.
    doubts: HashMap<K, Duration>,
}

impl<K> Default for Named<K> {
    fn default() -> Self {
        Self {
            told: HashMap::new(),
            owed: BTreeMap::new(),
            doubts: HashMap::new(),
        }
    }
}

impl<K: Clone + Eq + Hash> Named<K> {
    /// Tell the link what it is still owed, until `tell` finds no room.
    pub(super) fn catch_up(&mut self, mut tell: impl FnMut(&K, Hint) -> bool) {
        while let Some(last) = self.owed.last_entry()
            && tell(last.get(), Hint::Cease)
        {
            self.told.remove(&last.remove());
        }
    }

    /// Tell the link that this silo `holds` the grain `key`, or does not, if
    /// it was last told otherwise. `tell` answers whether the link had room.
    pub(super) fn update(&mut self, key: &K, holds: bool, tell: impl FnOnce(&K, Hint) -> bool) {
        match (holds, self.told.get(key).copied()) {
            (true, Some(Some(at))) => {
                self.told.insert(key.clone(), None);
                self.owed.remove(&at);
            }
            (true, None) => {
                if tell(key, Hint::Listen) {
                    self.told.insert(key.clone(), None);
                }
            }
            (false, Some(None)) => {
                if tell(key, Hint::Cease) {
                    self.told.remove(key);
                } else {
                    let last = self.owed.last_key_value();
                    let at = last.map_or(0, |(last, _)| last + 1);
                    self.told.insert(key.clone(), Some(at));
                    self.owed.insert(at, key.clone());
                }
            }
            (true, Some(None)) | (false, None | Some(Some(_))) => {}
        }
    }

    /// Doubt since `now` that a message to `key` arrived.
    pub(super) fn doubt(&mut self, key: K, now: Duration) {
        self.doubts.insert(key, now);
    }

    /// Whether `key` is in doubt at `now`, for as long as `ttl` says, or for
    /// good without one.
    pub(super) fn doubts(&mut self, key: &K, now: Duration, ttl: Option<Duration>) -> bool {
        let Some(since) = self.doubts.get(key) else {
            return false;
        };
        let doubted = ttl.is_none_or(|ttl| now < since.saturating_add(ttl));
        if !doubted {
            self.settle(key);
        }
        doubted
    }

    /// How many grains are in doubt.
    pub(super) fn doubted(&self) -> usize {
        self.doubts.len()
    }

    /// Doubt no more whether a message to `key` arrived.
    pub(super) fn settle(&mut self, key: &K) {
        self.doubts.remove(key);
    }

    /// Forget any one of the doubts.
    pub(super) fn settle_one(&mut self) {
        let any = self.doubts.keys().next().cloned();
        if let Some(key) = any {
            self.settle(&key);
        }
    }

    /// Whether the link was last told to listen for `key`.
    #[cfg(test)]
    pub(super) fn hears(&self, key: &K) -> bool {
        self.told.contains_key(key)
    }

    /// Whether the link is still to be told to cease listening for `key`.
    #[cfg(test)]
    pub(super) fn owes(&self, key: &K) -> bool {
        self.told.get(key).is_some_and(Option::is_some)
    }
}

#[cfg(test)]
mod tests {
    use alloc::vec::Vec;
    use core::time::Duration;

    use super::Hint;
    use super::Named;

    /// Have the link hear of each `(key, holds)`, with room or not.
    fn updated(named: &mut Named<u8>, key: u8, holds: bool, room: bool) -> Vec<Hint> {
        let mut heard = Vec::new();
        named.update(&key, holds, |_, hint| {
            heard.extend(room.then_some(hint));
            room
        });
        heard
    }

    #[test]
    fn a_link_hears_of_each_change_once() {
        let mut named = Named::default();
        let heard =
            [true, true, false, false, true].map(|holds| updated(&mut named, 1, holds, true));
        let none = Vec::new;
        assert_eq!(
            heard,
            [
                [Hint::Listen].into(),
                none(),
                [Hint::Cease].into(),
                none(),
                [Hint::Listen].into(),
            ]
        );
    }

    #[test]
    fn a_listen_without_room_is_tried_again_and_never_ceased() {
        let mut named = Named::default();
        assert_eq!(updated(&mut named, 1, true, false), []);
        assert_eq!(updated(&mut named, 1, false, true), []);
        assert_eq!(updated(&mut named, 1, true, true), [Hint::Listen]);
    }

    #[test]
    fn a_cease_without_room_is_told_later() {
        let mut named = Named::default();
        for key in [1, 2] {
            updated(&mut named, key, true, true);
            updated(&mut named, key, false, false);
        }
        named.catch_up(|_, _| false);
        let mut ceased = Vec::new();
        named.catch_up(|key, hint| {
            ceased.push((*key, hint));
            true
        });
        ceased.sort_unstable_by_key(|(key, _)| *key);
        assert_eq!(ceased, [(1, Hint::Cease), (2, Hint::Cease)]);
        named.catch_up(|_, _| unreachable!("nothing is owed"));
    }

    #[test]
    fn a_grain_that_came_back_is_no_longer_ceased() {
        let mut named = Named::default();
        updated(&mut named, 1, true, true);
        updated(&mut named, 1, false, false);
        assert_eq!(updated(&mut named, 1, true, true), []);
        named.catch_up(|_, _| unreachable!("the grain is back"));
        assert!(named.hears(&1) && !named.owes(&1));
    }

    /// The last that came up is told first. One that came back in between and
    /// left again counts from when it left again, and is told once.
    #[test]
    fn ceases_without_room_are_told_in_their_order() {
        let mut named = Named::default();
        for key in 1..=4 {
            updated(&mut named, key, true, true);
            updated(&mut named, key, false, false);
        }
        for key in [2, 3] {
            assert_eq!(updated(&mut named, key, true, true), []);
        }
        assert_eq!(updated(&mut named, 2, false, false), []);
        let mut ceased = Vec::new();
        named.catch_up(|key, _| {
            ceased.push(*key);
            true
        });
        assert_eq!(ceased, [2, 4, 1]);
        assert!(named.hears(&3) && !named.hears(&2));
    }

    #[test]
    fn a_doubt_passes_with_the_time_a_location_is_remembered() {
        let second = Duration::from_secs(1);
        let mut named = Named::default();
        named.doubt(1, second);
        assert!(named.doubts(&1, second * 2, Some(second * 2)));
        assert!(!named.doubts(&2, second * 2, Some(second * 2)));
        assert!(named.doubts(&1, second * 9, None));
        assert!(!named.doubts(&1, second * 3, Some(second * 2)));
        assert_eq!(named.doubted(), 0);
    }
}
