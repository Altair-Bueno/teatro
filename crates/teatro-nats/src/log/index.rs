//! Which entries a stream holds, line by line.

use alloc::collections::BTreeMap;
use alloc::vec::Vec;
use core::iter;
use core::num::NonZeroUsize;
use core::ops::Bound;
use core::ops::RangeInclusive;

use teatro::system::log::Line;
use teatro::system::log::LinePage;
use teatro::system::log::Read;
use teatro::system::log::Waiting;
use teatro::wire::Fingerprint;

type Key = (u64, Vec<u8>);

/// The size of the payload at each position of a line.
type Entries = BTreeMap<u64, usize>;

#[derive(Debug, Default)]
pub(super) struct Index(BTreeMap<Key, Entries>);

fn key(line: &Line) -> Key {
    (line.interface.get(), line.key.clone())
}

fn line((interface, key): &Key) -> Line {
    Line {
        interface: Fingerprint::from(*interface),
        key: key.clone(),
    }
}

impl Index {
    pub(super) fn insert(&mut self, line: Line, position: u64, size: usize) {
        let key = (line.interface.get(), line.key);
        self.0.entry(key).or_default().insert(position, size);
    }

    pub(super) fn remove(&mut self, line: &Line, positions: &[u64]) {
        let key = key(line);
        if let Some(entries) = self.0.get_mut(&key) {
            for position in positions {
                entries.remove(position);
            }
            if entries.is_empty() {
                self.0.remove(&key);
            }
        }
    }

    /// The positions of `line` within `range`, and whether they are its
    /// oldest ones.
    pub(super) fn within(&self, line: &Line, range: &RangeInclusive<u64>) -> (Vec<u64>, bool) {
        let entries = self.0.get(&key(line)).filter(|_| !range.is_empty());
        let found = entries.map(|entries| entries.range(range.clone()).map(|(&at, _)| at));
        let found: Vec<_> = found.into_iter().flatten().collect();
        let oldest = entries.and_then(|entries| entries.keys().next());
        let oldest = oldest == found.first();
        (found, oldest)
    }

    pub(super) fn page(&self, after: Option<&Line>, limit: NonZeroUsize) -> LinePage {
        let start = after.map_or(Bound::Unbounded, |line| Bound::Excluded(key(line)));
        let mut left = self.0.range((start, Bound::Unbounded));
        let lines: Vec<_> = left
            .by_ref()
            .take(limit.get())
            .filter_map(|(key, entries)| {
                Some(Waiting {
                    line: line(key),
                    entries: entries.len(),
                    first: *entries.keys().next()?,
                })
            })
            .collect();
        let next = left.next().and(lines.last()).map(|last| last.line.clone());
        LinePage { lines, next }
    }

    /// The positions `read` asks for.
    pub(super) fn pick(&self, read: &Read) -> Vec<u64> {
        let Some(entries) = self.0.get(&key(&read.line)) else {
            return Vec::new();
        };
        let mut left = entries.range(read.from..).take(read.entries.get());
        let first = left.next();
        let more = left.scan(
            read.bytes
                .saturating_sub(first.map_or(0, |(_, &size)| size)),
            |bytes, (at, size)| {
                *bytes = bytes.checked_sub(*size)?;
                Some(at)
            },
        );
        iter::chain(first.map(|(at, _)| at), more)
            .copied()
            .collect()
    }
}
