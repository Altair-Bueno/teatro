//! How an [`Attempt`] and its [`Progress`] cross silos. A silo's codec only
//! has to know the messages of its grains, so both have a layout of their own.
//!
//! Numbers are big-endian. An attempt is
//!
//! ```text
//! version: u8, channel: [u8; 16], limit: seconds u64 and nanoseconds u32,
//! number of entries: u32, then for each entry
//!     position: u64, message: u64, ttl: seconds u64 and nanoseconds u32,
//!     length of the payload: u32, the payload
//! ```
//!
//! where a time to live of no seconds and `u32::MAX` nanoseconds is none. A
//! progress is
//!
//! ```text
//! version: u8,
//! settled: 0, or 1 and the position: u64,
//! unsaved: 0, or 1 and the position: u64,
//! held: 0, or why (1 to 4) and the position: u64
//! ```

use alloc::vec::Vec;
use core::time::Duration;

use teatro_core::ChannelId;

use super::Attempt;
use super::Entry;
use super::Held;
use super::Progress;
use super::Unrunnable;

/// The version of both layouts. A silo does not read any other.
const VERSION: u8 = 1;

/// The bytes of an attempt before its entries.
const HEAD: usize = 1 + 16 + 12 + 4;

/// The bytes of an entry before its payload.
const ENTRY: usize = 8 + 8 + 12 + 4;

/// The nanoseconds that stand for no time to live, as no duration has them.
const NEVER: u32 = u32::MAX;

const NANOS_PER_SEC: u32 = 1_000_000_000;

impl<B: AsRef<[u8]>> Attempt<B> {
    /// This attempt as it crosses to another silo, whatever the codec of the
    /// cluster. `None` when it has more than `u32::MAX` entries, or one of
    /// them more bytes.
    #[must_use]
    pub fn to_bytes(&self) -> Option<Vec<u8>> {
        let count = u32::try_from(self.entries.len()).ok()?;
        let payloads = self.entries.iter().map(|entry| entry.payload.as_ref());
        let payloads = payloads.fold(0_usize, |sum, payload| sum.saturating_add(payload.len()));
        let mut bytes =
            Vec::with_capacity(Self::added(self.entries.len()).saturating_add(payloads));
        bytes.push(VERSION);
        bytes.extend(self.channel.to_bytes());
        push_duration(&mut bytes, self.limit);
        bytes.extend(count.to_be_bytes());
        for entry in &self.entries {
            let payload = entry.payload.as_ref();
            bytes.extend(entry.position.to_be_bytes());
            bytes.extend(entry.message.get().to_be_bytes());
            match entry.ttl {
                Some(ttl) => push_duration(&mut bytes, ttl),
                None => push_time(&mut bytes, 0, NEVER),
            }
            bytes.extend(u32::try_from(payload.len()).ok()?.to_be_bytes());
            bytes.extend(payload);
        }
        Some(bytes)
    }
}

impl<B> Attempt<B> {
    /// How many bytes [`to_bytes`](Self::to_bytes) adds to the payloads of
    /// `entries` entries. An attempt reaches a grain on another silo only if
    /// both together are within the silo's frame limit.
    #[must_use]
    pub const fn added(entries: usize) -> usize {
        ENTRY.saturating_mul(entries).saturating_add(HEAD)
    }
}

impl<'a> Attempt<&'a [u8]> {
    /// The attempt that [`to_bytes`](Self::to_bytes) made `bytes` from, or
    /// `None` when they are not exactly one, such as one cut short or of
    /// another version.
    #[must_use]
    pub fn from_bytes(mut bytes: &'a [u8]) -> Option<Self> {
        let bytes = &mut bytes;
        version(bytes)?;
        let channel = ChannelId::from_bytes(take(bytes)?);
        let limit = duration(take_u64(bytes)?, take_u32(bytes)?)?;
        let count = usize::try_from(take_u32(bytes)?).ok()?;
        // The number comes from another silo: it makes room for no more
        // entries than the bytes can hold.
        let mut entries = Vec::with_capacity(count.min(bytes.len() / ENTRY));
        for _ in 0..count {
            entries.push(entry(bytes)?);
        }
        bytes.is_empty().then_some(Self {
            channel,
            limit,
            entries,
        })
    }
}

impl Progress {
    /// This progress as it crosses to the silo that asked, whatever the codec
    /// of the cluster.
    #[must_use]
    pub fn to_bytes(self) -> Vec<u8> {
        let mut bytes = Vec::from([VERSION]);
        let why = |held: Held| match held.why {
            Unrunnable::Undecodable => 1,
            Unrunnable::Unsettled => 2,
            Unrunnable::Unsaved => 3,
            Unrunnable::Oversized => 4,
            Unrunnable::Unhosted => 5,
        };
        push_position(&mut bytes, self.settled.map(|position| (1, position)));
        push_position(&mut bytes, self.unsaved.map(|position| (1, position)));
        push_position(&mut bytes, self.held.map(|held| (why(held), held.position)));
        bytes
    }

    /// The progress that [`to_bytes`](Self::to_bytes) made `bytes` from, or
    /// `None` when they are not exactly one, such as one cut short or of
    /// another version.
    #[must_use]
    pub fn from_bytes(mut bytes: &[u8]) -> Option<Self> {
        let bytes = &mut bytes;
        version(bytes)?;
        let (0 | 1, settled) = tagged(bytes)? else {
            return None;
        };
        let (0 | 1, unsaved) = tagged(bytes)? else {
            return None;
        };
        let (why, position) = tagged(bytes)?;
        let held = match (why, position) {
            (0, _) => None,
            (1, Some(position)) => Some((position, Unrunnable::Undecodable)),
            (2, Some(position)) => Some((position, Unrunnable::Unsettled)),
            (3, Some(position)) => Some((position, Unrunnable::Unsaved)),
            (4, Some(position)) => Some((position, Unrunnable::Oversized)),
            (5, Some(position)) => Some((position, Unrunnable::Unhosted)),
            _ => return None,
        };
        let held = held.map(|(position, why)| Held { position, why });
        bytes.is_empty().then_some(Self {
            settled,
            unsaved,
            held,
        })
    }
}

fn push_time(bytes: &mut Vec<u8>, seconds: u64, nanos: u32) {
    bytes.extend(seconds.to_be_bytes());
    bytes.extend(nanos.to_be_bytes());
}

fn push_duration(bytes: &mut Vec<u8>, duration: Duration) {
    push_time(bytes, duration.as_secs(), duration.subsec_nanos());
}

/// Write the position in `tagged` behind its tag, or a zero if there is none.
fn push_position(bytes: &mut Vec<u8>, tagged: Option<(u8, u64)>) {
    match tagged {
        Some((tag, position)) => {
            bytes.push(tag);
            bytes.extend(position.to_be_bytes());
        }
        None => bytes.push(0),
    }
}

fn take<const N: usize>(bytes: &mut &[u8]) -> Option<[u8; N]> {
    let (taken, rest) = bytes.split_first_chunk()?;
    *bytes = rest;
    Some(*taken)
}

fn take_u32(bytes: &mut &[u8]) -> Option<u32> {
    take(bytes).map(u32::from_be_bytes)
}

fn take_u64(bytes: &mut &[u8]) -> Option<u64> {
    take(bytes).map(u64::from_be_bytes)
}

fn version(bytes: &mut &[u8]) -> Option<()> {
    (take(bytes)? == [VERSION]).then_some(())
}

/// The duration of these parts, unless the nanoseconds make up a second:
/// `Duration::new` panics when they overflow the seconds.
fn duration(seconds: u64, nanos: u32) -> Option<Duration> {
    (nanos < NANOS_PER_SEC).then(|| Duration::new(seconds, nanos))
}

/// The tag that [`push_position`] wrote, and the position behind any but zero.
fn tagged(bytes: &mut &[u8]) -> Option<(u8, Option<u64>)> {
    match take(bytes)? {
        [0] => Some((0, None)),
        [tag] => Some((tag, Some(take_u64(bytes)?))),
    }
}

fn entry<'a>(bytes: &mut &'a [u8]) -> Option<Entry<&'a [u8]>> {
    let position = take_u64(bytes)?;
    let message = take_u64(bytes)?.into();
    let ttl = match (take_u64(bytes)?, take_u32(bytes)?) {
        (0, NEVER) => None,
        (seconds, nanos) => Some(duration(seconds, nanos)?),
    };
    let length = usize::try_from(take_u32(bytes)?).ok()?;
    let (payload, rest) = bytes.split_at_checked(length)?;
    *bytes = rest;
    Some(Entry {
        position,
        message,
        payload,
        ttl,
    })
}

#[cfg(test)]
mod tests {
    use alloc::format;
    use alloc::string::String;
    use alloc::vec;

    use super::*;

    const CHANNEL: [u8; 16] = [
        0xc0, 0xc1, 0xc2, 0xc3, 0xc4, 0xc5, 0xc6, 0xc7, 0xc8, 0xc9, 0xca, 0xcb, 0xcc, 0xcd, 0xce,
        0xcf,
    ];

    /// An attempt no two of whose fields are alike.
    fn attempt() -> Attempt<&'static [u8]> {
        Attempt {
            channel: ChannelId::from_bytes(CHANNEL),
            limit: Duration::new(0x0102_0304_0506_0708, 0x090a_0b0c),
            entries: vec![
                Entry {
                    position: 0x1112_1314_1516_1718,
                    message: 0x2122_2324_2526_2728.into(),
                    payload: &[0xe1, 0xe2, 0xe3],
                    ttl: Some(Duration::new(0x3132_3334_3536_3738, 0x191a_1b1c)),
                },
                Entry {
                    position: 0x4142_4344_4546_4748,
                    message: 0x5152_5354_5556_5758.into(),
                    payload: &[],
                    ttl: None,
                },
            ],
        }
    }

    fn progresses() -> [Progress; 7] {
        let held = |why| Progress {
            held: Some(Held {
                position: 0x2122_2324_2526_2728,
                why,
            }),
            ..Progress::default()
        };
        [
            Progress::default(),
            Progress {
                settled: Some(0x0102_0304_0506_0708),
                unsaved: Some(0x1112_1314_1516_1718),
                ..held(Unrunnable::Undecodable)
            },
            Progress {
                unsaved: Some(0x1112_1314_1516_1718),
                ..Progress::default()
            },
            held(Unrunnable::Unsettled),
            held(Unrunnable::Unsaved),
            held(Unrunnable::Oversized),
            held(Unrunnable::Unhosted),
        ]
    }

    fn hex(bytes: &[u8]) -> String {
        format!("{bytes:02x?}")
    }

    /// Silos of two versions attempt entries on each other during a rolling
    /// upgrade.
    #[test]
    fn attempts_keep_their_encoding() {
        let bytes = attempt().to_bytes().unwrap();

        insta::assert_snapshot!(hex(&bytes));
        assert_eq!(Attempt::from_bytes(&bytes), Some(attempt()));
    }

    #[test]
    fn progress_keeps_its_encoding() {
        let encoded = progresses().map(Progress::to_bytes);

        insta::assert_snapshot!(encoded.each_ref().map(|bytes| hex(bytes)).join("\n"));
        let decoded = encoded.map(|bytes| Progress::from_bytes(&bytes));
        assert_eq!(decoded, progresses().map(Some));
    }

    #[test]
    fn attempts_add_as_many_bytes_as_told() {
        let whole = attempt();
        let payloads: usize = whole.entries.iter().map(|entry| entry.payload.len()).sum();
        let bytes = whole.to_bytes().unwrap();
        let none = Attempt {
            entries: Vec::new(),
            ..whole
        };

        assert_eq!(bytes.len(), Attempt::<&[u8]>::added(2) + payloads);
        assert_eq!(none.to_bytes().unwrap().len(), Attempt::<&[u8]>::added(0));
        assert_eq!(Attempt::<&[u8]>::added(usize::MAX), usize::MAX);
    }

    /// The bytes come from another silo: whatever is cut off or put behind
    /// them, they are no other attempt or progress.
    #[test]
    fn encodings_of_another_length_are_refused() {
        let bytes = attempt().to_bytes().unwrap();
        for length in 0..bytes.len() {
            assert_eq!(Attempt::from_bytes(&bytes[..length]), None, "{length}");
        }
        assert_eq!(Attempt::from_bytes(&[&bytes[..], &[0]].concat()), None);

        let [_, whole, ..] = progresses().map(Progress::to_bytes);
        for length in 0..whole.len() {
            assert_eq!(Progress::from_bytes(&whole[..length]), None, "{length}");
        }
        assert_eq!(Progress::from_bytes(&[&whole[..], &[0]].concat()), None);
    }

    /// `bytes` with `with` written over those from `at` on.
    fn altered(mut bytes: Vec<u8>, at: usize, with: &[u8]) -> Vec<u8> {
        bytes[at..at + with.len()].copy_from_slice(with);
        bytes
    }

    #[test]
    fn attempts_that_make_no_sense_are_refused() {
        let nonsense = |what, at, with: &[u8]| {
            let bytes = altered(attempt().to_bytes().unwrap(), at, with);
            assert_eq!(Attempt::from_bytes(&bytes), None, "{what}");
        };
        let full = [0xff; 12];

        nonsense("another version", 0, &[VERSION + 1]);
        nonsense("a limit past the last second", 17, &full);
        nonsense("more entries than bytes", 29, &[0xff; 4]);
        nonsense("a time to live past the last second", HEAD + 16, &full);
        nonsense("a payload longer than the bytes", HEAD + 28, &[0xff; 4]);
    }

    #[test]
    fn progress_that_makes_no_sense_is_refused() {
        let nonsense = |what, at, with: u8| {
            let [_, whole, ..] = progresses().map(Progress::to_bytes);
            let bytes = altered(whole, at, &[with]);
            assert_eq!(Progress::from_bytes(&bytes), None, "{what}");
        };

        nonsense("another version", 0, VERSION + 1);
        nonsense("neither settled nor not", 1, 2);
        nonsense("neither unsaved nor not", 10, 2);
        nonsense("held for no known reason", 19, 6);
    }
}
