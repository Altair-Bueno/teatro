//! The wire of the suite's clusters: a codec written by hand.

use alloc::vec::Vec;
use core::time::Duration;

use teatro::CallError;
use teatro::Refusal;
use teatro::runtime::Codec;
use teatro::runtime::Decode;
use teatro::runtime::Encode;
use teatro::system::Delist;
use teatro::system::Enlist;
use teatro::system::Publish;
use teatro::system::ReminderName;
use teatro::system::Roster;
use teatro::system::Schedule;
use teatro::system::Subscribe;
use teatro::system::SubscriberType;
use teatro::system::Unsubscribe;
use teatro_silo::ArmEncoded;
use teatro_silo::Capacity;
use teatro_silo::Disarm;
use teatro_silo::Due;
use teatro_silo::Firing;
use teatro_silo::FiringConfig;
use teatro_silo::NotArmed;
use teatro_silo::Pacing;

use crate::Activations;
use crate::Add;
use crate::Arm;
use crate::Busy;
use crate::Chime;
use crate::Erase;
use crate::Expiring;
use crate::Fail;
use crate::Get;
use crate::Heard;
use crate::Kept;
use crate::LastReport;
use crate::Lasting;
use crate::Lend;
use crate::Listen;
use crate::Measure;
use crate::Mutate;
use crate::Note;
use crate::PANICKING;
use crate::Peek;
use crate::Plod;
use crate::Poke;
use crate::Ring;
use crate::Slow;
use crate::Stash;
use crate::Survey;
use crate::Swell;
use crate::Ticks;
use crate::Total;
use crate::Unlisten;

/// The suite's wire format: little-endian `u32`s, and nothing for messages
/// without fields, as a silo of some version of the suite reads it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct KitCodec(pub Version);

/// Which messages a silo of the suite knows.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Version {
    /// Every one.
    #[default]
    Current,
    /// All but the [recent](KitWire::RECENT) ones, which it cannot read.
    Older,
}

/// [`KitCodec`] could not write or read a value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Unreadable;

impl Codec for KitCodec {
    type Error = Unreadable;
}

/// How [`KitCodec`] writes and reads a value.
pub trait KitWire: Sized {
    /// Write the value into `out`, returning how many bytes it took.
    fn write(&self, out: &mut [u8]) -> Option<usize>;

    /// Read a value back.
    #[must_use]
    fn read(bytes: &[u8]) -> Option<Self>;

    /// Whether a silo of an [older version](Version::Older) does not know the
    /// value.
    const RECENT: bool = false;
}

impl KitWire for Vec<u8> {
    fn write(&self, out: &mut [u8]) -> Option<usize> {
        out.get_mut(..self.len())?.copy_from_slice(self);
        Some(self.len())
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        Some(bytes.to_vec())
    }
}

impl KitWire for Chime {
    const RECENT: bool = true;

    fn write(&self, out: &mut [u8]) -> Option<usize> {
        self.n.write(out)
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        u32::read(bytes).map(|n| Self { n })
    }
}

impl KitWire for Duration {
    fn write(&self, out: &mut [u8]) -> Option<usize> {
        u32::try_from(self.as_millis()).ok()?.write(out)
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        u32::read(bytes).map(|ms| Self::from_millis(ms.into()))
    }
}

impl KitWire for Option<Result<u32, CallError>> {
    fn write(&self, out: &mut [u8]) -> Option<usize> {
        let (tag, count) = match self {
            None => (0, 0),
            Some(Ok(count)) => (1, *count),
            Some(Err(CallError::NoReply)) => (2, 0),
            Some(Err(CallError::Refused(Refusal::Other))) => (3, 0),
            Some(Err(CallError::Refused(Refusal::Full))) => (4, 0),
        };
        *out.first_mut()? = tag;
        Some(1 + count.write(out.get_mut(1..)?)?)
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        let (&tag, count) = bytes.split_first()?;
        match tag {
            0 => Some(None),
            1 => Some(Some(Ok(u32::read(count)?))),
            2 => Some(Some(Err(CallError::NoReply))),
            3 => Some(Some(Err(CallError::Refused(Refusal::Other)))),
            4 => Some(Some(Err(CallError::Refused(Refusal::Full)))),
            _ => None,
        }
    }
}

impl KitWire for Result<(), NotArmed> {
    fn write(&self, out: &mut [u8]) -> Option<usize> {
        self.is_ok().write(out)
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        Some(if bool::read(bytes)? {
            Ok(())
        } else {
            Err(NotArmed)
        })
    }
}

impl KitWire for u32 {
    fn write(&self, out: &mut [u8]) -> Option<usize> {
        out.get_mut(..4)?.copy_from_slice(&self.to_le_bytes());
        Some(4)
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        let number = Self::from_le_bytes(bytes.try_into().ok()?);
        assert_ne!(number, PANICKING, "the codec panics on this number");
        Some(number)
    }
}

impl KitWire for bool {
    fn write(&self, out: &mut [u8]) -> Option<usize> {
        *out.first_mut()? = u8::from(*self);
        Some(1)
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        match bytes {
            [0] => Some(false),
            [1] => Some(true),
            _ => None,
        }
    }
}

impl KitWire for () {
    fn write(&self, _: &mut [u8]) -> Option<usize> {
        Some(0)
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        bytes.is_empty().then_some(())
    }
}

impl KitWire for Disarm {
    fn write(&self, out: &mut [u8]) -> Option<usize> {
        out.get_mut(..8)?
            .copy_from_slice(&self.name.get().to_le_bytes());
        Some(8)
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        let name = u64::from_le_bytes(bytes.try_into().ok()?);
        Some(Self {
            name: ReminderName::from(name),
        })
    }
}

impl KitWire for FiringConfig {
    fn write(&self, out: &mut [u8]) -> Option<usize> {
        let at = self.retry_every.write(out)?;
        let at = at + self.retry_max.write(out.get_mut(at..)?)?;
        let at = at + self.ack_wait.write(out.get_mut(at..)?)?;
        let attempts = self
            .attempts
            .limit()
            .map_or(Some(0), |limit| u32::try_from(limit).ok())?;
        Some(at + attempts.write(out.get_mut(at..)?)?)
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        let (retry_every, bytes) = bytes.split_at_checked(4)?;
        let (retry_max, bytes) = bytes.split_at_checked(4)?;
        let (ack_wait, attempts) = bytes.split_at_checked(4)?;
        let attempts = usize::try_from(u32::read(attempts)?).ok()?;
        Some(Self {
            retry_every: Duration::read(retry_every)?,
            retry_max: Duration::read(retry_max)?,
            ack_wait: Duration::read(ack_wait)?,
            attempts: Capacity::from_const(attempts),
        })
    }
}

impl KitWire for Firing {
    fn write(&self, out: &mut [u8]) -> Option<usize> {
        let at = Disarm { name: self.name }.write(out)?;
        out.get_mut(at..at + 8)?
            .copy_from_slice(&self.armed.to_le_bytes());
        out.get_mut(at + 8..at + 16)?
            .copy_from_slice(&self.number.to_le_bytes());
        Some(at + 16)
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        let (name, bytes) = bytes.split_at_checked(8)?;
        let (armed, number) = bytes.split_at_checked(8)?;
        Some(Self {
            name: Disarm::read(name)?.name,
            armed: u64::from_le_bytes(armed.try_into().ok()?),
            number: u64::from_le_bytes(number.try_into().ok()?),
        })
    }
}

impl KitWire for ArmEncoded {
    fn write(&self, out: &mut [u8]) -> Option<usize> {
        let at = Disarm { name: self.name }.write(out)?;
        let at = at + self.schedule.due.write(out.get_mut(at..)?)?;
        *out.get_mut(at)? = u8::from(self.schedule.period.is_some());
        let period = self.schedule.period.unwrap_or_default();
        let at = at + 1 + period.write(out.get_mut(at + 1..)?)?;
        *out.get_mut(at)? = u8::from(self.ttl.is_some());
        let ttl = self.ttl.unwrap_or_default();
        let at = at + 1 + ttl.write(out.get_mut(at + 1..)?)?;
        *out.get_mut(at)? = u8::from(self.pacing == Pacing::FixedDelay);
        let at = at + 1;
        let at = at + self.firings.write(out.get_mut(at..)?)?;
        out.get_mut(at..at + 8)?
            .copy_from_slice(&self.message.to_le_bytes());
        let at = at + 8;
        out.get_mut(at..at + self.payload.len())?
            .copy_from_slice(&self.payload);
        Some(at + self.payload.len())
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        let (name, bytes) = bytes.split_at_checked(8)?;
        let (due, bytes) = bytes.split_at_checked(4)?;
        let (periodic, bytes) = bytes.split_first()?;
        let (period, bytes) = bytes.split_at_checked(4)?;
        let (expires, bytes) = bytes.split_first()?;
        let (ttl, bytes) = bytes.split_at_checked(4)?;
        let (delayed, bytes) = bytes.split_first()?;
        let (firings, bytes) = bytes.split_at_checked(16)?;
        let (message, payload) = bytes.split_at_checked(8)?;
        Some(Self {
            name: Disarm::read(name)?.name,
            schedule: Schedule {
                due: Duration::read(due)?,
                period: bool::read(&[*periodic])?
                    .then(|| Duration::read(period))
                    .flatten(),
            },
            ttl: bool::read(&[*expires])?
                .then(|| Duration::read(ttl))
                .flatten(),
            pacing: if bool::read(&[*delayed])? {
                Pacing::FixedDelay
            } else {
                Pacing::FixedRate
            },
            firings: FiringConfig::read(firings)?,
            message: u64::from_le_bytes(message.try_into().ok()?),
            payload: payload.to_vec(),
        })
    }
}

macro_rules! kit_wire {
    (units: $($unit:ident),*; numbers: $($number:ident { $nfield:tt }),*; durations: $($duration:ident { $dfield:tt }),* $(,)?) => {
        $(
            impl KitWire for $unit {
                fn write(&self, _: &mut [u8]) -> Option<usize> {
                    Some(0)
                }

                fn read(bytes: &[u8]) -> Option<Self> {
                    bytes.is_empty().then_some($unit)
                }
            }
        )*
        $(
            impl KitWire for $number {
                fn write(&self, out: &mut [u8]) -> Option<usize> {
                    self.$nfield.write(out)
                }

                fn read(bytes: &[u8]) -> Option<Self> {
                    u32::read(bytes).map(|value| $number { $nfield: value })
                }
            }
        )*
        $(
            impl KitWire for $duration {
                fn write(&self, out: &mut [u8]) -> Option<usize> {
                    self.$dfield.write(out)
                }

                fn read(bytes: &[u8]) -> Option<Self> {
                    Duration::read(bytes).map(|value| $duration { $dfield: value })
                }
            }
        )*
    };
}

kit_wire!(
    units: Get, Fail, Erase, Expiring, Activations, LastReport, Total, Mutate, Measure, Peek, Lend, Kept, Due;
    numbers: Add { 0 }, Stash { n }, Note { n }, Poke { other }, Survey { other }, Listen { stream },
        Unlisten { stream }, Swell { n }, Lasting { n };
    durations: Slow { duration }, Busy { duration }, Plod { duration }, Arm { due },
);

impl KitWire for Ring {
    fn write(&self, out: &mut [u8]) -> Option<usize> {
        write_pair(self.other, u32::from(self.back), out)
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        read_pair(bytes).map(|(other, back)| Self {
            other,
            back: back != 0,
        })
    }
}

impl KitWire for Enlist {
    fn write(&self, out: &mut [u8]) -> Option<usize> {
        let Self(SubscriberType { interface, version }) = self;
        out.get_mut(..8)?
            .copy_from_slice(&interface.get().to_le_bytes());
        out.get_mut(8..10)?.copy_from_slice(&version.to_le_bytes());
        Some(10)
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        let (interface, version) = bytes.split_at_checked(8)?;
        Some(Self(SubscriberType {
            interface: u64::from_le_bytes(interface.try_into().ok()?).into(),
            version: u16::from_le_bytes(version.try_into().ok()?),
        }))
    }
}

impl KitWire for Delist {
    fn write(&self, out: &mut [u8]) -> Option<usize> {
        Enlist(self.0).write(out)
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        Enlist::read(bytes).map(|Enlist(subscribers)| Self(subscribers))
    }
}

/// Write `first` and `second` one after the other.
pub(crate) fn write_pair(first: u32, second: u32, out: &mut [u8]) -> Option<usize> {
    let at = first.write(out)?;
    Some(at + second.write(out.get_mut(at..)?)?)
}

/// Read what [`write_pair`] wrote.
pub(crate) fn read_pair(bytes: &[u8]) -> Option<(u32, u32)> {
    let (first, second) = bytes.split_at_checked(4)?;
    Some((u32::read(first)?, u32::read(second)?))
}

impl KitWire for Subscribe<u32, u32> {
    fn write(&self, out: &mut [u8]) -> Option<usize> {
        write_pair(self.subscriber, self.context, out)
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        read_pair(bytes).map(|(subscriber, context)| Self {
            subscriber,
            context,
        })
    }
}

impl KitWire for Unsubscribe<u32> {
    fn write(&self, out: &mut [u8]) -> Option<usize> {
        self.subscriber.write(out)
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        u32::read(bytes).map(|subscriber| Self { subscriber })
    }
}

impl KitWire for Roster<u32, u32> {
    fn write(&self, _: &mut [u8]) -> Option<usize> {
        Some(0)
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        bytes.is_empty().then(Self::default)
    }
}

/// Subscribers with their contexts, as [`Roster`] answers.
impl KitWire for Vec<(u32, u32)> {
    fn write(&self, out: &mut [u8]) -> Option<usize> {
        self.iter().try_fold(0, |at, &(subscriber, context)| {
            Some(at + write_pair(subscriber, context, out.get_mut(at..)?)?)
        })
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        bytes.chunks(8).map(read_pair).collect()
    }
}

impl KitWire for Heard {
    fn write(&self, out: &mut [u8]) -> Option<usize> {
        write_pair(self.counter, self.item, out)
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        read_pair(bytes).map(|(context, item)| Self {
            counter: context,
            item,
        })
    }
}

/// The item of [`Ticks`] that [`KitCodec`] cannot write.
pub const UNWRITABLE: u32 = u32::MAX;

impl KitWire for Publish<Ticks> {
    fn write(&self, out: &mut [u8]) -> Option<usize> {
        (self.0 != UNWRITABLE).then_some(self.0)?.write(out)
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        u32::read(bytes).map(Publish)
    }
}

impl<T: KitWire> Encode<T> for KitCodec {
    fn encode(&self, value: &T, buf: &mut [u8]) -> Result<usize, Unreadable> {
        value.write(buf).ok_or(Unreadable)
    }
}

impl<T: KitWire> Decode<T> for KitCodec {
    fn decode(&self, bytes: &[u8]) -> Result<T, Unreadable> {
        if T::RECENT && self.0 == Version::Older {
            return Err(Unreadable);
        }
        T::read(bytes).ok_or(Unreadable)
    }
}
