use alloc::vec::Vec;
use core::time::Duration;

use bytes::Bytes;
use serde::Deserialize;
use serde::Serialize;
use teatro::runtime::Encode;
use teatro::system::Frame;

/// Address of a silo reached over NATS: the random number it drew when it
/// started, which names the subject it listens on. A silo that restarts
/// listens on another one, so nobody answers frames meant for its earlier
/// run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Peer {
    /// Random number the silo drew when it started.
    pub incarnation: u64,
}

impl Peer {
    /// The subject the silo listens on, in the cluster of `prefix`.
    pub(crate) fn subject(self, prefix: &str) -> String {
        format!("{prefix}.{:016x}", self.incarnation)
    }
}

/// What one NATS message between silos carries, written with the codec of
/// the links. All silos of a cluster must write it alike.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Parcel {
    /// The silo that sent it.
    pub from: Peer,
    /// The frame.
    pub frame: Frame<Bytes, Peer>,
}

/// What a silo answers a [`Parcel`] with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Receipt {
    /// It took the frame: the mailbox of the grain it is for holds it, or
    /// the silo answers for it from now on.
    Accepted,
    /// It had no room for it until its deadline.
    Busy,
    /// It is fenced, and its claims lapse this long from now: written as
    /// `fenced:` and the nanoseconds.
    Fenced(Duration),
    /// It could not read the parcel.
    Unreadable,
}

/// How a fenced silo's receipt starts, before the nanoseconds until its
/// claims lapse.
const FENCED: &[u8] = b"fenced:";

impl From<Receipt> for Bytes {
    fn from(receipt: Receipt) -> Self {
        match receipt {
            Receipt::Accepted => Self::from_static(b"accepted"),
            Receipt::Busy => Self::from_static(b"busy"),
            Receipt::Fenced(lapse_in) => {
                let mut fenced = FENCED.to_vec();
                fenced.extend_from_slice(lapse_in.as_nanos().to_string().as_bytes());
                Self::from(fenced)
            }
            Receipt::Unreadable => Self::from_static(b"unreadable"),
        }
    }
}

impl From<&[u8]> for Receipt {
    /// Answers of later versions read as [`Unreadable`](Self::Unreadable):
    /// the frame did not get through.
    fn from(bytes: &[u8]) -> Self {
        match bytes {
            b"accepted" => Self::Accepted,
            b"busy" => Self::Busy,
            _ => bytes
                .strip_prefix(FENCED)
                .and_then(|nanos| core::str::from_utf8(nanos).ok()?.parse().ok())
                .map_or(Self::Unreadable, |nanos| {
                    Self::Fenced(Duration::from_nanos(nanos))
                }),
        }
    }
}

/// Encode `value` in at most `limit` bytes, starting with a buffer of
/// `initial`; `None` when it does not fit or cannot be encoded.
pub(crate) fn encode<T>(
    codec: &impl Encode<T>,
    value: &T,
    initial: usize,
    limit: usize,
) -> Option<Vec<u8>> {
    teatro_silo::encode_growing(initial, limit, |buf| codec.encode(value, buf)).ok()
}

#[cfg(test)]
mod tests {
    use core::time::Duration;

    use bytes::Bytes;

    use super::Receipt;

    #[test]
    fn receipts_read_back_as_written() {
        let receipts = [
            Receipt::Accepted,
            Receipt::Busy,
            Receipt::Fenced(Duration::from_nanos(1_234_567_890)),
            Receipt::Unreadable,
        ];
        for receipt in receipts {
            let bytes = Bytes::from(receipt);
            assert_eq!(Receipt::from(bytes.as_ref()), receipt);
        }
    }

    #[test]
    fn receipts_of_later_versions_read_as_unreadable() {
        for bytes in [&b"fenced:soon"[..], b"fenced:", b"moved"] {
            assert_eq!(Receipt::from(bytes), Receipt::Unreadable);
        }
    }
}
