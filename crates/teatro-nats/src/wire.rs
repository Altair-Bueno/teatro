use alloc::vec;
use alloc::vec::Vec;
use core::time::Duration;

use bytes::Bytes;
use serde::Deserialize;
use serde::Serialize;
use teatro::runtime::Encode;
use teatro::system::Frame;
use teatro::system::Header;
use teatro::system::Kind;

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
    /// Its ingress took the frame.
    Accepted,
    /// Its ingress has no room for it.
    Busy,
    /// It could not read the parcel.
    Unreadable,
}

impl From<Receipt> for Bytes {
    fn from(receipt: Receipt) -> Self {
        Self::from_static(match receipt {
            Receipt::Accepted => b"accepted",
            Receipt::Busy => b"busy",
            Receipt::Unreadable => b"unreadable",
        })
    }
}

impl From<&[u8]> for Receipt {
    /// Answers of later versions read as [`Unreadable`](Self::Unreadable):
    /// the frame did not get through.
    fn from(bytes: &[u8]) -> Self {
        match bytes {
            b"accepted" => Self::Accepted,
            b"busy" => Self::Busy,
            _ => Self::Unreadable,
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
    let mut size = initial.clamp(1, limit.max(1));
    loop {
        let mut buf = vec![0; size];
        if let Ok(written) = codec.encode(value, &mut buf) {
            buf.truncate(written);
            return Some(buf);
        }
        if size >= limit {
            return None;
        }
        size = size.saturating_mul(2).min(limit);
    }
}

/// The notice that the grain a frame named is not held by the silo it was
/// sent to, which the sender learns as its location being `here`.
pub(crate) const fn forget(header: Header, key: Bytes, here: Peer) -> Frame<Bytes, Peer> {
    Frame {
        header: Header {
            kind: Kind::Moved,
            ttl: None,
            hops: 0,
            ..header
        },
        key,
        payload: Bytes::new(),
        continuation: None,
        peer: Some(here),
    }
}

/// The one-way `frame` that did not reach its peer, `elapsed` after it was
/// sent, as this silo delivers it again: one hop further, so that its grain
/// is looked up afresh, with what is left of its time; `None` once it
/// expired.
pub(crate) fn resend(
    mut frame: Frame<Bytes, Peer>,
    elapsed: Duration,
) -> Option<Frame<Bytes, Peer>> {
    frame.header.hops = frame.header.hops.checked_add(1)?;
    if let Some(ttl) = frame.header.ttl {
        frame.header.ttl = Some(ttl.checked_sub(elapsed).filter(|left| !left.is_zero())?);
    }
    Some(frame)
}

/// The answer to call `id` that no reply will come.
pub(crate) const fn no_reply(header: Header, id: u64) -> Frame<Bytes, Peer> {
    Frame {
        header: Header {
            kind: Kind::NoReply(id),
            ttl: None,
            hops: 0,
            ..header
        },
        key: Bytes::new(),
        payload: Bytes::new(),
        continuation: None,
        peer: None,
    }
}
