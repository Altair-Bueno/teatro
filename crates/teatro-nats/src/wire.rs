use alloc::borrow::Cow;
use alloc::borrow::ToOwned as _;
use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;
use core::time::Duration;

use bytes::Bytes;
use serde::Deserialize;
use serde::Serialize;
use teatro::runtime::Encode;
use teatro::system::Frame;

/// Address of a silo reached over NATS: the name it goes by and the random
/// number it drew when it started, which together name the subjects it
/// listens on. A silo that restarts listens on others, so nobody answers
/// frames meant for its earlier run.
///
/// A frame travels on `{prefix}.{to}.{incarnation}.{from}.{incarnation}`,
/// naming its receiver and its sender, with incarnations in 16 hexadecimal
/// digits; the receiver takes the sender from the subject.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Peer {
    /// The name the silo goes by in the subjects of its links, from
    /// [`LinkConfig::name`](crate::LinkConfig::name).
    pub name: Cow<'static, str>,
    /// Random number the silo drew when it started.
    pub incarnation: u64,
}

impl Peer {
    /// The subject of frames from `from` to this silo, in the cluster of
    /// `prefix`.
    pub(crate) fn subject(&self, prefix: &str, from: &Self) -> String {
        format!(
            "{prefix}.{}.{:016x}.{}.{:016x}",
            self.name, self.incarnation, from.name, from.incarnation
        )
    }

    /// The subjects of every frame to this silo, in the cluster of
    /// `prefix`.
    pub(crate) fn inbox(&self, prefix: &str) -> String {
        format!("{prefix}.{}.{:016x}.*.*", self.name, self.incarnation)
    }

    /// The sender `subject`, a subject of frames to some silo, names;
    /// `None` when it names none.
    pub(crate) fn sender(subject: &str) -> Option<Self> {
        let (rest, incarnation) = subject.rsplit_once('.')?;
        let (_, name) = rest.rsplit_once('.')?;
        if incarnation.len() != 16 || !named(name) {
            return None;
        }
        Some(Self {
            name: Cow::Owned(name.to_owned()),
            incarnation: u64::from_str_radix(incarnation, 16).ok()?,
        })
    }
}

/// Whether `name` can name a silo in a subject: one token, with no dots,
/// wildcards or white space.
pub(crate) fn named(name: &str) -> bool {
    !name.is_empty()
        && !name
            .chars()
            .any(|c| matches!(c, '.' | '*' | '>') || c.is_whitespace())
}

/// What one NATS message between silos carries, written with the codec of
/// the links. All silos of a cluster must write it alike.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Parcel {
    /// The silo that sent it, which must be the one its subject names:
    /// silos refuse parcels naming another.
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
    /// It cannot take the frame, which reached no mailbox.
    Busy,
    /// The mailbox of the grain is open and has no room for the frame, which
    /// was not queued.
    Full,
    /// It is fenced, and its claims lapse this long from now: written as
    /// `fenced:` and the nanoseconds.
    Fenced(Duration),
    /// It cannot tell whether it took the frame.
    Unknown,
    /// It could not read the parcel.
    Unreadable,
    /// The parcel named a sender other than its subject.
    Refused,
}

/// How a fenced silo's receipt starts, before the nanoseconds until its
/// claims lapse.
const FENCED: &[u8] = b"fenced:";

impl From<Receipt> for Bytes {
    fn from(receipt: Receipt) -> Self {
        match receipt {
            Receipt::Accepted => Self::from_static(b"accepted"),
            Receipt::Busy => Self::from_static(b"busy"),
            Receipt::Full => Self::from_static(b"full"),
            Receipt::Fenced(lapse_in) => {
                let mut fenced = FENCED.to_vec();
                fenced.extend_from_slice(lapse_in.as_nanos().to_string().as_bytes());
                Self::from(fenced)
            }
            Receipt::Unknown => Self::from_static(b"unknown"),
            Receipt::Unreadable => Self::from_static(b"unreadable"),
            Receipt::Refused => Self::from_static(b"refused"),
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
            b"full" => Self::Full,
            b"refused" => Self::Refused,
            b"unknown" => Self::Unknown,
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
    use teatro::runtime::Decode as _;
    use teatro::runtime::Fingerprint;
    use teatro::runtime::Postcard;
    use teatro::system::Frame;
    use teatro::system::Header;
    use teatro::system::Kind;

    use super::Parcel;
    use super::Peer;
    use super::Receipt;
    use super::encode;
    use super::named;
    use crate::LinkConfig;

    #[test]
    fn receipts_read_back_as_written() {
        let receipts = [
            Receipt::Accepted,
            Receipt::Busy,
            Receipt::Full,
            Receipt::Fenced(Duration::from_nanos(1_234_567_890)),
            Receipt::Unknown,
            Receipt::Unreadable,
            Receipt::Refused,
        ];
        for receipt in receipts {
            let bytes = Bytes::from(receipt);
            assert_eq!(Receipt::from(bytes.as_ref()), receipt);
        }
    }

    #[test]
    fn parcels_keep_how_long_their_caller_waits() {
        for waits in [None, Some(Duration::new(3, 7))] {
            let parcel = Parcel {
                from: Peer {
                    name: "left".into(),
                    incarnation: 1,
                },
                frame: Frame {
                    header: Header {
                        interface: Fingerprint::from(1),
                        version: 2,
                        message: Fingerprint::from(3),
                        kind: Kind::Call(4),
                        ttl: Some(Duration::from_secs(5)),
                        waits,
                        leave: waits.map(|waits| waits / 2),
                        hops: 0,
                        trace: None,
                    },
                    key: Bytes::from_static(b"key"),
                    payload: Bytes::from_static(b"payload"),
                    continuation: None,
                    peer: None,
                    id: None,
                },
            };
            let written = encode(&Postcard, &parcel, 16, 1024).unwrap();
            let read: Parcel = Postcard.decode(&written).unwrap();
            assert_eq!(read, parcel);
        }
    }

    /// A silo listens on its inbox, and a sender names itself in the
    /// subject. A silo that writes another subject than its peer listens on
    /// finds no responders and takes the peer for gone; one that reads the
    /// sender from another place refuses every parcel.
    #[test]
    fn subjects_keep_their_layout() {
        let to = Peer {
            name: "right".into(),
            incarnation: 2,
        };
        let from = Peer {
            name: "left".into(),
            incarnation: u64::MAX,
        };
        let prefix = LinkConfig::builder().build().prefix;
        let subject = to.subject(&prefix, &from);
        assert_eq!(Peer::sender(&subject), Some(from));

        insta::assert_snapshot!(format!("frame: {subject}\ninbox: {}", to.inbox(&prefix)));
    }

    /// What a silo answers a parcel with. A sender that does not know an
    /// answer reads it as unreadable, and cannot tell whether its frame
    /// arrived.
    #[test]
    fn receipts_keep_their_bytes() {
        let receipts = [
            Receipt::Accepted,
            Receipt::Busy,
            Receipt::Full,
            Receipt::Fenced(Duration::new(2, 7)),
            Receipt::Unknown,
            Receipt::Unreadable,
            Receipt::Refused,
        ];
        let lines: Vec<String> = receipts
            .into_iter()
            .map(|receipt| {
                let bytes = Bytes::from(receipt);
                format!("{receipt:?}: {}\n", String::from_utf8_lossy(&bytes))
            })
            .collect();

        insta::assert_snapshot!(lines.concat());
    }

    /// A [`Peer`] is also what a directory keeps in claims and records of a
    /// silo, in the cluster's codec. A version that encodes it otherwise
    /// reads those of the other as another silo, or not at all.
    #[test]
    fn peers_keep_their_encoding() {
        let peer = Peer {
            name: "left".into(),
            incarnation: 0x0102_0304_0506_0708,
        };
        let written = encode(&Postcard, &peer, 16, 1024).unwrap();

        insta::assert_snapshot!(hex::encode(written));
    }

    #[test]
    fn subjects_without_a_sender_name_none() {
        for subject in [
            "teatro.link.right.0000000000000002.left.2",
            "teatro.link.right.0000000000000002.*.0000000000000002",
            "teatro.link.right.0000000000000002.left.zzzzzzzzzzzzzzzz",
            "0000000000000002",
        ] {
            assert_eq!(Peer::sender(subject), None, "{subject}");
        }
    }

    #[test]
    fn names_are_one_subject_token() {
        for name in ["", "a.b", "*", ">", "a b"] {
            assert!(!named(name), "{name:?}");
        }
        assert!(named("edge-7"));
    }

    #[test]
    fn receipts_of_later_versions_read_as_unreadable() {
        for bytes in [&b"fenced:soon"[..], b"fenced:", b"moved"] {
            assert_eq!(Receipt::from(bytes), Receipt::Unreadable);
        }
    }
}
