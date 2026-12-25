use alloc::borrow::Cow;
use alloc::borrow::ToOwned as _;
use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;
use core::time::Duration;

use async_nats::HeaderMap;
use async_nats::header::HeaderName;
use bytes::Bytes;
use serde::Deserialize;
use serde::Serialize;
use teatro::CallError;
use teatro::runtime::Encode;
use teatro::system::Frame;
use teatro::system::Kind;

use crate::headers::digits;
use crate::headers::duration;
use crate::headers::error_in;
use crate::headers::error_words;
use crate::headers::nanos;
use crate::headers::single;
use crate::headers::wire_len;

/// Address of a silo reached over NATS: the name it goes by and the random
/// number it drew when it started, which together name the subjects it
/// listens on.
///
/// A frame travels on `{prefix}.{to}.{incarnation}.{from}.{incarnation}`,
/// with incarnations in 16 hexadecimal digits. See
/// [permissions](crate::link#permissions).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Peer {
    /// The name the silo goes by in the subjects of its links, from
    /// [`LinkConfig::name`](crate::link::LinkConfig::name).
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
        Self::from_parts(name, incarnation)
    }

    /// This silo as headers name it, `{name}.{incarnation}` as in subjects;
    /// `None` when its name is not one subject token.
    pub(crate) fn token(&self) -> Option<String> {
        named(&self.name).then(|| format!("{}.{:016x}", self.name, self.incarnation))
    }

    /// The silo that `token` names as [`token`](Self::token) does.
    pub(crate) fn from_token(token: &str) -> Option<Self> {
        let (name, incarnation) = token.rsplit_once('.')?;
        Self::from_parts(name, incarnation)
    }

    fn from_parts(name: &str, incarnation: &str) -> Option<Self> {
        let incarnation = digits(incarnation)?;
        named(name).then(|| Self {
            name: Cow::Owned(name.to_owned()),
            incarnation,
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

/// What a silo answers a frame with, in the header `Teatro-Receipt` of a
/// message without a body, unless it is [`Replied`](Self::Replied).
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
    /// It could not read the headers of the frame.
    Unreadable,
    /// The subject of the frame names no sender.
    Refused,
    /// It took the call, and the body is the payload of its reply.
    Replied,
    /// It took the call, which got no reply for this reason: written in
    /// the headers that a frame says it in.
    Unreplied(CallError),
}

/// The header a [`Receipt`] travels in.
const RECEIPT: &str = "Teatro-Receipt";

/// How a fenced silo's receipt starts, before the nanoseconds until its
/// claims lapse.
const FENCED: &str = "fenced:";

impl From<Receipt> for HeaderMap {
    fn from(receipt: Receipt) -> Self {
        let word = match receipt {
            Receipt::Accepted => "accepted",
            Receipt::Busy => "busy",
            Receipt::Full => "full",
            Receipt::Fenced(lapse_in) => &format!("{FENCED}{}", nanos(lapse_in)),
            Receipt::Unknown => "unknown",
            Receipt::Unreadable => "unreadable",
            Receipt::Refused => "refused",
            Receipt::Replied => "replied",
            Receipt::Unreplied(_) => "unreplied",
        };
        let mut headers = Self::new();
        headers.insert(HeaderName::from_static(RECEIPT), word);
        if let Receipt::Unreplied(error) = receipt {
            for (name, word) in error_words(error) {
                headers.insert(HeaderName::from_static(name), word);
            }
        }
        headers
    }
}

impl From<Option<&HeaderMap>> for Receipt {
    /// An answer without a receipt, or with one of a later version, reads as
    /// [`Unreadable`](Self::Unreadable): nobody can tell what became of the
    /// frame.
    fn from(headers: Option<&HeaderMap>) -> Self {
        let word = headers.and_then(|headers| single(headers, RECEIPT).ok().flatten());
        match word {
            Some("accepted") => Self::Accepted,
            Some("busy") => Self::Busy,
            Some("full") => Self::Full,
            Some("refused") => Self::Refused,
            Some("unknown") => Self::Unknown,
            Some("replied") => Self::Replied,
            Some("unreplied") => Self::Unreplied(headers.map_or(CallError::NoReply, error_in)),
            Some(word) => word
                .strip_prefix(FENCED)
                .and_then(duration)
                .map_or(Self::Unreadable, Self::Fenced),
            None => Self::Unreadable,
        }
    }
}

/// The headers and body of an answer that carries `frame`, the reply to a
/// call or why there is none; `None` when `frame` is neither, or the answer
/// would be larger than `max_message`.
pub(crate) fn carried(
    frame: &Frame<Bytes, Peer>,
    max_message: usize,
) -> Option<(HeaderMap, Bytes)> {
    let (receipt, body) = match frame.header.kind {
        Kind::Reply(_) => (Receipt::Replied, frame.payload.clone()),
        Kind::NoReply(_, error) => (Receipt::Unreplied(error), Bytes::new()),
        Kind::Send | Kind::Call(_) | Kind::Outcome | Kind::NoOutcome(_) | Kind::Moved => {
            return None;
        }
    };
    let headers = HeaderMap::from(receipt);
    (wire_len(&headers).saturating_add(body.len()) <= max_message).then_some((headers, body))
}

/// The frame that an answer with `receipt` and `body` carries back to the
/// silo that sent `sent`, a call, as [`carried`] wrote it; `None` when the
/// answer carries none, or `sent` is no call.
pub(crate) fn answer_to(
    sent: &Frame<Bytes, Peer>,
    receipt: Receipt,
    body: Bytes,
) -> Option<Frame<Bytes, Peer>> {
    let Kind::Call(id) = sent.header.kind else {
        return None;
    };
    let unreplied = |error| Frame::no_reply(sent.header, id, error, Bytes::new());
    match receipt {
        Receipt::Replied => {
            let mut frame = unreplied(CallError::NoReply);
            frame.header.kind = Kind::Reply(id);
            frame.payload = body;
            Some(frame)
        }
        Receipt::Unreplied(error) => Some(unreplied(error)),
        Receipt::Accepted
        | Receipt::Busy
        | Receipt::Full
        | Receipt::Fenced(_)
        | Receipt::Unknown
        | Receipt::Unreadable
        | Receipt::Refused => None,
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

    use async_nats::HeaderMap;
    use bytes::Bytes;
    use rstest::rstest;
    use teatro::CallError;
    use teatro::messaging::Refusal;
    use teatro::system::Frame;
    use teatro::system::Header;
    use teatro::system::Kind;
    use teatro_postcard::Postcard;

    use super::Peer;
    use super::Receipt;
    use super::answer_to;
    use super::carried;
    use super::encode;
    use super::named;
    use crate::golden::written;
    use crate::headers::tests::frames;
    use crate::headers::tests::full;
    use crate::headers::wire_len;
    use crate::link::LinkConfig;

    const RECEIPTS: [Receipt; 11] = [
        Receipt::Accepted,
        Receipt::Busy,
        Receipt::Full,
        Receipt::Fenced(Duration::new(2, 7)),
        Receipt::Unknown,
        Receipt::Unreadable,
        Receipt::Refused,
        Receipt::Replied,
        Receipt::Unreplied(CallError::Refused(Refusal::Full)),
        Receipt::Unreplied(CallError::Refused(Refusal::Other)),
        Receipt::Unreplied(CallError::NoReply),
    ];

    #[test]
    fn receipts_read_back_as_written() {
        for receipt in RECEIPTS {
            let headers = HeaderMap::from(receipt);
            assert_eq!(Receipt::from(Some(&headers)), receipt);
        }
    }

    /// A silo listens on its inbox, and a sender names itself in the
    /// subject. A silo that writes another subject than its peer listens on
    /// finds no responders and takes the peer for gone; one that reads the
    /// sender from another place refuses every frame.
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

    /// What a silo answers a frame with, in the header of a message. A sender
    /// that does not know an answer reads it as unreadable, and cannot tell
    /// whether its frame arrived.
    #[test]
    fn receipts_keep_their_header() {
        let lines: Vec<String> = RECEIPTS
            .into_iter()
            .map(|receipt| written(&format!("{receipt:?}"), &receipt.into(), &[]))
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
            "teatro.link.right.0000000000000002.left.+000000000000002",
            "teatro.link.right.0000000000000002.left.000000000000000A",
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
    fn answers_without_headers_read_as_unreadable() {
        assert_eq!(Receipt::from(None), Receipt::Unreadable);
    }

    #[rstest]
    #[case::missing(&[])]
    #[case::no_number(&["fenced:soon"])]
    #[case::no_time(&["fenced:"])]
    #[case::signed(&["fenced:+1"])]
    #[case::later(&["moved"])]
    #[case::twice(&["accepted", "accepted"])]
    fn receipts_that_are_none_read_as_unreadable(#[case] values: &[&str]) {
        let mut headers = HeaderMap::new();
        for value in values {
            headers.append("Teatro-Receipt", *value);
        }
        assert_eq!(Receipt::from(Some(&headers)), Receipt::Unreadable);
    }

    #[rstest]
    #[case::none(&[])]
    #[case::later(&["shed"])]
    fn errors_of_a_later_version_read_as_no_reply(#[case] values: &[&str]) {
        let mut headers = HeaderMap::new();
        headers.append("Teatro-Receipt", "unreplied");
        for value in values {
            headers.append("Teatro-Error", *value);
        }
        assert_eq!(
            Receipt::from(Some(&headers)),
            Receipt::Unreplied(CallError::NoReply)
        );
    }

    /// What the caller's silo makes of the answer that carries `reply`.
    fn rebuilt(
        sent: &Frame<Bytes, Peer>,
        reply: &Frame<Bytes, Peer>,
    ) -> Option<Frame<Bytes, Peer>> {
        let (headers, body) = carried(reply, 1_024)?;
        answer_to(sent, Receipt::from(Some(&headers)), body)
    }

    /// The reply an answer carries reads as the frame the peer would have
    /// sent, but for what only the call said.
    #[rstest]
    #[case::replied(Kind::Reply(9), Bytes::from_static(b"reply"))]
    #[case::full(Kind::NoReply(9, CallError::Refused(Refusal::Full)), Bytes::new())]
    #[case::refused(Kind::NoReply(9, CallError::Refused(Refusal::Other)), Bytes::new())]
    #[case::no_reply(Kind::NoReply(9, CallError::NoReply), Bytes::new())]
    fn replies_are_rebuilt_from_the_call(#[case] kind: Kind, #[case] payload: Bytes) {
        let sent = full(Kind::Call(9));
        let mut reply = full(kind);
        reply.payload = payload.clone();
        let expected = Frame {
            header: Header {
                kind,
                ttl: None,
                waits: None,
                leave: None,
                hops: 0,
                ..sent.header
            },
            key: Bytes::new(),
            payload,
            continuation: None,
            peer: None,
            id: None,
        };
        assert_eq!(rebuilt(&sent, &reply), Some(expected));
    }

    #[test]
    fn answers_carry_only_replies_to_calls() {
        for frame in frames() {
            let replies = matches!(frame.header.kind, Kind::Reply(_) | Kind::NoReply(..));
            assert_eq!(carried(&frame, 1_024).is_some(), replies, "{frame:?}");
            let call = matches!(frame.header.kind, Kind::Call(_));
            let answer = answer_to(&frame, Receipt::Replied, Bytes::new());
            assert_eq!(answer.is_some(), call, "{frame:?}");
        }
        for receipt in &RECEIPTS[..7] {
            let answer = answer_to(&full(Kind::Call(1)), *receipt, Bytes::new());
            assert_eq!(answer, None, "{receipt:?}");
        }
    }

    #[test]
    fn replies_too_large_for_an_answer_are_not_carried() {
        let reply = full(Kind::Reply(1));
        let size = wire_len(&Receipt::Replied.into()) + reply.payload.len();
        assert!(carried(&reply, size).is_some());
        assert!(carried(&reply, size - 1).is_none());
    }

    #[test]
    fn long_fences_saturate() {
        let headers = HeaderMap::from(Receipt::Fenced(Duration::MAX));
        assert_eq!(
            Receipt::from(Some(&headers)),
            Receipt::Fenced(Duration::from_nanos(u64::MAX))
        );
    }
}
