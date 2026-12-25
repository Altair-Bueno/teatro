//! What a frame says besides its payload, as the headers of its NATS message.
//!
//! Fingerprints are 16 lowercase hexadecimal digits; versions, hops,
//! correlation ids and durations, in nanoseconds, are decimal; keys and
//! contexts are base64url without padding. A header given twice is as bad as
//! one that does not parse, as nobody can tell which value to believe.

use alloc::format;
use alloc::string::String;
use alloc::string::ToString as _;
use core::iter;
use core::str::FromStr;
use core::time::Duration;

use async_nats::HeaderMap;
use async_nats::HeaderValue;
use async_nats::header::HeaderName;
use base64::Engine as _;
use base64::prelude::BASE64_URL_SAFE_NO_PAD;
use bytes::Bytes;
use teatro::CallError;
use teatro::messaging::Refusal;
use teatro::runtime::Fingerprint;
use teatro::system::Continuation;
use teatro::system::Frame;
use teatro::system::Header;
use teatro::system::Kind;
use teatro::system::Wanted;

use crate::wire::Peer;

pub(crate) const INTERFACE: &str = "Teatro-Interface";
pub(crate) const VERSION: &str = "Teatro-Version";
pub(crate) const MESSAGE: &str = "Teatro-Message";
const KIND: &str = "Teatro-Kind";
const KEY: &str = "Teatro-Key";
/// The correlation id of a call, or of the answer to one.
const CORRELATION: &str = "Teatro-Correlation";
/// Why a call got no reply.
const ERROR: &str = "Teatro-Error";
/// Why a call was refused, if that was for want of room. It is a header of its
/// own, as a silo of an older version takes a new word in [`ERROR`] for no
/// reply.
const REFUSAL: &str = "Teatro-Refusal";
const TTL: &str = "Teatro-Ttl";
const WAITS: &str = "Teatro-Waits";
const LEAVE: &str = "Teatro-Leave";
/// How often the frame was forwarded, unless it never was.
const HOPS: &str = "Teatro-Hops";
/// The silo a frame came from first, or, in an answer to a frame sent by name,
/// the silo that answered.
const PEER: &str = "Teatro-Peer";
/// Says that the sender of a call takes its reply in the answer to the frame.
const ANSWER: &str = "Teatro-Answer";
/// What [`ask_reply`] adds to a message's size, as [`wire_len`] counts it.
pub(crate) const ASKING: usize = "Teatro-Answer: reply\r\n".len();
/// The span the frame was sent from, by the name W3C Trace Context gives it.
pub(crate) const TRACE: &str = "traceparent";
const CONTINUATION_INTERFACE: &str = "Teatro-Continuation-Interface";
const CONTINUATION_VERSION: &str = "Teatro-Continuation-Version";
const CONTINUATION_KEY: &str = "Teatro-Continuation-Key";
const CONTINUATION_MESSAGE: &str = "Teatro-Continuation-Message";
const CONTINUATION_CONTEXT: &str = "Teatro-Continuation-Context";
/// What the grain of the continuation wants, unless that is the reply.
const CONTINUATION_WANTED: &str = "Teatro-Continuation-Wanted";

/// A header that a message must have is missing, or one it has is malformed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Unreadable;

/// The headers of `frame`, which say all of it but its payload and its `id`;
/// `None` when they would not read back, as the name of its peer is not one
/// subject token.
pub(crate) fn write(frame: &Frame<Bytes, Peer>) -> Option<HeaderMap> {
    let Frame {
        header,
        key,
        payload: _payload,
        continuation,
        peer,
        id: _id,
    } = frame;
    let Header {
        interface,
        version,
        message,
        kind,
        ttl,
        waits,
        leave,
        hops,
        trace,
    } = *header;
    let mut headers = HeaderMap::new();
    let mut set = |name, value: String| headers.insert(HeaderName::from_static(name), value);

    if let Some(peer) = peer {
        set(PEER, peer.token()?);
    }
    set(INTERFACE, hex(interface));
    set(VERSION, version.to_string());
    set(MESSAGE, hex(message));
    set(KEY, BASE64_URL_SAFE_NO_PAD.encode(key));
    let (word, correlation, error) = match kind {
        Kind::Send => ("send", None, None),
        Kind::Call(id) => ("call", Some(id), None),
        Kind::Reply(id) => ("reply", Some(id), None),
        Kind::NoReply(id, error) => ("no-reply", Some(id), Some(error)),
        Kind::Outcome => ("outcome", None, None),
        Kind::NoOutcome(error) => ("no-outcome", None, Some(error)),
        Kind::Moved => ("moved", None, None),
    };
    set(KIND, word.into());
    if let Some(id) = correlation {
        set(CORRELATION, id.to_string());
    }
    if let Some(error) = error {
        for (name, word) in error_words(error) {
            set(name, word.into());
        }
    }
    for (name, time) in [(TTL, ttl), (WAITS, waits), (LEAVE, leave)] {
        if let Some(time) = time {
            set(name, nanos(time).to_string());
        }
    }
    if hops > 0 {
        set(HOPS, hops.to_string());
    }
    if let Some(trace) = trace {
        set(TRACE, trace.to_string());
    }
    if let Some(Continuation {
        interface,
        version,
        key,
        message,
        context,
        wanted,
    }) = continuation
    {
        set(CONTINUATION_INTERFACE, hex(*interface));
        set(CONTINUATION_VERSION, version.to_string());
        set(CONTINUATION_KEY, BASE64_URL_SAFE_NO_PAD.encode(key));
        set(CONTINUATION_MESSAGE, hex(*message));
        set(CONTINUATION_CONTEXT, BASE64_URL_SAFE_NO_PAD.encode(context));
        match wanted {
            Wanted::Reply => {}
            Wanted::Acknowledgement => set(CONTINUATION_WANTED, "acknowledgement".into()),
        }
    }
    Some(headers)
}

/// The frame of a message with `headers` and `payload`, without an `id`.
/// Headers it does not know are ignored, a bad trace costs only the trace,
/// and an error it cannot tell is [`CallError::NoReply`]: the call may have
/// run.
pub(crate) fn read(headers: &HeaderMap, payload: Bytes) -> Result<Frame<Bytes, Peer>, Unreadable> {
    let header = Header {
        interface: required(headers, INTERFACE, fingerprint)?,
        version: required(headers, VERSION, decimal)?,
        message: required(headers, MESSAGE, fingerprint)?,
        kind: kind(headers)?,
        ttl: optional(headers, TTL, duration)?,
        waits: optional(headers, WAITS, duration)?,
        leave: optional(headers, LEAVE, duration)?,
        hops: optional(headers, HOPS, decimal)?.unwrap_or(0),
        trace: optional(headers, TRACE, |trace| trace.parse().ok())
            .ok()
            .flatten(),
    };
    Ok(Frame {
        header,
        key: required(headers, KEY, base64url)?,
        payload,
        continuation: continuation(headers)?,
        peer: optional(headers, PEER, Peer::from_token)?,
        id: None,
    })
}

/// Have the answer with `headers` name the silo that gives it, by its `token`.
pub(crate) fn sign(headers: &mut HeaderMap, token: &str) {
    headers.insert(HeaderName::from_static(PEER), token);
}

/// The silo the answer with `headers` names as [`sign`] does; `None` when it
/// names none, or none that can be told.
pub(crate) fn answerer(headers: &HeaderMap) -> Option<Peer> {
    optional(headers, PEER, Peer::from_token).ok().flatten()
}

fn kind(headers: &HeaderMap) -> Result<Kind, Unreadable> {
    let id = || required(headers, CORRELATION, decimal);
    Ok(match single(headers, KIND)? {
        Some("send") => Kind::Send,
        Some("call") => Kind::Call(id()?),
        Some("reply") => Kind::Reply(id()?),
        Some("no-reply") => Kind::NoReply(id()?, error_in(headers)),
        Some("outcome") => Kind::Outcome,
        Some("no-outcome") => Kind::NoOutcome(error_in(headers)),
        Some("moved") => Kind::Moved,
        Some(_) | None => return Err(Unreadable),
    })
}

/// The headers that say `error`, by name, with what they hold.
pub(crate) fn error_words(error: CallError) -> impl Iterator<Item = (&'static str, &'static str)> {
    let (word, reason) = match error {
        CallError::Refused(Refusal::Full) => ("refused", Some("full")),
        CallError::Refused(Refusal::Other) => ("refused", None),
        CallError::NoReply => ("no-reply", None),
    };
    iter::once((ERROR, word)).chain(reason.map(|reason| (REFUSAL, reason)))
}

/// The error that `headers` say, as [`error_words`] gives them;
/// [`CallError::NoReply`] when they say none known: the call may have run.
pub(crate) fn error_in(headers: &HeaderMap) -> CallError {
    match single(headers, ERROR) {
        Ok(Some("refused")) => CallError::Refused(match single(headers, REFUSAL) {
            Ok(Some("full")) => Refusal::Full,
            _ => Refusal::Other,
        }),
        _ => CallError::NoReply,
    }
}

/// Ask in `headers`, those of a call, for its reply in the answer.
pub(crate) fn ask_reply(headers: &mut HeaderMap) {
    headers.insert(HeaderName::from_static(ANSWER), "reply");
}

/// Whether `headers` ask for the reply in the answer. Anything else the header
/// says, or saying it twice, only means that they do not.
pub(crate) fn asks_reply(headers: &HeaderMap) -> bool {
    matches!(single(headers, ANSWER), Ok(Some("reply")))
}

/// The continuation of a message that has any header of one.
fn continuation(headers: &HeaderMap) -> Result<Option<Continuation<Bytes>>, Unreadable> {
    let names = [
        CONTINUATION_INTERFACE,
        CONTINUATION_VERSION,
        CONTINUATION_KEY,
        CONTINUATION_MESSAGE,
        CONTINUATION_CONTEXT,
        CONTINUATION_WANTED,
    ];
    let given = |name| headers.get(HeaderName::from_static(name)).is_some();
    if !names.into_iter().any(given) {
        return Ok(None);
    }
    let wanted = |word: &str| match word {
        "reply" => Some(Wanted::Reply),
        "acknowledgement" => Some(Wanted::Acknowledgement),
        _ => None,
    };
    Ok(Some(Continuation {
        interface: required(headers, CONTINUATION_INTERFACE, fingerprint)?,
        version: required(headers, CONTINUATION_VERSION, decimal)?,
        key: required(headers, CONTINUATION_KEY, base64url)?,
        message: required(headers, CONTINUATION_MESSAGE, fingerprint)?,
        context: required(headers, CONTINUATION_CONTEXT, base64url)?,
        wanted: optional(headers, CONTINUATION_WANTED, wanted)?.unwrap_or_default(),
    }))
}

/// How many bytes `headers` add to a message, as NATS servers count it
/// against their `max_payload`: the version line, a line for each value, and
/// an empty one.
pub(crate) fn wire_len(headers: &HeaderMap) -> usize {
    let lines = headers.iter().flat_map(|(name, values)| {
        let name: &str = name.as_ref();
        values
            .iter()
            .map(move |value| name.len() + ": ".len() + value.as_str().len() + "\r\n".len())
    });
    "NATS/1.0\r\n".len() + lines.sum::<usize>() + "\r\n".len()
}

/// The value of the header `name`, if there is one.
pub(crate) fn single<'h>(
    headers: &'h HeaderMap,
    name: &'static str,
) -> Result<Option<&'h str>, Unreadable> {
    let mut values = headers.get_all(HeaderName::from_static(name));
    let value = values.next();
    if values.next().is_some() {
        return Err(Unreadable);
    }
    Ok(value.map(HeaderValue::as_str))
}

/// What `parse` makes of the header `name`, if there is one.
pub(crate) fn optional<T>(
    headers: &HeaderMap,
    name: &'static str,
    parse: impl FnOnce(&str) -> Option<T>,
) -> Result<Option<T>, Unreadable> {
    single(headers, name)?
        .map(|value| parse(value).ok_or(Unreadable))
        .transpose()
}

/// What `parse` makes of the header `name`, which must be there.
pub(crate) fn required<T>(
    headers: &HeaderMap,
    name: &'static str,
    parse: impl FnOnce(&str) -> Option<T>,
) -> Result<T, Unreadable> {
    optional(headers, name, parse)?.ok_or(Unreadable)
}

pub(crate) fn hex(fingerprint: Fingerprint) -> String {
    format!("{:016x}", fingerprint.get())
}

pub(crate) fn fingerprint(text: &str) -> Option<Fingerprint> {
    digits(text).map(Fingerprint::from)
}

/// The number that 16 lowercase hexadecimal digits write.
pub(crate) fn digits(text: &str) -> Option<u64> {
    let fixed = text.len() == 16 && text.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'));
    u64::from_str_radix(text, 16).ok().filter(|_| fixed)
}

/// The number `text` writes in decimal, without a sign.
pub(crate) fn decimal<T: FromStr>(text: &str) -> Option<T> {
    let unsigned = text.bytes().all(|b| b.is_ascii_digit());
    text.parse().ok().filter(|_| unsigned)
}

/// `time` in nanoseconds, or the most a `u64` holds.
pub(crate) fn nanos(time: Duration) -> u64 {
    u64::try_from(time.as_nanos()).unwrap_or(u64::MAX)
}

pub(crate) fn duration(text: &str) -> Option<Duration> {
    decimal(text).map(Duration::from_nanos)
}

fn base64url(text: &str) -> Option<Bytes> {
    BASE64_URL_SAFE_NO_PAD.decode(text).ok().map(Bytes::from)
}

#[cfg(test)]
pub(crate) mod tests {
    use core::num::NonZeroU64;
    use core::num::NonZeroU128;
    use core::time::Duration;

    use async_nats::HeaderMap;
    use bytes::Bytes;
    use rstest::rstest;
    use teatro::CallError;
    use teatro::messaging::Refusal;
    use teatro::runtime::Fingerprint;
    use teatro::system::Continuation;
    use teatro::system::Frame;
    use teatro::system::Header;
    use teatro::system::Kind;
    use teatro::system::TraceContext;
    use teatro::system::Wanted;

    use super::ASKING;
    use super::Unreadable;
    use super::ask_reply;
    use super::asks_reply;
    use super::read;
    use super::wire_len;
    use super::write;
    use crate::wire::Peer;

    /// Bytes that are no text, and that base64 writes with the two characters
    /// in which its alphabets differ.
    const BINARY: &[u8] = &[0xfb, 0xff, 0xbf, 0, b'\r', b'\n', 0x80];

    /// Every kind of frame.
    const KINDS: [Kind; 10] = [
        Kind::Send,
        Kind::Call(0),
        Kind::Call(u64::MAX),
        Kind::Reply(1),
        Kind::NoReply(2, CallError::Refused(Refusal::Other)),
        Kind::NoReply(3, CallError::NoReply),
        Kind::Outcome,
        Kind::NoOutcome(CallError::Refused(Refusal::Other)),
        Kind::NoOutcome(CallError::NoReply),
        Kind::Moved,
    ];

    /// A frame of `kind` that says nothing it need not, with an empty key.
    fn bare(kind: Kind) -> Frame<Bytes, Peer> {
        Frame {
            header: Header {
                interface: Fingerprint::from(0),
                version: 0,
                message: Fingerprint::from(u64::MAX),
                kind,
                ttl: None,
                waits: None,
                leave: None,
                hops: 0,
                trace: None,
            },
            key: Bytes::new(),
            payload: Bytes::new(),
            continuation: None,
            peer: None,
            id: None,
        }
    }

    /// A frame of `kind` that says all it can.
    pub(crate) fn full(kind: Kind) -> Frame<Bytes, Peer> {
        Frame {
            header: Header {
                interface: Fingerprint::from(0x0123_4567_89ab_cdef),
                version: u16::MAX,
                message: Fingerprint::from(0x0edc_ba98_7654_3210),
                kind,
                ttl: Some(Duration::new(30, 5)),
                waits: Some(Duration::ZERO),
                leave: Some(Duration::from_nanos(u64::MAX)),
                hops: u8::MAX,
                trace: Some(TraceContext {
                    trace: NonZeroU128::MIN.saturating_add(0x0102_0304),
                    span: NonZeroU64::MIN.saturating_add(0x1112_1314),
                    flags: 1,
                }),
            },
            key: Bytes::from_static(BINARY),
            payload: Bytes::from_static(BINARY),
            continuation: Some(Continuation {
                interface: Fingerprint::from(7),
                version: 8,
                key: Bytes::from_static(b"key"),
                message: Fingerprint::from(9),
                context: Bytes::from_static(BINARY),
                wanted: Wanted::Acknowledgement,
            }),
            peer: Some(Peer {
                name: "edge-7".into(),
                incarnation: 0xabc,
            }),
            id: None,
        }
    }

    /// Frames of every kind, saying all they can and nothing they need not.
    pub(crate) fn frames() -> Vec<Frame<Bytes, Peer>> {
        KINDS
            .into_iter()
            .flat_map(|kind| [bare(kind), full(kind)])
            .collect()
    }

    fn crossed(frame: &Frame<Bytes, Peer>) -> Result<Frame<Bytes, Peer>, Unreadable> {
        read(&write(frame).unwrap(), frame.payload.clone())
    }

    /// A frame that needs every header there is.
    fn refusal() -> Frame<Bytes, Peer> {
        full(Kind::NoReply(4, CallError::Refused(Refusal::Other)))
    }

    /// The headers of the [`refusal`], but for `name`, which holds `values`.
    fn with(name: &str, values: &[&str]) -> HeaderMap {
        let mut headers = HeaderMap::new();
        let all = write(&refusal()).unwrap();
        for (other, held) in all.iter().filter(|(other, _)| other.to_string() != name) {
            for value in held {
                headers.append(other.clone(), value.clone());
            }
        }
        for value in values {
            headers.append(name, *value);
        }
        headers
    }

    #[test]
    fn frames_of_every_kind_cross() {
        for frame in frames() {
            assert_eq!(crossed(&frame).as_ref(), Ok(&frame));
        }
    }

    #[test]
    fn each_optional_field_crosses_alone() {
        let all = full(Kind::Send);
        let base = bare(Kind::Send);
        let header = |header| Frame {
            header,
            ..base.clone()
        };
        let told = all.header;
        let continuation = all.continuation.unwrap();
        let frames = [
            header(Header {
                ttl: told.ttl,
                ..base.header
            }),
            header(Header {
                waits: told.waits,
                ..base.header
            }),
            header(Header {
                leave: told.leave,
                ..base.header
            }),
            header(Header {
                hops: 1,
                ..base.header
            }),
            header(Header {
                trace: told.trace,
                ..base.header
            }),
            Frame {
                peer: all.peer,
                ..base.clone()
            },
            Frame {
                continuation: Some(continuation.clone()),
                ..base.clone()
            },
            Frame {
                continuation: Some(Continuation {
                    key: Bytes::new(),
                    context: Bytes::new(),
                    wanted: Wanted::Reply,
                    ..continuation
                }),
                ..base.clone()
            },
        ];
        for frame in frames {
            assert_eq!(crossed(&frame).as_ref(), Ok(&frame));
        }
    }

    /// A duration longer than the nanoseconds of a `u64`, some 584 years,
    /// arrives as the longest that fits.
    #[test]
    fn durations_beyond_the_wire_saturate() {
        let mut frame = bare(Kind::Send);
        frame.header.ttl = Some(Duration::MAX);
        let read = crossed(&frame).unwrap();
        assert_eq!(read.header.ttl, Some(Duration::from_nanos(u64::MAX)));
    }

    #[rstest]
    #[case::none("")]
    #[case::two_tokens("a.b")]
    #[case::wildcard("*")]
    #[case::line_break("a\r\nTeatro-Hops: 0")]
    #[case::padded(" a")]
    fn peers_that_are_not_one_token_are_not_written(#[case] name: &'static str) {
        let mut frame = bare(Kind::Moved);
        frame.peer = Some(Peer {
            name: name.into(),
            incarnation: 1,
        });
        assert!(write(&frame).is_none());
    }

    #[rstest]
    fn frames_lacking_what_they_need_are_unreadable(
        #[values(
            "Teatro-Interface",
            "Teatro-Version",
            "Teatro-Message",
            "Teatro-Kind",
            "Teatro-Key",
            "Teatro-Correlation",
            "Teatro-Continuation-Interface",
            "Teatro-Continuation-Version",
            "Teatro-Continuation-Key",
            "Teatro-Continuation-Message",
            "Teatro-Continuation-Context"
        )]
        name: &str,
    ) {
        assert_eq!(read(&with(name, &[]), Bytes::new()), Err(Unreadable));
    }

    /// Any one header of a continuation says that there is one.
    #[rstest]
    #[case("Teatro-Continuation-Interface", "0000000000000007")]
    #[case("Teatro-Continuation-Version", "8")]
    #[case("Teatro-Continuation-Key", "")]
    #[case("Teatro-Continuation-Message", "0000000000000009")]
    #[case("Teatro-Continuation-Context", "")]
    #[case("Teatro-Continuation-Wanted", "reply")]
    fn a_lone_header_of_a_continuation_is_unreadable(#[case] name: &str, #[case] value: &str) {
        let mut headers = write(&bare(Kind::Send)).unwrap();
        assert!(read(&headers, Bytes::new()).is_ok());
        headers.insert(name, value);
        assert_eq!(read(&headers, Bytes::new()), Err(Unreadable));
    }

    #[rstest]
    #[case::sign("Teatro-Interface", "+123456789abcdef")]
    #[case::upper_case("Teatro-Interface", "0123456789ABCDEF")]
    #[case::short("Teatro-Message", "1")]
    #[case::long("Teatro-Message", "00123456789abcdef")]
    #[case::signed_version("Teatro-Version", "+1")]
    #[case::large_version("Teatro-Version", "65536")]
    #[case::empty_version("Teatro-Version", "")]
    #[case::unknown_kind("Teatro-Kind", "stream")]
    #[case::capital_kind("Teatro-Kind", "Send")]
    #[case::padded_key("Teatro-Key", "AA==")]
    #[case::other_alphabet("Teatro-Key", "+/8")]
    #[case::correlation("Teatro-Correlation", "-1")]
    #[case::ttl("Teatro-Ttl", "5s")]
    #[case::large_ttl("Teatro-Ttl", "18446744073709551616")]
    #[case::waits("Teatro-Waits", "")]
    #[case::leave("Teatro-Leave", "1.5")]
    #[case::hops("Teatro-Hops", "256")]
    #[case::peer("Teatro-Peer", "edge-7")]
    #[case::peer_name("Teatro-Peer", "a.b.0000000000000001")]
    #[case::peer_incarnation("Teatro-Peer", "edge-7.+000000000000001")]
    #[case::continuation_interface("Teatro-Continuation-Interface", "7")]
    #[case::continuation_version("Teatro-Continuation-Version", "x")]
    #[case::continuation_key("Teatro-Continuation-Key", "!")]
    #[case::continuation_message("Teatro-Continuation-Message", "")]
    #[case::continuation_context("Teatro-Continuation-Context", "A")]
    #[case::wanted("Teatro-Continuation-Wanted", "nothing")]
    fn malformed_headers_are_unreadable(#[case] name: &str, #[case] value: &str) {
        assert_eq!(read(&with(name, &[value]), Bytes::new()), Err(Unreadable));
    }

    /// Nobody can tell which of the two values to believe.
    #[rstest]
    #[case("Teatro-Kind", "send")]
    #[case("Teatro-Ttl", "5")]
    fn headers_given_twice_are_unreadable(#[case] name: &str, #[case] value: &str) {
        assert!(read(&with(name, &[value]), Bytes::new()).is_ok());
        let twice = with(name, &[value, value]);
        assert_eq!(read(&twice, Bytes::new()), Err(Unreadable));
    }

    /// Whoever cannot tell why a call got no reply must not take it for one
    /// that never ran.
    #[rstest]
    #[case::missing(&[])]
    #[case::unknown(&["later"])]
    #[case::twice(&["refused", "refused"])]
    fn errors_in_doubt_read_as_no_reply(#[case] values: &[&str]) {
        let read = read(&with("Teatro-Error", values), Bytes::new()).unwrap();
        assert_eq!(read.header.kind, Kind::NoReply(4, CallError::NoReply));
    }

    /// A frame refused for want of room adds one header to a plain refusal,
    /// which a silo of an older version ignores.
    #[test]
    fn full_refusals_keep_their_headers() {
        let frame = bare(Kind::NoReply(4, CallError::Refused(Refusal::Full)));
        assert_eq!(crossed(&frame).as_ref(), Ok(&frame));
        let headers = write(&frame).unwrap();
        let mut lines: Vec<String> = headers
            .iter()
            .flat_map(|(name, values)| {
                values
                    .iter()
                    .map(move |value| format!("{name}: {}\n", value.as_str()))
            })
            .collect();
        lines.sort();

        insta::assert_snapshot!(lines.concat());
    }

    #[test]
    fn full_refusals_of_an_outcome_cross() {
        let frame = full(Kind::NoOutcome(CallError::Refused(Refusal::Full)));
        assert_eq!(crossed(&frame), Ok(frame));
    }

    /// Whoever cannot tell that there was no room says only that the call was
    /// refused, and one that does not say it was refused says nothing by it.
    #[rstest]
    #[case::missing("refused", &[], CallError::Refused(Refusal::Other))]
    #[case::unknown("refused", &["later"], CallError::Refused(Refusal::Other))]
    #[case::capital("refused", &["Full"], CallError::Refused(Refusal::Other))]
    #[case::twice("refused", &["full", "full"], CallError::Refused(Refusal::Other))]
    #[case::full("refused", &["full"], CallError::Refused(Refusal::Full))]
    #[case::not_refused("no-reply", &["full"], CallError::NoReply)]
    #[case::unknown_error("later", &["full"], CallError::NoReply)]
    fn reasons_in_doubt_read_as_other(
        #[case] error: &str,
        #[case] values: &[&str],
        #[case] read_as: CallError,
    ) {
        let mut headers = with("Teatro-Refusal", values);
        headers.insert("Teatro-Error", error);
        let read = read(&headers, Bytes::new()).unwrap();
        assert_eq!(read.header.kind, Kind::NoReply(4, read_as));
    }

    #[rstest]
    #[case::missing(&[])]
    #[case::malformed(&["00-1-2-01"])]
    #[case::twice(&[
        "00-00000000000000000000000000000001-0000000000000001-01",
        "00-00000000000000000000000000000001-0000000000000001-01",
    ])]
    fn a_bad_traceparent_costs_only_the_trace(#[case] values: &[&str]) {
        let mut expected = refusal();
        expected.header.trace = None;
        let read = read(&with("traceparent", values), expected.payload.clone());
        assert_eq!(read, Ok(expected));
    }

    #[test]
    fn unknown_headers_are_ignored() {
        let frame = refusal();
        let headers = with("Teatro-Later", &["1", "2"]);
        assert_eq!(read(&headers, frame.payload.clone()), Ok(frame));
    }

    #[test]
    fn asking_for_a_reply_adds_what_it_is_counted_as() {
        let mut headers = write(&refusal()).unwrap();
        assert!(!asks_reply(&headers));
        let without = wire_len(&headers);
        ask_reply(&mut headers);
        assert!(asks_reply(&headers));
        assert_eq!(wire_len(&headers), without + ASKING);
    }

    /// A frame stays readable, and only goes without its reply in the answer.
    #[rstest]
    #[case::missing(&[])]
    #[case::later(&["outcome"])]
    #[case::twice(&["reply", "reply"])]
    fn answers_in_doubt_ask_for_no_reply(#[case] values: &[&str]) {
        let headers = with("Teatro-Answer", values);
        assert!(!asks_reply(&headers));
        let frame = refusal();
        assert_eq!(read(&headers, frame.payload.clone()), Ok(frame));
    }

    #[test]
    fn lengths_count_every_value() {
        let mut headers = HeaderMap::new();
        assert_eq!(wire_len(&headers), "NATS/1.0\r\n\r\n".len());
        headers.append("One", "1");
        headers.append("One", "22");
        headers.append("Two", "");
        let text = "NATS/1.0\r\nOne: 1\r\nOne: 22\r\nTwo: \r\n\r\n";
        assert_eq!(wire_len(&headers), text.len());
    }
}
