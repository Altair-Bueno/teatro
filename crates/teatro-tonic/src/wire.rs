use core::num::NonZeroU64;
use core::num::NonZeroU128;
use core::time::Duration;

use bytes::Bytes;
use teatro::runtime::Fingerprint;
use teatro::system::Continuation;
use teatro::system::Frame;
use teatro::system::Header;
use teatro::system::Kind;
use teatro::system::TraceContext;
use tonic::Code;
use tonic::Status;
use tonic::metadata::MetadataMap;
use tonic::metadata::MetadataValue;

use crate::proto;

/// The metadata key of a fenced silo's answer that tells, in nanoseconds,
/// how long until its claims lapse.
const LAPSE: &str = "teatro-lapse-ns";

/// The answer of a fenced silo whose claims lapse `lapse_in` from now:
/// `ABORTED`, carrying how long that is.
pub(crate) fn fenced(lapse_in: Duration) -> Status {
    let mut metadata = MetadataMap::new();
    if let Ok(nanos) = MetadataValue::try_from(lapse_in.as_nanos().to_string()) {
        metadata.insert(LAPSE, nanos);
    }
    Status::with_metadata(Code::Aborted, "the silo is fenced", metadata)
}

/// How long until the claims of the fenced silo that answered `status`
/// lapse; `None` when it is no fenced silo's answer.
pub(crate) fn lapse(status: &Status) -> Option<Duration> {
    if status.code() != Code::Aborted {
        return None;
    }
    let nanos = status.metadata().get(LAPSE)?.to_str().ok()?.parse().ok()?;
    Some(Duration::from_nanos(nanos))
}

/// Address of a silo reached over gRPC: the URI its server answers at, and
/// the incarnation it drew when it started, so that frames meant for a
/// silo that restarted at the same address are refused.
#[derive(Debug, Clone, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct Peer {
    /// URI of the silo's server, such as `http://10.0.0.7:7070`.
    pub endpoint: String,
    /// Random number the silo drew when it started.
    pub incarnation: u64,
}

impl From<Peer> for proto::Peer {
    fn from(
        Peer {
            endpoint,
            incarnation,
        }: Peer,
    ) -> Self {
        Self {
            endpoint,
            incarnation,
        }
    }
}

impl From<proto::Peer> for Peer {
    fn from(
        proto::Peer {
            endpoint,
            incarnation,
        }: proto::Peer,
    ) -> Self {
        Self {
            endpoint,
            incarnation,
        }
    }
}

fn kind(kind: Kind) -> (proto::Kind, u64) {
    match kind {
        Kind::Send => (proto::Kind::Send, 0),
        Kind::Call(id) => (proto::Kind::Call, id),
        Kind::Reply(id) => (proto::Kind::Reply, id),
        Kind::NoReply(id) => (proto::Kind::NoReply, id),
        Kind::Outcome => (proto::Kind::Outcome, 0),
        Kind::NoOutcome => (proto::Kind::NoOutcome, 0),
        Kind::Moved => (proto::Kind::Moved, 0),
    }
}

fn unkind(kind: i32, id: u64) -> Result<Kind, Status> {
    let kind = proto::Kind::try_from(kind).map_err(|_| Status::invalid_argument("unknown kind"))?;
    Ok(match kind {
        proto::Kind::Send => Kind::Send,
        proto::Kind::Call => Kind::Call(id),
        proto::Kind::Reply => Kind::Reply(id),
        proto::Kind::NoReply => Kind::NoReply(id),
        proto::Kind::Outcome => Kind::Outcome,
        proto::Kind::NoOutcome => Kind::NoOutcome,
        proto::Kind::Moved => Kind::Moved,
    })
}

fn version(version: u32) -> Result<u16, Status> {
    u16::try_from(version).map_err(|_| Status::invalid_argument("version out of range"))
}

/// `frame` as it crosses the wire.
pub(crate) fn frame(frame: Frame<Bytes, Peer>) -> proto::Frame {
    let Frame {
        header,
        key,
        payload,
        continuation,
        peer,
    } = frame;
    let (kind, correlation) = kind(header.kind);
    proto::Frame {
        interface: header.interface.get(),
        version: u32::from(header.version),
        message: header.message.get(),
        kind: kind.into(),
        correlation,
        ttl_nanos: header
            .ttl
            .map(|ttl| u64::try_from(ttl.as_nanos()).unwrap_or(u64::MAX)),
        hops: u32::from(header.hops),
        key,
        payload,
        continuation: continuation.map(|continuation| proto::Continuation {
            interface: continuation.interface.get(),
            version: u32::from(continuation.version),
            key: continuation.key,
            message: continuation.message.get(),
            context: continuation.context,
        }),
        peer: peer.map(proto::Peer::from),
        trace: header.trace.map(proto::TraceContext::from),
    }
}

impl From<TraceContext> for proto::TraceContext {
    fn from(TraceContext { trace, span, flags }: TraceContext) -> Self {
        Self {
            trace: Bytes::copy_from_slice(&trace.get().to_be_bytes()),
            span: span.get(),
            flags: flags.into(),
        }
    }
}

/// The trace context `context` carried across the wire. One that W3C Trace
/// Context does not allow reads as none: it is no reason to refuse a frame.
fn traced(context: &proto::TraceContext) -> Option<TraceContext> {
    let trace = <[u8; 16]>::try_from(context.trace.as_ref()).ok()?;
    Some(TraceContext {
        trace: NonZeroU128::new(u128::from_be_bytes(trace))?,
        span: NonZeroU64::new(context.span)?,
        flags: context.flags.try_into().ok()?,
    })
}

/// The frame `frame` carried across the wire.
pub(crate) fn unframe(frame: proto::Frame) -> Result<Frame<Bytes, Peer>, Status> {
    let continuation = frame
        .continuation
        .map(|continuation| {
            Ok::<_, Status>(Continuation {
                interface: Fingerprint::from(continuation.interface),
                version: version(continuation.version)?,
                key: continuation.key,
                message: Fingerprint::from(continuation.message),
                context: continuation.context,
            })
        })
        .transpose()?;
    Ok(Frame {
        header: Header {
            interface: Fingerprint::from(frame.interface),
            version: version(frame.version)?,
            message: Fingerprint::from(frame.message),
            kind: unkind(frame.kind, frame.correlation)?,
            ttl: frame.ttl_nanos.map(Duration::from_nanos),
            hops: u8::try_from(frame.hops)
                .map_err(|_| Status::invalid_argument("hops out of range"))?,
            trace: frame.trace.as_ref().and_then(traced),
        },
        key: frame.key,
        payload: frame.payload,
        continuation,
        peer: frame.peer.map(Peer::from),
    })
}

/// The reply `reply` brings to the frame `sent`, if it is one to that very
/// call. Nothing else of what the peer wrote is kept.
pub(crate) fn reply_to(
    sent: &Frame<Bytes, Peer>,
    reply: proto::Frame,
) -> Option<Frame<Bytes, Peer>> {
    let Kind::Call(id) = sent.header.kind else {
        return None;
    };
    let kind = unkind(reply.kind, reply.correlation).ok()?;
    let none = Frame::no_reply(sent.header, id, Bytes::new());
    if kind == Kind::NoReply(id) {
        Some(none)
    } else if kind == Kind::Reply(id) {
        Some(Frame {
            header: Header {
                kind,
                ..none.header
            },
            payload: reply.payload,
            ..none
        })
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use core::num::NonZeroU64;
    use core::num::NonZeroU128;
    use core::time::Duration;

    use bytes::Bytes;
    use prost::Message as _;
    use teatro::runtime::Fingerprint;
    use teatro::system::Continuation;
    use teatro::system::Frame;
    use teatro::system::Header;
    use teatro::system::Kind;
    use teatro::system::TraceContext;

    use super::Peer;
    use super::fenced;
    use super::frame;
    use super::lapse;
    use super::unframe;
    use crate::proto;

    fn sent(kind: Kind, ttl: Option<Duration>) -> Frame<Bytes, Peer> {
        Frame {
            header: Header {
                interface: Fingerprint::from(1),
                version: 2,
                message: Fingerprint::from(3),
                kind,
                ttl,
                hops: 4,
                trace: None,
            },
            key: Bytes::from_static(b"key"),
            payload: Bytes::from_static(b"payload"),
            continuation: None,
            peer: None,
        }
    }

    fn across_the_wire(sent: Frame<Bytes, Peer>) -> Frame<Bytes, Peer> {
        let bytes = frame(sent).encode_to_vec();
        unframe(proto::Frame::decode(bytes.as_slice()).unwrap()).unwrap()
    }

    #[test]
    fn fenced_silos_tell_when_their_claims_lapse() {
        let lapse_in = Duration::from_millis(1_234);
        assert_eq!(lapse(&fenced(lapse_in)), Some(lapse_in));
        assert_eq!(lapse(&tonic::Status::aborted("aborted")), None);
        assert_eq!(lapse(&tonic::Status::resource_exhausted("busy")), None);
    }

    #[test]
    fn frames_keep_their_kind() {
        let kinds = [
            Kind::Send,
            Kind::Call(u64::MAX),
            Kind::Reply(6),
            Kind::NoReply(7),
            Kind::Outcome,
            Kind::NoOutcome,
            Kind::Moved,
        ];
        for kind in kinds {
            let sent = sent(kind, None);
            assert_eq!(across_the_wire(sent.clone()), sent);
        }
    }

    #[test]
    fn frames_keep_the_time_to_live_of_their_message() {
        let ttls = [
            Duration::from_nanos(1),
            Duration::new(30, 123_456_789),
            Duration::from_nanos(u64::MAX),
        ];
        for ttl in ttls.map(Some).into_iter().chain([None]) {
            let sent = sent(Kind::Call(5), ttl);
            assert_eq!(across_the_wire(sent.clone()), sent);
        }
    }

    #[test]
    fn frames_keep_where_the_outcome_of_their_call_goes() {
        for kind in [Kind::Send, Kind::Outcome, Kind::NoOutcome] {
            let sent = Frame {
                continuation: Some(Continuation {
                    interface: Fingerprint::from(11),
                    version: 12,
                    key: Bytes::from_static(b"reply to"),
                    message: Fingerprint::from(13),
                    context: Bytes::from_static(b"context"),
                }),
                peer: Some(Peer {
                    endpoint: "http://127.0.0.1:7070".to_owned(),
                    incarnation: 14,
                }),
                ..sent(kind, Some(Duration::from_millis(250)))
            };
            assert_eq!(across_the_wire(sent.clone()), sent);
        }
    }

    #[test]
    fn frames_keep_the_trace_context_of_their_message() {
        let contexts = [
            (NonZeroU128::MIN, NonZeroU64::MIN, 0),
            (NonZeroU128::MAX, NonZeroU64::MAX, u8::MAX),
            (NonZeroU128::new(3 << 64).unwrap(), NonZeroU64::MIN, 1),
        ];
        let contexts =
            contexts.map(|(trace, span, flags)| Some(TraceContext { trace, span, flags }));
        for trace in contexts.into_iter().chain([None]) {
            let sent = Frame {
                header: Header {
                    interface: Fingerprint::from(1),
                    version: 1,
                    message: Fingerprint::from(2),
                    kind: Kind::Send,
                    ttl: None,
                    hops: 0,
                    trace,
                },
                key: Bytes::new(),
                payload: Bytes::new(),
                continuation: None,
                peer: None,
            };
            assert_eq!(unframe(frame(sent.clone())).unwrap(), sent);
        }
    }
}
