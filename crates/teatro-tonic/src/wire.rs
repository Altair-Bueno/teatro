use core::time::Duration;

use bytes::Bytes;
use prost::Message as _;
use teatro::CallError;
use teatro::messaging::Refusal;
use teatro::runtime::Fingerprint;
use teatro::system::Continuation;
use teatro::system::Frame;
use teatro::system::Header;
use teatro::system::Kind;
use teatro::system::TraceContext;
use teatro::system::Wanted;
use tonic::Code;
use tonic::Request;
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

/// The metadata key of the answer of a silo whose grain has no room for the
/// frame, whatever its value.
const FULL: &str = "teatro-full";

/// The answer of a silo whose grain's mailbox is open and has no room:
/// `RESOURCE_EXHAUSTED`, as from any silo that cannot take a frame, saying
/// that this is why.
pub(crate) fn full() -> Status {
    let mut metadata = MetadataMap::new();
    metadata.insert(FULL, MetadataValue::from_static("1"));
    Status::with_metadata(Code::ResourceExhausted, "the grain is full", metadata)
}

/// Whether `status` is the answer of a silo whose grain has no room.
pub(crate) fn is_full(status: &Status) -> bool {
    status.code() == Code::ResourceExhausted && status.metadata().contains_key(FULL)
}

/// The metadata key of a request that carries the trace context of its frame,
/// by the name and in the form of W3C Trace Context, where proxies and
/// tracers look for it.
const TRACEPARENT: &str = "traceparent";

/// The request that brings `frame` from the silo `from` to the incarnation
/// `to` of its peer.
pub(crate) fn request(frame: Frame<Bytes, Peer>, from: Peer, to: u64) -> Request<proto::Delivery> {
    let trace = frame.header.trace;
    let mut request = Request::new(proto::Delivery {
        frame: Some(self::frame(frame)),
        from: Some(from.into()),
        to,
    });
    if let Some(trace) = trace
        && let Ok(trace) = MetadataValue::try_from(trace.to_string())
    {
        request.metadata_mut().insert(TRACEPARENT, trace);
    }
    request
}

/// What a [`request`] brought, for its server to check.
pub(crate) struct Opened {
    /// The silo that says it sent the frame, if it named itself.
    pub(crate) from: Option<Peer>,
    /// The incarnation the frame is meant for.
    pub(crate) to: u64,
    /// The frame with its trace context, or why it cannot be read.
    pub(crate) frame: Result<Frame<Bytes, Peer>, Status>,
}

/// What `request` brings. A `traceparent` that is none reads as no trace: it
/// is no reason to refuse a frame.
pub(crate) fn open(request: Request<proto::Delivery>) -> Opened {
    let trace = request
        .metadata()
        .get(TRACEPARENT)
        .and_then(|trace| trace.to_str().ok()?.parse().ok());
    let proto::Delivery { frame, from, to } = request.into_inner();
    Opened {
        from: from.map(Peer::from),
        to,
        frame: frame
            .ok_or_else(|| Status::invalid_argument("no frame"))
            .and_then(|frame| unframe(frame, trace)),
    }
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
        Kind::NoReply(id, _) => (proto::Kind::NoReply, id),
        Kind::Outcome => (proto::Kind::Outcome, 0),
        Kind::NoOutcome(_) => (proto::Kind::NoOutcome, 0),
        Kind::Moved => (proto::Kind::Moved, 0),
    }
}

/// Why the call that `kind` answers was refused, if it was.
const fn refusal(kind: Kind) -> Option<Refusal> {
    if let Kind::NoReply(_, CallError::Refused(why)) | Kind::NoOutcome(CallError::Refused(why)) =
        kind
    {
        Some(why)
    } else {
        None
    }
}

fn unkind(kind: i32, id: u64, refused: bool, no_room: bool) -> Result<Kind, Status> {
    let error = match (refused, no_room) {
        (true, true) => CallError::Refused(Refusal::Full),
        (true, false) => CallError::Refused(Refusal::Other),
        (false, _) => CallError::NoReply,
    };
    let kind = proto::Kind::try_from(kind).map_err(|_| Status::invalid_argument("unknown kind"))?;
    Ok(match kind {
        proto::Kind::Send => Kind::Send,
        proto::Kind::Call => Kind::Call(id),
        proto::Kind::Reply => Kind::Reply(id),
        proto::Kind::NoReply => Kind::NoReply(id, error),
        proto::Kind::Outcome => Kind::Outcome,
        proto::Kind::NoOutcome => Kind::NoOutcome(error),
        proto::Kind::Moved => Kind::Moved,
    })
}

/// `time` in the nanoseconds a frame carries, or the most it can say.
fn nanos(time: Duration) -> u64 {
    u64::try_from(time.as_nanos()).unwrap_or(u64::MAX)
}

fn version(version: u32) -> Result<u16, Status> {
    u16::try_from(version).map_err(|_| Status::invalid_argument("version out of range"))
}

/// `frame` as a message holds it, without its trace context: a [`request`]
/// carries that beside it, and an answer leaves it out.
pub(crate) fn frame(frame: Frame<Bytes, Peer>) -> proto::Frame {
    let Frame {
        header,
        key,
        payload,
        continuation,
        peer,
        ..
    } = frame;
    let refusal = refusal(header.kind);
    let (kind, correlation) = kind(header.kind);
    proto::Frame {
        interface: header.interface.get(),
        version: u32::from(header.version),
        message: header.message.get(),
        kind: kind.into(),
        correlation,
        ttl_nanos: header.ttl.map(nanos),
        waits_nanos: header.waits.map(nanos),
        leave_nanos: header.leave.map(nanos),
        hops: u32::from(header.hops),
        key,
        payload,
        continuation: continuation.map(|continuation| proto::Continuation {
            interface: continuation.interface.get(),
            version: u32::from(continuation.version),
            key: continuation.key,
            message: continuation.message.get(),
            context: continuation.context,
            acknowledge: continuation.wanted == Wanted::Acknowledgement,
        }),
        peer: peer.map(proto::Peer::from),
        refused: refusal.is_some(),
        no_room: refusal == Some(Refusal::Full),
    }
}

/// The frame `frame` carried across the wire, sent from `trace`.
fn unframe(frame: proto::Frame, trace: Option<TraceContext>) -> Result<Frame<Bytes, Peer>, Status> {
    let continuation = frame
        .continuation
        .map(|continuation| {
            Ok::<_, Status>(Continuation {
                interface: Fingerprint::from(continuation.interface),
                version: version(continuation.version)?,
                key: continuation.key,
                message: Fingerprint::from(continuation.message),
                context: continuation.context,
                wanted: if continuation.acknowledge {
                    Wanted::Acknowledgement
                } else {
                    Wanted::Reply
                },
            })
        })
        .transpose()?;
    Ok(Frame {
        header: Header {
            interface: Fingerprint::from(frame.interface),
            version: version(frame.version)?,
            message: Fingerprint::from(frame.message),
            kind: unkind(frame.kind, frame.correlation, frame.refused, frame.no_room)?,
            ttl: frame.ttl_nanos.map(Duration::from_nanos),
            waits: frame.waits_nanos.map(Duration::from_nanos),
            leave: frame.leave_nanos.map(Duration::from_nanos),
            hops: u8::try_from(frame.hops)
                .map_err(|_| Status::invalid_argument("hops out of range"))?,
            trace,
        },
        key: frame.key,
        payload: frame.payload,
        continuation,
        peer: frame.peer.map(Peer::from),
        id: None,
    })
}

/// The answer to a call that brings its `reply`, unless that is too large a
/// message: tonic would fail the answer only after the server let go of the
/// reply.
pub(crate) fn accepted(reply: Frame<Bytes, Peer>, max_message: usize) -> Option<proto::Accepted> {
    let accepted = proto::Accepted {
        reply: Some(frame(reply)),
    };
    (accepted.encoded_len() <= max_message).then_some(accepted)
}

/// What `answer` brings to the frame `sent` by the silo `me`, if that waits
/// for it: the reply to that very call, or the outcome for the grain that
/// frame names. Nothing of what the peer wrote is kept but whether there is
/// one, and its bytes. An outcome is from `me`: whoever sends it on, to a
/// grain that moved, tells no peer outside where that grain went.
pub(crate) fn answer_to(
    sent: &Frame<Bytes, Peer>,
    answer: proto::Frame,
    me: &Peer,
) -> Option<Frame<Bytes, Peer>> {
    let answered = unkind(
        answer.kind,
        answer.correlation,
        answer.refused,
        answer.no_room,
    )
    .ok()?;
    let header = sent.header;
    let replied = match (header.kind, &sent.continuation, answered) {
        (Kind::Call(id), _, Kind::Reply(of)) if of == id => true,
        (Kind::Call(id), _, Kind::NoReply(of, _)) if of == id => false,
        (Kind::Send, Some(_), Kind::Outcome) => true,
        (Kind::Send, Some(_), Kind::NoOutcome(_)) => false,
        _ => return None,
    };
    let payload = if replied {
        answer.payload
    } else {
        Bytes::new()
    };
    let header = Header {
        kind: answered,
        ttl: None,
        waits: None,
        leave: None,
        hops: 0,
        ..header
    };
    Some(match sent.continuation.clone() {
        Some(to) if matches!(answered, Kind::Outcome | Kind::NoOutcome(_)) => Frame {
            header: Header {
                interface: to.interface,
                version: to.version,
                message: to.message,
                ..header
            },
            key: to.key.clone(),
            payload,
            continuation: Some(to),
            peer: Some(me.clone()),
            id: None,
        },
        _ => Frame {
            header,
            key: Bytes::new(),
            payload,
            continuation: None,
            peer: None,
            id: None,
        },
    })
}

#[cfg(test)]
mod tests {
    use core::num::NonZeroU64;
    use core::num::NonZeroU128;
    use core::time::Duration;

    use bytes::Bytes;
    use prost::Message as _;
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
    use tonic::Request;
    use tonic::metadata::MetadataValue;

    use super::Peer;
    use super::accepted;
    use super::answer_to;
    use super::fenced;
    use super::frame;
    use super::full;
    use super::is_full;
    use super::lapse;
    use super::open;
    use super::request;
    use super::unframe;
    use crate::proto;
    use crate::proto::link_client::LinkClient;

    /// Each message as one line: its label, and in hex the bytes it is on
    /// the wire.
    ///
    /// A snapshot that changed means that silos of the old and the new
    /// version write different bytes. In protobuf, both may still read each
    /// other when a field was only added under a number not used before:
    /// the other skips it, and reads a field nobody sent as zero or absent.
    fn encodings<M: prost::Message>(samples: impl IntoIterator<Item = (String, M)>) -> String {
        let lines: Vec<String> = samples
            .into_iter()
            .map(|(label, message)| {
                let bytes = message.encode_to_vec();
                let hex: Vec<String> = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
                let mut hex = hex.concat();
                if hex.is_empty() {
                    "(empty)".clone_into(&mut hex);
                }
                format!("{label}: {hex}\n")
            })
            .collect();
        lines.concat()
    }

    fn me() -> Peer {
        Peer {
            endpoint: "http://silo.test:7070".to_owned(),
            incarnation: 0x0102_0304_0506_0708,
        }
    }

    /// A frame of `kind` with every optional field.
    fn full_frame(kind: Kind) -> Frame<Bytes, Peer> {
        Frame {
            header: Header {
                interface: Fingerprint::from(0x0123_4567_89ab_cdef),
                version: 2,
                message: Fingerprint::from(0xfedc_ba98_7654_3210),
                kind,
                ttl: Some(Duration::new(30, 5)),
                waits: Some(Duration::new(2, 7)),
                leave: Some(Duration::new(1, 9)),
                hops: 4,
                trace: Some(TraceContext {
                    trace: NonZeroU128::MIN
                        .saturating_add(0x0102_0304_0506_0708_090a_0b0c_0d0e_0f0f),
                    span: NonZeroU64::MIN.saturating_add(0x1112_1314_1516_1717),
                    flags: 1,
                }),
            },
            key: Bytes::from_static(b"key"),
            payload: Bytes::from_static(b"payload"),
            continuation: Some(Continuation {
                interface: Fingerprint::from(0x1111_2222_3333_4444),
                version: 3,
                key: Bytes::from_static(b"reply to"),
                message: Fingerprint::from(0x5555_6666_7777_8888),
                context: Bytes::from_static(b"context"),
                wanted: Wanted::Reply,
            }),
            peer: Some(me()),
            id: None,
        }
    }

    /// A frame of `kind` with none.
    fn bare_frame(kind: Kind) -> Frame<Bytes, Peer> {
        let full = full_frame(kind);
        Frame {
            header: Header {
                ttl: None,
                waits: None,
                leave: None,
                trace: None,
                ..full.header
            },
            continuation: None,
            peer: None,
            ..full
        }
    }

    /// Frames cross only between running silos, so a change matters while
    /// old and new ones run side by side, as in a rolling update. A field
    /// that moved to another number or type is then read as absent or not
    /// at all, and a silo refuses a frame of a kind it does not know.
    #[test]
    fn frames_keep_their_encoding() {
        let kinds = [
            Kind::Send,
            Kind::Call(9),
            Kind::Reply(9),
            Kind::NoReply(9, CallError::Refused(Refusal::Other)),
            Kind::NoReply(9, CallError::NoReply),
            Kind::Outcome,
            Kind::NoOutcome(CallError::Refused(Refusal::Other)),
            Kind::NoOutcome(CallError::NoReply),
            Kind::Moved,
            Kind::NoReply(9, CallError::Refused(Refusal::Full)),
            Kind::NoOutcome(CallError::Refused(Refusal::Full)),
        ];
        let samples = kinds.into_iter().flat_map(|kind| {
            [
                (format!("{kind:?}"), frame(full_frame(kind))),
                (format!("{kind:?}, bare"), frame(bare_frame(kind))),
            ]
        });
        let mut acknowledged = full_frame(Kind::Send);
        if let Some(to) = &mut acknowledged.continuation {
            to.wanted = Wanted::Acknowledgement;
        }
        let acknowledged = ("Send, acknowledged".to_owned(), frame(acknowledged));

        insta::assert_snapshot!(encodings(samples.chain([acknowledged])));
    }

    /// The request of `Deliver`. A silo that reads another number where `to`
    /// was sees no incarnation and refuses every frame as meant for an
    /// earlier run, and one that finds no `from` or `frame` refuses it too,
    /// so old and new silos could not reach each other.
    #[test]
    fn deliveries_keep_their_encoding() {
        let delivery = request(bare_frame(Kind::Send), me(), 0x1112_1314_1516_1718).into_inner();

        insta::assert_snapshot!(encodings([("delivery".to_owned(), delivery)]));
    }

    /// The metadata of a `Deliver`: the trace context of its frame, if it has
    /// one. Proxies and tracers find it by this name and in this form only,
    /// and a silo that reads another takes the frame for one without a trace.
    #[test]
    fn requests_keep_their_metadata() {
        let samples = [
            ("traced", full_frame(Kind::Send)),
            ("bare", bare_frame(Kind::Send)),
        ]
        .map(|(label, frame)| {
            let metadata = request(frame, me(), 1).metadata().clone().into_headers();
            format!("{label}: {metadata:?}\n")
        });

        insta::assert_snapshot!(samples.concat());
    }

    /// The answer to a `Deliver` the peer took. A silo writes the reply to a
    /// quick call there, and a border to every call: a caller of another
    /// version that does not find it there takes its frame as delivered and
    /// never sees the reply.
    #[test]
    fn answers_keep_their_encoding() {
        let samples = [
            ("taken", None),
            (
                "taken, with a reply",
                Some(frame(bare_frame(Kind::Reply(9)))),
            ),
        ]
        .map(|(label, reply)| (label.to_owned(), proto::Accepted { reply }));

        insta::assert_snapshot!(encodings(samples));
    }

    /// A [`Peer`] also leaves the link: a cluster's directory keeps it, in
    /// the cluster's codec, in claims and records of silos. A version that
    /// encodes it otherwise reads those of the other as another address, or
    /// not at all, whatever the frames between them say.
    #[test]
    fn peers_keep_their_encoding_in_a_directory() {
        let bytes = postcard::to_allocvec(&me()).unwrap();
        let hex: Vec<String> = bytes.iter().map(|byte| format!("{byte:02x}")).collect();

        insta::assert_snapshot!(hex.concat());
    }

    /// Where a delivery is sent. A silo of another name answers
    /// `UNIMPLEMENTED`, so no frame would pass between old and new silos,
    /// nor from a client outside to a border.
    #[tokio::test]
    async fn the_method_keeps_its_path() {
        let server = tower::service_fn(|request: tonic::codegen::http::Request<_>| {
            let path = request.uri().path().to_owned();
            drop::<tonic::body::Body>(request.into_body());
            core::future::ready(Err::<tonic::codegen::http::Response<tonic::body::Body>, _>(
                tonic::Status::aborted(path),
            ))
        });
        let asked = LinkClient::new(server)
            .deliver(proto::Delivery::default())
            .await
            .unwrap_err();

        insta::assert_snapshot!(asked.message());
    }

    fn sent(kind: Kind, ttl: Option<Duration>) -> Frame<Bytes, Peer> {
        Frame {
            header: Header {
                interface: Fingerprint::from(1),
                version: 2,
                message: Fingerprint::from(3),
                kind,
                ttl,
                waits: None,
                leave: None,
                hops: 4,
                trace: None,
            },
            key: Bytes::from_static(b"key"),
            payload: Bytes::from_static(b"payload"),
            continuation: None,
            peer: None,
            id: None,
        }
    }

    fn across_the_wire(sent: Frame<Bytes, Peer>) -> Frame<Bytes, Peer> {
        let (metadata, extensions, delivery) = request(sent, me(), 1).into_parts();
        let bytes = delivery.encode_to_vec();
        let delivery = proto::Delivery::decode(bytes.as_slice()).unwrap();
        open(Request::from_parts(metadata, extensions, delivery))
            .frame
            .unwrap()
    }

    #[test]
    fn fenced_silos_tell_when_their_claims_lapse() {
        let lapse_in = Duration::from_millis(1_234);
        assert_eq!(lapse(&fenced(lapse_in)), Some(lapse_in));
        assert_eq!(lapse(&tonic::Status::aborted("aborted")), None);
        assert_eq!(lapse(&tonic::Status::resource_exhausted("busy")), None);
    }

    #[test]
    fn only_silos_whose_grain_has_no_room_say_so() {
        assert!(is_full(&full()));
        assert!(!is_full(&tonic::Status::resource_exhausted("busy")));
        assert!(!is_full(&fenced(Duration::ZERO)));
    }

    #[test]
    fn frames_keep_how_long_their_caller_waits() {
        let waits = [Duration::from_nanos(1), Duration::from_nanos(u64::MAX)];
        for waits in waits.map(Some).into_iter().chain([None]) {
            let mut sent = sent(Kind::Call(5), Some(Duration::from_secs(3)));
            sent.header.waits = waits;
            assert_eq!(across_the_wire(sent.clone()), sent);
        }
    }

    #[test]
    fn frames_keep_their_leave() {
        let mut sent = sent(Kind::Call(5), None);
        sent.header.leave = Some(Duration::from_nanos(1));
        assert_eq!(across_the_wire(sent.clone()), sent);
    }

    #[test]
    fn frames_keep_their_kind() {
        let kinds = [
            Kind::Send,
            Kind::Call(u64::MAX),
            Kind::Reply(6),
            Kind::NoReply(7, CallError::Refused(Refusal::Other)),
            Kind::NoReply(7, CallError::NoReply),
            Kind::Outcome,
            Kind::NoOutcome(CallError::Refused(Refusal::Other)),
            Kind::NoOutcome(CallError::NoReply),
            Kind::Moved,
            Kind::NoReply(7, CallError::Refused(Refusal::Full)),
            Kind::NoOutcome(CallError::Refused(Refusal::Full)),
        ];
        for kind in kinds {
            let sent = sent(kind, None);
            assert_eq!(across_the_wire(sent.clone()), sent);
        }
    }

    /// Whoever leaves out that a call was refused does not say that it never
    /// ran.
    #[test]
    fn answers_that_say_nothing_more_are_no_reply() {
        for (kind, read) in [
            (
                Kind::NoReply(7, CallError::Refused(Refusal::Other)),
                Kind::NoReply(7, CallError::NoReply),
            ),
            (
                Kind::NoOutcome(CallError::Refused(Refusal::Other)),
                Kind::NoOutcome(CallError::NoReply),
            ),
        ] {
            for no_room in [false, true] {
                let silent = proto::Frame {
                    refused: false,
                    no_room,
                    ..frame(sent(kind, None))
                };
                assert_eq!(unframe(silent, None).unwrap().header.kind, read);
            }
        }
    }

    /// A silo of an older version skips the field that says there was no
    /// room, and reads a plain refusal. One that reads its frames finds that
    /// field unset, and so does not claim to know why.
    #[test]
    fn old_peers_hear_a_refusal_without_its_reason() {
        for kind in [
            Kind::NoReply(7, CallError::Refused(Refusal::Full)),
            Kind::NoOutcome(CallError::Refused(Refusal::Full)),
        ] {
            let written = frame(sent(kind, None));
            assert!(written.refused && written.no_room, "{kind:?}");
            let old = proto::Frame {
                no_room: false,
                ..written
            };
            let read = unframe(old, None).unwrap().header.kind;
            assert!(matches!(
                read,
                Kind::NoReply(7, CallError::Refused(Refusal::Other))
                    | Kind::NoOutcome(CallError::Refused(Refusal::Other))
            ));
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
        for (kind, wanted) in [
            (Kind::Send, Wanted::Reply),
            (Kind::Send, Wanted::Acknowledgement),
            (Kind::Outcome, Wanted::Reply),
            (
                Kind::NoOutcome(CallError::Refused(Refusal::Other)),
                Wanted::Acknowledgement,
            ),
        ] {
            let sent = Frame {
                continuation: Some(Continuation {
                    interface: Fingerprint::from(11),
                    version: 12,
                    key: Bytes::from_static(b"reply to"),
                    message: Fingerprint::from(13),
                    context: Bytes::from_static(b"context"),
                    wanted,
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
            let mut sent = sent(Kind::Send, None);
            sent.header.trace = trace;
            assert_eq!(across_the_wire(sent.clone()), sent);
        }
    }

    #[test]
    fn a_traceparent_that_is_none_costs_a_frame_only_its_trace() {
        let traced = full_frame(Kind::Call(9));
        let mut untraced = traced.clone();
        untraced.header.trace = None;
        for written in [
            "".as_bytes(),
            b"short",
            b"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0be902b7-0g",
            b"00-00000000000000000000000000000000-0000000000000000-00",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0be902b7-é".as_bytes(),
            b"\xff",
        ] {
            let mut request = request(traced.clone(), me(), 1);
            let written = MetadataValue::try_from(written).unwrap();
            request
                .metadata_mut()
                .insert("traceparent", written.clone());
            assert_eq!(open(request).frame.unwrap(), untraced, "{written:?}");
        }
    }

    /// The peer's answer has no trace: the reply and the outcome have that of
    /// the frame they answer.
    #[test]
    fn answers_have_the_trace_of_the_frame_they_answer() {
        for (kind, answered) in [
            (Kind::Call(9), Kind::Reply(9)),
            (Kind::Call(9), Kind::NoReply(9, CallError::NoReply)),
            (Kind::Send, Kind::Outcome),
            (Kind::Send, Kind::NoOutcome(CallError::NoReply)),
        ] {
            let sent = full_frame(kind);
            let answer = answer_to(&sent, frame(bare_frame(answered)), &me()).unwrap();
            assert!(answer.header.trace.is_some());
            assert_eq!(answer.header.trace, sent.header.trace, "{answered:?}");
        }
    }

    /// Why a call got no reply is the same to its caller whether it comes in
    /// the answer or in a frame.
    #[rstest]
    #[case::full(CallError::Refused(Refusal::Full))]
    #[case::refused(CallError::Refused(Refusal::Other))]
    #[case::no_reply(CallError::NoReply)]
    fn answers_say_why_there_is_no_reply(#[case] error: CallError) {
        let call = sent(Kind::Call(7), None);
        let reply = bare_frame(Kind::NoReply(7, error));
        let written = accepted(reply, usize::MAX).unwrap().encode_to_vec();
        let read = proto::Accepted::decode(written.as_slice()).unwrap();
        let brought = answer_to(&call, read.reply.unwrap(), &me()).unwrap();
        assert_eq!(brought.header.kind, Kind::NoReply(7, error));
    }

    /// Whatever else a border writes, an answer goes where the frame it
    /// answers says, or nowhere.
    #[test]
    fn answers_bring_only_what_the_frame_waits_for() {
        let own = Continuation {
            interface: Fingerprint::from(11),
            version: 12,
            key: Bytes::from_static(b"own"),
            message: Fingerprint::from(13),
            context: Bytes::from_static(b"context"),
            wanted: Wanted::Reply,
        };
        let foreign = Continuation {
            key: Bytes::from_static(b"foreign"),
            ..own.clone()
        };
        let me = Peer {
            endpoint: "https://me.test:1".to_owned(),
            incarnation: 3,
        };
        let answer = |kind| {
            frame(Frame {
                continuation: Some(foreign.clone()),
                ..sent(kind, Some(Duration::ZERO))
            })
        };
        let into = Frame {
            continuation: Some(own.clone()),
            ..sent(Kind::Send, None)
        };
        let outcome = answer_to(&into, answer(Kind::Outcome), &me).unwrap();
        assert_eq!(outcome.continuation, Some(own.clone()));
        assert_eq!(outcome.key, own.key);
        // A grain that moved since makes no notice to the border.
        assert_eq!(outcome.peer.as_ref(), Some(&me));
        assert_eq!(outcome.header.message, own.message);
        assert_eq!(outcome.payload, Bytes::from_static(b"payload"));
        for error in [CallError::Refused(Refusal::Other), CallError::NoReply] {
            let none = answer_to(&into, answer(Kind::NoOutcome(error)), &me).unwrap();
            assert_eq!(none.header.kind, Kind::NoOutcome(error));
            assert_eq!(none.continuation, Some(own.clone()));
            assert_eq!(none.payload, Bytes::new());
        }

        let call = sent(Kind::Call(7), None);
        let reply = answer_to(&call, answer(Kind::Reply(7)), &me).unwrap();
        assert_eq!((reply.header.ttl, reply.continuation), (None, None));
        let every = [
            Kind::Send,
            Kind::Call(7),
            Kind::Reply(7),
            Kind::NoReply(7, CallError::Refused(Refusal::Other)),
            Kind::NoReply(7, CallError::NoReply),
            Kind::Outcome,
            Kind::NoOutcome(CallError::Refused(Refusal::Other)),
            Kind::NoOutcome(CallError::NoReply),
            Kind::Moved,
        ];
        let takes = |sent: &Frame<Bytes, Peer>| {
            let taken = |kind: &Kind| answer_to(sent, answer(*kind), &me).is_some();
            every.into_iter().filter(taken).collect::<Vec<_>>()
        };
        assert_eq!(takes(&call), every[2..5]);
        assert_eq!(takes(&sent(Kind::Call(8), None)), []);
        assert_eq!(takes(&sent(Kind::Send, None)), []);
        assert_eq!(takes(&into), every[5..8]);
    }
}
