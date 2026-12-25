//! What silos send each other: frames, the links that carry them and the
//! ingress that takes them in.
//!
//! Read this to write a link over a transport of your own: MQTT, TCP, a Kafka
//! topic, a serial line. A link is a pinned grain per peer that serves
//! [`LinkApi<B, P>`], where `P` is the address of a peer silo and `B` the
//! link's owned byte buffer. It is one-way: the silo hands it a [`Frame`] with
//! [`Transmit`], and whatever comes back reaches the silo's [`IngressApi`] as
//! frames of its own. Transports with richer models, such as D-Bus, implement
//! the messaging traits directly instead.
//!
//! What a silo sends, here as a function over any context that reaches its
//! links:
//!
//! ```
//! use teatro::messaging::CallError;
//! use teatro::placement::LocalOnSilo;
//! use teatro::system::link::{Frame, LinkApi, Transmit};
//!
//! /// Hands a frame to the link to `peer`, and says whether it took it.
//! pub async fn transmit<C>(
//!     cx: &mut C,
//!     peer: u32,
//!     frame: Frame<Vec<u8>, u32>,
//! ) -> Result<bool, CallError>
//! where
//!     C: LocalOnSilo<LinkApi<Vec<u8>, u32>, Transmit<Vec<u8>, u32>>,
//! {
//!     let mut link = cx.grain::<LinkApi<Vec<u8>, u32>>(peer);
//!     Ok(link.transmit(Transmit(frame)).await?.is_ok())
//! }
//! ```
//!
//! The conformance tests have a link that carries frames in memory, in
//! `teatro-conformance/src/kit/links.rs`.
//!
//! # Writing frames
//!
//! A link writes the payload as the body of its transport's message, and the
//! rest as metadata of that message, by the names and types the transport has.
//! One whose transport has no metadata can write the whole frame with a codec
//! instead, given the feature `serde`. Keys and contexts are encoded once by
//! the caller and read back elsewhere, so a cluster agrees on one encoding for
//! them whatever its links do. The payload stays one contiguous encoding, so it
//! can be signed later.
//!
//! [`Frame::id`] is never written to the wire. It means nothing to any other
//! silo, and a silo ignores the one of a frame it receives from a peer. A link
//! settles the frame it was given, with the `id` it had.
//!
//! A cluster limits how large an encoded key, message or reply a silo sends;
//! unless configured otherwise, the limit is [`DEFAULT_FRAME_LIMIT`].
//!
//! # Taking a frame or refusing it
//!
//! Answer [`Transmit`] once the transport took the frame, or with [`Refused`]
//! once it will not: the peer is unreachable, the frame cannot cross, or the
//! link is shutting down. A link that answers [`Refused`], or fails its turn,
//! did not take the frame, and does not settle it.
//!
//! The sender waits for this answer for its silo's response timeout, which for
//! a call began when it was made. Only a [`Refused`] tells it the frame did not
//! leave, and only then does the silo try again, possibly elsewhere. A link
//! that has not answered by then may still take the frame and deliver it, so
//! the silo never sends it again: the sender of a one-way message gets it back,
//! which then means "not confirmed" rather than "not delivered", and a call
//! gets [no reply](teatro_core::messaging::CallError::NoReply). The place the
//! request holds among those on their way to the peer stays taken until the
//! link answers, and, if it took the frame, settles it.
//!
//! # Settling
//!
//! A link tells its silo how every frame it took fared, as a [`Fate`], once the
//! peer answered or never will, through the silo's client (`settle` in
//! `teatro-silo`), handing back that frame as it was given it. The silo bounds
//! how many requests are on their way to a peer at once, and a request keeps
//! its place until then.
//!
//! A peer answers a frame once the mailbox of the grain it is for took it, so a
//! busy grain slows its senders on other silos down as it does those on its
//! own. The variants of [`Fate`] say what a link may claim: it says a frame was
//! [declined](Fate::Declined) or met a [full](Fate::Full) grain only when the
//! peer did.
//!
//! # Bounded links
//!
//! A link that bounds how many frames are unanswered at once gives each of
//! three kinds room of its own, which the others cannot take: one-way requests
//! and offered ones, those with a [`Header::leave`]; outcomes,
//! [`Kind::Outcome`] and [`Kind::NoOutcome`]; and the rest, which are replies
//! ([`Kind::Reply`] and [`Kind::NoReply`]), [`Kind::Moved`] and calls that are
//! not offered. A peer may hold back its answer to a frame of the first two
//! kinds until it has room, and the turn that would make room may be awaiting
//! a reply: behind them, that reply would wait until the call timed out. A call
//! that is not offered is answered once the peer has a mailbox for its grain,
//! which may take as long as its directory does, but never waits for room.
//!
//! Nor does the link wait for room within its turn, as the frame behind may be
//! that reply. A frame that waits for room is still on its way: the link takes
//! that wait off the frame's `ttl`, `waits` and `leave`.
//! `ClusterConfig::in_flight` and `ClusterConfig::offers` do not replace this.
//! A call that a turn makes to a full grain is offered too, and can still wait
//! for room on the link. `teatro-conformance/src/kit/slots.rs` has such a link.
//!
//! # Outcomes of one-way requests
//!
//! Where the answer to a one-way request may bring the outcome for the grain
//! that made it, the link hands the silo that outcome through `settle_answered`
//! of the same client, with the request as it was given it, and does not settle
//! the request as well. It must not wait for the silo to take the outcome
//! before the request's place is free: the grain's mailbox may be full until a
//! turn that waits for that place ends.
//!
//! # Answering with the reply
//!
//! A transport that answers each frame, as NATS and gRPC do, can carry the
//! reply to a call in that answer, so that a quick call takes two messages and
//! not four. The link that reads the frame hands it to its silo through
//! `receive_answering` of the client instead of `receive`, and waits for the
//! reply for a time of its own choice, which has to end well before the peer
//! gives up on the answer. The peer hears only then that the frame arrived,
//! unless the silo declines it, which the link hears as early as ever. Until
//! then the call keeps its room on a [bounded link](#bounded-links). A slower
//! reply crosses in a frame of its own. So does each reply to a call that
//! another silo sent on, since the peer that brought it is not the one that
//! waits.
//!
//! The link that gets such an answer hands it to its silo through
//! `settle_answered`, as it does with an outcome. One that waits for the answer
//! and never gets it cannot know whether the call ran, and settles it as
//! [`Fate::Unknown`]: the call is not sent again, and its caller gets [no
//! reply](teatro_core::messaging::CallError::NoReply). The silo that answered
//! hears nothing of it, as its link had said that the reply was sent.
//!
//! A link whose transport has no such answers, such as a serial line, does
//! none of this: [`LinkApi`] is the same for both.
//!
//! # Giving up
//!
//! A peer that declines a one-way frame as [`Loss::Refused`] or
//! [`Loss::Full`] leaves the report to the silo that sent it.
//!
//! A persistent channel gives up a message whose time to live is over as
//! [`Loss::Refused`] if it certainly never ran. It says so before its log
//! forgets the message, so that a crash in between hides no loss. The silo then
//! hears of it again after its next start, but if the wall clock was set back
//! meanwhile, the message may still run.
//!
//! # Order
//!
//! Links need not keep frames in order, and senders cannot rely on it.
//!
//! # Time to live
//!
//! A link bounds the time a frame spends in transit: it maps [`Header::ttl`]
//! onto the transport's own expiry (the MQTT 5 message expiry interval, a Kafka
//! record's timestamp). It does not subtract the transit time on receipt: the
//! receiving silo restarts the countdown from [`Header::ttl`], so a request may
//! be handled up to its transit time late. A link that cannot bound transit
//! time, such as a store-and-forward line without a clock, refuses frames that
//! carry a TTL, so their senders get
//! [`Undelivered`](teatro_core::messaging::Undelivered) instead of a stale
//! delivery.
//!
//! # Receiving
//!
//! A link reads its transport outside of grain turns, in a task of its own, and
//! sends each frame to [`IngressApi`] with [`Receive`]. That is the silo's
//! router: it decodes requests and hands them to their targets' mailboxes
//! without awaiting their turns, files replies for calls this silo awaits, and
//! answers calls it cannot decode with [`Kind::NoReply`], or with
//! [`Kind::NoOutcome`] to their [`Continuation`].
//!
//! # Outcomes and continuations
//!
//! A call whose outcome goes to a grain carries a [`Continuation`]. The callee
//! answers with a [`Kind::Outcome`] frame carrying the encoded reply, or an
//! [`Acknowledgement`](teatro_core::runtime::Acknowledgement) when that is what
//! is [`wanted`](Continuation::wanted), or with a [`Kind::NoOutcome`] frame,
//! addressed to that grain and echoing the continuation. If it
//! [declines](Fate::Declined) the call, the silo that sent it answers instead,
//! as it does when it gives the call up itself. The receiving silo rebuilds the
//! [`Outcome`](teatro_core::messaging::Outcome) message from both.

use core::error::Error;
use core::fmt;
use core::num::NonZeroU64;
use core::num::NonZeroU128;
use core::str::FromStr;
use core::time::Duration;

use derive_where::derive_where;
use teatro_core::CallError;
use teatro_core::Message;
use teatro_core::Refusal;
use teatro_core::SiloOnly;
use teatro_core::runtime::Fingerprint;

/// The largest encoded key, message or reply a silo sends unless configured
/// otherwise: the default of a silo's frame limit, and of every check
/// that a value fits one.
pub const DEFAULT_FRAME_LIMIT: usize = 65_536;

/// What a frame carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Kind {
    /// A one-way message, or a call whose outcome goes to the frame's
    /// [`Continuation`].
    Send,
    /// A message whose reply the sender awaits under this correlation id.
    Call(u64),
    /// The reply to the call with this correlation id.
    Reply(u64),
    /// The call with this correlation id produced no reply, and why:
    /// whether it may have run.
    NoReply(
        u64,
        #[cfg_attr(feature = "serde", serde(with = "crate::call_error"))] CallError,
    ),
    /// The reply to a call, delivered to the frame's [`Continuation`].
    Outcome,
    /// A call whose outcome goes to the frame's [`Continuation`] produced no
    /// reply, and why: whether it may have run.
    NoOutcome(#[cfg_attr(feature = "serde", serde(with = "crate::call_error"))] CallError),
    /// The grain the frame names lives on the silo in [`Frame::peer`]:
    /// the receiver's view of it was stale.
    Moved,
}

/// Routing information of a frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Header {
    /// Interface of the target grain.
    #[cfg_attr(feature = "serde", serde(with = "crate::fingerprint"))]
    pub interface: Fingerprint,
    /// Version of that interface the sender was built against.
    pub version: u16,
    /// Message, or the message being replied to.
    #[cfg_attr(feature = "serde", serde(with = "crate::fingerprint"))]
    pub message: Fingerprint,
    /// What the frame carries.
    pub kind: Kind,
    /// Time left before the request expires, from
    /// [`Message::TTL`], as the sender
    /// computed it when the link's mailbox had room for the frame; `None`
    /// never expires. The receiver counts it from the frame's arrival: see
    /// [time to live](crate::link#time-to-live).
    pub ttl: Option<Duration>,
    /// How long the caller of a [`Kind::Call`] still waits for its reply,
    /// counted as [`ttl`](Self::ttl) is; `None` when nobody waits or the
    /// sender did not say. A queued call runs even after that, unless its
    /// [`ttl`](Self::ttl) passed too: this only tells a silo holding it for
    /// another one how long to hold it.
    pub waits: Option<Duration>,
    /// For a [`Kind::Call`] or [`Kind::Send`] offered to a grain that had no
    /// room before: how long the receiver may let it wait for room, in line
    /// with the senders on the grain's own silo, before giving it back as
    /// [`Full`](Fate::Full); `None` means it gives it back at once. It ends
    /// before [`ttl`](Self::ttl) and [`waits`](Self::waits), is counted as they
    /// are, and a silo that sends the request on leaves it out.
    pub leave: Option<Duration>,
    /// How many silos forwarded the frame because the grain it names had
    /// moved on; silos stop forwarding past their own limit.
    pub hops: u8,
    /// Where the message was sent from, for whoever traces it; every frame it
    /// causes has the same: forwarded, answered or redelivered. Silos carry
    /// it along whether or not they trace messages themselves, so that all of
    /// them read each other's frames.
    pub trace: Option<TraceContext>,
}

impl Header {
    /// Whether the frame carries an [`Attempt`](crate::Attempt), or answers
    /// one: nobody hears of such a frame that is lost, as whoever keeps the
    /// entries attempts them again.
    #[must_use]
    pub fn is_attempt(&self) -> bool {
        self.message == crate::ATTEMPT
    }
}

/// A span of a distributed trace, as W3C Trace Context identifies it.
///
/// It displays as the `traceparent` header of that standard, and parses from
/// it. A header of a later version is read by the fields that version `00`
/// has, and displays as version `00`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct TraceContext {
    /// The trace the span is part of.
    pub trace: NonZeroU128,
    /// The span itself.
    pub span: NonZeroU64,
    /// Trace flags, such as whether the trace is sampled.
    pub flags: u8,
}

impl fmt::Display for TraceContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "00-{:032x}-{:016x}-{:02x}",
            self.trace, self.span, self.flags
        )
    }
}

impl FromStr for TraceContext {
    type Err = ParseTraceContextError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        traceparent(text).ok_or(ParseTraceContextError(()))
    }
}

/// The context a `traceparent` identifies, if `text` is one.
fn traceparent(text: &str) -> Option<TraceContext> {
    // The fields of version 00, which a later version starts with too.
    let (known, rest) = text.split_at_checked(55)?;
    let mut fields = known.split('-');
    let mut field = |digits| {
        let field = fields.next().filter(|field| {
            field.len() == digits
                && field
                    .bytes()
                    .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        })?;
        u128::from_str_radix(field, 16).ok()
    };
    let version = field(2)?;
    // These lengths and their separators add up to all of `known`.
    let trace = NonZeroU128::new(field(32)?)?;
    let span = NonZeroU64::new(u64::try_from(field(16)?).ok()?)?;
    let flags = u8::try_from(field(2)?).ok()?;
    let ends = rest.is_empty() || (version != 0 && rest.starts_with('-'));
    (version != 0xff && ends).then_some(TraceContext { trace, span, flags })
}

/// A text that is no `traceparent` of W3C Trace Context.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParseTraceContextError(());

impl fmt::Display for ParseTraceContextError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("not a W3C traceparent")
    }
}

impl Error for ParseTraceContextError {}

/// Where the outcome of a call goes when nobody awaits it: message `message`
/// of the grain `key` of `interface`, with the caller's encoded `context`.
///
/// See [outcomes](crate::link#outcomes-and-continuations).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Continuation<B> {
    /// Interface of the grain receiving the outcome.
    #[cfg_attr(feature = "serde", serde(with = "crate::fingerprint"))]
    pub interface: Fingerprint,
    /// Version of that interface the caller was built against.
    pub version: u16,
    /// Encoded key of that grain.
    pub key: B,
    /// Message the outcome is delivered as.
    #[cfg_attr(feature = "serde", serde(with = "crate::fingerprint"))]
    pub message: Fingerprint,
    /// Encoded context the caller attached to the call.
    pub context: B,
    /// What the caller wants to learn of the call.
    pub wanted: Wanted,
}

/// What the grain a [`Continuation`] names wants to learn of the request that
/// carries it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Wanted {
    /// The reply.
    #[default]
    Reply,
    /// Only whether a turn handled it: the grain's silo drops the reply, and
    /// tells a turn that [failed] from a fate nobody knows. A grain that does
    /// not get one sends its request again, so losing it, or the request,
    /// loses no message: a draining silo gives either up without waiting for
    /// a host once no silo can take it, and its drain may still be clean.
    ///
    /// [failed]: teatro_core::runtime::Acknowledgement::Failed
    Acknowledgement,
}

/// How a silo knows a one-way message that it sends to another silo.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OneWayId {
    /// The `id` of its [`CallId`].
    pub id: u64,
    /// When the silo gives it up if the silo of its grain has no room for it,
    /// or if it has no [`ttl`](Header::ttl), on the silo's own clock.
    pub until: Duration,
}

/// One message, reply or outcome crossing a link, with buffers of type `B`
/// between peers of address type `P`.
///
/// See [writing frames](crate::link#writing-frames).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Frame<B, P> {
    /// Routing information.
    pub header: Header,
    /// Encoded key of the target grain.
    pub key: B,
    /// Encoded message or reply.
    pub payload: B,
    /// Where the outcome goes, for calls made with
    /// [`LocalCallInto`](teatro_core::messaging::LocalCallInto) and for the outcomes
    /// themselves.
    pub continuation: Option<Continuation<B>>,
    /// For a request another silo forwarded, the silo that sent it first,
    /// where its reply goes; for a [`Kind::Moved`] notice, the silo holding
    /// the grain.
    pub peer: Option<P>,
    /// On a [`Kind::Send`] on its way, how the silo that sends it knows it.
    /// No link [writes it](crate::link#writing-frames) to the wire.
    #[cfg_attr(feature = "serde", serde(skip))]
    pub id: Option<OneWayId>,
}

impl<B, P> Frame<B, P> {
    /// The notice that the grain a frame with `header` and `key` named is
    /// not held by the silo it was sent to, which the receiver learns as its
    /// location being `holder`. `empty` is an empty buffer.
    #[must_use]
    pub fn moved(header: Header, key: B, empty: B, holder: P) -> Self {
        Self {
            header: Header {
                kind: Kind::Moved,
                ttl: None,
                waits: None,
                leave: None,
                hops: 0,
                ..header
            },
            key,
            payload: empty,
            continuation: None,
            peer: Some(holder),
            id: None,
        }
    }

    /// The answer to the call `id` made with `header` that no reply will
    /// come, for `error`. `empty` is an empty buffer.
    #[must_use]
    pub fn no_reply(header: Header, id: u64, error: CallError, empty: B) -> Self
    where
        B: Clone,
    {
        Self {
            header: Header {
                kind: Kind::NoReply(id, error),
                ttl: None,
                waits: None,
                leave: None,
                hops: 0,
                ..header
            },
            key: empty.clone(),
            payload: empty,
            continuation: None,
            peer: None,
            id: None,
        }
    }

    /// The outcome of the call whose frame carried `continuation`, for the
    /// grain that names: the encoded reply, or why there is none. `trace` is
    /// where it is traced to have been sent from, and `empty` an empty
    /// buffer.
    #[must_use]
    pub fn outcome(
        continuation: Continuation<B>,
        outcome: Result<B, CallError>,
        trace: Option<TraceContext>,
        empty: B,
    ) -> Self
    where
        B: Clone,
    {
        let (kind, payload) = match outcome {
            Ok(reply) => (Kind::Outcome, reply),
            Err(error) => (Kind::NoOutcome(error), empty),
        };
        Self {
            header: Header {
                interface: continuation.interface,
                version: continuation.version,
                message: continuation.message,
                kind,
                ttl: None,
                waits: None,
                leave: None,
                hops: 0,
                trace,
            },
            key: continuation.key.clone(),
            payload,
            continuation: Some(continuation),
            peer: None,
            id: None,
        }
    }

    /// The one-way frame that did not reach its peer, `elapsed` after it was
    /// sent, as its silo delivers it again: one hop further, so that its
    /// grain is looked up afresh, [aged](Self::aged) by then; `None` once its
    /// time ran out.
    #[must_use]
    pub fn resend(mut self, elapsed: Duration) -> Option<Self> {
        self.header.hops = self.header.hops.checked_add(1)?;
        self.aged(elapsed)
    }

    /// This frame `elapsed` later, with what is left of its time and of its
    /// caller's; `None` once either ran out.
    #[must_use]
    pub fn aged(mut self, elapsed: Duration) -> Option<Self> {
        let header = &mut self.header;
        for left in header.ttl.iter_mut().chain(&mut header.waits) {
            *left = left.checked_sub(elapsed).filter(|left| !left.is_zero())?;
        }
        Some(self)
    }
}

/// How a frame handed to a peer fared.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Fate {
    /// The peer took it: the mailbox of the grain it is for holds it, or
    /// the peer answers for it from now on.
    Arrived,
    /// The peer is there and cannot take it: it does not host the grain,
    /// could not start it, or found no room for the frame, as when its
    /// ingress is full. The frame certainly reached no mailbox. A link says
    /// so only when the peer did, which then answers nobody: whoever waits
    /// for the outcome of a call learns from this silo that it was
    /// [refused](teatro_core::messaging::CallError::Refused), and may make it again.
    Declined,
    /// The peer holds the grain, whose mailbox is open but had no room for
    /// the frame, at once or before the [leave](Header::leave) of an offered
    /// one ended: it was certainly not queued. Peers say so of calls and
    /// one-way messages, not of outcomes, which wait there for room. Like for
    /// [`Declined`](Self::Declined), the peer answers nobody. The request
    /// waits on this silo until it is its turn to be offered to the grain,
    /// wherever that lives then, and is given up as [full](Loss::Full) if its
    /// time runs out before anything else keeps it back.
    Full,
    /// The peer cannot be reached right now: the frame certainly never
    /// arrived, and is sent again.
    Unreachable,
    /// The peer does not hold what the frame names, or nobody listens for
    /// it any more.
    Gone,
    /// It may have arrived, or can never arrive.
    Unknown,
    /// The peer is fenced: it could not renew its lease, and serves nothing
    /// new until another silo took over the grain the frame names, or until
    /// it renewed its lease. Its claims lapse this long after it answered.
    /// Zero says instead that a drain keeps the frame back: the peer knew no
    /// silo hosting the grain because of one, or drains itself and may not
    /// send the frame on to where the grain lives. A request waits for a host
    /// until its time runs out.
    Fenced(Duration),
}

/// What a silo must hear of a frame that did not arrive: a notice to
/// receive, with its sender, what becomes of a call, then the loss to
/// report.
#[derive_where(Default)]
#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct Aftermath<B, P> {
    /// The notice that the grain moved on, from this silo.
    pub forget: Option<(P, Frame<B, P>)>,
    /// The answer to a call that is given up, and the silo to hand it to:
    /// that no reply will come, to the silo that made the call, this one or
    /// one whose call it sent on, or, for a call whose outcome goes to a
    /// [`Continuation`], that there is none, to this one, which sends it to
    /// that grain. Its [`CallError`] tells whether the call may have run.
    pub unanswered: Option<(P, Frame<B, P>)>,
    /// What to report when nothing else can be done.
    pub lost: Option<Undeliverable<P>>,
    /// A request that certainly never reached its peer, or that a fenced
    /// peer refused, to deliver again wherever its grain lives once this
    /// long passed, until its time runs out; or one whose grain is full,
    /// with [`Loss::Full`], to deliver again once it is its turn. It names
    /// the peer, the frame, as the silo [retries](Retry) it, how long to wait,
    /// and what to report of a frame whose time ran out first.
    pub retry: Option<(P, Frame<B, P>, Duration, Loss)>,
}

impl Fate {
    /// What a silo `me` must hear of `frame`, sent to `to` `elapsed` ago,
    /// given this fate. A request for a grain that a fenced `to` refused is
    /// [retried](Aftermath::retry) once `to`'s claims lapsed, and one that
    /// certainly never reached `to` at once, both looked up afresh and
    /// answering the silo that sent them first, with what is left of their
    /// time: once it ran out, they are given up as [held back by the
    /// fence](Loss::Fenced), or [by the drain](Loss::Drained), that `to` told
    /// of, or as [unreachable](Loss::Unreachable). A peer
    /// that no longer holds the grain is forgotten, and so is one that may
    /// never have received a request, so that the next one asks the
    /// directory. A call or one-way message whose grain is full there is
    /// retried as well, once it is its turn among those that wait for that
    /// grain, and given up as [full](Loss::Full) once its time ran out.
    /// Any other request `to` declined is given up as refused at once, and one
    /// that may have arrived as [lost](Loss::Lost).
    ///
    /// Whoever waits for the reply or the outcome of a request given up
    /// [learns so](Aftermath::unanswered), and from its [loss](Loss) whether
    /// it may have run: it is sent again only after an attempt that
    /// certainly did not run. The peer that declined it answers nothing. The
    /// outcome of one that may have arrived may still come after that. The
    /// loss of a one-way message, one with a [`Continuation`] included, is
    /// [reported](Aftermath::lost) as well. An [attempt](Header::is_attempt)
    /// is never retried, but given up at once. `empty` is an empty buffer.
    #[must_use]
    #[doc(hidden)]
    pub fn aftermath<B: Clone, P: Clone + PartialEq>(
        self,
        me: P,
        to: P,
        frame: Frame<B, P>,
        empty: B,
        elapsed: Duration,
    ) -> Aftermath<B, P> {
        let mut aftermath = Aftermath::default();
        let header = frame.header;
        let for_grain = matches!(
            header.kind,
            Kind::Send | Kind::Call(_) | Kind::Outcome | Kind::NoOutcome(_)
        );
        let (retried, loss) = match self {
            Self::Arrived => return aftermath,
            Self::Fenced(lapse_in) if for_grain => (Some(lapse_in), Loss::held_back(lapse_in)),
            Self::Unreachable | Self::Gone if for_grain => {
                (Some(Duration::ZERO), Loss::Unreachable)
            }
            Self::Full if matches!(header.kind, Kind::Send | Kind::Call(_)) => {
                (Some(Duration::ZERO), Loss::Full)
            }
            Self::Full => (None, Loss::Full),
            Self::Declined | Self::Fenced(_) => (None, Loss::Refused),
            Self::Unreachable | Self::Gone | Self::Unknown => (None, Loss::Lost),
        };
        if self == Self::Gone || (self == Self::Unknown && for_grain) {
            aftermath.forget = Some((
                to.clone(),
                Frame::moved(header, frame.key.clone(), empty.clone(), me.clone()),
            ));
        }
        let origin = frame.peer.clone().unwrap_or_else(|| me.clone());
        let continuation = frame.continuation.clone();
        if let Some(wait) = retried
            && !header.is_attempt()
            && let Some(frame) = frame.aged(elapsed)
        {
            let frame = Frame {
                peer: Some(origin),
                ..frame
            };
            aftermath.retry = Some((to, frame, wait, loss));
            return aftermath;
        }
        let error = CallError::from(loss);
        if let Kind::Call(id) = header.kind {
            aftermath.unanswered = Some((origin, Frame::no_reply(header, id, error, empty)));
            return aftermath;
        }
        if let Some(continuation) = continuation.filter(|_| header.kind == Kind::Send) {
            let none = Frame::outcome(continuation, Err(error), header.trace, empty);
            aftermath.unanswered = Some((me, none));
        }
        aftermath.lost = Some(Undeliverable {
            header,
            origin: Some(origin),
            loss,
            position: None,
        });
        aftermath
    }

    /// [`aftermath`](Self::aftermath) of `frame`, which a link that finds
    /// grains by name took `elapsed` ago, and which the peer `by` answered, if
    /// any did. Nobody else knows where it went.
    ///
    /// Without an answer, a request that no silo took is
    /// [retried](Aftermath::retry) as if this silo had refused it, as there is
    /// no peer to name: the directory says where its grain lives. One that may
    /// have arrived leaves a notice from this silo to itself that this silo
    /// holds the grain, whoever answered: no silo sends that otherwise, and the
    /// grain's activator hears from it to send nothing by name for a while.
    #[must_use]
    #[doc(hidden)]
    pub fn addressed<B: Clone, P: Clone + PartialEq>(
        self,
        me: P,
        by: Option<P>,
        frame: Frame<B, P>,
        empty: B,
        elapsed: Duration,
    ) -> Aftermath<B, P> {
        let unheard = by.is_none();
        let to = by
            .filter(|_| self != Self::Unknown)
            .unwrap_or_else(|| me.clone());
        let mut aftermath = self.aftermath(me, to, frame, empty, elapsed);
        if unheard && self == Self::Gone {
            aftermath.forget = None;
        }
        aftermath
    }
}

/// The link from this silo to a peer of address type `P`, moving frames in
/// buffers of type `B`.
///
/// See [the module](crate::link) for what a link must do.
#[teatro_macros::interface(
    crate = ::teatro_core,
    name = "_teatro.link",
    version = 1,
    key = P,
    placement = SiloOnly,
)]
pub trait LinkApi<B: 'static, P: Clone + Eq + fmt::Debug + 'static> {
    #[accepts]
    #[silo_only]
    fn transmit(_: Transmit<B, P>);
}

/// Hand a frame to the transport.
///
/// See [taking a frame or refusing it](crate::link#taking-a-frame-or-refusing-it).
#[derive(Debug)]
pub struct Transmit<B, P>(pub Frame<B, P>);

/// The link could not take the frame. The sender still owns the message and
/// hands it back to its grain as
/// [`Undelivered`](teatro_core::messaging::Undelivered).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Refused;

impl<B: 'static, P: 'static> Message for Transmit<B, P> {
    const NAME: &'static str = "_teatro.link.transmit";
    type Reply = Result<(), Refused>;
}

/// Where links deliver the frames they receive from peers of address type
/// `P`: the silo's router.
///
/// See [receiving](crate::link#receiving).
#[teatro_macros::interface(
    crate = ::teatro_core,
    name = "_teatro.ingress",
    version = 1,
    key = (),
    placement = SiloOnly,
)]
pub trait IngressApi<B: 'static, P: 'static> {
    #[accepts]
    #[silo_only]
    fn receive(_: Receive<B, P>);
    #[accepts]
    #[silo_only]
    fn retry(_: Retry<B, P>);
    #[accepts]
    #[silo_only]
    fn respond(_: Respond<B, P>);
    #[accepts]
    #[silo_only]
    fn allow(_: Allow<P>);
}

/// Why a frame never reached its grain.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Loss {
    /// No grain the silo serves to other silos is of the frame's
    /// interface, and the directory knows no other silo for it.
    Unserved,
    /// The frame's key, message or continuation could not be decoded, or
    /// the silo sending the message could not encode it.
    Undecodable,
    /// Its grain's open mailbox, or the persistent channel that was to keep it,
    /// had no room for it until its time ran out, or it was still in line for
    /// room at that grain then. Nothing else kept it back after that. A silo
    /// that is too busy itself [refuses](Self::Refused) it instead.
    Full,
    /// The grain could not take it, so its turn never began. Its silo may
    /// not host it or be too busy for it, no activation could start, it found
    /// no next activation in time, its deadline passed first, or it wrote to a
    /// stateless grain. Also an outcome that found no room in the mailbox of
    /// its grain on another silo, as that silo says only that it declined it.
    /// See [giving up](crate::link#giving-up).
    Refused,
    /// It was forwarded as often as the silo allows, chasing a grain that
    /// kept moving. A silo that hosts such grains and drains hands it back to
    /// the silo it came from instead, which keeps it.
    Forwarded,
    /// No link would carry it on to the silo holding the grain.
    Unreachable,
    /// A link took it, but the peer may never have received it, and it
    /// could not be sent anywhere else. Also a one-way message that a silo
    /// would send back where it came from, unless that silo hosts such grains
    /// and drains: the silo it came from then keeps it.
    Lost,
    /// The silo holding its grain was fenced, and no silo took the grain
    /// over before the frame's deadline, or before the response timeout
    /// for a frame without one.
    Fenced,
    /// No silo hosted its grain because of a drain, or silos that drain passed
    /// it back to each other, and none took the grain over before the frame's
    /// deadline, or before the response timeout for a frame without one.
    /// A silo that does not serve the grain and is asked for the first time to
    /// send a frame on gives it up at once.
    Drained,
    /// A persistent channel keeps it, at the [position](Undeliverable::position)
    /// that deleting it asks for, but its grain can never run it where it lives
    /// now, or no silo hosts the grain, once the pauses between tries grew to
    /// the longest. Those behind it for the same grain wait with it. It is not
    /// given up: the channel tries it again, so it runs once a silo that can
    /// run it has the grain, unless it is deleted before. The silo with the
    /// channel hears of it once, until it starts again.
    Held,
}

impl Loss {
    /// The loss of a message that a fence or a drain kept back until its time
    /// ran out: `lapse_in` is how long until the claims of the fenced silo
    /// lapse, and zero for a drain.
    #[must_use]
    pub const fn held_back(lapse_in: Duration) -> Self {
        if lapse_in.is_zero() {
            Self::Drained
        } else {
            Self::Fenced
        }
    }
}

/// Whether a request lost for this reason may have run. The engine sends a
/// request again only when the attempt before it certainly never ran, so
/// one given up for any reason but [`Loss::Lost`] never ran at all. One that
/// is [held](Loss::Held) is not given up, and may still run.
impl From<Loss> for CallError {
    fn from(loss: Loss) -> Self {
        match loss {
            Loss::Full => Self::Refused(Refusal::Full),
            Loss::Unserved
            | Loss::Undecodable
            | Loss::Refused
            | Loss::Forwarded
            | Loss::Unreachable
            | Loss::Fenced
            | Loss::Drained => Self::Refused(Refusal::Other),
            Loss::Lost | Loss::Held => Self::NoReply,
        }
    }
}

/// A message that never reached its grain, as the silo that gave it up
/// hears of it. Links report the frames they took but could not carry with
/// one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Undeliverable<P> {
    /// Routing information of the frame.
    pub header: Header,
    /// The silo that sent the message first; `None` when a silo without a
    /// network, which has no address, gave it up. A silo that gives up a
    /// one-way message from a mailbox names itself, as nobody keeps who sent
    /// it.
    pub origin: Option<P>,
    /// Why it was dropped.
    pub loss: Loss,
    /// Where a persistent channel stored it; `None` when none did, or when
    /// another part of the silo gave it up.
    pub position: Option<u64>,
}

/// A request this silo sent that a fenced peer refused, or that never
/// reached its peer: once `wait` passed, the silo delivers it again wherever
/// its grain lives now, asking the directory afresh, without counting a
/// forward, and answers the silo that sent it first. It waits and asks again
/// while the directory still names a silo that refuses it, until the frame's
/// time runs out.
///
/// The ingress keeps a call or a one-way message meanwhile, and one whose grain
/// is full, until the silo's calls grain [says](Allow) that it is its turn.
#[derive(Debug)]
#[doc(hidden)]
pub struct Retry<B, P> {
    /// The peer that refused the frame.
    pub from: P,
    /// The frame, with what is left of its time.
    pub frame: Frame<B, P>,
    /// How long until the peer's claims lapse; zero when it is not fenced, as
    /// for a drain.
    pub wait: Duration,
    /// Why the frame is given up when its time runs out before `wait`
    /// passed. [`Loss::Full`] for one whose grain is full, and
    /// [`Loss::Fenced`] or [`Loss::Drained`] for one that was kept back.
    pub loss: Loss,
    /// Whether a drain is known to leave the grain without a host, which the
    /// silo then waits for while the directory names none.
    pub drained: bool,
    /// Whether the directory is asked at once rather than after a pause: no
    /// silo refused the frame, as nobody listened for its grain.
    pub at_once: bool,
}

impl<B: 'static, P: 'static> Message for Retry<B, P> {
    const NAME: &'static str = "_teatro.ingress.retry";
    type Reply = ();
}

/// The answer to a call from another silo, which found the silo's spawner
/// without room for a task to carry it: the ingress hands it to the link to
/// `to` itself, taking in other frames meanwhile.
#[derive(Debug)]
#[doc(hidden)]
pub struct Respond<B, P> {
    /// The peer that made the call.
    pub to: P,
    /// The frame answering the call.
    pub frame: Frame<B, P>,
}

impl<B: 'static, P: 'static> Message for Respond<B, P> {
    const NAME: &'static str = "_teatro.ingress.respond";
    type Reply = ();
}

/// What the grain that awaits a silo's calls tells the ingress of the calls and
/// one-way messages that the ingress keeps, as they came back and wait to
/// leave again.
#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub enum Allow<P> {
    /// It is the turn of this call: the ingress delivers it wherever its grain
    /// lives now, and gives it up by `until`, on the silo's clock, unless it
    /// found room by then.
    Leave {
        /// The call.
        call: CallId<P>,
        /// When it stops waiting for room.
        until: Duration,
        /// Whether the call is offered to a full grain, whose silo then lets
        /// it wait for room as its [leave](Header::leave) says, and holds one
        /// of the turns of its queue meanwhile.
        offered: bool,
    },
    /// This call is given up, and never leaves again.
    End {
        /// The call.
        call: CallId<P>,
        /// Why it is refused, if its time ran out: [`Refusal::Full`] when it
        /// was in line at its grain or was offered to it in vain. Whoever made
        /// it hears so, and one-way messages are reported. `None` when nobody
        /// waits for it any more.
        expired: Option<Refusal>,
    },
    /// The grain wants to hear when this instant of the silo's clock comes.
    Wake(Duration),
}

/// A call or one-way message as the silo that sent it knows it: a call of its
/// own, a call it sent on for another silo, or a one-way message, whoever sent
/// that first. As it answers for each one-way message it sends, that counts
/// like a call sent on, with this silo as its origin.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[doc(hidden)]
pub struct CallId<P> {
    /// The silo that made the call, `None` for the silo itself; or the silo
    /// itself for a one-way message.
    pub origin: Option<P>,
    /// The call's correlation id on the silo that made it, or the
    /// [`id`](Frame::id) of the one-way message.
    pub id: u64,
}

impl<P: 'static> Message for Allow<P> {
    const NAME: &'static str = "_teatro.ingress.allow";
    type Reply = ();
}

/// A frame received from a peer.
#[derive(Debug)]
pub struct Receive<B, P> {
    /// The peer the frame came from, where replies go back; for a frame a
    /// link took and could not carry, the peer it did not reach.
    pub from: P,
    /// The frame.
    pub frame: Frame<B, P>,
}

impl<B: 'static, P: 'static> Message for Receive<B, P> {
    const NAME: &'static str = "_teatro.ingress.receive";
    type Reply = ();
}

#[cfg(test)]
mod tests {
    use alloc::string::ToString as _;
    use core::num::NonZeroU64;
    use core::num::NonZeroU128;
    use core::time::Duration;

    use teatro_core::CallError;
    use teatro_core::Refusal;
    use teatro_core::runtime::Fingerprint;

    use super::Aftermath;
    use super::Continuation;
    use super::Fate;
    use super::Frame;
    use super::Header;
    use super::Kind;
    use super::Loss;
    use super::OneWayId;
    use super::ParseTraceContextError;
    use super::Receive;
    use super::TraceContext;
    use super::Undeliverable;
    use super::Wanted;

    const ME: u8 = 1;
    const PEER: u8 = 2;
    const ORIGIN: u8 = 3;
    const EMPTY: &[u8] = &[];

    /// A header much like the example of the standard.
    const TRACEPARENT: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0be902b7-01";

    fn context(trace: u128, span: u64, flags: u8) -> Option<TraceContext> {
        Some(TraceContext {
            trace: NonZeroU128::new(trace)?,
            span: NonZeroU64::new(span)?,
            flags,
        })
    }

    #[test]
    fn a_traceparent_reads_back_as_the_context_that_wrote_it() {
        for written in [
            context(1, 1, 0),
            context(u128::MAX, u64::MAX, u8::MAX),
            context(0x0123_4567_89ab_cdef, 0xfedc_ba98, 0xa5),
        ]
        .into_iter()
        .flatten()
        {
            assert_eq!(written.to_string().parse(), Ok(written), "{written}");
        }
        assert_eq!(
            TRACEPARENT.parse().ok(),
            context(
                0x4bf9_2f35_77b3_4da6_a3ce_929d_0e0e_4736,
                0x00f0_67aa_0be9_02b7,
                1
            )
        );
    }

    #[test]
    fn a_later_version_is_read_by_the_fields_of_version_00() {
        let expected = TRACEPARENT.parse::<TraceContext>();
        assert!(expected.is_ok());
        for text in [
            "01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0be902b7-01",
            "fe-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0be902b7-01",
            "cc-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0be902b7-01-",
            "cc-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0be902b7-01-what-the-future-holds",
            "cc-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0be902b7-01-é",
        ] {
            assert_eq!(text.parse(), expected, "{text}");
        }
    }

    #[test]
    fn other_texts_are_no_traceparent() {
        // Each but the first few differs from the valid header in one way.
        for text in [
            "",
            "00",
            "traceparent",
            // Lengths.
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0be902b7-1",
            "0-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0be902b7-001",
            "00-4bf92f3577b34da6a3ce929d0e0e473-600f067aa0be902b7-01",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0be902b70-1",
            // Version 00 has nothing behind its flags.
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0be902b7-01-",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0be902b7-01-00",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0be902b7-010",
            // A later version goes on only with `-`.
            "01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0be902b7-010",
            "01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0be902b7-01.",
            "01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0be902b7-0",
            // No such version.
            "ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0be902b7-01",
            // Zero is no trace and no span.
            "00-00000000000000000000000000000000-00f067aa0be902b7-01",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01",
            // Lowercase hexadecimal digits only.
            "0A-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0be902b7-01",
            "00-4BF92F3577B34DA6A3CE929D0E0E4736-00f067aa0be902b7-01",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00F067AA0BE902B7-01",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0be902b7-0A",
            "+1-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0be902b7-01",
            "00-+bf92f3577b34da6a3ce929d0e0e4736-00f067aa0be902b7-01",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-+0f067aa0be902b7-01",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0be902b7-+1",
            "00-4bf92f3577b34da6a3ce929d0e0e473g-00f067aa0be902b7-01",
            // Separators.
            "00_4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0be902b7-01",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0be902b7_01",
            " 00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0be902b7-01",
            // 55 bytes, with a character of two of them.
            "00-4bf92f3577b34da6a3ce929d0e0e47é-00f067aa0be902b7-01",
            "é-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0be902b7-01",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0be902b7-é",
            // A character of two bytes across the 55th.
            "01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0be902b7-0é",
        ] {
            assert_eq!(
                text.parse::<TraceContext>(),
                Err(ParseTraceContextError(())),
                "{text:?}"
            );
        }
    }

    fn header(kind: Kind, ttl: Option<Duration>) -> Header {
        Header {
            interface: Fingerprint::message::<Receive<&'static [u8], u8>>(),
            version: 1,
            message: Fingerprint::message::<crate::link::Retry<&'static [u8], u8>>(),
            kind,
            ttl,
            waits: None,
            leave: None,
            hops: 0,
            trace: None,
        }
    }

    fn frame(kind: Kind, ttl: Option<Duration>, peer: Option<u8>) -> Frame<&'static [u8], u8> {
        Frame {
            header: header(kind, ttl),
            key: b"key",
            payload: b"payload",
            continuation: None,
            peer,
            id: None,
        }
    }

    fn aftermath(fate: Fate, frame: Frame<&'static [u8], u8>) -> Aftermath<&'static [u8], u8> {
        fate.aftermath(ME, PEER, frame, EMPTY, Duration::from_secs(1))
    }

    #[test]
    fn requests_that_never_reached_their_peer_are_retried_at_once() {
        for fate in [Fate::Unreachable, Fate::Gone] {
            for kind in [Kind::Send, Kind::Call(7), Kind::Outcome] {
                let sent = frame(kind, None, None);
                let Aftermath {
                    forget,
                    unanswered,
                    lost,
                    retry,
                } = aftermath(fate, sent.clone());
                let mut expected = sent;
                expected.peer = Some(ME);
                let retried = Some((PEER, expected, Duration::ZERO, Loss::Unreachable));
                assert_eq!(retry, retried, "{fate:?} {kind:?}");
                assert_eq!((unanswered, lost), (None, None), "{fate:?} {kind:?}");
                assert_eq!(forget.is_some(), fate == Fate::Gone, "{fate:?} {kind:?}");
            }
        }
    }

    /// There is no peer to forget, nor one that could be named.
    #[test]
    fn requests_by_name_that_nobody_took_are_retried_from_this_silo() {
        for fate in [Fate::Unreachable, Fate::Gone] {
            let sent = frame(Kind::Call(7), None, None);
            let after = fate.addressed(ME, None, sent.clone(), EMPTY, Duration::from_secs(1));
            let mut retried = sent;
            retried.peer = Some(ME);
            let expected = Aftermath {
                retry: Some((ME, retried, Duration::ZERO, Loss::Unreachable)),
                ..Aftermath::default()
            };
            assert_eq!(after, expected, "{fate:?}");
        }
    }

    #[test]
    fn requests_by_name_that_may_have_arrived_are_doubted_by_this_silo() {
        for by in [None, Some(PEER)] {
            let sent = frame(Kind::Send, None, None);
            let header = sent.header;
            let after = Fate::Unknown.addressed(ME, by, sent, EMPTY, Duration::from_secs(1));
            let doubt = Frame::moved(header, &b"key"[..], EMPTY, ME);
            assert_eq!(after.forget, Some((ME, doubt)), "{by:?}");
            assert_eq!(after.retry, None, "{by:?}");
            let lost = after.lost.map(|lost| (lost.origin, lost.loss));
            assert_eq!(lost, Some((Some(ME), Loss::Lost)), "{by:?}");
        }
    }

    #[test]
    fn requests_by_name_that_a_peer_answered_fare_as_over_its_link() {
        for fate in [
            Fate::Arrived,
            Fate::Declined,
            Fate::Full,
            Fate::Gone,
            Fate::Fenced(Duration::from_secs(5)),
        ] {
            let sent = frame(Kind::Call(7), None, None);
            let elapsed = Duration::from_secs(1);
            let after = fate.addressed(ME, Some(PEER), sent.clone(), EMPTY, elapsed);
            assert_eq!(after, aftermath(fate, sent), "{fate:?}");
        }
    }

    #[test]
    fn requests_whose_grain_is_full_are_retried() {
        let one_way = OneWayId {
            id: 3,
            until: Duration::from_secs(9),
        };
        for (kind, id) in [(Kind::Call(7), None), (Kind::Send, Some(one_way))] {
            let mut sent = frame(kind, None, Some(ORIGIN));
            sent.id = id;
            let Aftermath {
                forget,
                unanswered,
                lost,
                retry,
            } = aftermath(Fate::Full, sent.clone());
            let retried = Some((PEER, sent, Duration::ZERO, Loss::Full));
            assert_eq!(retry, retried, "{kind:?}");
            assert_eq!((forget, unanswered, lost), (None, None, None), "{kind:?}");
        }
    }

    /// An attempt is answered at once, whatever became of its frame, and never
    /// sent again. A peer that may be gone is forgotten all the same.
    #[test]
    fn attempts_are_never_retried() {
        let lapse = Duration::from_secs(5);
        for (fate, error, forgets) in [
            (
                Fate::Fenced(lapse),
                CallError::Refused(Refusal::Other),
                false,
            ),
            (Fate::Unreachable, CallError::Refused(Refusal::Other), false),
            (Fate::Gone, CallError::Refused(Refusal::Other), true),
            (Fate::Full, CallError::Refused(Refusal::Full), false),
            (Fate::Declined, CallError::Refused(Refusal::Other), false),
            (Fate::Unknown, CallError::NoReply, true),
        ] {
            let mut sent = frame(Kind::Call(7), None, None);
            sent.header.message = crate::ATTEMPT;
            let answer = Frame::no_reply(sent.header, 7, error, EMPTY);
            let Aftermath {
                forget,
                unanswered,
                lost,
                retry,
            } = aftermath(fate, sent);
            assert_eq!(unanswered, Some((ME, answer)), "{fate:?}");
            assert_eq!((lost, retry), (None, None), "{fate:?}");
            assert_eq!(
                forget.map(|(peer, _)| peer),
                forgets.then_some(PEER),
                "{fate:?}"
            );
        }
    }

    #[test]
    fn requests_sent_on_are_retried_for_their_first_sender() {
        let sent = frame(Kind::Send, None, Some(ORIGIN));
        let Aftermath { retry, .. } = aftermath(Fate::Unreachable, sent);
        let retried = retry.map(|(from, frame, _, _)| (from, frame.peer, frame.header.hops));
        assert_eq!(retried, Some((PEER, Some(ORIGIN), 0)));
    }

    #[test]
    fn requests_are_retried_with_what_is_left_of_their_time() {
        let sent = frame(Kind::Send, Some(Duration::from_secs(3)), None);
        let Aftermath { retry, .. } = aftermath(Fate::Unreachable, sent);
        let ttl = retry.and_then(|(_, frame, _, _)| frame.header.ttl);
        assert_eq!(ttl, Some(Duration::from_secs(2)));
    }

    #[test]
    fn calls_are_retried_with_what_is_left_of_their_callers_time() {
        for (waits, left) in [(3, Some(2)), (1, None)] {
            let mut sent = frame(Kind::Call(7), None, None);
            sent.header.waits = Some(Duration::from_secs(waits));
            let refused =
                Frame::no_reply(sent.header, 7, CallError::Refused(Refusal::Other), EMPTY);
            let Aftermath {
                retry, unanswered, ..
            } = aftermath(Fate::Unreachable, sent);
            let times = retry.map(|(_, frame, _, _)| (frame.header.ttl, frame.header.waits));
            let left = left.map(Duration::from_secs);
            assert_eq!(times, left.map(|left| (None, Some(left))));
            let given_up = left.is_none().then_some((ME, refused));
            assert_eq!(unanswered, given_up, "{waits} s left as the call was sent");
        }
    }

    #[test]
    fn answers_say_nothing_of_who_waited() {
        let mut call = header(Kind::Call(7), None);
        call.waits = Some(Duration::from_secs(1));
        let none = Frame::<_, u8>::no_reply(call, 7, CallError::Refused(Refusal::Other), EMPTY);
        let moved = Frame::moved(call, EMPTY, EMPTY, PEER);
        assert_eq!((none.header.waits, moved.header.waits), (None, None));
    }

    #[test]
    fn outcomes_a_full_grain_gave_back_are_not_sent_again() {
        for kind in [
            Kind::Outcome,
            Kind::NoOutcome(CallError::Refused(Refusal::Other)),
        ] {
            let sent = frame(kind, None, Some(ORIGIN));
            let full = aftermath(Fate::Full, sent.clone());
            assert_eq!((&full.retry, &full.forget), (&None, &None), "{kind:?}");
            let mut declined = aftermath(Fate::Declined, sent);
            if let Some(lost) = &mut declined.lost {
                lost.loss = Loss::Full;
            }
            assert_eq!(full, declined, "{kind:?}");
        }
    }

    #[test]
    fn expired_one_way_frames_are_unreachable() {
        let sent = frame(Kind::Send, Some(Duration::from_secs(1)), Some(ORIGIN));
        let Aftermath {
            forget,
            unanswered,
            lost,
            retry,
        } = aftermath(Fate::Unreachable, sent);
        assert_eq!(forget, None);
        assert_eq!(unanswered, None);
        assert_eq!(retry, None);
        assert_eq!(
            lost,
            Some(Undeliverable {
                header: header(Kind::Send, Some(Duration::from_secs(1))),
                origin: Some(ORIGIN),
                loss: Loss::Unreachable,
                position: None,
            })
        );
    }

    #[test]
    fn one_way_frames_a_peer_declined_are_refused() {
        let sent = frame(Kind::Send, None, Some(ORIGIN));
        let Aftermath {
            forget,
            unanswered,
            lost,
            retry,
        } = aftermath(Fate::Declined, sent);
        assert_eq!(forget, None);
        assert_eq!(unanswered, None);
        assert_eq!(retry, None);
        assert_eq!(
            lost,
            Some(Undeliverable {
                header: header(Kind::Send, None),
                origin: Some(ORIGIN),
                loss: Loss::Refused,
                position: None,
            })
        );
    }

    /// Every fate a request does not survive once its time ran out, and
    /// what whoever waits for its outcome hears.
    const GIVEN_UP: [(Fate, Loss, CallError); 7] = [
        (
            Fate::Unreachable,
            Loss::Unreachable,
            CallError::Refused(Refusal::Other),
        ),
        (
            Fate::Gone,
            Loss::Unreachable,
            CallError::Refused(Refusal::Other),
        ),
        (
            Fate::Fenced(Duration::from_secs(4)),
            Loss::Fenced,
            CallError::Refused(Refusal::Other),
        ),
        (
            Fate::Fenced(Duration::ZERO),
            Loss::Drained,
            CallError::Refused(Refusal::Other),
        ),
        (
            Fate::Declined,
            Loss::Refused,
            CallError::Refused(Refusal::Other),
        ),
        (Fate::Full, Loss::Full, CallError::Refused(Refusal::Full)),
        (Fate::Unknown, Loss::Lost, CallError::NoReply),
    ];

    #[test]
    fn calls_given_up_tell_who_made_them_whether_they_may_have_run() {
        let ttl = Some(Duration::from_secs(1));
        for (fate, _, error) in GIVEN_UP {
            for (peer, origin) in [(None, ME), (Some(ME), ME), (Some(ORIGIN), ORIGIN)] {
                let Aftermath {
                    unanswered,
                    lost,
                    retry,
                    ..
                } = aftermath(fate, frame(Kind::Call(7), ttl, peer));
                let expected = Frame::no_reply(header(Kind::Call(7), ttl), 7, error, EMPTY);
                assert_eq!(unanswered, Some((origin, expected)), "{fate:?} {peer:?}");
                assert_eq!((lost, retry), (None, None), "{fate:?} {peer:?}");
            }
        }
    }

    #[test]
    fn outcomes_of_calls_given_up_leave_from_this_silo() {
        let ttl = Some(Duration::from_secs(1));
        let continuation = Continuation {
            interface: Fingerprint::message::<crate::link::Retry<&'static [u8], u8>>(),
            version: 3,
            key: &b"asker"[..],
            message: Fingerprint::message::<Receive<&'static [u8], u8>>(),
            context: &b"context"[..],
            wanted: Wanted::Reply,
        };
        for (fate, loss, error) in GIVEN_UP {
            let sent = Frame {
                continuation: Some(continuation.clone()),
                ..frame(Kind::Send, ttl, Some(ORIGIN))
            };
            let Aftermath {
                unanswered,
                lost,
                retry,
                ..
            } = aftermath(fate, sent);
            let none = Frame::outcome(continuation.clone(), Err(error), None, EMPTY);
            assert_eq!(none.key, continuation.key);
            assert_eq!(none.header.kind, Kind::NoOutcome(error));
            assert_eq!(unanswered, Some((ME, none)), "{fate:?}");
            assert_eq!(lost.map(|lost| lost.loss), Some(loss), "{fate:?}");
            assert_eq!(retry, None, "{fate:?}");
        }
    }

    /// The continuation of an outcome says where it goes, not who waits for
    /// one.
    #[test]
    fn outcomes_given_up_have_no_outcome() {
        for kind in [
            Kind::Outcome,
            Kind::NoOutcome(CallError::Refused(Refusal::Other)),
        ] {
            let sent = Frame::outcome(
                Continuation {
                    interface: Fingerprint::message::<crate::link::Retry<&'static [u8], u8>>(),
                    version: 3,
                    key: &b"asker"[..],
                    message: Fingerprint::message::<Receive<&'static [u8], u8>>(),
                    context: EMPTY,
                    wanted: Wanted::Reply,
                },
                Ok(EMPTY),
                None,
                EMPTY,
            );
            let sent = Frame {
                header: Header {
                    kind,
                    ..sent.header
                },
                ..sent
            };
            let Aftermath {
                unanswered, lost, ..
            } = aftermath(Fate::Declined, sent);
            assert_eq!(unanswered, None, "{kind:?}");
            assert_eq!(lost.map(|lost| lost.loss), Some(Loss::Refused));
        }
    }

    #[test]
    fn one_way_frames_that_may_have_arrived_are_lost() {
        let sent = frame(Kind::Send, None, None);
        let Aftermath {
            unanswered, lost, ..
        } = aftermath(Fate::Unknown, sent);
        assert_eq!(unanswered, None);
        assert_eq!(
            lost.map(|lost| (lost.origin, lost.loss)),
            Some((Some(ME), Loss::Lost))
        );
    }

    #[test]
    fn requests_that_may_have_arrived_forget_their_peer() {
        for kind in [Kind::Send, Kind::Call(7), Kind::Outcome] {
            let sent = frame(kind, None, Some(ORIGIN));
            let Aftermath { forget, retry, .. } = aftermath(Fate::Unknown, sent.clone());
            let notice = Frame::moved(sent.header, sent.key, EMPTY, ME);
            assert_eq!(forget, Some((PEER, notice)), "{kind:?}");
            assert_eq!(retry, None, "{kind:?}");
        }
    }

    #[test]
    fn requests_a_fenced_peer_refused_are_retried_once_its_claims_lapsed() {
        for (lapse_in, loss) in [
            (Duration::from_secs(4), Loss::Fenced),
            (Duration::ZERO, Loss::Drained),
        ] {
            for kind in [Kind::Send, Kind::Call(7), Kind::Outcome] {
                let sent = frame(kind, Some(Duration::from_secs(3)), None);
                let Aftermath {
                    forget,
                    unanswered,
                    lost,
                    retry,
                } = aftermath(Fate::Fenced(lapse_in), sent.clone());
                let mut expected = sent;
                expected.header.ttl = Some(Duration::from_secs(2));
                expected.peer = Some(ME);
                assert_eq!(retry, Some((PEER, expected, lapse_in, loss)), "{kind:?}");
                assert_eq!((forget, unanswered, lost), (None, None, None), "{kind:?}");
            }
        }
    }

    #[test]
    fn requests_retried_answer_the_silo_that_sent_them_first() {
        let sent = frame(Kind::Call(7), None, Some(ORIGIN));
        let Aftermath { retry, .. } = aftermath(Fate::Fenced(Duration::ZERO), sent);
        let retried = retry.map(|(_, frame, _, _)| (frame.peer, frame.header.hops));
        assert_eq!(retried, Some((Some(ORIGIN), 0)));
    }

    #[test]
    fn only_a_lost_or_held_request_may_have_run_and_only_a_full_grain_says_so() {
        let full = CallError::Refused(Refusal::Full);
        assert_eq!(CallError::from(Loss::Full), full);
        assert!(full.never_ran());
        for loss in [
            Loss::Unserved,
            Loss::Undecodable,
            Loss::Refused,
            Loss::Forwarded,
            Loss::Unreachable,
            Loss::Fenced,
            Loss::Drained,
        ] {
            let error = CallError::from(loss);
            assert!(error.never_ran(), "{loss:?}");
            assert_ne!(error, full, "{loss:?}");
        }
        for loss in [Loss::Lost, Loss::Held] {
            assert!(!CallError::from(loss).never_ran(), "{loss:?}");
        }
    }

    #[test]
    fn frames_that_arrived_need_nothing() {
        let sent = frame(Kind::Send, None, None);
        assert_eq!(aftermath(Fate::Arrived, sent), Aftermath::default());
    }
}
