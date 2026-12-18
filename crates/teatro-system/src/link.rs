use core::fmt;
use core::marker::PhantomData;
use core::num::NonZeroU64;
use core::num::NonZeroU128;
use core::time::Duration;

use teatro_core::Accepts;
use teatro_core::GrainInterface;
use teatro_core::Message;
use teatro_core::SiloOnly;
use teatro_core::runtime::Fingerprint;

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
    /// The call with this correlation id produced no reply.
    NoReply(u64),
    /// The reply to a call, delivered to the frame's [`Continuation`].
    Outcome,
    /// A call whose outcome goes to the frame's [`Continuation`] produced no
    /// reply.
    NoOutcome,
    /// An item published on a topic, for the grain keeping one type of its
    /// subscribers. The silo sending it may not know that type, nor where it
    /// is hosted, so a silo that does not serve it passes it on.
    Delivery,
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
    /// [`Message::TTL`](teatro_core::Message::TTL); `None` never expires.
    pub ttl: Option<Duration>,
    /// How many silos forwarded the frame because the grain it names had
    /// moved on; silos stop forwarding past their own limit.
    pub hops: u8,
    /// Where the message was sent from, for whoever traces it; every frame it
    /// causes has the same: forwarded, answered or redelivered. Silos carry
    /// it along whether or not they trace messages themselves, so that all of
    /// them read each other's frames.
    pub trace: Option<TraceContext>,
}

/// A span of a distributed trace, as W3C Trace Context identifies it.
///
/// It displays as the `traceparent` of that standard.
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

/// Where the outcome of a call goes when nobody awaits it: message `message`
/// of the grain `key` of `interface`, with the caller's encoded `context`.
///
/// The callee answers with a [`Kind::Outcome`] frame carrying the encoded
/// reply, or a [`Kind::NoOutcome`] frame, addressed to that grain and
/// echoing this continuation; the receiving silo rebuilds the
/// [`Outcome`](teatro_core::Outcome) message from both.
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
}

/// One message, reply or outcome crossing a link. `B` is the link's owned
/// byte buffer: a `Vec<u8>`, a fixed-capacity buffer, shared bytes. `P` is
/// the address of a peer silo.
///
/// With the `serde` feature, a link writes the whole frame with its codec,
/// so the byte layout is the codec's. Keys and contexts are encoded once by
/// the caller and read back elsewhere, so a cluster agrees on one encoding
/// for them even when links use different codecs. The payload stays one
/// contiguous encoding, so it can be signed later.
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
    /// [`LocalCallInto`](teatro_core::LocalCallInto) and for the outcomes
    /// themselves.
    pub continuation: Option<Continuation<B>>,
    /// For a request another silo forwarded, the silo that sent it first,
    /// where its reply goes; for a [`Kind::Moved`] notice, the silo holding
    /// the grain.
    pub peer: Option<P>,
}

/// Links from this silo to peers of address type `P`, moving frames in
/// buffers of type `B`: MQTT, TCP, a Kafka topic, a serial line.
///
/// A link is a pinned grain per peer. It is one-way: [`Transmit`] returns as
/// soon as the frame is handed to the transport, and replies come back as
/// frames through [`IngressApi`]. Transports with richer models of their own,
/// such as D-Bus, implement the messaging traits directly instead.
///
/// Links need not keep frames in order, and senders cannot rely on it.
///
/// A link accounts for the time a frame spends in transit: it maps
/// [`Header::ttl`] onto the transport's own expiry (the MQTT 5 message
/// expiry interval, a Kafka record's timestamp) and subtracts the transit
/// time on receipt. A link that cannot bound transit time, such as a
/// store-and-forward line without a clock, refuses frames that carry a TTL,
/// so their senders get [`Undelivered`](teatro_core::Undelivered) instead of
/// a stale delivery.
pub struct LinkApi<B, P>(PhantomData<fn(B, P)>);

impl<B, P> fmt::Debug for LinkApi<B, P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("LinkApi")
    }
}

impl<B: 'static, P: Clone + Eq + fmt::Debug + 'static> GrainInterface for LinkApi<B, P> {
    const NAME: &'static str = "teatro.link";
    const VERSION: u16 = 1;
    type Key = P;
    type Request = Transmit<B, P>;
    type Placement = SiloOnly;
}

/// Hand a frame to the transport.
#[derive(Debug)]
pub struct Transmit<B, P>(pub Frame<B, P>);

/// The link could not take the frame: the peer is unreachable or the link
/// is shutting down. The sender still owns the message and hands it back to
/// its grain as [`Undelivered`](teatro_core::Undelivered).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Refused;

impl<B: 'static, P: 'static> Message for Transmit<B, P> {
    const NAME: &'static str = "teatro.link.transmit";
    type Reply = Result<(), Refused>;
}

impl<B: 'static, P: Clone + Eq + fmt::Debug + 'static> Accepts<Transmit<B, P>> for LinkApi<B, P> {}

/// Where links deliver the frames they receive from peers of address type
/// `P`: the silo's router.
///
/// The router decodes requests and hands them to their targets' mailboxes
/// without awaiting their turns, files replies for calls this silo awaits,
/// and answers calls it cannot decode with [`Kind::NoReply`] or a failed
/// [`Continuation`]. A link reads its transport outside of grain turns, in a
/// task of its own, and sends each frame here.
pub struct IngressApi<B, P>(PhantomData<fn(B, P)>);

impl<B, P> fmt::Debug for IngressApi<B, P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("IngressApi")
    }
}

impl<B: 'static, P: 'static> GrainInterface for IngressApi<B, P> {
    const NAME: &'static str = "teatro.ingress";
    const VERSION: u16 = 1;
    type Key = ();
    type Request = IngressRequest<B, P>;
    type Placement = SiloOnly;
}

/// Mailbox of [`IngressApi`].
#[derive(Debug)]
pub enum IngressRequest<B, P> {
    /// See [`Receive`].
    Receive(Receive<B, P>),
    /// See [`Undeliverable`].
    Undelivered(Undeliverable<P>),
}

impl<B, P> From<Receive<B, P>> for IngressRequest<B, P> {
    fn from(msg: Receive<B, P>) -> Self {
        Self::Receive(msg)
    }
}

impl<B, P> From<Undeliverable<P>> for IngressRequest<B, P> {
    fn from(msg: Undeliverable<P>) -> Self {
        Self::Undelivered(msg)
    }
}

/// Why a frame never reached its grain.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Loss {
    /// No grain the silo serves to other silos is of the frame's
    /// interface, and the directory knows no other silo for it.
    Unserved,
    /// The frame's key, message or continuation could not be decoded.
    Undecodable,
    /// The grain could not take it: its silo may not host it, no
    /// activation could start, or its mailbox stayed full.
    Refused,
    /// It was forwarded as often as the silo allows, chasing a grain that
    /// kept moving.
    Forwarded,
    /// No link would carry it on to the silo holding the grain.
    Unreachable,
    /// A link took it, but the peer never received it, and it could not be
    /// sent anywhere else.
    Lost,
}

/// A frame that never reached its grain. The silo's network reports the
/// frames it drops itself; links report the frames they took but could not
/// carry, by sending this to the silo's ingress.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Undeliverable<P> {
    /// Routing information of the frame.
    pub header: Header,
    /// The silo that sent the frame first.
    pub origin: P,
    /// Why it was dropped.
    pub loss: Loss,
}

impl<P: 'static> Message for Undeliverable<P> {
    const NAME: &'static str = "teatro.ingress.undelivered";
    type Reply = ();
}

impl<B: 'static, P: 'static> Accepts<Undeliverable<P>> for IngressApi<B, P> {}

/// A frame received from a peer.
#[derive(Debug)]
pub struct Receive<B, P> {
    /// The peer the frame came from, where replies go back.
    pub from: P,
    /// The frame.
    pub frame: Frame<B, P>,
}

impl<B: 'static, P: 'static> Message for Receive<B, P> {
    const NAME: &'static str = "teatro.ingress.receive";
    type Reply = ();
}

impl<B: 'static, P: 'static> Accepts<Receive<B, P>> for IngressApi<B, P> {}
