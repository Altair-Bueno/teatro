//! Links between silos, over core NATS.
//!
//! The silos of a cluster need no address of their own: each only dials the
//! NATS server. [`join`](crate::join) opens the links together with a
//! directory. One by one, a silo binds a [`NatsListener`], which tells its
//! [`Peer`] address, pins a [`NatsLink`] as its links, and serves the listener
//! once it started.
//!
//! What any link must do is told in [`teatro::system::link`]. This page says
//! what NATS makes different.
//!
//! # Listening and sending
//!
//! Bind before the silo starts, so that the directory and the links can name
//! it. Frames that arrive earlier wait until it serves.
//!
//! ```no_run
//! # use async_nats::Client;
//! # use teatro_nats::link::{LinkConfig, ListenError, NatsLink, NatsListener};
//! # use teatro_silo::seed::Seed;
//! async fn links(nats: Client, seed: Seed) -> Result<(NatsListener, NatsLink), ListenError> {
//!     let settings = LinkConfig::builder().prefix("shop.link").name("till-1").build();
//!     let listener = NatsListener::bind(nats.clone(), &settings, seed).await?;
//!     let link = NatsLink::new(nats, listener.me().clone(), &settings);
//!     Ok((listener, link))
//! }
//! ```
//!
//! Put both in a [`Membership`](teatro_silo::cluster::Membership), which serves
//! the listener until the silo drained, as [the parts](crate#the-parts) of the
//! crate page do. Or pin the link, and name it in the
//! [`Joining`](teatro_silo::Joining) of the silo. Once the silo started, spawn
//! [`NatsListener::serve`], or [`NatsListener::serve_local`] when its grains
//! stay on one thread. Resolve its shutdown after
//! [draining](teatro_silo::lifecycle::Running::drain) the silo, whose last
//! turns may still await replies. Silos hosting grains on any thread and those
//! keeping them on one reach each other.
//!
//! # What becomes of a frame
//!
//! Every frame is a NATS request, which the peer answers once it took the
//! frame: once the mailbox of the grain the frame is for holds it, or, for a
//! quick call, [with the reply](#replies-in-the-answer). A task awaits that
//! answer, and the turn that sent it ends as soon as the task
//! started. Nothing is stored on the way: `JetStream` is not used.
//!
//! - A frame is refused before it leaves while the silo is not connected to
//!   NATS, when it is larger than [`LinkConfig::max_message`], and when no task
//!   can be started to send it.
//! - When nobody listens for a peer, it stopped or lost NATS. A call learns it
//!   has no reply, a one-way message is looked up and delivered again, and the
//!   silo forgets that the grain lived there.
//! - A peer that does not answer in time may still have taken the frame. So the
//!   frame is reported lost and not sent again, and the silo forgets that the
//!   grain lived there.
//!
//! A silo that restarts listens on new subjects, so nobody answers frames
//! meant for its earlier run.
//!
//! # Replies in the answer
//!
//! A call that a silo made itself asks for its reply in the answer. The peer
//! holds its receipt back for at most [`LinkConfig::answer_within`], and if
//! the reply comes in that time, the answer is the reply: the call takes 2
//! messages. Otherwise it takes 4: the receipt, and the reply as a frame with
//! a receipt of its own. A sender hears that such a call was taken, and gets
//! back the turn or place it held, if any, later by at most that time. A call
//! that is declined is told at once.
//!
//! A reply also travels as a frame when it is too large for an answer, when the
//! peer is not connected to NATS as it comes, and when the call was forwarded,
//! or has no room left in [`LinkConfig::max_message`] to ask. A silo of an
//! earlier version neither asks nor answers with a reply.
//!
//! A drain of the replying silo takes a reply for gone once its NATS client
//! took the answer: nobody confirms that it arrived. A caller whose answer was
//! lost hears [`CallError::NoReply`](teatro::messaging::CallError::NoReply)
//! within its timeout, and the call is not sent again, as it may have run.
//!
//! # Holding frames back
//!
//! The listener reads every frame as it arrives, so that frames waiting for
//! room in a full grain hold up no others, and holds each until the silo
//! [took it](teatro_silo::silo::Client::receive). It sets no limit of its own,
//! as the silo does, for every link alike:
//! [`ClusterConfig::ingress_requests`](teatro_silo::ClusterConfig::ingress_requests)
//! says how many requests it holds for its peers and what becomes of others,
//! and what bounds those that wait. What the silo did not read yet counts for
//! [`ClusterConfig::ingress_mailbox`](teatro_silo::ClusterConfig::ingress_mailbox).
//! Each such wait ends at the frame's deadline or the response timeout. If the
//! listener falls behind all the same, the NATS client drops what its buffer
//! cannot hold, and the senders take those frames for lost.
//!
//! # Permissions
//!
//! NATS does not tell a silo who published a frame, so frames name their
//! receiver and sender in their subject, `{prefix}.{to}.*.{from}.*`. Give each
//! silo a NATS user of its own, allowed to publish only on
//! `{prefix}.*.*.{name}.*` and to subscribe only to `{prefix}.{name}.>`, where
//! `name` is its [`LinkConfig::name`]. That keeps a silo from sending frames as
//! another and from reading another's frames. Each user also needs to subscribe
//! to its inbox, `_INBOX.>` unless the client says otherwise, and to answer
//! requests, which `allow_responses` permits. Silos sharing a name can send as
//! each other. Clusters sharing NATS servers need a [`LinkConfig::prefix`]
//! each.
//!
//! Frames are not encrypted by teatro: connect the client with TLS.
//!
//! # Reading frames
//!
//! Everything a frame says besides its payload is in the headers of its
//! message, `Teatro-Interface` and so on, and its trace in the standard
//! `traceparent`. The body is the encoded message or reply alone.
//!
//! The answer to a frame has the header `Teatro-Receipt` and, unless that says
//! `replied`, no body. A call asks for its reply with `Teatro-Answer: reply`,
//! and then its answer may say `replied`, with the payload of the reply as its
//! body, or `unreplied`, with the headers that say why in a frame,
//! `Teatro-Error` and `Teatro-Refusal`. Nothing else of the reply travels: the
//! sender knows the rest from its call.
//!
//! A frame with a header that is not understood, or given twice, is not taken,
//! with three exceptions. A trace that does not parse is only left out, a
//! `Teatro-Answer` that says anything else only means no reply in the answer,
//! and an error that is missing, unknown or given twice reads as
//! [`CallError::NoReply`](teatro::messaging::CallError::NoReply): the call may
//! have run. Headers with unknown names are ignored.

use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::future::ready;
use core::time::Duration;

use async_nats::Client as Nats;
use async_nats::HeaderMap;
use async_nats::Request;
use async_nats::RequestErrorKind;
use async_nats::connection::State;
use bytes::Bytes;
use duplicate::duplicate;
use teatro::Activation as _;
use teatro::Grain;
use teatro::Handle;
use teatro::LocalHandle;
use teatro::Pinned;
use teatro::system::Fate;
use teatro::system::Frame;
use teatro::system::Kind;
use teatro::system::LinkApi;
use teatro::system::Refused;
use teatro::system::Transmit;
use teatro_silo::Binding;
use teatro_silo::Client;
use teatro_silo::Cluster;
use teatro_silo::Cx;
use teatro_silo::SharedSilo;
use teatro_silo::Silo;
use teatro_silo::Spawn;
use teatro_silo::SpawnLocal;

pub use crate::config::LinkConfig;
use crate::headers;
pub use crate::listener::ListenError;
pub use crate::listener::NatsListener;
pub use crate::wire::Peer;
use crate::wire::Receipt;
use crate::wire::answer_to;

/// The links of a silo to its peers over NATS: one pinned grain serving
/// every peer. It answers [`Transmit`] as soon as the frame is on its way, and
/// tells the silo later how it fared.
///
/// See [what becomes of a frame](crate::link#what-becomes-of-a-frame).
#[derive(teatro::LocalDispatch, teatro::Dispatch)]
pub struct NatsLink {
    nats: Nats,
    me: Peer,
    prefix: String,
    max_message: usize,
    timeout: Duration,
}

impl fmt::Debug for NatsLink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NatsLink")
            .field("me", &self.me)
            .field("prefix", &self.prefix)
            .finish_non_exhaustive()
    }
}

impl Grain for NatsLink {
    type Interface = LinkApi<Bytes, Peer>;
    type Error = Infallible;
}

impl Pinned for NatsLink {}

/// A frame on its way to the peer `to`, and the headers it travels with.
struct Shipment {
    nats: Nats,
    to: Peer,
    subject: String,
    headers: HeaderMap,
    frame: Frame<Bytes, Peer>,
    timeout: Duration,
}

/// A frame that left, and what became of it.
struct Landed {
    frame: Frame<Bytes, Peer>,
    fate: Fate,
    /// The reply to the frame, if the answer carried it.
    reply: Option<Frame<Bytes, Peer>>,
}

impl Shipment {
    /// Send the frame, and tell how it fared.
    async fn send(self) -> Landed {
        let asks = headers::asks_reply(&self.headers);
        let request = Request::new()
            .headers(self.headers)
            .payload(self.frame.payload.clone())
            .timeout(Some(self.timeout));
        let (fate, reply) = match self.nats.send_request(self.subject, request).await {
            Ok(answer) => {
                let receipt = Receipt::from(answer.headers.as_ref());
                let reply = answer_to(&self.frame, receipt, answer.payload).filter(|_| asks);
                let fate = match receipt {
                    _ if reply.is_some() => Fate::Arrived,
                    Receipt::Accepted => Fate::Arrived,
                    Receipt::Busy => Fate::Declined,
                    Receipt::Full => Fate::Full,
                    Receipt::Fenced(lapse_in) => Fate::Fenced(lapse_in),
                    // A reply nobody asked for says nothing about the frame.
                    Receipt::Replied
                    | Receipt::Unreplied(_)
                    | Receipt::Unknown
                    | Receipt::Unreadable
                    | Receipt::Refused => Fate::Unknown,
                };
                (fate, reply)
            }
            Err(error) => {
                let fate = match error.kind() {
                    RequestErrorKind::NoResponders => Fate::Gone,
                    RequestErrorKind::TimedOut
                    | RequestErrorKind::InvalidSubject
                    | RequestErrorKind::MaxPayloadExceeded
                    | RequestErrorKind::Other => Fate::Unknown,
                };
                (fate, None)
            }
        };
        Landed {
            frame: self.frame,
            fate,
            reply,
        }
    }

    /// Deliver the frame, and tell how it fared and how long that took.
    async fn deliver<B: Binding>(self, binding: &B) -> (Landed, Duration) {
        let started = binding.now();
        let landed = self.send().await;
        (landed, binding.now().saturating_sub(started))
    }
}

impl NatsLink {
    /// The links of the silo `me`, reaching peers through `nats` as
    /// `settings` say.
    #[must_use]
    pub fn new(nats: Nats, me: Peer, settings: &LinkConfig) -> Self {
        Self {
            nats,
            me,
            prefix: settings.prefix.clone().into_owned(),
            max_message: settings.max_message,
            timeout: settings.timeout,
        }
    }

    /// Send `frame` to `to` through a task `start` runs, waiting for its
    /// answer for as long as the frame may wait for its grain, `wait` when
    /// it has no TTL, and the settings' timeout on top; `start` answers
    /// whether the executor took it.
    fn transmit(
        &self,
        to: Peer,
        frame: Frame<Bytes, Peer>,
        wait: Duration,
        start: impl FnOnce(Shipment) -> bool,
    ) -> Result<(), Refused> {
        if self.nats.connection_state() != State::Connected {
            return Err(Refused);
        }
        let mut headers = headers::write(&frame).ok_or(Refused)?;
        let len = headers::wire_len(&headers).saturating_add(frame.payload.len());
        if len > self.max_message {
            return Err(Refused);
        }
        // Only of a call this silo made does it await the reply itself. One
        // with no room to ask still leaves, and its reply comes as a frame.
        let asks = matches!(frame.header.kind, Kind::Call(_))
            && frame.peer.as_ref().is_none_or(|origin| *origin == self.me)
            && len.saturating_add(headers::ASKING) <= self.max_message;
        if asks {
            headers::ask_reply(&mut headers);
        }
        let wait = frame.header.ttl.unwrap_or(wait);
        let shipment = Shipment {
            nats: self.nats.clone(),
            subject: to.subject(&self.prefix, &self.me),
            to,
            headers,
            frame,
            timeout: wait.saturating_add(self.timeout),
        };
        if start(shipment) {
            Ok(())
        } else {
            Err(Refused)
        }
    }
}

duplicate! {
[
    handle_trait spawn_trait spawn_method settle_method answered_method maybe_send shared_bounds;
    [LocalHandle] [SpawnLocal] [spawn_local] [settle_local] [settle_answered_local] [] [];
    [Handle] [Spawn] [spawn] [settle] [settle_answered] [+ Send] [
        S: SharedSilo,
        S::Binding: Sync,
    ];
]
impl<S> handle_trait<Transmit<Bytes, Peer>, Cx<S, LinkApi<Bytes, Peer>>> for NatsLink
where
    S: Silo<
        Binding: spawn_trait,
        Cluster: Cluster<Buffer = Bytes, Peer = Peer>,
    >,
    shared_bounds
{
    fn handle(
        &mut self,
        Transmit(frame): Transmit<Bytes, Peer>,
        cx: &mut Cx<S, LinkApi<Bytes, Peer>>,
    ) -> impl Future<Output = Result<Result<(), Refused>, Infallible>> maybe_send {
        let silo = cx.silo();
        let binding = silo.binding();
        let to = cx.id().key().clone();
        let wait = silo.config().response_timeout;
        let sent = self.transmit(to, frame, wait, |shipment| {
            let task = Box::pin(async move {
                let to = shipment.to.clone();
                let (Landed { frame, fate, reply }, elapsed) = shipment.deliver(binding).await;
                let client = Client::new(silo);
                match reply {
                    // Apart, so that no other frame makes room for it.
                    Some(reply) => Box::pin(client.answered_method(to, frame, reply)).await,
                    None => client.settle_method(to, frame, fate, elapsed).await,
                }
            });
            binding.spawn_method(task).is_ok()
        });
        ready(Ok(sent))
    }
}}

#[cfg(test)]
mod tests {
    use core::time::Duration;

    use async_nats::Client;
    use async_nats::Message;
    use async_nats::Subscriber;
    use bytes::Bytes;
    use futures_util::StreamExt as _;
    use futures_util::future::join;
    use rstest::rstest;
    use teatro::CallError;
    use teatro::Refusal;
    use teatro::system::Fate;
    use teatro::system::Frame;
    use teatro::system::Kind;
    use teatro::system::Refused;
    use teatro_fixtures::Nats;
    use teatro_fixtures::nats;

    use super::Landed;
    use super::NatsLink;
    use super::Shipment;
    use crate::golden::written;
    use crate::headers;
    use crate::headers::read;
    use crate::headers::tests::frames;
    use crate::headers::tests::full;
    use crate::link::LinkConfig;
    use crate::wire::Peer;
    use crate::wire::Receipt;

    fn peer(name: &'static str, incarnation: u64) -> Peer {
        Peer {
            name: name.into(),
            incarnation,
        }
    }

    /// A call of the silo `left`'s own.
    fn own_call() -> Frame<Bytes, Peer> {
        let mut call = full(Kind::Call(9));
        call.peer = None;
        call
    }

    /// A link of the silo `left` that sends at most `max_message` bytes, and
    /// what arrives for any silo. Both share one connection: the server takes
    /// what one connection sends in order, so it knows the subscription when
    /// a frame is published.
    async fn linked(server: &Nats, max_message: usize) -> (NatsLink, Client, Subscriber) {
        let peers = server.connect().await;
        let inbox = peers.subscribe("teatro.link.>").await.unwrap();
        let settings = LinkConfig::builder().max_message(max_message).build();
        let link = NatsLink::new(peers.clone(), peer("left", 1), &settings);
        (link, peers, inbox)
    }

    /// What `link` starts a task with to send `frame` to the silo `right`.
    fn shipped(link: &NatsLink, frame: Frame<Bytes, Peer>) -> Result<Shipment, Refused> {
        let mut shipment = None;
        link.transmit(peer("right", 2), frame, Duration::from_secs(5), |leaving| {
            shipment = Some(leaving);
            true
        })?;
        Ok(shipment.unwrap())
    }

    /// Send `shipment`, and have its receiver answer with `receipt`: its
    /// fate, and the message as it arrived.
    async fn answered(
        shipment: Shipment,
        peers: &Client,
        inbox: &mut Subscriber,
        receipt: Receipt,
    ) -> (Fate, Message) {
        let (landed, sent) = exchanged(shipment, peers, inbox, receipt, Bytes::new()).await;
        (landed.fate, sent)
    }

    /// Send `shipment`, and have its receiver answer with `receipt` and
    /// `body`: what landed, and the message as it arrived.
    async fn exchanged(
        shipment: Shipment,
        peers: &Client,
        inbox: &mut Subscriber,
        receipt: Receipt,
        body: Bytes,
    ) -> (Landed, Message) {
        join(shipment.send(), async {
            let sent = inbox.next().await.unwrap();
            let reply = sent.reply.clone().unwrap();
            peers
                .publish_with_headers(reply, receipt.into(), body)
                .await
                .unwrap();
            sent
        })
        .await
    }

    /// A frame crosses as one message: its subject, its headers, and the
    /// payload as its body. A silo of a version that reads the headers
    /// otherwise answers that it cannot, or takes another frame out of them,
    /// so old and new silos could not call each other. Nothing is stored, so
    /// this matters only while both run.
    #[rstest]
    #[tokio::test]
    async fn frames_keep_their_subject_headers_and_payload(#[future(awt)] nats: Option<Nats>) {
        let Some(server) = nats else { return };
        let (link, peers, mut inbox) = linked(&server, 1_024).await;
        let frame = full(Kind::NoReply(9, CallError::Refused(Refusal::Other)));
        let shipment = shipped(&link, frame).unwrap();
        let (fate, sent) = answered(shipment, &peers, &mut inbox, Receipt::Accepted).await;
        assert_eq!(fate, Fate::Arrived);

        insta::assert_snapshot!(written(
            &sent.subject,
            &sent.headers.unwrap(),
            &sent.payload
        ));
    }

    /// A call of this silo's asks for its reply in the answer. A silo of a
    /// version that does not know the header ignores it.
    #[rstest]
    #[tokio::test]
    async fn calls_ask_for_their_reply_in_the_answer(#[future(awt)] nats: Option<Nats>) {
        let Some(server) = nats else { return };
        let (link, peers, mut inbox) = linked(&server, 1_024).await;
        let shipment = shipped(&link, own_call()).unwrap();
        let (_, sent) = answered(shipment, &peers, &mut inbox, Receipt::Accepted).await;

        insta::assert_snapshot!(written(
            &sent.subject,
            &sent.headers.unwrap(),
            &sent.payload
        ));
    }

    #[rstest]
    #[tokio::test]
    async fn only_calls_the_silo_made_ask_for_a_reply(#[future(awt)] nats: Option<Nats>) {
        let Some(server) = nats else { return };
        let (link, ..) = linked(&server, 1_024).await;
        let asks = |frame| {
            let shipment = shipped(&link, frame).unwrap();
            headers::asks_reply(&shipment.headers)
        };
        let mut forwarded = own_call();
        forwarded.peer = Some(peer("edge-7", 3));
        let mut named = own_call();
        named.peer = Some(peer("left", 1));
        assert!(asks(own_call()));
        assert!(asks(named));
        assert!(!asks(forwarded));
        for frame in frames() {
            if !matches!(frame.header.kind, Kind::Call(_)) {
                assert!(!asks(frame.clone()), "{frame:?}");
            }
        }
    }

    /// Asking makes no frame too large that was not.
    #[rstest]
    #[tokio::test]
    async fn calls_with_no_room_to_ask_leave_without(#[future(awt)] nats: Option<Nats>) {
        let Some(server) = nats else { return };
        let frame = own_call();
        let plain = headers::write(&frame).unwrap();
        let size = headers::wire_len(&plain) + frame.payload.len();
        for (max_message, asks) in [
            (size, false),
            (size + headers::ASKING - 1, false),
            (size + headers::ASKING, true),
        ] {
            let (link, ..) = linked(&server, max_message).await;
            let shipment = shipped(&link, frame.clone()).unwrap();
            assert_eq!(
                headers::asks_reply(&shipment.headers),
                asks,
                "{max_message}"
            );
        }
    }

    #[rstest]
    #[tokio::test]
    async fn answers_with_a_reply_settle_the_call_with_it(#[future(awt)] nats: Option<Nats>) {
        let Some(server) = nats else { return };
        let (link, peers, mut inbox) = linked(&server, 1_024).await;
        for (receipt, body, kind) in [
            (Receipt::Replied, &b"reply"[..], Kind::Reply(9)),
            (
                Receipt::Unreplied(CallError::Refused(Refusal::Full)),
                &b""[..],
                Kind::NoReply(9, CallError::Refused(Refusal::Full)),
            ),
            (
                Receipt::Unreplied(CallError::Refused(Refusal::Other)),
                &b""[..],
                Kind::NoReply(9, CallError::Refused(Refusal::Other)),
            ),
        ] {
            let call = own_call();
            let shipment = shipped(&link, call.clone()).unwrap();
            let body = Bytes::from_static(body);
            let (landed, _) = exchanged(shipment, &peers, &mut inbox, receipt, body.clone()).await;
            assert_eq!(landed.fate, Fate::Arrived);
            assert_eq!(landed.frame, call);
            let reply = landed.reply.unwrap();
            assert_eq!(reply.header.kind, kind);
            assert_eq!(reply.payload, body);
        }
    }

    /// An answer that carries a reply to what did not ask for one says nothing
    /// about the frame.
    #[rstest]
    #[tokio::test]
    async fn replies_nobody_asked_for_leave_the_fate_unknown(#[future(awt)] nats: Option<Nats>) {
        let Some(server) = nats else { return };
        let (link, peers, mut inbox) = linked(&server, 1_024).await;
        let mut forwarded = own_call();
        forwarded.peer = Some(peer("edge-7", 3));
        for frame in [full(Kind::Send), full(Kind::Reply(9)), forwarded] {
            for receipt in [Receipt::Replied, Receipt::Unreplied(CallError::NoReply)] {
                let shipment = shipped(&link, frame.clone()).unwrap();
                let (landed, _) =
                    exchanged(shipment, &peers, &mut inbox, receipt, Bytes::new()).await;
                assert_eq!(landed.fate, Fate::Unknown, "{receipt:?} {frame:?}");
                assert!(landed.reply.is_none(), "{receipt:?} {frame:?}");
            }
        }
    }

    /// The client reads headers its own way, trimming them for one, and so
    /// does the server.
    #[rstest]
    #[tokio::test]
    async fn frames_of_every_kind_cross_a_server(#[future(awt)] nats: Option<Nats>) {
        let Some(server) = nats else { return };
        let (link, peers, mut inbox) = linked(&server, 1_024).await;
        for frame in frames() {
            let shipment = shipped(&link, frame.clone()).unwrap();
            let (_, sent) = answered(shipment, &peers, &mut inbox, Receipt::Accepted).await;
            assert_eq!(read(&sent.headers.unwrap(), sent.payload), Ok(frame));
        }
    }

    #[rstest]
    #[tokio::test]
    async fn receipts_tell_how_a_frame_fared(#[future(awt)] nats: Option<Nats>) {
        let Some(server) = nats else { return };
        let (link, peers, mut inbox) = linked(&server, 1_024).await;
        let lapse_in = Duration::new(2, 7);
        for (receipt, expected) in [
            (Receipt::Accepted, Fate::Arrived),
            (Receipt::Busy, Fate::Declined),
            (Receipt::Full, Fate::Full),
            (Receipt::Fenced(lapse_in), Fate::Fenced(lapse_in)),
            (Receipt::Unknown, Fate::Unknown),
            (Receipt::Unreadable, Fate::Unknown),
            (Receipt::Refused, Fate::Unknown),
        ] {
            let shipment = shipped(&link, full(Kind::Send)).unwrap();
            let (fate, _) = answered(shipment, &peers, &mut inbox, receipt).await;
            assert_eq!(fate, expected, "{receipt:?}");
        }
    }

    /// The limit counts what the server does, headers and body: a frame of
    /// just that size leaves, and one a byte larger does not.
    #[rstest]
    #[tokio::test]
    async fn frames_beyond_the_largest_message_are_refused(#[future(awt)] nats: Option<Nats>) {
        let Some(server) = nats else { return };
        let (link, peers, mut inbox) = linked(&server, 1_024).await;
        let frame = full(Kind::Call(1));
        let shipment = shipped(&link, frame.clone()).unwrap();
        let (_, sent) = answered(shipment, &peers, &mut inbox, Receipt::Accepted).await;
        // The client counts the subjects in, and the server does not.
        let subjects = sent.subject.len() + sent.reply.unwrap().len();
        let size = sent.length - subjects;

        let (exact, ..) = linked(&server, size).await;
        assert!(shipped(&exact, frame.clone()).is_ok());
        let (short, ..) = linked(&server, size - 1).await;
        assert!(shipped(&short, frame).is_err());
    }

    /// A peer whose name no header can hold as it is.
    #[rstest]
    #[tokio::test]
    async fn frames_naming_a_peer_no_header_can_are_refused(#[future(awt)] nats: Option<Nats>) {
        let Some(server) = nats else { return };
        let (link, ..) = linked(&server, 1_024).await;
        let mut frame = full(Kind::Moved);
        frame.peer = Some(peer("a.b", 3));
        assert!(shipped(&link, frame).is_err());
    }
}
