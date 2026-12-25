//! Links between silos, over core NATS.
//!
//! The silos of a cluster need no address of their own: each only dials the
//! NATS server. A silo binds a [`NatsListener`], which tells its [`Peer`]
//! address, pins a [`NatsLink`] as its links, and serves the listener once it
//! started.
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
//! Pin the link, and name it in the
//! [`Joining`](teatro_silo::Joining) of the silo. Once the silo started, spawn
//! [`NatsListener::serve`], or [`NatsListener::serve_local`] when its grains
//! stay on one thread, as the [silo of the crate page](crate#a-silo) does.
//! Resolve its shutdown after
//! [draining](teatro_silo::lifecycle::Running::drain) the silo, whose last
//! turns may still await replies. Silos hosting grains on any thread and those
//! keeping them on one reach each other.
//!
//! # What becomes of a frame
//!
//! Every frame is a NATS request, which the peer answers once it took the
//! frame: once the mailbox of the grain the frame is for holds it. A task
//! awaits that answer, and the turn that sent it ends as soon as the task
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
//! `traceparent`. The body is the encoded message or reply alone. The answer to
//! a frame has no body, only the header `Teatro-Receipt`. A frame with a header
//! that is not understood, or given twice, is not taken, with two exceptions. A
//! trace that does not parse is only left out, and an error that is missing,
//! unknown or given twice reads as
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

impl Shipment {
    /// Send the frame, and tell how it fared, and the frame.
    async fn send(self) -> (Fate, Frame<Bytes, Peer>) {
        let request = Request::new()
            .headers(self.headers)
            .payload(self.frame.payload.clone())
            .timeout(Some(self.timeout));
        let fate = match self.nats.send_request(self.subject, request).await {
            Ok(answer) => match Receipt::from(answer.headers.as_ref()) {
                Receipt::Accepted => Fate::Arrived,
                Receipt::Busy => Fate::Declined,
                Receipt::Full => Fate::Full,
                Receipt::Fenced(lapse_in) => Fate::Fenced(lapse_in),
                Receipt::Unknown | Receipt::Unreadable | Receipt::Refused => Fate::Unknown,
            },
            Err(error) => match error.kind() {
                RequestErrorKind::NoResponders => Fate::Gone,
                RequestErrorKind::TimedOut
                | RequestErrorKind::InvalidSubject
                | RequestErrorKind::MaxPayloadExceeded
                | RequestErrorKind::Other => Fate::Unknown,
            },
        };
        (fate, self.frame)
    }

    /// Deliver the frame, and tell how it fared, the frame, and how long
    /// that took.
    async fn deliver<B: Binding>(self, binding: &B) -> (Fate, Frame<Bytes, Peer>, Duration) {
        let started = binding.now();
        let (fate, frame) = self.send().await;
        (fate, frame, binding.now().saturating_sub(started))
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
        let headers = headers::write(&frame).ok_or(Refused)?;
        if headers::wire_len(&headers).saturating_add(frame.payload.len()) > self.max_message {
            return Err(Refused);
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
    handle_trait spawn_trait spawn_method settle_method maybe_send shared_bounds;
    [LocalHandle] [SpawnLocal] [spawn_local] [settle_local] [] [];
    [Handle] [Spawn] [spawn] [settle] [+ Send] [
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
                let (fate, frame, elapsed) = shipment.deliver(binding).await;
                Client::new(silo).settle_method(to, frame, fate, elapsed).await;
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

    use super::NatsLink;
    use super::Shipment;
    use crate::golden::written;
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
        let ((fate, _), sent) = join(shipment.send(), async {
            let sent = inbox.next().await.unwrap();
            let reply = sent.reply.clone().unwrap();
            peers
                .publish_with_headers(reply, receipt.into(), Bytes::new())
                .await
                .unwrap();
            sent
        })
        .await;
        (fate, sent)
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
