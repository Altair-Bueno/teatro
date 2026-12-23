use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::future::ready;
use core::time::Duration;

use async_nats::Client as Nats;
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
use teatro::runtime::Encode;
use teatro::system::Fate;
use teatro::system::Frame;
use teatro::system::IngressApi;
use teatro::system::LinkApi;
use teatro::system::Refused;
use teatro::system::Transmit;
use teatro_silo::Binding;
use teatro_silo::CallsApi;
use teatro_silo::Client;
use teatro_silo::Cluster;
use teatro_silo::Cx;
use teatro_silo::Envelope;
use teatro_silo::Mailbox;
use teatro_silo::ReplyReceiver;
use teatro_silo::ReplySender;
use teatro_silo::SendChannels;
use teatro_silo::Silo;
use teatro_silo::Spawn;
use teatro_silo::SpawnLocal;

use crate::config::LinkConfig;
use crate::wire::Parcel;
use crate::wire::Peer;
use crate::wire::Receipt;
use crate::wire::encode;

/// The links of a silo to its peers over NATS: one pinned grain serving
/// every peer.
///
/// Every frame is a NATS request, which the peer answers once it took the
/// frame: once the mailbox of the grain the frame is for holds it. A task
/// awaits that answer, and [`Transmit`] is answered as soon as the task
/// started. Frames are refused while the silo is not connected to NATS,
/// and when they are too large. The task tells the silo how the frame fared.
///
/// When nobody listens for a peer, it stopped or lost NATS: a call learns it
/// has no reply, a one-way message is looked up and delivered again, and the
/// silo forgets that the grain lived there. A peer that does not answer in
/// time may still have taken the frame, so that one is reported lost and not
/// sent again, and the silo forgets that the grain lived there too.
///
/// It serves silos hosting grains on any thread, pinned with
/// [`shared`](teatro_silo::shared), and silos keeping them on one, pinned
/// with [`local`](teatro_silo::local); both kinds reach each other.
#[derive(teatro::LocalDispatch, teatro::Dispatch)]
pub struct NatsLink<D> {
    nats: Nats,
    me: Peer,
    codec: D,
    prefix: String,
    initial_buffer_len: usize,
    max_message: usize,
    timeout: Duration,
}

impl<D> fmt::Debug for NatsLink<D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NatsLink")
            .field("me", &self.me)
            .field("prefix", &self.prefix)
            .finish_non_exhaustive()
    }
}

impl<D: 'static> Grain for NatsLink<D> {
    type Interface = LinkApi<Bytes, Peer>;
    type Error = Infallible;
}

impl<D: 'static> Pinned for NatsLink<D> {}

/// A frame on its way to the peer `to`, already encoded.
struct Shipment {
    nats: Nats,
    to: Peer,
    subject: String,
    frame: Frame<Bytes, Peer>,
    payload: Bytes,
    timeout: Duration,
}

impl Shipment {
    async fn send(&self) -> Fate {
        let request = Request::new()
            .payload(self.payload.clone())
            .timeout(Some(self.timeout));
        match self.nats.send_request(self.subject.clone(), request).await {
            Ok(answer) => match Receipt::from(answer.payload.as_ref()) {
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
        }
    }

    /// Deliver the frame, and tell how it fared, the frame, and how long
    /// that took.
    async fn deliver<B: Binding>(self, binding: &B) -> (Fate, Frame<Bytes, Peer>, Duration) {
        let started = binding.now();
        let fate = self.send().await;
        (fate, self.frame, binding.now().saturating_sub(started))
    }
}

impl<D> NatsLink<D> {
    /// The links of the silo `me`, reaching peers through `nats` as
    /// `settings` say, and writing frames with `codec`.
    #[must_use]
    pub fn new(nats: Nats, me: Peer, codec: D, settings: &LinkConfig) -> Self {
        Self {
            nats,
            me,
            codec,
            prefix: settings.prefix.clone().into_owned(),
            initial_buffer_len: settings.initial_buffer_len,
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
    ) -> Result<(), Refused>
    where
        D: Encode<Parcel>,
    {
        if self.nats.connection_state() != State::Connected {
            return Err(Refused);
        }
        let parcel = Parcel {
            from: self.me.clone(),
            frame,
        };
        let payload = encode(
            &self.codec,
            &parcel,
            self.initial_buffer_len,
            self.max_message,
        )
        .ok_or(Refused)?;
        let wait = parcel.frame.header.ttl.unwrap_or(wait);
        let shipment = Shipment {
            nats: self.nats.clone(),
            subject: to.subject(&self.prefix, &self.me),
            to,
            frame: parcel.frame,
            payload: payload.into(),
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
        D: Send + Sync,
        <S::Binding as Binding>::Channels: SendChannels,
        S: Sync,
        S::Binding: Sync,
        <S::Binding as Binding>::Sleep: Send,
        Envelope<IngressApi<Bytes, Peer>, S>: Send,
        Mailbox<IngressApi<Bytes, Peer>, S>: Send,
        ReplySender<S>: Send,
        ReplyReceiver<S>: Send,
        Mailbox<CallsApi<S>, S>: Send,
        Envelope<CallsApi<S>, S>: Send,
        Mailbox<LinkApi<Bytes, Peer>, S>: Send,
        Envelope<LinkApi<Bytes, Peer>, S>: Send,
    ];
]
impl<S, D> handle_trait<Transmit<Bytes, Peer>, Cx<S, LinkApi<Bytes, Peer>>> for NatsLink<D>
where
    D: Encode<Parcel> + 'static,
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
    use core::num::NonZeroU64;
    use core::num::NonZeroU128;
    use core::time::Duration;

    use bytes::Bytes;
    use futures_util::StreamExt as _;
    use futures_util::future::join;
    use rstest::rstest;
    use teatro::runtime::Fingerprint;
    use teatro::runtime::Postcard;
    use teatro::system::Fate;
    use teatro::system::Frame;
    use teatro::system::Header;
    use teatro::system::Kind;
    use teatro::system::TraceContext;
    use teatro_fixtures::Nats;
    use teatro_fixtures::nats;

    use super::NatsLink;
    use crate::LinkConfig;
    use crate::wire::Peer;
    use crate::wire::Receipt;

    /// A frame crosses as one message: its subject, no headers, and the
    /// parcel in the links' codec. A silo of a version that reads the
    /// parcel otherwise answers that it cannot, or takes another frame out
    /// of it, so old and new silos could not call each other. Nothing is
    /// stored, so this matters only while both run.
    #[rstest]
    #[tokio::test]
    async fn frames_keep_their_subject_headers_and_payload(#[future(awt)] nats: Option<Nats>) {
        let Some(server) = nats else { return };
        let peer = |name: &'static str, incarnation| Peer {
            name: name.into(),
            incarnation,
        };
        let settings = LinkConfig::builder().build();
        // The peer listens on the link's own connection: the server takes
        // what one connection sends in order, so it knows the subscription
        // when the frame is published.
        let peers = server.connect().await;
        let mut inbox = peers.subscribe("teatro.link.>").await.unwrap();
        let link = NatsLink::new(peers.clone(), peer("left", 1), Postcard, &settings);
        let frame = Frame {
            header: Header {
                interface: Fingerprint::from(0x0123_4567_89ab_cdef),
                version: 2,
                message: Fingerprint::from(0xfedc_ba98_7654_3210),
                kind: Kind::Call(9),
                ttl: Some(Duration::new(30, 5)),
                waits: Some(Duration::new(2, 7)),
                hops: 4,
                trace: Some(TraceContext {
                    trace: NonZeroU128::MIN.saturating_add(0x0102_0304),
                    span: NonZeroU64::MIN.saturating_add(0x1112_1314),
                    flags: 1,
                }),
            },
            key: Bytes::from_static(b"key"),
            payload: Bytes::from_static(b"payload"),
            continuation: None,
            peer: Some(peer("origin", 3)),
        };
        let mut shipment = None;
        let taken = link.transmit(peer("right", 2), frame, Duration::from_secs(5), |leaving| {
            shipment = Some(leaving);
            true
        });
        assert!(taken.is_ok());
        let shipment = shipment.unwrap();

        let (fate, sent) = join(shipment.send(), async {
            let sent = inbox.next().await.unwrap();
            let reply = sent.reply.clone().unwrap();
            peers
                .publish(reply, Receipt::Accepted.into())
                .await
                .unwrap();
            sent
        })
        .await;
        assert_eq!(fate, Fate::Arrived);

        insta::assert_snapshot!(format!(
            "{}\nheaders: {:?}\n{}",
            sent.subject,
            sent.headers,
            hex::encode(&sent.payload)
        ));
    }
}
