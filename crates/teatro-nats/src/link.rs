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
