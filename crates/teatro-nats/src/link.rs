use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::future::ready;
use core::num::NonZeroUsize;
use core::time::Duration;
use std::collections::HashMap;
use std::collections::hash_map::Entry;

use async_nats::Client as Nats;
use async_nats::Request;
use async_nats::RequestErrorKind;
use async_nats::connection::State;
use bytes::Bytes;
use teatro::Activation as _;
use teatro::Grain;
use teatro::Pinned;
use teatro::runtime::Access;
use teatro::runtime::Dispatch;
use teatro::runtime::Encode;
use teatro::runtime::Respond;
use teatro::system::Frame;
use teatro::system::IngressApi;
use teatro::system::Kind;
use teatro::system::LinkApi;
use teatro::system::Loss;
use teatro::system::Refused;
use teatro::system::Transmit;
use teatro::system::Undeliverable;
use teatro_silo::Binding;
use teatro_silo::Client;
use teatro_silo::Cluster;
use teatro_silo::Cx;
use teatro_silo::Envelope;
use teatro_silo::Mailbox;
use teatro_silo::Responder;
use teatro_silo::SendChannels;
use teatro_silo::Silo;
use teatro_silo::Spawn;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::mpsc::UnboundedSender;
use tokio::sync::mpsc::unbounded_channel;

use crate::config::LinkSettings;
use crate::wire::Parcel;
use crate::wire::Peer;
use crate::wire::Receipt;
use crate::wire::encode;
use crate::wire::forget;
use crate::wire::no_reply;
use crate::wire::resend;

/// The links of a silo to its peers over NATS: one pinned grain serving
/// every peer.
///
/// Every frame is a NATS request, which the peer answers once its ingress
/// took the frame. A task awaits that answer, and [`Transmit`] is answered
/// as soon as the task started. Frames are refused while the silo is not
/// connected to NATS, while a peer has as many frames on their way as the
/// settings allow, and when they are too large.
///
/// When nobody listens for a peer, it stopped or lost NATS: a call learns it
/// has no reply, a one-way message is looked up and delivered again, and the
/// silo forgets that the grain lived there. A peer that does not answer in
/// time may still have taken the frame, so that one is reported lost and not
/// sent again.
pub struct NatsLink<D> {
    nats: Nats,
    me: Peer,
    codec: D,
    prefix: String,
    max_in_flight: Option<NonZeroUsize>,
    initial_buffer_len: usize,
    max_message: usize,
    timeout: Duration,
    in_flight: HashMap<Peer, usize>,
    settled: UnboundedReceiver<Peer>,
    settle: UnboundedSender<Peer>,
}

impl<D> fmt::Debug for NatsLink<D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NatsLink")
            .field("me", &self.me)
            .field("prefix", &self.prefix)
            .field("in_flight", &self.in_flight)
            .finish_non_exhaustive()
    }
}

impl<D: 'static> Grain for NatsLink<D> {
    type Interface = LinkApi<Bytes, Peer>;
    type Error = Infallible;
}

impl<D: 'static> Pinned for NatsLink<D> {}

/// How a frame fared.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fate {
    /// The peer took it.
    Arrived,
    /// The peer is there, and has no room for it.
    Declined,
    /// Nobody listens for the peer.
    Gone,
    /// It may have arrived, or can never arrive.
    Unknown,
}

/// A frame on its way to the peer `to`, already encoded.
struct Shipment {
    nats: Nats,
    me: Peer,
    to: Peer,
    subject: String,
    frame: Frame<Bytes, Peer>,
    payload: Bytes,
    timeout: Duration,
}

impl Shipment {
    async fn send(&self) -> Fate {
        let timeout = self
            .frame
            .header
            .ttl
            .map_or(self.timeout, |ttl| ttl.min(self.timeout));
        let request = Request::new()
            .payload(self.payload.clone())
            .timeout(Some(timeout));
        match self.nats.send_request(self.subject.clone(), request).await {
            Ok(answer) => match Receipt::from(answer.payload.as_ref()) {
                Receipt::Accepted => Fate::Arrived,
                Receipt::Busy => Fate::Declined,
                Receipt::Unreadable => Fate::Unknown,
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
}

impl<D> NatsLink<D> {
    /// The links of the silo `me`, reaching peers through `nats` as
    /// `settings` say, and writing frames with `codec`.
    #[must_use]
    pub fn new(nats: Nats, me: Peer, codec: D, settings: &impl LinkSettings) -> Self {
        let (settle, settled) = unbounded_channel();
        Self {
            nats,
            me,
            codec,
            prefix: settings.prefix().to_owned(),
            max_in_flight: settings.in_flight(),
            initial_buffer_len: settings.initial_buffer_len(),
            max_message: settings.max_message(),
            timeout: settings.timeout(),
            in_flight: HashMap::new(),
            settled,
            settle,
        }
    }

    fn settle(&mut self) {
        while let Ok(peer) = self.settled.try_recv() {
            if let Entry::Occupied(mut frames) = self.in_flight.entry(peer) {
                if *frames.get() > 1 {
                    *frames.get_mut() -= 1;
                } else {
                    frames.remove();
                }
            }
        }
    }

    fn transmit<S>(
        &mut self,
        silo: &'static S,
        to: Peer,
        frame: Frame<Bytes, Peer>,
    ) -> Result<(), Refused>
    where
        D: Encode<Parcel>,
        S: Silo<Binding: Spawn, Cluster: Cluster<Buffer = Bytes, Peer = Peer>> + Sync,
        <S::Binding as Binding>::Channels: SendChannels,
        <S::Binding as Binding>::Sleep: Send,
        Envelope<IngressApi<Bytes, Peer>, S>: Send,
        Mailbox<IngressApi<Bytes, Peer>, S>: Send,
    {
        self.settle();
        if self.nats.connection_state() != State::Connected {
            return Err(Refused);
        }
        let frames = self.in_flight.get(&to).copied().unwrap_or(0);
        if self.max_in_flight.is_some_and(|max| frames >= max.get()) {
            return Err(Refused);
        }
        let parcel = Parcel {
            from: self.me,
            frame,
        };
        let payload = encode(
            &self.codec,
            &parcel,
            self.initial_buffer_len,
            self.max_message,
        )
        .ok_or(Refused)?;
        let shipment = Shipment {
            nats: self.nats.clone(),
            me: self.me,
            to,
            subject: to.subject(&self.prefix),
            frame: parcel.frame,
            payload: payload.into(),
            timeout: self.timeout,
        };
        let task = deliver(silo, shipment, self.settle.clone());
        silo.binding()
            .spawn(Box::pin(task))
            .map_err(|_task| Refused)?;
        self.in_flight.insert(to, frames + 1);
        Ok(())
    }
}

/// Deliver `shipment`, and tell this silo what a failure means for its call
/// and grain: a call learns it has no reply, and a one-way message comes
/// back to this silo, to be delivered wherever its grain lives now.
async fn deliver<S>(silo: &'static S, shipment: Shipment, settle: UnboundedSender<Peer>)
where
    S: Silo<Cluster: Cluster<Buffer = Bytes, Peer = Peer>> + Sync,
    <S::Binding as Binding>::Channels: SendChannels,
    <S::Binding as Binding>::Sleep: Send,
    Envelope<IngressApi<Bytes, Peer>, S>: Send,
    Mailbox<IngressApi<Bytes, Peer>, S>: Send,
{
    let started = silo.binding().now();
    let fate = shipment.send().await;
    let Shipment { me, to, frame, .. } = shipment;
    let _link_gone = settle.send(to);
    if fate == Fate::Arrived {
        return;
    }
    let here = Client::new(silo);
    let header = frame.header;
    if fate == Fate::Gone {
        let _ingress_full = here
            .receive(to, forget(header, frame.key.clone(), me))
            .await;
    }
    if let Kind::Call(id) = header.kind {
        let _ingress_full = here.receive(to, no_reply(header, id)).await;
        return;
    }
    let origin = frame.peer.unwrap_or(me);
    let elapsed = silo.binding().now().saturating_sub(started);
    if matches!(header.kind, Kind::Send)
        && matches!(fate, Fate::Gone | Fate::Declined)
        && let Some(frame) = resend(frame, elapsed)
    {
        let _ingress_full = here.receive(me, frame).await;
        return;
    }
    let lost = Undeliverable {
        header,
        origin,
        loss: Loss::Lost,
    };
    let _ingress_full = here.undelivered(lost).await;
}

impl<S, D> Dispatch<Cx<S, LinkApi<Bytes, Peer>>, Responder<S, LinkApi<Bytes, Peer>>> for NatsLink<D>
where
    D: Encode<Parcel> + Send + Sync + 'static,
    S: Silo<Binding: Spawn, Cluster: Cluster<Buffer = Bytes, Peer = Peer>> + Sync,
    <S::Binding as Binding>::Channels: SendChannels,
    <S::Binding as Binding>::Sleep: Send,
    Envelope<IngressApi<Bytes, Peer>, S>: Send,
    Mailbox<IngressApi<Bytes, Peer>, S>: Send,
    Responder<S, LinkApi<Bytes, Peer>>: Respond<Transmit<Bytes, Peer>> + Send,
{
    fn access(_: &Transmit<Bytes, Peer>) -> Access {
        Access::Write
    }

    fn dispatch(
        &mut self,
        Transmit(frame): Transmit<Bytes, Peer>,
        cx: &mut Cx<S, LinkApi<Bytes, Peer>>,
        responder: &mut Responder<S, LinkApi<Bytes, Peer>>,
    ) -> impl Future<Output = Result<(), Infallible>> + Send {
        let to = *cx.id().key();
        let sent = self.transmit(cx.silo(), to, frame);
        Respond::<Transmit<Bytes, Peer>>::respond(responder, sent);
        ready(Ok(()))
    }

    fn query(
        &self,
        request: Transmit<Bytes, Peer>,
        _: &mut Cx<S, LinkApi<Bytes, Peer>>,
        _: &mut Responder<S, LinkApi<Bytes, Peer>>,
    ) -> impl Future<Output = Result<Result<(), Infallible>, Transmit<Bytes, Peer>>> + Send {
        ready(Err(request))
    }
}
