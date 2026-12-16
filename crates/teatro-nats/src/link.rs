use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::future::ready;
use core::num::NonZeroUsize;
use core::time::Duration;
use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::time::Instant;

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
use teatro::runtime::LocalDispatch;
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
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::Cluster;
use teatro_silo::Cx;
use teatro_silo::Envelope;
use teatro_silo::Mailbox;
use teatro_silo::Responder;
use teatro_silo::SendChannels;
use teatro_silo::Silo;
use teatro_silo::Spawn;
use teatro_silo::SpawnLocal;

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
///
/// It serves silos hosting grains on any thread, pinned with
/// [`shared`](teatro_silo::shared), and silos keeping them on one, pinned
/// with [`local`](teatro_silo::local); both kinds reach each other. `C` are
/// the channels of the silo's binding.
pub struct NatsLink<D, C: Channels> {
    nats: Nats,
    me: Peer,
    codec: D,
    prefix: String,
    max_in_flight: Option<NonZeroUsize>,
    initial_buffer_len: usize,
    max_message: usize,
    timeout: Duration,
    in_flight: HashMap<Peer, usize>,
    settled: C::Receiver<Peer>,
    settle: C::Sender<Peer>,
}

impl<D, C: Channels> fmt::Debug for NatsLink<D, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NatsLink")
            .field("me", &self.me)
            .field("prefix", &self.prefix)
            .field("in_flight", &self.in_flight)
            .finish_non_exhaustive()
    }
}

impl<D: 'static, C: Channels> Grain for NatsLink<D, C> {
    type Interface = LinkApi<Bytes, Peer>;
    type Error = Infallible;
}

impl<D: 'static, C: Channels> Pinned for NatsLink<D, C> {}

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

impl<D, C: Channels> NatsLink<D, C> {
    /// The links of the silo `me`, reaching peers through `nats` as
    /// `settings` say, and writing frames with `codec`.
    #[must_use]
    pub fn new(nats: Nats, me: Peer, codec: D, settings: &impl LinkSettings) -> Self {
        let (settle, settled) = C::channel(Capacity::Unbounded);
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
        while let Some(peer) = C::try_recv(&mut self.settled) {
            if let Entry::Occupied(mut frames) = self.in_flight.entry(peer) {
                if *frames.get() > 1 {
                    *frames.get_mut() -= 1;
                } else {
                    frames.remove();
                }
            }
        }
    }

    /// Send `frame` to `to` through a task `start` runs; `start` answers
    /// whether the executor took it.
    fn transmit(
        &mut self,
        to: Peer,
        frame: Frame<Bytes, Peer>,
        start: impl FnOnce(Shipment, C::Sender<Peer>) -> bool,
    ) -> Result<(), Refused>
    where
        D: Encode<Parcel>,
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
        if !start(shipment, self.settle.clone()) {
            return Err(Refused);
        }
        self.in_flight.insert(to, frames + 1);
        Ok(())
    }
}

/// What this silo must hear of a frame that did not arrive: frames to
/// receive, each with its sender, then the loss to report.
#[derive(Default)]
struct Aftermath {
    forget: Option<(Peer, Frame<Bytes, Peer>)>,
    redeliver: Option<(Peer, Frame<Bytes, Peer>)>,
    lost: Option<Undeliverable<Peer>>,
}

impl Shipment {
    /// Deliver the frame, and tell what a failure means for its call and
    /// grain: a call learns it has no reply, and a one-way message comes
    /// back to this silo, to be delivered wherever its grain lives now.
    async fn deliver(self) -> Aftermath {
        let started = Instant::now();
        let fate = self.send().await;
        let Self { me, to, frame, .. } = self;
        let header = frame.header;
        let mut aftermath = Aftermath::default();
        if fate == Fate::Arrived {
            return aftermath;
        }
        if fate == Fate::Gone {
            aftermath.forget = Some((to, forget(header, frame.key.clone(), me)));
        }
        if let Kind::Call(id) = header.kind {
            aftermath.redeliver = Some((to, no_reply(header, id)));
            return aftermath;
        }
        let origin = frame.peer.unwrap_or(me);
        if matches!(header.kind, Kind::Send)
            && matches!(fate, Fate::Gone | Fate::Declined)
            && let Some(frame) = resend(frame, started.elapsed())
        {
            aftermath.redeliver = Some((me, frame));
            return aftermath;
        }
        aftermath.lost = Some(Undeliverable {
            header,
            origin,
            loss: Loss::Lost,
        });
        aftermath
    }
}

macro_rules! dispatch {
    (
        $dispatch:ident, $spawn:ident :: $method:ident, $receive:ident, $undelivered:ident,
        [$($send:tt)*], [$($bounds:tt)*]
    ) => {
        impl<S, D, C> $dispatch<Cx<S, LinkApi<Bytes, Peer>>, Responder<S, LinkApi<Bytes, Peer>>>
            for NatsLink<D, C>
        where
            D: Encode<Parcel> + 'static,
            C: Channels,
            S: Silo<
                Binding: $spawn + Binding<Channels = C>,
                Cluster: Cluster<Buffer = Bytes, Peer = Peer>,
            >,
            $($bounds)*
        {
            fn access(_: &Transmit<Bytes, Peer>) -> Access {
                Access::Write
            }

            fn dispatch(
                &mut self,
                Transmit(frame): Transmit<Bytes, Peer>,
                cx: &mut Cx<S, LinkApi<Bytes, Peer>>,
                responder: &mut Responder<S, LinkApi<Bytes, Peer>>,
            ) -> impl Future<Output = Result<(), Infallible>> $($send)* {
                let silo = cx.silo();
                let to = *cx.id().key();
                let sent = self.transmit(to, frame, |shipment, settle| {
                    let task = Box::pin(async move {
                        let Aftermath { forget, redeliver, lost } = shipment.deliver().await;
                        let _link_gone = C::try_send(&settle, to);
                        let here = Client::new(silo);
                        for (from, frame) in forget.into_iter().chain(redeliver) {
                            let _ingress_full = here.$receive(from, frame).await;
                        }
                        if let Some(lost) = lost {
                            let _ingress_full = here.$undelivered(lost).await;
                        }
                    });
                    silo.binding().$method(task).is_ok()
                });
                Respond::<Transmit<Bytes, Peer>>::respond(responder, sent);
                ready(Ok(()))
            }

            fn query(
                &self,
                request: Transmit<Bytes, Peer>,
                _: &mut Cx<S, LinkApi<Bytes, Peer>>,
                _: &mut Responder<S, LinkApi<Bytes, Peer>>,
            ) -> impl Future<Output = Result<Result<(), Infallible>, Transmit<Bytes, Peer>>> $($send)* {
                ready(Err(request))
            }
        }
    };
}

dispatch!(
    LocalDispatch,
    SpawnLocal::spawn_local,
    receive_local,
    undelivered_local,
    [],
    []
);
dispatch!(
    Dispatch,
    Spawn::spawn,
    receive,
    undelivered,
    [+ Send],
    [
        D: Send + Sync,
        C: SendChannels,
        C::Sender<Peer>: Send + Sync,
        C::Receiver<Peer>: Send + Sync,
        S: Sync,
        <S::Binding as Binding>::Sleep: Send,
        Envelope<IngressApi<Bytes, Peer>, S>: Send,
        Mailbox<IngressApi<Bytes, Peer>, S>: Send,
        Responder<S, LinkApi<Bytes, Peer>>: Send,
    ]
);
