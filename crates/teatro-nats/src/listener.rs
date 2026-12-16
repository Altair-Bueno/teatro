use core::fmt;
use core::future::Future;
use core::num::NonZeroUsize;
use core::pin::pin;

use async_nats::Client as Nats;
use async_nats::Message;
use async_nats::Subscriber;
use bytes::Bytes;
use futures_util::StreamExt as _;
use futures_util::stream::FuturesUnordered;
use teatro::runtime::Decode;
use teatro::system::IngressApi;
use teatro_silo::Binding;
use teatro_silo::Client;
use teatro_silo::Cluster;
use teatro_silo::Envelope;
use teatro_silo::Mailbox;
use teatro_silo::SendChannels;
use teatro_silo::Silo;

use crate::config::LinkSettings;
use crate::wire::Parcel;
use crate::wire::Peer;
use crate::wire::Receipt;

/// Why a silo could not listen for its peers.
#[derive(Debug)]
#[non_exhaustive]
pub enum ListenError {
    /// The client could not subscribe to the silo's subject.
    Subscribe(async_nats::SubscribeError),
    /// The subscription could not be handed to the server.
    Flush(async_nats::client::FlushError),
}

impl fmt::Display for ListenError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Subscribe(_) => "subscribing failed",
            Self::Flush(_) => "flushing the subscription failed",
        })
    }
}

impl core::error::Error for ListenError {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::Subscribe(error) => Some(error),
            Self::Flush(error) => Some(error),
        }
    }
}

/// The end of a silo's links where frames from its peers arrive,
/// subscribed but not yet serving: its address is known, so that the silo's
/// links and directory entries can name it before the silo starts. Frames
/// that arrive earlier wait until it serves.
pub struct NatsListener<D> {
    nats: Nats,
    frames: Subscriber,
    me: Peer,
    codec: D,
    serving: Option<NonZeroUsize>,
}

impl<D> fmt::Debug for NatsListener<D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NatsListener")
            .field("me", &self.me)
            .field("serving", &self.serving)
            .finish_non_exhaustive()
    }
}

impl<D: Decode<Parcel>> NatsListener<D> {
    /// Listen on `nats` as a new incarnation drawn from `entropy`, reading
    /// frames with `codec`.
    ///
    /// # Errors
    ///
    /// When the NATS client cannot subscribe.
    pub async fn bind(
        nats: Nats,
        codec: D,
        settings: &impl LinkSettings,
        entropy: fn() -> u64,
    ) -> Result<Self, ListenError> {
        let me = Peer {
            incarnation: entropy(),
        };
        let serving = settings.serving();
        let frames = nats
            .subscribe(me.subject(settings.prefix()))
            .await
            .map_err(ListenError::Subscribe)?;
        nats.flush().await.map_err(ListenError::Flush)?;
        Ok(Self {
            nats,
            frames,
            me,
            codec,
            serving,
        })
    }

    /// The address of this silo, as its peers reach it.
    #[must_use]
    pub const fn me(&self) -> &Peer {
        &self.me
    }

    /// Hand frames from peers to `silo` until `shutdown` resolves or the
    /// NATS client closes. Once it resolves, peers find nobody listening,
    /// and the frames that already arrived are still handed over. Resolve it
    /// after [draining](teatro_silo::Running::drain) the silo, whose last
    /// turns may still await replies.
    pub async fn serve<S>(self, silo: &'static S, shutdown: impl Future<Output = ()> + Send)
    where
        D: Send + Sync,
        S: Silo<Cluster: Cluster<Buffer = Bytes, Peer = Peer>> + Sync,
        <S::Binding as Binding>::Channels: SendChannels,
        <S::Binding as Binding>::Sleep: Send,
        Envelope<IngressApi<Bytes, Peer>, S>: Send,
        Mailbox<IngressApi<Bytes, Peer>, S>: Send,
    {
        let Self {
            nats,
            mut frames,
            codec,
            serving,
            ..
        } = self;
        let mut shutdown = pin!(shutdown);
        let mut open = true;
        let mut taking = FuturesUnordered::new();
        loop {
            let room = serving.is_none_or(|max| taking.len() < max.get());
            tokio::select! {
                () = &mut shutdown, if open => {
                    open = false;
                    let _client_closed = frames.drain().await;
                }
                Some(()) = taking.next() => {}
                message = frames.next(), if room => match message {
                    Some(message) => taking.push(take(silo, &nats, &codec, message)),
                    None => break,
                },
            }
        }
        taking.collect::<()>().await;
    }
}

/// Hand the frame of `message` to the ingress of `silo`, and answer how that
/// went.
async fn take<S>(silo: &'static S, nats: &Nats, codec: &impl Decode<Parcel>, message: Message)
where
    S: Silo<Cluster: Cluster<Buffer = Bytes, Peer = Peer>> + Sync,
    <S::Binding as Binding>::Channels: SendChannels,
    <S::Binding as Binding>::Sleep: Send,
    Envelope<IngressApi<Bytes, Peer>, S>: Send,
    Mailbox<IngressApi<Bytes, Peer>, S>: Send,
{
    let received = codec
        .decode(&message.payload)
        .ok()
        .map(|Parcel { from, frame }| Client::new(silo).receive(from, frame));
    let receipt = match received {
        None => Receipt::Unreadable,
        Some(received) => match received.await {
            Ok(()) => Receipt::Accepted,
            Err(_frame) => Receipt::Busy,
        },
    };
    if let Some(sender) = message.reply {
        let _client_closed = nats.publish(sender, receipt.into()).await;
    }
}
