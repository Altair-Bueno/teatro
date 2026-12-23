use core::fmt;
use core::future::Future;

use async_nats::Client as Nats;
use async_nats::Message;
use async_nats::Subscriber;
use bytes::Bytes;
use futures_util::Stream;
use futures_util::StreamExt as _;
use futures_util::future;
use futures_util::future::Either;
use futures_util::stream;
use teatro::runtime::Decode;
use teatro::system::Frame;
use teatro::system::IngressApi;
use teatro_silo::Binding;
use teatro_silo::Client;
use teatro_silo::Cluster;
use teatro_silo::Declined;
use teatro_silo::Domain;
use teatro_silo::Envelope;
use teatro_silo::Mailbox;
use teatro_silo::ReplyReceiver;
use teatro_silo::ReplySender;
use teatro_silo::Seed;
use teatro_silo::SendChannels;
use teatro_silo::Silo;
use teatro_silo::fatal;

use crate::config::LinkConfig;
use crate::wire::Parcel;
use crate::wire::Peer;
use crate::wire::Receipt;
use crate::wire::named;

/// Why a silo could not listen for its peers.
#[derive(Debug)]
#[non_exhaustive]
pub enum ListenError {
    /// The client could not subscribe to the silo's subject.
    Subscribe(async_nats::SubscribeError),
    /// The subscription could not be handed to the server.
    Flush(async_nats::client::FlushError),
    /// The silo's [name](crate::LinkConfig::name) is not one subject token.
    Name,
}

impl fmt::Display for ListenError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Subscribe(_) => "subscribing failed",
            Self::Flush(_) => "flushing the subscription failed",
            Self::Name => "the silo's name is not one subject token",
        })
    }
}

impl core::error::Error for ListenError {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::Subscribe(error) => Some(error),
            Self::Flush(error) => Some(error),
            Self::Name => None,
        }
    }
}

/// The end of a silo's links where frames from its peers arrive,
/// subscribed but not yet serving: its address is known, so that the silo's
/// links and directory entries can name it before the silo starts. Frames
/// that arrive earlier wait until it serves.
///
/// Serving, it reads every frame as it arrives, so that those waiting for
/// room in a full grain hold up no others, and holds each until the silo
/// [took it](teatro_silo::Client::receive). The listener sets no limit on
/// them: calls waiting for the ingress are bounded by
/// [`ClusterConfig::ingress_mailbox`](teatro_silo::ClusterConfig::ingress_mailbox),
/// those waiting for room in a full grain by their senders'
/// [`ClusterConfig::offers`](teatro_silo::ClusterConfig::offers), and one-way
/// messages by their
/// [`ClusterConfig::in_flight`](teatro_silo::ClusterConfig::in_flight).
/// `ingress_mailbox` is unbounded by default, and the others count for each
/// sending silo. No limit counts the outcomes of `call_into`
/// waiting for room, which take no `in_flight` place, nor the calls the
/// ingress took whose grain is still activating. Each such wait ends at the
/// frame's deadline or the response timeout.
pub struct NatsListener<D> {
    nats: Nats,
    frames: Subscriber,
    me: Peer,
    codec: D,
}

impl<D> fmt::Debug for NatsListener<D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NatsListener")
            .field("me", &self.me)
            .finish_non_exhaustive()
    }
}

impl<D: Decode<Parcel>> NatsListener<D> {
    /// Listen on `nats` as the silo named in `settings`, in the incarnation
    /// `seed` fixes, reading frames with `codec`. The name and incarnation
    /// are the silo's whole address, so every silo and every start of one
    /// needs a seed of its own.
    ///
    /// # Errors
    ///
    /// When the name is not one subject token, or the NATS client cannot
    /// subscribe.
    pub async fn bind(
        nats: Nats,
        codec: D,
        settings: &LinkConfig,
        seed: Seed,
    ) -> Result<Self, ListenError> {
        if !named(&settings.name) {
            return Err(ListenError::Name);
        }
        let me = Peer {
            name: settings.name.clone(),
            incarnation: seed.mix(Domain::Incarnation, &[]),
        };
        let frames = nats
            .subscribe(me.inbox(&settings.prefix))
            .await
            .map_err(ListenError::Subscribe)?;
        nats.flush().await.map_err(ListenError::Flush)?;
        Ok(Self {
            nats,
            frames,
            me,
            codec,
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
    ///
    /// A panic while it runs, such as of the codec, ends the process, as one
    /// in a grain does.
    pub async fn serve<S>(self, silo: &'static S, shutdown: impl Future<Output = ()> + Send)
    where
        D: Send + Sync,
        S: Silo<Cluster: Cluster<Buffer = Bytes, Peer = Peer>> + Sync,
        <S::Binding as Binding>::Channels: SendChannels,
        <S::Binding as Binding>::Sleep: Send,
        Envelope<IngressApi<Bytes, Peer>, S>: Send,
        Mailbox<IngressApi<Bytes, Peer>, S>: Send,
        ReplySender<S>: Send,
        ReplyReceiver<S>: Send,
    {
        self.run(shutdown, |from, frame| {
            Client::new(silo).receive(from, frame)
        })
        .await;
    }

    /// [`serve`](Self::serve), for a silo keeping its grains on the current
    /// thread.
    ///
    /// A panic while it runs ends the process here too.
    pub async fn serve_local<S>(self, silo: &'static S, shutdown: impl Future<Output = ()>)
    where
        S: Silo<Cluster: Cluster<Buffer = Bytes, Peer = Peer>>,
    {
        self.run(shutdown, |from, frame| {
            Client::new(silo).receive_local(from, frame)
        })
        .await;
    }

    /// Hand every frame to `receive`, as [`serve`](Self::serve) says.
    async fn run<F>(
        self,
        shutdown: impl Future<Output = ()>,
        receive: impl Fn(Peer, Frame<Bytes, Peer>) -> F,
    ) where
        F: Future<Output = Result<(), Declined>>,
    {
        let Self {
            nats,
            frames,
            codec,
            ..
        } = self;
        let taking = arriving(frames, shutdown)
            .for_each_concurrent(None, |message| take(&nats, &codec, &receive, message));
        fatal("the NATS listener", taking).await;
    }
}

/// The frames of `frames`, unsubscribing once `shutdown` resolves: those
/// that arrived before still follow, and then the stream ends. It ends too
/// once the NATS client closed.
fn arriving(frames: Subscriber, shutdown: impl Future<Output = ()>) -> impl Stream<Item = Message> {
    let listening = Some(Box::pin(shutdown));
    stream::unfold((frames, listening), |(mut frames, mut listening)| async {
        if let Some(shutdown) = listening.as_mut() {
            if let Either::Right((message, _)) = future::select(shutdown, frames.next()).await {
                return message.map(|message| (message, (frames, listening)));
            }
            listening = None;
            let _client_closed = frames.drain().await;
        }
        let message = frames.next().await?;
        Some((message, (frames, listening)))
    })
}

/// Hand the frame of `message` to `receive`, from the sender its subject
/// names, and answer how that went.
async fn take<F>(
    nats: &Nats,
    codec: &impl Decode<Parcel>,
    receive: &impl Fn(Peer, Frame<Bytes, Peer>) -> F,
    message: Message,
) where
    F: Future<Output = Result<(), Declined>>,
{
    let sender = Peer::sender(&message.subject);
    let receipt = match codec.decode(&message.payload) {
        Err(_unreadable) => Receipt::Unreadable,
        Ok(Parcel { from, .. }) if sender.as_ref() != Some(&from) => Receipt::Refused,
        Ok(Parcel { from, frame }) => match receive(from, frame).await {
            Ok(()) => Receipt::Accepted,
            Err(Declined::Busy) => Receipt::Busy,
            Err(Declined::Full) => Receipt::Full,
            Err(Declined::Fenced(lapse_in)) => Receipt::Fenced(lapse_in),
            Err(Declined::Unknown) => Receipt::Unknown,
        },
    };
    if let Some(sender) = message.reply {
        let _client_closed = nats.publish(sender, receipt.into()).await;
    }
}
