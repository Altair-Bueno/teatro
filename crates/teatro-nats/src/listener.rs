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
use teatro::system::Frame;
use teatro_silo::Client;
use teatro_silo::Cluster;
use teatro_silo::Declined;
use teatro_silo::Domain;
use teatro_silo::Seed;
use teatro_silo::SharedSilo;
use teatro_silo::Silo;
use teatro_silo::fatal;

use crate::config::LinkConfig;
use crate::headers;
use crate::headers::Unreadable;
use crate::wire::Peer;
use crate::wire::Receipt;
use crate::wire::named;

/// Why a silo could not listen for its peers.
///
/// See [listening and sending](crate::link#listening-and-sending).
#[derive(Debug)]
#[non_exhaustive]
pub enum ListenError {
    /// The client could not subscribe to the silo's subject.
    Subscribe(async_nats::SubscribeError),
    /// The subscription could not be handed to the server.
    Flush(async_nats::client::FlushError),
    /// The silo's [name](crate::link::LinkConfig::name) is not one subject token.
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

/// The end of a silo's links where frames from its peers arrive, subscribed
/// but not yet serving. Its address is known, so that the silo's links and
/// directory entries can name it before the silo starts.
///
/// See [holding frames back](crate::link#holding-frames-back) for what bounds
/// the frames it holds.
pub struct NatsListener {
    nats: Nats,
    frames: Subscriber,
    me: Peer,
}

impl fmt::Debug for NatsListener {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NatsListener")
            .field("me", &self.me)
            .finish_non_exhaustive()
    }
}

impl NatsListener {
    /// Listen on `nats` as the silo named in `settings`, in the incarnation
    /// `seed` fixes. The name and incarnation are the silo's whole address,
    /// so every silo and every start of one needs a seed of its own.
    ///
    /// # Errors
    ///
    /// When the name is not one subject token, or the NATS client cannot
    /// subscribe.
    pub async fn bind(nats: Nats, settings: &LinkConfig, seed: Seed) -> Result<Self, ListenError> {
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
        Ok(Self { nats, frames, me })
    }

    /// The address of this silo, as its peers reach it.
    #[must_use]
    pub const fn me(&self) -> &Peer {
        &self.me
    }

    /// Hand frames from peers to `silo` until `shutdown` resolves or the
    /// NATS client closes. Once it resolves, peers find nobody listening,
    /// and the frames that already arrived are still handed over.
    ///
    /// See [listening and sending](crate::link#listening-and-sending).
    ///
    /// # Panics
    ///
    /// A panic while it runs ends the process, as one in a grain does.
    pub async fn serve<S>(self, silo: &'static S, shutdown: impl Future<Output = ()> + Send)
    where
        S: SharedSilo + Silo<Cluster: Cluster<Buffer = Bytes, Peer = Peer>>,
    {
        self.run(shutdown, |from, frame| {
            Client::new(silo).receive(from, frame)
        })
        .await;
    }

    /// [`serve`](Self::serve), for a silo keeping its grains on the current
    /// thread.
    ///
    /// # Panics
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
        let Self { nats, frames, .. } = self;
        let taking = arriving(frames, shutdown)
            .for_each_concurrent(None, |message| take(&nats, &receive, message));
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
async fn take<F>(nats: &Nats, receive: &impl Fn(Peer, Frame<Bytes, Peer>) -> F, message: Message)
where
    F: Future<Output = Result<(), Declined>>,
{
    let read = |headers: Option<_>| headers::read(&headers.ok_or(Unreadable)?, message.payload);
    let receipt = match Peer::sender(&message.subject) {
        None => Receipt::Refused,
        Some(from) => match read(message.headers) {
            Err(Unreadable) => Receipt::Unreadable,
            Ok(frame) => match receive(from, frame).await {
                Ok(()) => Receipt::Accepted,
                Err(Declined::Busy) => Receipt::Busy,
                Err(Declined::Full) => Receipt::Full,
                Err(Declined::Fenced(lapse_in)) => Receipt::Fenced(lapse_in),
                Err(Declined::Unknown) => Receipt::Unknown,
            },
        },
    };
    if let Some(sender) = message.reply {
        let answer = nats.publish_with_headers(sender, receipt.into(), Bytes::new());
        let _client_closed = answer.await;
    }
}
