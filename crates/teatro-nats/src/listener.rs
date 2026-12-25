use core::fmt;
use core::future::Future;
use core::time::Duration;

use async_nats::Client as Nats;
use async_nats::HeaderMap;
use async_nats::Message;
use async_nats::Subject;
use async_nats::Subscriber;
use async_nats::connection::State;
use bytes::Bytes;
use futures_util::FutureExt as _;
use futures_util::Stream;
use futures_util::StreamExt as _;
use futures_util::future;
use futures_util::future::Either;
use futures_util::stream;
use teatro::system::Frame;
use teatro_silo::Answering;
use teatro_silo::Client;
use teatro_silo::Cluster;
use teatro_silo::Declined;
use teatro_silo::Domain;
use teatro_silo::Replying;
use teatro_silo::Seed;
use teatro_silo::SharedSilo;
use teatro_silo::Silo;
use teatro_silo::SiloHandle;
use teatro_silo::fatal;

use crate::config::LinkConfig;
use crate::headers;
use crate::headers::Unreadable;
use crate::wire::Peer;
use crate::wire::Receipt;
use crate::wire::carried;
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
    max_message: usize,
    answer_within: Option<Duration>,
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
        Ok(Self {
            nats,
            frames,
            me,
            max_message: settings.max_message,
            answer_within: settings.answer_within,
        })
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
    /// It lets go of `silo` as the returned future ends or is dropped.
    ///
    /// # Panics
    ///
    /// A panic while it runs ends the process, as one in a grain does.
    pub async fn serve<S>(self, silo: SiloHandle<S>, shutdown: impl Future<Output = ()> + Send)
    where
        S: SharedSilo + Silo<Cluster: Cluster<Buffer = Bytes, Peer = Peer>>,
    {
        let client = Client::new(&silo);
        drop(silo);
        self.run(shutdown, |from, frame, answering| {
            if answering {
                let taken = client.receive_answering(from, frame);
                Either::Left(taken.map(|taken| taken.map(Some)))
            } else {
                let taken = client.receive(from, frame);
                Either::Right(taken.map(|taken| taken.map(|()| None)))
            }
        })
        .await;
    }

    /// [`serve`](Self::serve), for a silo keeping its grains on the current
    /// thread.
    ///
    /// # Panics
    ///
    /// A panic while it runs ends the process here too.
    pub async fn serve_local<S>(self, silo: SiloHandle<S>, shutdown: impl Future<Output = ()>)
    where
        S: Silo<Cluster: Cluster<Buffer = Bytes, Peer = Peer>>,
    {
        let client = Client::new(&silo);
        drop(silo);
        self.run(shutdown, |from, frame, answering| {
            if answering {
                let taken = client.receive_answering_local(from, frame);
                Either::Left(taken.map(|taken| taken.map(Some)))
            } else {
                let taken = client.receive_local(from, frame);
                Either::Right(taken.map(|taken| taken.map(|()| None)))
            }
        })
        .await;
    }

    /// Hand every frame to `receive`, as [`serve`](Self::serve) says, telling
    /// it whether to answer with the reply.
    async fn run<S, F>(
        self,
        shutdown: impl Future<Output = ()>,
        receive: impl Fn(Peer, Frame<Bytes, Peer>, bool) -> F,
    ) where
        S: Silo<Cluster: Cluster<Buffer = Bytes, Peer = Peer>>,
        F: Future<Output = Result<Option<Answering<S>>, Declined>>,
    {
        let Self {
            nats,
            frames,
            max_message,
            answer_within,
            ..
        } = self;
        let answers = Answers {
            nats,
            max_message,
            within: answer_within,
        };
        let taking = arriving(frames, shutdown)
            .for_each_concurrent(None, |message| answers.take(&receive, message));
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

/// Hand every frame of `frames` to `receive` and answer it with a receipt,
/// naming `token` as the silo that answers if given, until `shutdown` resolves
/// or the NATS client closes. The frames that arrived before are still handed
/// over. No receipt waits for a reply, whether or not a frame asks for one.
pub(crate) async fn hand_over<F>(
    nats: &Nats,
    frames: Subscriber,
    shutdown: impl Future<Output = ()>,
    token: Option<&str>,
    receive: impl Fn(Peer, Frame<Bytes, Peer>) -> F,
) where
    F: Future<Output = Result<(), Declined>>,
{
    arriving(frames, shutdown)
        .for_each_concurrent(None, async |mut message| {
            let sender = message.reply.take();
            let receipt = match received(message, &receive).await {
                Ok(()) => Receipt::Accepted,
                Err(receipt) => receipt,
            };
            if let Some(sender) = sender {
                tell(nats, sender, receipt, token).await;
            }
        })
        .await;
}

/// Hand the frame of `message` to `receive`, from the sender its subject names:
/// what that gives, or the receipt that says why the frame was not taken.
async fn received<T, F>(
    message: Message,
    receive: impl FnOnce(Peer, Frame<Bytes, Peer>) -> F,
) -> Result<T, Receipt>
where
    F: Future<Output = Result<T, Declined>>,
{
    let from = Peer::sender(&message.subject).ok_or(Receipt::Refused)?;
    let frame = message
        .headers
        .ok_or(Unreadable)
        .and_then(|headers| headers::read(&headers, message.payload))
        .map_err(|Unreadable| Receipt::Unreadable)?;
    receive(from, frame)
        .await
        .map_err(|declined| match declined {
            Declined::Busy => Receipt::Busy,
            Declined::Full => Receipt::Full,
            Declined::Fenced(lapse_in) => Receipt::Fenced(lapse_in),
            Declined::Unknown => Receipt::Unknown,
        })
}

/// Answer `sender` with `receipt` alone, as the silo `token` names if given.
async fn tell(nats: &Nats, sender: Subject, receipt: Receipt, token: Option<&str>) {
    let mut headers = HeaderMap::from(receipt);
    if let Some(token) = token {
        headers::sign(&mut headers, token);
    }
    let answer = nats.publish_with_headers(sender, headers, Bytes::new());
    let _client_closed = answer.await;
}

/// What a listener answers frames with.
struct Answers {
    nats: Nats,
    /// The largest answer that may carry a reply.
    max_message: usize,
    /// How long the receipt of a call may wait for the reply, if it does.
    within: Option<Duration>,
}

impl Answers {
    /// Hand the frame of `message` to `receive`, from the sender its subject
    /// names, and answer how that went, with the reply if the frame asks for
    /// it and it comes in time.
    async fn take<S, F>(
        &self,
        receive: &impl Fn(Peer, Frame<Bytes, Peer>, bool) -> F,
        mut message: Message,
    ) where
        S: Silo<Cluster: Cluster<Buffer = Bytes, Peer = Peer>>,
        F: Future<Output = Result<Option<Answering<S>>, Declined>>,
    {
        let asks = message.headers.as_ref().is_some_and(headers::asks_reply);
        let asked = self
            .within
            .filter(|_| asks)
            .and_then(|within| Some((within, message.reply.clone()?)));
        let sender = message.reply.take();
        let receive = |from, frame| receive(from, frame, asked.is_some());
        let receipt = match received(message, receive).await {
            Ok(taken) => {
                if let Some((taken, (within, sender))) = taken.zip(asked)
                    && let Some(replying) = taken.reply(within).await
                {
                    return self.reply(sender, replying).await;
                }
                Receipt::Accepted
            }
            Err(receipt) => receipt,
        };
        if let Some(sender) = sender {
            self.receipt(sender, receipt).await;
        }
    }

    /// Answer `sender` with `receipt` alone.
    async fn receipt(&self, sender: Subject, receipt: Receipt) {
        tell(&self.nats, sender, receipt, None).await;
    }

    /// Answer `sender` with the reply `replying` holds. While the client is
    /// not connected, or when the reply is too large, drop it, which has the
    /// silo send it as a frame of its own, and answer that the call was
    /// taken. When the client does not take the answer, do the same.
    async fn reply<S>(&self, sender: Subject, replying: Replying<S>)
    where
        S: Silo<Cluster: Cluster<Buffer = Bytes, Peer = Peer>>,
    {
        let answer = (self.nats.connection_state() == State::Connected)
            .then(|| carried(replying.frame(), self.max_message))
            .flatten();
        let Some((headers, body)) = answer else {
            drop(replying);
            return self.receipt(sender, Receipt::Accepted).await;
        };
        let published = self
            .nats
            .publish_with_headers(sender.clone(), headers, body);
        if published.await.is_ok() {
            replying.sent();
        } else {
            // As when the server takes less in a message than the link does.
            drop(replying);
            self.receipt(sender, Receipt::Accepted).await;
        }
    }
}
