//! Handing out the items of a topic: a loop for each type of subscriber, which
//! pulls items of its consumer while the silo has room for them, and a future
//! for each item, which tells the servers how it goes.

use alloc::boxed::Box;
use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;
use core::fmt;
use core::future::Future;
use core::future::poll_fn;
use core::future::ready;
use core::marker::PhantomData;
use core::pin::pin;
use core::task::Context;
use core::task::Poll;
use core::task::ready;
use core::time::Duration;

use async_nats::Client;
use async_nats::StatusCode;
use async_nats::Subject;
use async_nats::Subscriber;
use async_nats::connection::State;
use async_nats::jetstream::AckKind;
use async_nats::jetstream::Context as JetStream;
use async_nats::jetstream::Message;
use async_nats::jetstream::consumer::Consumer;
use async_nats::jetstream::consumer::pull;
use async_nats::jetstream::consumer::pull::BatchConfig;
use bytes::Bytes;
use futures_util::FutureExt as _;
use futures_util::StreamExt as _;
use futures_util::future;
use futures_util::future::BoxFuture;
use futures_util::future::Either;
use futures_util::stream::FuturesUnordered;
use teatro::runtime::Decode;
use teatro::system::Topic;
use teatro_silo::Flavor;
use teatro_silo::HandedOut;
use teatro_silo::Local;
use teatro_silo::Shared;
use teatro_silo::SharedSilo;
use teatro_silo::Silo;
use teatro_silo::fatal;

use super::item;
use super::item::Event;
use super::item::Item;
use super::types::HandOutTo;
use super::types::HandsOutTypes;
use super::types::SubscriberType;
use super::wire;
use crate::config::NatsTopicConfig;
use crate::timer::Timer;
use crate::trace;

/// Hands the items of topic `T` that the servers keep to its subscribers, of
/// the types `L`: run [`serve`](Self::serve) while the silo does, or
/// [`serve_local`](Self::serve_local) when its grains stay on one thread.
#[must_use = "the silo hands out no items of the topic until it is served"]
pub struct HandOut<T, C, L> {
    serving: Serving<C>,
    /// One for each type, in the order of `L`.
    consumers: Vec<Consumer<pull::Config>>,
    types: PhantomData<fn() -> (T, L)>,
}

impl<T, C, L> fmt::Debug for HandOut<T, C, L> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HandOut")
            .field("consumers", &self.consumers.len())
            .finish_non_exhaustive()
    }
}

/// What the loops and items of a topic share.
struct Serving<C> {
    jetstream: JetStream,
    client: Client,
    codec: C,
    timer: Timer,
    /// How many items of a type are handed out at once.
    places: usize,
    ack_wait: Duration,
    pull_timeout: Duration,
    pull_retry: Duration,
    retry_after: Duration,
    /// How long the servers have to answer.
    resend_every: Duration,
}

impl<T: Topic, C, L> HandOut<T, C, L> {
    pub(super) fn new(
        jetstream: JetStream,
        codec: C,
        timer: Timer,
        consumers: Vec<Consumer<pull::Config>>,
        config: &NatsTopicConfig,
    ) -> Self {
        // The servers keep to what a consumer may hold, and take no more
        // than a signed number of items.
        let places = config
            .at_once
            .limit()
            .or_else(|| config.max_ack_pending.limit())
            .unwrap_or(isize::MAX.unsigned_abs());
        Self {
            serving: Serving {
                client: jetstream.client(),
                jetstream,
                codec,
                timer,
                places,
                ack_wait: config.ack_wait,
                pull_timeout: config.pull_timeout,
                pull_retry: config.pull_retry,
                retry_after: config.retry_after,
                resend_every: config.resend_every,
            },
            consumers,
            types: PhantomData,
        }
    }

    /// Hand the items of the topic to their subscribers through `silo` until
    /// `shutdown` resolves.
    ///
    /// Each type of subscriber is served on its own, and each item too, so a
    /// slow item holds up others only by the place it takes, as
    /// [`at_once`](NatsTopicConfig::at_once) and
    /// [`max_ack_pending`](NatsTopicConfig::max_ack_pending) say. While NATS is
    /// out of reach this waits for it, and does not end.
    ///
    /// Resolve `shutdown` before [draining](teatro_silo::Running::drain) the
    /// silo, and drain it once this returned: subscribers are reached through
    /// the silo. No new items are asked for then, those that arrived and were
    /// not begun go back to the servers, for other silos to have at once, and
    /// this returns when the subscribers of all items that were begun answered
    /// or were given up, which without a limit on
    /// [attempts](teatro_silo::SiloConfig::delivery_attempts) may take for
    /// ever. An item that does not get back, because NATS is out of reach or
    /// it was still on its way here, comes to another silo after
    /// [`ack_wait`](NatsTopicConfig::ack_wait).
    ///
    /// Dropping it instead hands the items it was working on out again, on a
    /// silo that still serves.
    ///
    /// A panic while it runs ends the process, as one in a grain does.
    pub async fn serve<S>(self, silo: &'static S, shutdown: impl Future<Output = ()> + Send)
    where
        S: SharedSilo,
        C: Decode<T::Key> + Decode<T::Item>,
        L: HandsOutTypes<T, S, Shared>,
    {
        self.run::<S, Shared>(silo, shutdown).await;
    }

    /// [`serve`](Self::serve), for a silo keeping its grains on the current
    /// thread.
    ///
    /// A panic while it runs ends the process here too.
    pub async fn serve_local<S>(self, silo: &'static S, shutdown: impl Future<Output = ()>)
    where
        S: Silo,
        C: Decode<T::Key> + Decode<T::Item>,
        L: HandsOutTypes<T, S, Local>,
    {
        self.run::<S, Local>(silo, shutdown).await;
    }

    async fn run<S, F>(self, silo: &'static S, shutdown: impl Future<Output = ()>)
    where
        S: Silo,
        F: Flavor,
        C: Decode<T::Key> + Decode<T::Item>,
        L: HandsOutTypes<T, S, F>,
    {
        let Self {
            serving, consumers, ..
        } = self;
        let shutdown = shutdown.shared();
        let mut types: Vec<_> = consumers
            .into_iter()
            .zip(L::all())
            .zip(L::hand_outs())
            .map(|((consumer, subscribers), hand_out)| {
                Box::pin(serve_type::<T, S, F, C, _>(
                    &serving,
                    silo,
                    hand_out,
                    subscribers,
                    consumer,
                    shutdown.clone(),
                ))
            })
            .collect();
        // Another type goes first each time, as one that always has work could
        // use up what the runtime lets a task do at once.
        let all = poll_fn(|cx| {
            types.retain_mut(|serving| serving.poll_unpin(cx).is_pending());
            if types.is_empty() {
                return Poll::Ready(());
            }
            types.rotate_left(1);
            Poll::Pending
        });
        let served = async {
            future::join(all, shutdown.clone()).await;
            // What went back to the servers may still wait in the client.
            let flushing = pin!(serving.client.flush());
            let _out_of_reach =
                future::select(flushing, pin!(serving.timer.sleep(serving.resend_every))).await;
        };
        fatal("the hand-out of a NATS topic", served).await;
    }
}

/// Hand the items of `consumer` out with `hand_out` until `shutdown`
/// resolves, and end once all that were begun are over.
async fn serve_type<T, S, F, C, D>(
    serving: &Serving<C>,
    silo: &'static S,
    hand_out: HandOutTo<T, S, F>,
    subscribers: SubscriberType,
    consumer: Consumer<pull::Config>,
    mut shutdown: future::Shared<D>,
) where
    T: Topic,
    S: Silo,
    F: Flavor,
    C: Decode<T::Key> + Decode<T::Item>,
    D: Future<Output = ()>,
{
    let subscribers = subscribers.description.as_str();
    let begin = |message: Message| {
        work::<T, S, F, C>(
            serving,
            silo,
            hand_out,
            subscribers,
            message,
            serving.timer.now(),
        )
    };
    // Collected from nothing to tell the compiler what it holds.
    let mut working: FuturesUnordered<_> = None.into_iter().map(&begin).collect();
    let mut pull = Pull::Idle;
    loop {
        let next = poll_fn(|cx| {
            if shutdown.poll_unpin(cx).is_ready() {
                return Poll::Ready(None);
            }
            while let Poll::Ready(Some(())) = working.poll_next_unpin(cx) {}
            let free = serving.places.saturating_sub(working.len());
            pull.poll(cx, serving, subscribers, &consumer, free)
                .map(Some)
        });
        let Some(message) = next.await else { break };
        working.push(begin(message));
    }
    let returning = pull.close(serving, subscribers);
    future::join(returning, working.for_each(|()| ready(()))).await;
}

/// The request for items a loop has open at the servers. It asks for no more
/// than there is room for, so that no item waits here while its ack wait
/// runs.
///
/// It is made of the parts of [`Batch`](pull::Batch), which cannot be told to
/// ask for no more and still hand over what arrived.
enum Pull {
    Idle,
    Opening(BoxFuture<'static, Result<Request, async_nats::Error>>),
    Open(Request),
    /// The last one failed, or the client is not connected.
    Pausing(BoxFuture<'static, ()>),
}

/// A request for items that the servers may still answer.
struct Request {
    arriving: Subscriber,
    /// How many more items may come.
    left: usize,
    /// Resolves when the servers should long have ended the request, so they
    /// or the connection lost it.
    lost: BoxFuture<'static, ()>,
}

/// What the servers answer a request for items with.
enum Answer {
    Item(async_nats::Message),
    /// The request is over.
    Over,
    Failed(String),
}

impl Request {
    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Answer> {
        if self.left == 0 {
            return Poll::Ready(Answer::Over);
        }
        let Poll::Ready(arrived) = self.arriving.poll_next_unpin(cx) else {
            return self.lost.poll_unpin(cx).map(|()| Answer::Over);
        };
        let answer = arrived.map_or(Answer::Over, answer);
        if matches!(answer, Answer::Item(_)) {
            self.left -= 1;
        }
        Poll::Ready(answer)
    }
}

/// What `message`, sent to a request for items, says.
fn answer(message: async_nats::Message) -> Answer {
    match message.status {
        None | Some(StatusCode::OK) => Answer::Item(message),
        // No item came for as long as the request was open.
        Some(StatusCode::TIMEOUT) => Answer::Over,
        Some(status) => {
            let description = message.description.as_deref().unwrap_or_default();
            Answer::Failed(format!("{status} {description}"))
        }
    }
}

impl Pull {
    /// The next item of `consumer`, while there are places `free`. Those of
    /// one request are never more than were free when it was sent, and only
    /// they take places until it ended.
    fn poll<C>(
        &mut self,
        cx: &mut Context<'_>,
        serving: &Serving<C>,
        subscribers: &str,
        consumer: &Consumer<pull::Config>,
        free: usize,
    ) -> Poll<Message> {
        loop {
            *self = match self {
                // An item that ends wakes the loop, which then calls again.
                Self::Idle if free == 0 => return Poll::Pending,
                // The client keeps what it cannot send, and requests that
                // arrive together could each take as many items.
                Self::Idle if serving.client.connection_state() != State::Connected => {
                    Self::pausing(serving)
                }
                Self::Idle => Self::Opening(Box::pin(asked(
                    serving.client.clone(),
                    consumer.clone(),
                    free,
                    serving.pull_timeout,
                    serving
                        .timer
                        .sleep(serving.pull_timeout.saturating_add(serving.resend_every)),
                ))),
                Self::Opening(opening) => match ready!(opening.poll_unpin(cx)) {
                    Ok(request) => Self::Open(request),
                    Err(error) => {
                        trace::topic(PULLING, subscribers, &error);
                        Self::pausing(serving)
                    }
                },
                Self::Open(request) => match ready!(request.poll(cx)) {
                    Answer::Item(message) => return Poll::Ready(serving.item(message)),
                    Answer::Over => Self::Idle,
                    Answer::Failed(error) => {
                        trace::topic(PULLING, subscribers, error);
                        Self::pausing(serving)
                    }
                },
                Self::Pausing(pause) => {
                    ready!(pause.poll_unpin(cx));
                    Self::Idle
                }
            };
        }
    }

    fn pausing<C>(serving: &Serving<C>) -> Self {
        Self::Pausing(Box::pin(serving.timer.sleep(serving.pull_retry)))
    }

    /// Ask for no more items, and give back those that arrived and nobody
    /// began, for other silos to have at once.
    async fn close<C>(self, serving: &Serving<C>, subscribers: &str) {
        let closing = async {
            let request = match self {
                Self::Idle | Self::Pausing(_) => return,
                Self::Opening(opening) => opening.await,
                Self::Open(request) => Ok(request),
            };
            let Ok(Request { mut arriving, .. }) = request else {
                return;
            };
            // Ends the messages soon after the client sent this, without
            // waiting for the server: an item still on its way is dropped,
            // and comes again after its ack wait.
            if arriving.drain().await.is_err() {
                return;
            }
            while let Some(message) = arriving.next().await {
                if let Answer::Item(message) = answer(message) {
                    let message = serving.item(message);
                    let now = serving.timer.now();
                    serving.give_back(subscribers, &message, now, None).await;
                }
            }
        };
        let _out_of_reach = future::select(
            pin!(closing),
            pin!(serving.timer.sleep(serving.resend_every)),
        )
        .await;
    }
}

/// What the silo was doing when a request for items failed.
const PULLING: &str = "asking for the items of a topic";

/// Ask `consumer` for up to `items`, waiting for as long as `wait`. The
/// request is taken as lost when `lost` resolves.
async fn asked(
    client: Client,
    consumer: Consumer<pull::Config>,
    items: usize,
    wait: Duration,
    lost: impl Future<Output = ()> + Send + 'static,
) -> Result<Request, async_nats::Error> {
    let inbox = Subject::from(client.new_inbox());
    let arriving = client.subscribe(inbox.clone()).await?;
    let batch = BatchConfig {
        batch: items,
        expires: Some(wait),
        ..Default::default()
    };
    consumer.request_batch(batch, inbox).await?;
    Ok(Request {
        arriving,
        left: items,
        lost: Box::pin(lost),
    })
}

/// Hand the item in `message`, received at `received`, to its subscribers
/// with `hand_out`, and tell the servers how it goes until it is over.
async fn work<T, S, F, C>(
    serving: &Serving<C>,
    silo: &'static S,
    hand_out: HandOutTo<T, S, F>,
    subscribers: &str,
    message: Message,
    received: Duration,
) where
    T: Topic,
    S: Silo,
    F: Flavor,
    C: Decode<T::Key> + Decode<T::Item>,
{
    let deliveries = message.info().map_or(0, |info| info.delivered);
    let key = wire::key::<T, C>(&serving.codec, &message.subject);
    let decoded = wire::item::<T, C>(&serving.codec, &message.payload);
    let (Some(key), Some(decoded)) = (key, decoded) else {
        trace::undecodable(T::NAMESPACE, &message.subject, deliveries);
        return serving
            .give_back(subscribers, &message, received, Some(serving.retry_after))
            .await;
    };
    let hand_out = || hand_out(silo, key.clone(), decoded);
    #[cfg(feature = "tracing")]
    let hand_out =
        || trace::item(silo, T::NAMESPACE, &key, message.headers.as_ref()).in_scope(hand_out);
    let mut working = Working {
        serving,
        subscribers,
        message: &message,
        handing: Some(hand_out()),
        progress: None,
        settling: None,
        due: serving.due(),
        heard: received,
    };
    let mut item = Item::new();
    loop {
        let event = poll_fn(|cx| working.poll(cx)).await;
        let due = matches!(event, Event::Due);
        if matches!(event, Event::Ended(HandedOut::Again)) {
            trace::again(T::NAMESPACE, &key, deliveries);
        }
        match item.on(event) {
            item::Send::Nothing => {}
            item::Send::Progress => working.progress = Some(working.tell(&AckKind::Progress)),
            item::Send::Acknowledge => working.settling = Some(working.tell(&AckKind::Ack)),
            item::Send::GiveBack => {
                return serving
                    .give_back(
                        subscribers,
                        &message,
                        working.heard,
                        Some(serving.retry_after),
                    )
                    .await;
            }
            item::Send::Leave => {
                // No confirmation came for as long as one was worth having.
                if due {
                    trace::unsettled(T::NAMESPACE, &key);
                }
                return;
            }
        }
    }
}

/// An item being handed out by the future `B`, and what the servers were told
/// of it.
struct Working<'a, C, B> {
    serving: &'a Serving<C>,
    /// The topic and the type the item is for, as traces name them.
    subscribers: &'a str,
    message: &'a Message,
    /// Until it ended.
    handing: Option<B>,
    progress: Option<Told<'a>>,
    settling: Option<Told<'a>>,
    /// Resolves when the servers need another sign of progress.
    due: BoxFuture<'static, ()>,
    /// When the servers last heard of the item, as [`item::heard_of`] counts
    /// it, or else when it was received.
    heard: Duration,
}

/// Something sent to the servers at `at`, and whether they confirm it.
struct Told<'a> {
    at: Duration,
    confirmed: BoxFuture<'a, bool>,
}

impl<'a, C, B: Future<Output = HandedOut> + Unpin> Working<'a, C, B> {
    /// What happens to the item next. Handing it out goes on while the
    /// servers are told of it, so that a client cut off from them does not hold
    /// it up.
    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Event> {
        if let Some(handing) = &mut self.handing
            && let Poll::Ready(ended) = handing.poll_unpin(cx)
        {
            self.handing = None;
            return Poll::Ready(Event::Ended(ended));
        }
        if let Some((at, confirmed)) = answered(&mut self.progress, cx)
            && confirmed
        {
            let now = self.serving.timer.now();
            self.heard = item::heard_of(self.heard, at, now, self.serving.ack_wait);
        }
        if let Some((_, confirmed)) = answered(&mut self.settling, cx) {
            return Poll::Ready(if confirmed {
                Event::Confirmed
            } else {
                Event::Unconfirmed
            });
        }
        if self.due.poll_unpin(cx).is_ready() {
            self.due = self.serving.due();
            return Poll::Ready(Event::Due);
        }
        Poll::Pending
    }

    /// Send `kind` for the item, asking the servers to confirm it.
    fn tell(&self, kind: &AckKind) -> Told<'a> {
        let Serving {
            client,
            timer,
            resend_every,
            ..
        } = self.serving;
        let sending = confirmed(
            self.subscribers,
            client.clone(),
            self.message.reply.clone(),
            (*kind).into(),
            timer.clone(),
            *resend_every,
        );
        Told {
            at: timer.now(),
            confirmed: Box::pin(sending),
        }
    }
}

/// When what `told` holds was sent and whether it was confirmed, once that is
/// known, which empties `told`.
fn answered(told: &mut Option<Told<'_>>, cx: &mut Context<'_>) -> Option<(Duration, bool)> {
    let Told { at, confirmed } = told.as_mut()?;
    let Poll::Ready(confirmed) = confirmed.poll_unpin(cx) else {
        return None;
    };
    let answer = (*at, confirmed);
    *told = None;
    Some(answer)
}

/// Send `payload` to `reply`, the subject that settles an item, and tell
/// whether the servers confirmed it within `limit`. One that failed sooner
/// takes as long, so that repeating it keeps a pace.
async fn confirmed(
    subscribers: &str,
    client: Client,
    reply: Option<Subject>,
    payload: Bytes,
    timer: Timer,
    limit: Duration,
) -> bool {
    let pace = pin!(timer.sleep(limit));
    let Some(reply) = reply else {
        pace.await;
        return false;
    };
    match future::select(pin!(client.request(reply, payload)), pace).await {
        Either::Left((Ok(_confirmation), _)) => true,
        Either::Left((Err(error), pace)) => {
            trace::topic("settling an item of a topic", subscribers, &error);
            pace.await;
            false
        }
        Either::Right(_) => false,
    }
}

impl<C> Serving<C> {
    /// Resolves when a sign of progress is due.
    fn due(&self) -> BoxFuture<'static, ()> {
        Box::pin(self.timer.sleep(self.ack_wait / item::SIGNS))
    }

    /// The item in `message`.
    fn item(&self, message: async_nats::Message) -> Message {
        Message {
            message,
            context: self.jetstream.clone(),
        }
    }

    /// Give the item in `message` back, to be handed out again after `delay`,
    /// or at once without one.
    ///
    /// Not when most of its ack wait passed since the servers `heard` of it,
    /// nor while the client is cut off: what it says then may arrive when
    /// another silo already works on the item, and have it handed out once
    /// more. The servers hand it out again without a word.
    async fn give_back(
        &self,
        subscribers: &str,
        message: &Message,
        heard: Duration,
        delay: Option<Duration>,
    ) {
        let left = item::left_to_give_back(heard, self.timer.now(), self.ack_wait);
        if left.is_zero() || self.client.connection_state() != State::Connected {
            return;
        }
        let giving = pin!(message.ack_with(AckKind::Nak(delay)));
        if let Either::Left((Err(error), _)) =
            future::select(giving, pin!(self.timer.sleep(left))).await
        {
            trace::topic("giving an item of a topic back", subscribers, &error);
        }
    }
}
