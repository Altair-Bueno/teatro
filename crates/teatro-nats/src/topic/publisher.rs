//! The grain that publishes the items of a topic to its stream.

use alloc::string::String;
use core::fmt;
use core::future::Future;
use core::marker::PhantomData;
use core::pin::pin;
use core::time::Duration;

use async_nats::HeaderMap;
use async_nats::jetstream::Context as JetStream;
use async_nats::jetstream::ErrorCode;
use async_nats::jetstream::context::PublishErrorKind;
use async_nats::jetstream::message::PublishMessage;
use bytes::Bytes;
use duplicate::duplicate;
use futures_util::future::Either;
use futures_util::future::select;
use teatro::Activation as _;
use teatro::Dispatch;
use teatro::Grain;
use teatro::LocalDispatch;
use teatro::LocalQuery;
use teatro::NoReply;
use teatro::Pinned;
use teatro::Query;
use teatro::runtime::Encode;
use teatro::system::Publish;
use teatro::system::Topic;
use teatro::system::TopicApi;
use teatro::system::TraceContext;
use teatro_silo::Cx;
use teatro_silo::Loss;
use teatro_silo::Silo;
use teatro_silo::given_up;

use super::wire;
use crate::config::NatsTopicConfig;
use crate::config::TopicStreamConfig;
use crate::server::code;
use crate::timer::Timer;
use crate::trace;
use crate::wire::encode;

/// What the silo was doing when a request of this module failed.
const PUBLISHING: &str = "publishing an item";

/// The [`TopicApi<T>`] grain that keeps the items of topic `T` in a
/// `JetStream` stream: one pinned instance per silo serves every key, and
/// publishes several items at once.
///
/// It answers once the stream confirmed the item, which is then as safe as
/// the stream: a server that keeps the only copy may still lose it in a
/// crash. The stream also confirms an item that no consumer wants, and drops
/// it: there was nobody to hear it.
///
/// Until the stream answers, the grain sends the item again every
/// [`resend_every`](NatsTopicConfig::resend_every), and no longer listens for
/// the answer to the attempt before. It does so for as long as
/// [`resend_for`](NatsTopicConfig::resend_for) allows, counted from the start
/// of the turn. That may be longer than its caller waits, who then hears
/// `NoReply` while the grain goes on: the item is still stored, or reported as
/// given up, unless the silo stops first. All attempts carry the same id, by
/// which the server knows an item it has stored already. A server that
/// restarted may have forgotten the ids of items that were done with, so
/// subscribers may hear such an item twice.
///
/// An item given up fails the turn, and is reported to
/// [`Silo::undelivered`]. With [`Loss::Lost`] the stream may still have
/// stored it.
#[derive(LocalDispatch, Dispatch)]
pub struct NatsTopic<T, C> {
    jetstream: JetStream,
    codec: C,
    timer: Timer,
    stream: String,
    prefix: String,
    resend_every: Duration,
    resend_for: Duration,
    max_key_len: usize,
    max_encoded_len: usize,
    initial_buffer_len: usize,
    topic: PhantomData<fn() -> T>,
}

impl<T, C> fmt::Debug for NatsTopic<T, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NatsTopic")
            .field("stream", &self.stream)
            .field("prefix", &self.prefix)
            .finish_non_exhaustive()
    }
}

impl<T: Topic, C: 'static> Grain for NatsTopic<T, C> {
    type Interface = TopicApi<T>;
    type Error = NoReply;
}

impl<T: Topic, C: 'static> Pinned for NatsTopic<T, C> {}

impl<T, C> NatsTopic<T, C> {
    /// The grain publishing to `stream`, which exists, on the clock of
    /// `timer`.
    pub(super) fn new(
        jetstream: JetStream,
        codec: C,
        timer: Timer,
        stream: &TopicStreamConfig,
        config: &NatsTopicConfig,
    ) -> Self {
        Self {
            jetstream,
            codec,
            timer,
            stream: String::from(&*stream.stream),
            prefix: String::from(&*stream.prefix),
            resend_every: config.resend_every,
            resend_for: config.resend_for,
            max_key_len: config.max_key_len,
            max_encoded_len: config.max_encoded_len,
            initial_buffer_len: config.initial_buffer_len,
            topic: PhantomData,
        }
    }

    /// Send `letter` once, and tell what the stream made of it.
    async fn attempt(&self, letter: &Letter) -> Verdict {
        let message = PublishMessage::build()
            .payload(letter.body.clone())
            .headers(letter.headers.clone());
        let sent = self.jetstream.send_publish(letter.subject.clone(), message);
        let answer = match sent.await {
            Ok(confirmed) => confirmed.await,
            Err(error) => Err(error),
        };
        match answer {
            Ok(ack) => judge(Ok(&ack.stream), &self.stream),
            Err(error) => {
                trace::grain(PUBLISHING, &error);
                judge(Err((error.kind(), code(&error))), &self.stream)
            }
        }
    }
}

impl<T: Topic, C: Encode<T::Key> + Encode<T::Item>> NatsTopic<T, C> {
    /// What to send for `item`; `None` when it or its key cannot be encoded
    /// within the limits.
    fn letter(&self, key: &T::Key, item: &T::Item, trace: Option<TraceContext>) -> Option<Letter> {
        let initial = self.initial_buffer_len;
        let subject =
            wire::subject::<T, C>(&self.prefix, &self.codec, key, initial, self.max_key_len)?;
        let body = encode(&self.codec, item, initial, self.max_encoded_len)?;
        // An inbox is unique to each call, so neither another silo nor an
        // earlier run of this one has used it. It is taken whole, as the
        // stream would drop an item whose id another one had, in silence.
        let id = self.jetstream.client().new_inbox();
        Some(Letter {
            subject,
            headers: wire::headers::<T>(&id, &self.stream, trace),
            body: Bytes::from(body),
        })
    }
}

duplicate! {
[
    query_trait  maybe_send silo_bounds    codec_bounds;
    [LocalQuery] []         [Silo]         [];
    [Query]      [+ Send]   [Silo + Sync]  [+ Send + Sync];
]
impl<T, C, S> query_trait<Publish<T>, Cx<S, TopicApi<T>>> for NatsTopic<T, C>
where
    T: Topic,
    C: Encode<T::Key> + Encode<T::Item> + 'static codec_bounds,
    S: silo_bounds,
{
    fn query(
        &self,
        Publish(item): Publish<T>,
        cx: &mut Cx<S, TopicApi<T>>,
    ) -> impl Future<Output = Result<(), NoReply>> maybe_send {
        let silo = cx.silo();
        // Fixed before the first attempt, so that none starts the time anew.
        let until = self.timer.now().saturating_add(self.resend_for);
        let letter = self.letter(cx.id().key(), &item, sender(silo));
        async move {
            let published = if let Some(letter) = &letter {
                let attempt = || self.attempt(letter);
                insist(&self.timer, self.resend_every, until, attempt).await
            } else {
                trace::grain(PUBLISHING, "it or its key cannot be encoded within the limits");
                Err(Loss::Undecodable)
            };
            published.map_err(|loss| {
                given_up::<TopicApi<T>, Publish<T>, S>(silo, loss);
                NoReply
            })
        }
    }
}
}

/// The span an item is published from.
#[cfg(feature = "tracing")]
fn sender<S: Silo>(silo: &S) -> Option<TraceContext> {
    silo.trace_context(&tracing::Span::current())
}

/// The span an item is published from: none, as this silo does not trace.
#[cfg(not(feature = "tracing"))]
const fn sender<S: Silo>(_: &S) -> Option<TraceContext> {
    None
}

/// An item as every attempt to publish it sends it.
struct Letter {
    subject: String,
    headers: HeaderMap,
    body: Bytes,
}

/// What an attempt to publish an item came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Verdict {
    /// The stream keeps the item, or nobody wants it.
    Confirmed,
    /// Another attempt may do better. If none does, this is why the item was
    /// given up.
    Again(Loss),
    /// Another attempt would end the same way.
    Refused(Loss),
}

/// What to make of the answer to an attempt: the name of the stream that
/// confirmed the item, or the error, with the code of the server if it sent
/// one. The item is for the stream named `stream`.
///
/// The loss is [`Loss::Lost`] unless this attempt certainly stored nothing.
fn judge(answer: Result<&str, (PublishErrorKind, Option<ErrorCode>)>, stream: &str) -> Verdict {
    let (kind, code) = match answer {
        Ok(name) if name == stream => return Verdict::Confirmed,
        // Some stream took it, where the subscribers do not look.
        Ok(_) => return Verdict::Refused(Loss::Lost),
        Err(error) => error,
    };
    match kind {
        PublishErrorKind::MaxPayloadExceeded
        | PublishErrorKind::WrongLastMessageId
        | PublishErrorKind::WrongLastSequence => Verdict::Refused(Loss::Refused),
        // Nobody listens on the subject now, or the client had no room to
        // send it.
        PublishErrorKind::StreamNotFound | PublishErrorKind::MaxAckPending => {
            Verdict::Again(Loss::Unreachable)
        }
        PublishErrorKind::TimedOut | PublishErrorKind::BrokenPipe => Verdict::Again(Loss::Lost),
        PublishErrorKind::Other => match code {
            // The first says that an earlier attempt with this id is still
            // being stored. The second is what a full stream says, which has
            // room again once an item is acknowledged, but also the leader of
            // a replicated stream of an item that its followers keep. The item
            // may be stored after the third as well.
            None
            | Some(
                ErrorCode::STREAM_DUPLICATE_MESSAGE_CONFLICT
                | ErrorCode::STREAM_STORE_FAILED
                | ErrorCode::STREAM_SEQUENCE_NOT_MATCH,
            ) => Verdict::Again(Loss::Lost),
            Some(code) if is_final(code) => Verdict::Refused(Loss::Refused),
            Some(_) => Verdict::Again(Loss::Refused),
        },
    }
}

/// Whether a server that refuses an item with `code` would refuse it again.
fn is_final(code: ErrorCode) -> bool {
    [
        ErrorCode::STREAM_MESSAGE_EXCEEDS_MAXIMUM,
        ErrorCode::STREAM_HEADER_EXCEEDS_MAXIMUM,
        ErrorCode::STREAM_NOT_MATCH,
        ErrorCode::STREAM_SEALED,
    ]
    .contains(&code)
}

/// Make an `attempt` now and another one `every` so often, until one is
/// confirmed or refused, or `until` on the clock of `timer`.
///
/// An attempt without an answer by then is dropped before the next one, which
/// the stream confirms as a duplicate if it stored the earlier one. So `every`
/// must be longer than an answer normally takes.
///
/// # Errors
///
/// Why the item is given up: [`Loss::Lost`] when any attempt may have stored
/// it.
async fn insist<A>(
    timer: &Timer,
    every: Duration,
    until: Duration,
    mut attempt: impl FnMut() -> A,
) -> Result<(), Loss>
where
    A: Future<Output = Verdict>,
{
    let mut over = pin!(timer.sleep(until.saturating_sub(timer.now())));
    let mut unsure = false;
    loop {
        let pause = pin!(timer.sleep(every));
        // Ends on the left when the time is over, on the right when it is
        // time for another attempt.
        let wait = select(over.as_mut(), pause);
        let (loss, last) = match select(pin!(attempt()), wait).await {
            Either::Left((Verdict::Confirmed, _)) => return Ok(()),
            Either::Left((Verdict::Refused(loss), _)) => (loss, true),
            Either::Left((Verdict::Again(loss), wait)) => {
                (loss, matches!(wait.await, Either::Left(_)))
            }
            // An attempt without an answer may have stored the item.
            Either::Right((ended, _)) => (Loss::Lost, matches!(ended, Either::Left(_))),
        };
        unsure |= loss == Loss::Lost;
        if last {
            return Err(if unsure { Loss::Lost } else { loss });
        }
    }
}

#[cfg(test)]
mod tests {
    use core::future::pending;
    use core::time::Duration;

    use async_nats::jetstream;
    use async_nats::jetstream::ErrorCode;
    use async_nats::jetstream::context::PublishError;
    use async_nats::jetstream::context::PublishErrorKind;
    use rstest::rstest;
    use teatro_silo::Loss;
    use teatro_tokio::Tokio;
    use tokio::sync::oneshot;
    use tokio::sync::oneshot::error::TryRecvError;

    use super::Verdict;
    use super::insist;
    use super::judge;
    use crate::server::code;
    use crate::timer::Timer;

    /// Longer than a test runs.
    const NEVER: Duration = Duration::from_secs(3_600);
    const SOON: Duration = Duration::from_millis(1);

    fn timer() -> Timer {
        Timer::new(&Tokio::current().unwrap())
    }

    #[test]
    fn only_the_stream_asked_confirms() {
        assert_eq!(judge(Ok("items"), "items"), Verdict::Confirmed);
        assert_eq!(judge(Ok("other"), "items"), Verdict::Refused(Loss::Lost));
    }

    #[rstest]
    #[case::too_large(PublishErrorKind::MaxPayloadExceeded, Verdict::Refused(Loss::Refused))]
    #[case::no_responder(PublishErrorKind::StreamNotFound, Verdict::Again(Loss::Unreachable))]
    #[case::no_room(PublishErrorKind::MaxAckPending, Verdict::Again(Loss::Unreachable))]
    #[case::timeout(PublishErrorKind::TimedOut, Verdict::Again(Loss::Lost))]
    #[case::cut_off(PublishErrorKind::BrokenPipe, Verdict::Again(Loss::Lost))]
    #[case::unknown(PublishErrorKind::Other, Verdict::Again(Loss::Lost))]
    fn errors_of_the_client(#[case] kind: PublishErrorKind, #[case] verdict: Verdict) {
        assert_eq!(judge(Err((kind, None)), "items"), verdict);
    }

    #[rstest]
    #[case::full(ErrorCode::STREAM_STORE_FAILED, Verdict::Again(Loss::Lost))]
    #[case::too_large(
        ErrorCode::STREAM_MESSAGE_EXCEEDS_MAXIMUM,
        Verdict::Refused(Loss::Refused)
    )]
    #[case::headers(
        ErrorCode::STREAM_HEADER_EXCEEDS_MAXIMUM,
        Verdict::Refused(Loss::Refused)
    )]
    #[case::other_stream(ErrorCode::STREAM_NOT_MATCH, Verdict::Refused(Loss::Refused))]
    #[case::sealed(ErrorCode::STREAM_SEALED, Verdict::Refused(Loss::Refused))]
    #[case::no_leader(ErrorCode::CLUSTER_NOT_LEADER, Verdict::Again(Loss::Refused))]
    #[case::undecided(
        ErrorCode::STREAM_DUPLICATE_MESSAGE_CONFLICT,
        Verdict::Again(Loss::Lost)
    )]
    #[case::out_of_step(ErrorCode::STREAM_SEQUENCE_NOT_MATCH, Verdict::Again(Loss::Lost))]
    fn refusals_of_the_server(#[case] code: ErrorCode, #[case] verdict: Verdict) {
        let answer = Err((PublishErrorKind::Other, Some(code)));
        assert_eq!(judge(answer, "items"), verdict);
    }

    #[test]
    fn the_code_of_the_server_is_found_behind_an_error() {
        let answer = r#"{"code":503,"err_code":10077,"description":"maximum messages exceeded"}"#;
        let answer: jetstream::Error = serde_json::from_str(answer).unwrap();
        let error = PublishError::with_source(PublishErrorKind::Other, answer);
        assert_eq!(code(&error), Some(ErrorCode::STREAM_STORE_FAILED));
    }

    #[test]
    fn errors_without_an_answer_have_no_code() {
        assert_eq!(code(&PublishError::new(PublishErrorKind::TimedOut)), None);
    }

    #[tokio::test]
    async fn what_may_pass_is_sent_again() {
        let mut sent = 0;
        let attempt = || {
            sent += 1;
            let verdict = match sent {
                1 => Verdict::Again(Loss::Unreachable),
                2 => Verdict::Again(Loss::Lost),
                _ => Verdict::Confirmed,
            };
            async move { verdict }
        };
        let timer = timer();
        let until = timer.now() + NEVER;
        assert_eq!(insist(&timer, SOON, until, attempt).await, Ok(()));
        assert_eq!(sent, 3);
    }

    /// The first attempt holds one end of a channel for as long as it goes on,
    /// and is never answered. The second one finds that end gone.
    #[tokio::test]
    async fn an_attempt_without_an_answer_gives_way_to_another() {
        let (held, mut first) = oneshot::channel::<()>();
        let mut held = Some(held);
        let mut sent = 0;
        let attempt = || {
            sent += 1;
            let held = held.take();
            let verdict = match first.try_recv() {
                Err(TryRecvError::Closed) => Verdict::Confirmed,
                _ => Verdict::Refused(Loss::Refused),
            };
            async move {
                if held.is_some() {
                    pending::<()>().await;
                }
                verdict
            }
        };
        let timer = timer();
        let until = timer.now() + NEVER;
        assert_eq!(insist(&timer, SOON, until, attempt).await, Ok(()));
        assert_eq!(sent, 2);
    }

    #[tokio::test]
    async fn a_refusal_ends_it_at_once() {
        let mut sent = 0;
        let attempt = || {
            sent += 1;
            async { Verdict::Refused(Loss::Refused) }
        };
        let timer = timer();
        let until = timer.now() + NEVER;
        let published = insist(&timer, NEVER, until, attempt).await;
        assert_eq!(published, Err(Loss::Refused));
        assert_eq!(sent, 1);
    }

    #[rstest]
    #[case::unanswered(None)]
    #[case::unsure(Some(Verdict::Again(Loss::Lost)))]
    #[tokio::test]
    async fn a_refusal_after_an_unsure_attempt_loses_the_item(#[case] first: Option<Verdict>) {
        let mut sent = 0;
        let attempt = || {
            sent += 1;
            let verdict = match sent {
                1 => first,
                _ => Some(Verdict::Refused(Loss::Refused)),
            };
            async move {
                match verdict {
                    Some(verdict) => verdict,
                    None => pending().await,
                }
            }
        };
        let timer = timer();
        let until = timer.now() + NEVER;
        let published = insist(&timer, SOON, until, attempt).await;
        assert_eq!(published, Err(Loss::Lost));
    }

    /// The end is given as an instant, which has come already here. An attempt
    /// that fails before it is time for the next is not followed by one.
    #[rstest]
    #[case::unanswered(None, Loss::Lost)]
    #[case::unsure(Some(Verdict::Again(Loss::Lost)), Loss::Lost)]
    #[case::unreachable(Some(Verdict::Again(Loss::Unreachable)), Loss::Unreachable)]
    #[tokio::test]
    async fn no_attempt_starts_the_time_anew(#[case] verdict: Option<Verdict>, #[case] loss: Loss) {
        let mut sent = 0;
        let attempt = || {
            sent += 1;
            async move {
                match verdict {
                    Some(verdict) => verdict,
                    None => pending().await,
                }
            }
        };
        let timer = timer();
        let published = insist(&timer, NEVER, timer.now(), attempt).await;
        assert_eq!(published, Err(loss));
        assert_eq!(sent, 1);
    }
}
