use alloc::sync::Arc;
use core::fmt;
use core::future::Future;
use core::hash::Hash;
use core::marker::PhantomData;
use core::pin::Pin;
use core::time::Duration;
use std::collections::HashMap;
use std::collections::HashSet;
use std::time::SystemTime;

use async_nats::HeaderMap;
use async_nats::jetstream::Context as JetStream;
use async_nats::jetstream::consumer::pull;
use async_nats::jetstream::context::CreateStreamError;
use async_nats::jetstream::stream;
use async_nats::jetstream::stream::ConsumerError;
use async_nats::jetstream::stream::RetentionPolicy;
use async_nats::jetstream::stream::Stream;
use bytes::Bytes;
use teatro::Accepts;
use teatro::Activation;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Message;
use teatro::NoReply;
use teatro::Pinned;
use teatro::runtime::Access;
use teatro::runtime::Decode;
use teatro::runtime::Dispatch;
use teatro::runtime::Encode;
use teatro::runtime::Fingerprint;
use teatro::runtime::LocalDispatch;
use teatro::runtime::Respond;
use teatro::system::LinkApi;
use teatro::system::Register;
use teatro::system::ReminderApi;
use teatro::system::ReminderName;
use teatro::system::ReminderRequest;
use teatro::system::Schedule;
use teatro::system::Unregister;
use teatro_silo::ActivatorApi;
use teatro_silo::Awaits;
use teatro_silo::Binding;
use teatro_silo::CallsApi;
use teatro_silo::Client;
use teatro_silo::Cluster;
use teatro_silo::CodecOf;
use teatro_silo::Envelope;
use teatro_silo::Mailbox;
use teatro_silo::PeerOf;
use teatro_silo::ReplyReceiver;
use teatro_silo::ReplySender;
use teatro_silo::Resolution;
use teatro_silo::Resolver;
use teatro_silo::Route;
use teatro_silo::SendChannels;
use teatro_silo::Sends;
use teatro_silo::Silo;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

use crate::config::ReminderConfig;
use crate::firings::Firings;
use crate::trace;
use crate::wire;

/// The message a fired reminder delivers, as its fingerprint in hex.
pub(crate) const MESSAGE: &str = "Teatro-Message";

/// Delivers an encoded message to a grain, telling whether the grain
/// answered it; `None` when the message cannot be read.
pub(crate) type Deliver<I, S, F> =
    fn(&'static S, <I as GrainInterface>::Key, &CodecOf<S>, &[u8]) -> Option<F>;

/// A delivery under way on the current thread, telling whether the grain
/// answered.
pub type LocalDelivery = Pin<Box<dyn Future<Output = bool>>>;

/// A delivery under way on any thread, telling whether the grain answered.
pub type SendDelivery = Pin<Box<dyn Future<Output = bool> + Send>>;

/// The messages that reminders of grains of interface `I` may deliver from
/// silo `S`. Reminders with other messages are refused.
///
/// `F` is [`SendDelivery`] for silos hosting grains on any thread, and
/// [`LocalDelivery`] for silos keeping them on one.
pub struct Known<I: GrainInterface, S: Silo, F> {
    messages: HashMap<Fingerprint, Deliver<I, S, F>>,
}

impl<I: GrainInterface, S: Silo, F> Default for Known<I, S, F> {
    fn default() -> Self {
        Self {
            messages: HashMap::new(),
        }
    }
}

impl<I: GrainInterface, S: Silo, F> fmt::Debug for Known<I, S, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_set().entries(self.messages.keys()).finish()
    }
}

impl<I: GrainInterface, S: Silo> Known<I, S, SendDelivery> {
    /// Also deliver message `M`.
    #[must_use]
    pub fn knowing<M>(mut self) -> Self
    where
        I: Accepts<M>
            + GrainInterface<Key: Hash + Send, Placement: Sends<S, I, M> + Awaits<S, I, M>>,
        M: Message<Reply: Send> + Send,
        CodecOf<S>: Decode<M>,
        S: Route<I> + Sync,
        <S::Binding as Binding>::Channels: SendChannels,
        <S::Binding as Binding>::Sleep: Send,
        Envelope<I, S>: Send,
        Envelope<ActivatorApi<I, S>, S>: Send,
        Mailbox<I, S>: Send,
        Mailbox<ActivatorApi<I, S>, S>: Send,
        Resolution<I, S>: Send,
        Resolver<I, S>: Send,
        ReplySender<S>: Send,
        ReplyReceiver<S>: Send,
        Mailbox<CallsApi<S>, S>: Send,
        Envelope<CallsApi<S>, S>: Send,
        Mailbox<LinkApi<<S::Cluster as Cluster>::Buffer, PeerOf<S>>, S>: Send,
        Envelope<LinkApi<<S::Cluster as Cluster>::Buffer, PeerOf<S>>, S>: Send,
    {
        self.messages
            .insert(Fingerprint::message::<M>(), |silo, key, codec, payload| {
                let msg: M = codec.decode(payload).ok()?;
                let asked = Client::new(silo).request(&GrainId::<I>::new(key), msg);
                Some(Box::pin(async move {
                    match asked.await {
                        Ok(awaiting) => awaiting.reply().await.is_ok(),
                        Err(_undelivered) => false,
                    }
                }))
            });
        self
    }
}

impl<I: GrainInterface, S: Silo> Known<I, S, LocalDelivery> {
    /// Also deliver message `M`.
    #[must_use]
    pub fn knowing<M>(mut self) -> Self
    where
        I: Accepts<M> + GrainInterface<Key: Hash, Placement: Sends<S, I, M> + Awaits<S, I, M>>,
        M: Message<Reply: Send>,
        CodecOf<S>: Decode<M>,
        S: Route<I>,
    {
        self.messages
            .insert(Fingerprint::message::<M>(), |silo, key, codec, payload| {
                let msg: M = codec.decode(payload).ok()?;
                let asked = Client::new(silo).request_local(&GrainId::<I>::new(key), msg);
                Some(Box::pin(async move {
                    match asked.await {
                        Ok(awaiting) => awaiting.reply().await.is_ok(),
                        Err(_undelivered) => false,
                    }
                }))
            });
        self
    }
}

impl<I: GrainInterface, S: Silo, F> Known<I, S, F> {
    /// How to deliver the message with this fingerprint.
    pub(crate) fn deliver(&self, message: Fingerprint) -> Option<Deliver<I, S, F>> {
        self.messages.get(&message).copied()
    }
}

/// Why the reminders of an interface could not be opened.
#[derive(Debug)]
#[non_exhaustive]
pub enum OpenError {
    /// The stream could not be looked up or created.
    Stream(CreateStreamError),
    /// A stream of that name exists, without schedules or with a retention
    /// other than a work queue's.
    Unsuitable,
    /// The consumer of fired reminders could not be created.
    Consumer(ConsumerError),
}

impl fmt::Display for OpenError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Stream(_) => "opening the reminder stream failed",
            Self::Unsuitable => "the stream is not a work queue with message schedules",
            Self::Consumer(_) => "creating the consumer of fired reminders failed",
        })
    }
}

impl core::error::Error for OpenError {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::Stream(error) => Some(error),
            Self::Consumer(error) => Some(error),
            Self::Unsuitable => None,
        }
    }
}

/// Open the reminders of grains of interface `I` kept in `jetstream`,
/// creating their stream if missing: the grain for the silo to pin for all
/// keys, and the fired reminders for it to deliver once started. A silo that
/// only registers reminders can drop the latter, as long as another one
/// delivers them.
///
/// `codec` is the codec of the silo's cluster, as messages reach the grain
/// already written with it.
///
/// # Errors
///
/// When `JetStream` cannot be reached, or has no suitable stream and refuses
/// to create it. A cluster electing the stream's leader may fail for a
/// moment: try again.
pub async fn reminders<I, S, F>(
    jetstream: JetStream,
    codec: CodecOf<S>,
    known: Known<I, S, F>,
    settings: &ReminderConfig,
) -> Result<(NatsReminders<I, S>, Firings<I, S, F>), OpenError>
where
    I: GrainInterface,
    S: Silo,
{
    let stream = jetstream
        .get_or_create_stream(stream::Config {
            name: settings.stream.clone().into_owned(),
            subjects: vec![format!("{}.>", settings.prefix)],
            retention: RetentionPolicy::WorkQueue,
            num_replicas: settings.replicas,
            allow_message_schedules: true,
            ..Default::default()
        })
        .await
        .map_err(OpenError::Stream)?;
    let found = &stream.cached_info().config;
    if !found.allow_message_schedules || found.retention != RetentionPolicy::WorkQueue {
        return Err(OpenError::Unsuitable);
    }
    let subjects = Subjects::of::<I>(&settings.prefix);
    let consumer = pull::Config {
        durable_name: Some(subjects.interface.clone()),
        filter_subject: format!("{}.>", subjects.due),
        ack_wait: settings.ack_wait,
        max_ack_pending: settings
            .max_pending
            .limit()
            .map_or(-1, |most| i64::try_from(most).unwrap_or(i64::MAX)),
        ..Default::default()
    };
    stream
        .create_consumer(consumer.clone())
        .await
        .map_err(OpenError::Consumer)?;
    let codec = Arc::new(codec);
    let messages = known.messages.keys().copied().collect();
    let firings = Firings::new(
        stream.clone(),
        consumer,
        subjects.due.clone(),
        Arc::clone(&codec),
        known,
        settings,
    );
    let grain = NatsReminders {
        jetstream,
        stream,
        subjects,
        codec,
        messages,
        initial_buffer_len: settings.initial_buffer_len,
        max_key_len: settings.max_key_len,
        interface: PhantomData,
    };
    Ok((grain, firings))
}

/// Where the reminders of one interface live in the stream.
#[derive(Debug, Clone)]
struct Subjects {
    interface: String,
    schedule: String,
    due: String,
}

impl Subjects {
    fn of<I: GrainInterface>(prefix: &str) -> Self {
        let interface = format!("{:016x}", Fingerprint::interface::<I>().get());
        Self {
            schedule: format!("{prefix}.schedule.{interface}"),
            due: format!("{prefix}.due.{interface}"),
            interface,
        }
    }
}

/// What tells one reminder from the others of its interface, as the end of
/// its subjects. The key has a letter in front, as subjects have no empty
/// parts and keys may encode to nothing.
fn suffix(key: &[u8], name: ReminderName) -> String {
    format!("k{}.{:016x}", hex::encode(key), name.get())
}

/// The encoded key of the grain a reminder with this [`suffix`] is for.
pub(crate) fn key_of(suffix: &str) -> Option<Vec<u8>> {
    let (key, _name) = suffix.split_once('.')?;
    hex::decode(key.strip_prefix('k')?).ok()
}

/// `schedule` as `JetStream` reads it; `None` for periods it would refuse or
/// round, which are those that are not whole seconds, and for instants too
/// far away to write.
fn expression(schedule: Schedule, now: SystemTime) -> Option<String> {
    match schedule {
        Schedule::Once(after) => {
            let at = OffsetDateTime::from(now).checked_add(after.try_into().ok()?)?;
            Some(format!("@at {}", at.format(&Rfc3339).ok()?))
        }
        Schedule::Every(period) => (period >= Duration::from_secs(1) && period.subsec_nanos() == 0)
            .then(|| format!("@every {}s", period.as_secs())),
    }
}

/// The reminders of grains of interface `I`, kept by `JetStream`, from
/// [`reminders`]. One pinned instance serves every reminder of `I` on its
/// silo.
///
/// A reminder is one message in the stream, holding its schedule, and
/// registering it again replaces that message. Reminders fire by the clock
/// of the NATS servers, while the instant of a [`Schedule::Once`] is worked
/// out with the silo's, so the two must agree. [`Schedule::Every`] takes
/// periods of whole seconds, and its first delivery may come up to a second
/// early.
///
/// Reminders that come due while NATS is down fire once when it is back, and
/// periodic ones then keep their pace. That holds for servers that stopped
/// cleanly: a lone nats-server 2.14 killed before it wrote its schedules down
/// was seen to skip the period it missed and to count the next one from its
/// recovery. One-shots fired even then.
///
/// A registration that fails may have reached `JetStream` nevertheless;
/// registering again is safe.
pub struct NatsReminders<I: GrainInterface, S: Silo> {
    jetstream: JetStream,
    stream: Stream,
    subjects: Subjects,
    codec: Arc<CodecOf<S>>,
    messages: HashSet<Fingerprint>,
    initial_buffer_len: usize,
    max_key_len: usize,
    interface: PhantomData<fn() -> I>,
}

impl<I: GrainInterface, S: Silo> fmt::Debug for NatsReminders<I, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NatsReminders")
            .field("subjects", &self.subjects)
            .field("messages", &self.messages)
            .finish_non_exhaustive()
    }
}

impl<I: GrainInterface, S: Silo> Grain for NatsReminders<I, S> {
    type Interface = ReminderApi<I, Bytes>;
    type Error = NoReply;
}

impl<I: GrainInterface, S: Silo> Pinned for NatsReminders<I, S> {}

impl<I: GrainInterface, S: Silo> NatsReminders<I, S>
where
    CodecOf<S>: Encode<I::Key>,
{
    fn suffix(&self, key: &I::Key, name: ReminderName) -> Result<String, NoReply> {
        let key = wire::encode(&*self.codec, key, self.initial_buffer_len, self.max_key_len)
            .ok_or(NoReply)?;
        Ok(suffix(&key, name))
    }

    async fn register(&self, suffix: String, register: Register<Bytes>) -> Result<(), NoReply> {
        if !self.messages.contains(&register.message) {
            return Err(NoReply);
        }
        let schedule = expression(register.schedule, SystemTime::now()).ok_or(NoReply)?;
        let due = format!("{}.{suffix}", self.subjects.due);
        let mut headers = HeaderMap::new();
        headers.insert("Nats-Schedule", schedule.as_str());
        headers.insert("Nats-Schedule-Target", due.as_str());
        headers.insert("Nats-Schedule-Rollup", "sub");
        headers.insert(MESSAGE, format!("{:016x}", register.message.get()).as_str());
        let stored = self
            .jetstream
            .publish_with_headers(
                format!("{}.{suffix}", self.subjects.schedule),
                headers,
                register.payload,
            )
            .await
            .map_err(|error| unregistered("registering a reminder", &error))?
            .await
            .map_err(|error| unregistered("registering a reminder", &error))?;
        self.stream
            .purge()
            .filter(due)
            .sequence(stored.sequence)
            .await
            .map_err(|error| unregistered("replacing a reminder", &error))?;
        Ok(())
    }

    async fn unregister(&self, suffix: String) -> Result<(), NoReply> {
        for subject in [&self.subjects.schedule, &self.subjects.due] {
            self.stream
                .purge()
                .filter(format!("{subject}.{suffix}"))
                .await
                .map_err(|error| unregistered("unregistering a reminder", &error))?;
        }
        Ok(())
    }
}

macro_rules! dispatch {
    ($dispatch:ident, [$($bounds:tt)*]) => {
        impl<I, S, C, R> $dispatch<C, R> for NatsReminders<I, S>
        where
            I: GrainInterface,
            S: Silo,
            CodecOf<S>: Encode<I::Key>,
            C: Activation<Interface = ReminderApi<I, Bytes>>,
            R: Respond<Register<Bytes>> + Respond<Unregister>,
            $($bounds)*
        {
            fn access(_: &ReminderRequest<Bytes>) -> Access {
                Access::Read
            }

            async fn dispatch(
                &mut self,
                request: ReminderRequest<Bytes>,
                cx: &mut C,
                responder: &mut R,
            ) -> Result<(), NoReply> {
                $dispatch::query(&*self, request, cx, responder)
                    .await
                    .unwrap_or(Ok(()))
            }

            async fn query(
                &self,
                request: ReminderRequest<Bytes>,
                cx: &mut C,
                responder: &mut R,
            ) -> Result<Result<(), NoReply>, ReminderRequest<Bytes>> {
                let (target, name) = cx.id().key();
                let suffix = match self.suffix(target.key(), *name) {
                    Ok(suffix) => suffix,
                    Err(refused) => return Ok(Err(refused)),
                };
                Ok(match request {
                    ReminderRequest::Register(register) => self
                        .register(suffix, register)
                        .await
                        .map(|()| Respond::<Register<Bytes>>::respond(responder, ())),
                    ReminderRequest::Unregister(Unregister) => self
                        .unregister(suffix)
                        .await
                        .map(|()| Respond::<Unregister>::respond(responder, ())),
                })
            }
        }
    };
}

dispatch!(LocalDispatch, []);
dispatch!(Dispatch, [I::Key: Send + Sync, C: Send, R: Send,]);

/// A request for the reminder stream failed: tell `error`, met while
/// `doing` something, and answer nothing.
fn unregistered(doing: &'static str, error: &impl fmt::Display) -> NoReply {
    trace::grain(doing, error);
    NoReply
}

#[cfg(test)]
mod tests {
    use core::time::Duration;
    use std::time::SystemTime;

    use teatro::system::ReminderName;
    use teatro::system::Schedule;

    use super::expression;
    use super::key_of;
    use super::suffix;

    #[test]
    fn one_shots_name_their_instant() {
        let in_a_minute = Schedule::Once(Duration::from_secs(60));
        assert_eq!(
            expression(in_a_minute, SystemTime::UNIX_EPOCH).as_deref(),
            Some("@at 1970-01-01T00:01:00Z")
        );
    }

    /// `JetStream` fires `@every 1500ms` every two seconds.
    #[test]
    fn periods_jetstream_would_not_keep_are_refused() {
        let every = |period| expression(Schedule::Every(period), SystemTime::UNIX_EPOCH);
        assert_eq!(
            every(Duration::from_secs(90)).as_deref(),
            Some("@every 90s")
        );
        assert_eq!(every(Duration::from_millis(1_500)), None);
        assert_eq!(every(Duration::from_millis(500)), None);
        assert_eq!(every(Duration::ZERO), None);
    }

    #[test]
    fn instants_too_far_away_are_refused() {
        let never = Schedule::Once(Duration::MAX);
        assert_eq!(expression(never, SystemTime::UNIX_EPOCH), None);
    }

    #[test]
    fn keys_are_read_back_from_subjects() {
        let name = ReminderName::new("wake");
        for key in [&b""[..], b"\0.>*"] {
            assert_eq!(key_of(&suffix(key, name)).as_deref(), Some(key));
        }
    }
}
