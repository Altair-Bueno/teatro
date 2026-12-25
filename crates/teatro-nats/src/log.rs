//! The log of a persistent channel, in a `JetStream` stream of its own.
//!
//! A [`NatsLog`] keeps the messages of a silo's persistent channel until they
//! are settled, so that they outlive the silo. It needs `JetStream`, and
//! nats-server 2.14 or later on every server that keeps the stream.
//!
//! What any log must do is told in [`teatro::system::log`]. This page says
//! what NATS makes different.
//!
//! # Keeping a channel
//!
//! Every silo needs a stream of its own, which it opens under the same name
//! each time it starts: [`LogConfig::stream`] has no default. The [`Seed`] has
//! to be another random one each time a log is opened: it tells who owns the
//! stream, and two logs with one seed may take each other's writes for their
//! own.
//!
//! A stream that exists is used as it is, unless a setting of it would break a
//! promise of the log: then [`NatsLog::open`] fails with
//! [`LogError::Unsuitable`], which names the setting.
//!
//! A silo pins the log and a [`channel`](teatro_silo::shared::channel), and
//! routes the interfaces whose one-way messages are to outlive it `through`
//! the channel. The messages are kept in the codec of its network, as here, or,
//! on a silo that is alone, in the one it returns from
//! [`Silo::codec`](teatro_silo::Silo::codec):
//!
//! ```
//! use async_nats::jetstream;
//! use serde::{Deserialize, Serialize};
//! use teatro::grain::{Grain, Handle, Virtual};
//! use teatro::messaging::NoReply;
//! use teatro::persistence::Settled;
//! use teatro::placement::Anywhere;
//! use teatro::system::log::LogApi;
//! use teatro::system::spawn::SpawnApi;
//! use teatro_nats::log::{LogConfig, NatsLog};
//! use teatro_nats::store::{NatsStore, StoreConfig};
//! use teatro_nats::store::StoreGrain;
//! use teatro_postcard::Postcard;
//! use teatro_silo::binding::SendTask;
//! use teatro_silo::host::{Host, HostConfig, Stored, StoredConfig};
//! use teatro_silo::lifecycle::Boot;
//! use teatro_silo::seed::Seed;
//! use teatro_silo::silo::{Silo, SiloConfig};
//! use teatro_silo::{ChannelApi, Cluster, Network, ReplayConfig, shared};
//! use teatro_tokio::Tokio;
//!
//! #[teatro::interface(
//!     name = "doc.order",
//!     version = 1,
//!     key = u64,
//!     placement = Anywhere,
//!     derive(Clone, Serialize, Deserialize),
//! )]
//! trait OrderApi {
//!     #[message(name = "doc.order.add")]
//!     fn add(item: u32);
//! }
//!
//! #[derive(Default, Clone, Serialize, Deserialize, teatro::Dispatch)]
//! struct Order {
//!     items: Vec<u32>,
//!     // Saved with the items, so that a message handed over again adds nothing.
//!     settled: Settled,
//! }
//!
//! impl Grain for Order {
//!     type Interface = OrderApi;
//!     type Error = NoReply;
//! }
//!
//! impl Virtual for Order {
//!     fn settled(&mut self) -> Option<&mut Settled> {
//!         Some(&mut self.settled)
//!     }
//! }
//!
//! impl<C: Send> Handle<Add, C> for Order {
//!     async fn handle(&mut self, Add { item }: Add, _: &mut C) -> Result<(), NoReply> {
//!         self.items.push(item);
//!         Ok(())
//!     }
//! }
//!
//! enum Shops {}
//!
//! impl Cluster for Shops {
//!     type Codec = Postcard;
//!     type Buffer = Vec<u8>;
//!     type Peer = u64;
//! }
//!
//! struct Shop {
//!     binding: Tokio,
//!     config: SiloConfig,
//!     spawner: Host<SpawnApi<SendTask>, Self>,
//!     orders: Stored<Order, Self>,
//!     outbox: Host<ChannelApi<Self>, Self>,
//!     log: Host<LogApi, Self>,
//!     network: Network<Self>,
//! }
//!
//! impl Silo for Shop {
//!     type Binding = Tokio;
//!     type Flavor = teatro_silo::binding::Shared;
//!     type Cluster = Shops;
//!
//!     fn binding(&self) -> &Tokio {
//!         &self.binding
//!     }
//!
//!     fn config(&self) -> &SiloConfig {
//!         &self.config
//!     }
//!
//!     fn network(&self) -> Option<&Network<Self>> {
//!         Some(&self.network)
//!     }
//! }
//!
//! teatro_silo::routes!(Shop {
//!     SpawnApi<SendTask> => spawner,
//!     through outbox: stored OrderApi = Order => orders,
//!     LogApi => log,
//! });
//! teatro_silo::tasks!(Shop {
//!     virtual Order,
//!     pinned StoreGrain<Order, Postcard>,
//!     pinned NatsLog,
//! });
//!
//! async fn shop(
//!     binding: Tokio,
//!     seed: Seed,
//!     name: &str,
//!     boot: &mut Boot<Shop>,
//!     network: Network<Shop>,
//! ) -> Result<Shop, async_nats::Error> {
//!     let config = HostConfig::default;
//!     let nats = jetstream::new(async_nats::connect("nats://localhost").await?);
//!     let store = NatsStore::open(&nats, &binding, Postcard, &StoreConfig::default()).await?;
//!     // Such as `shop-log-1`, with the number of the silo.
//!     let log = LogConfig::builder().stream(format!("shop-log-{name}")).build();
//!     let log = NatsLog::open(&nats, &binding, &log, seed).await?;
//!     Ok(Shop {
//!         binding,
//!         config: SiloConfig::default(),
//!         spawner: shared::spawner(boot, config()),
//!         orders: shared::host_stored(boot, StoredConfig::default(), store),
//!         outbox: shared::channel(boot, ReplayConfig::default()),
//!         log: shared::pin_all(boot, config(), log),
//!         network,
//!     })
//! }
//! ```
//!
//! # Durability
//!
//! An [`Append`] is answered once the leader of the stream and most of its
//! replicas have stored it. That survives the end of the silo and of any
//! nats-server process. But nats-server syncs its files only every two minutes
//! by default. So a loss of power can take confirmed entries with it, and turn
//! positions back, if it hits the only server of a stream, or most replicas at
//! once. Set `sync_interval: always` in the servers' `jetstream` block, or have
//! replicas that do not lose power together ([`LogConfig::replicas`]).
//!
//! A log that runs while its stream loses entries notices it at its next
//! write, and draws a new identity, so that its channel starts over with what
//! is left. One that is opened afterwards cannot tell, and needs
//! [`renew_identity`](NatsLog::renew_identity). An entry forgotten shortly before
//! may come back and be handed over again, and one whose sender heard that it
//! was not stored may turn up.
//!
//! # Renewing the identity
//!
//! [`renew_identity`](NatsLog::renew_identity) draws a new identity and keeps
//! it. From then on the log fails everything with [`LogError::Replaced`] until
//! it was asked [`Identify`], so that nothing sent to it under the old identity
//! takes effect. Only an [`Append`] without messages is answered as ever. If
//! NATS does not confirm the renewal, the log may keep the old identity, and
//! serve what was sent under it, or get a new one.
//!
//! # Writes without an answer
//!
//! When the connection drops, a server dies or the leader of the stream
//! changes, a write may be stored or not, or still be on its way. The turn
//! fails, and the next one first stores a *mark* in the stream, a message that
//! says who owns it. Every write expects a certain last message of the stream
//! and the last mark to be the log's own, so once another mark is stored,
//! whatever was sent before it is refused if it arrives. Only a stream that
//! loses entries or is made anew can still take one: its sender heard that it
//! was refused, and it may run all the same. A turn tries for
//! [`LogConfig::settle_for`] to store the mark.
//!
//! # One silo per stream
//!
//! If a second silo opens the stream, the last one to do so has it. The other
//! one cannot append while the mark of the new one is the last, and its
//! [`Identify`] fails with [`LogError::TakenOver`]. It learns so by its next
//! [`Append`], and may read and forget entries until then. The silo that took
//! over runs the entries it found, also those of another cluster that shares
//! the stream by mistake, and some of them may run in both silos. If the stream
//! also loses entries or is created anew, before or after the second silo opens
//! it, either may take or delete messages of the other one.
//!
//! After such a loss a log may also fail with [`LogError::TakenOver`] though
//! none was opened since: where the stream was turned back past the mark that
//! this log replaced as it opened, where a server still answers for the stream
//! as it was, or where a late mark of a log opened before was stored after all.
//! It does so until it is opened again.
//!
//! # Limits
//!
//! An [`Append`] is one atomic batch. nats-server takes 1,000 messages in one
//! by default; a larger one fails as a whole and stores nothing. The channel
//! sends at most `ReplayConfig::append_entries` messages in one, 1,000 by
//! default as well. Keep that no higher than the servers' limit,
//! `max_batch_size` in the `limits` of their `jetstream` block. A message with
//! its headers may be as large as `max_payload` of the servers, 1 MB by
//! default.
//!
//! The log holds the position and size of every entry in memory, but not the
//! entry, and lists the stream once as it opens.
//!
//! # For operators
//!
//! Each entry is a message on `{prefix}.entry.{interface}.k{key}`, both in
//! hexadecimal, and its sequence in the stream is the position. The body is
//! the encoded message alone; the headers `Teatro-Message` and `Teatro-Expires`
//! say what it is and when it expires. `{prefix}.mark` holds the last mark.
//!
//! [`Read`] shows the entries of a line, and [`ForgetEntries`] with the
//! position of one as both ends of its range deletes it. While a silo runs the
//! channel, delete with `Client::delete_entry` of teatro-silo, so that the
//! channel knows of it.
//!
//! A stream restored from a backup, or copied, needs
//! [`renew_identity`](NatsLog::renew_identity) before a silo uses it.

mod entry;
mod fence;
mod index;

use alloc::format;
use alloc::string::String;
use alloc::string::ToString as _;
use alloc::vec::Vec;
use core::fmt;
use core::future::Future;
use core::future::IntoFuture as _;
use core::mem;
use core::pin::pin;
use core::time::Duration;

use async_nats::HeaderMap;
use async_nats::header::NATS_BATCH_COMMIT;
use async_nats::header::NATS_BATCH_COMMIT_FINAL;
use async_nats::header::NATS_BATCH_ID;
use async_nats::header::NATS_BATCH_SEQUENCE;
use async_nats::header::NATS_EXPECTED_LAST_SEQUENCE;
use async_nats::header::NATS_EXPECTED_LAST_SUBJECT_SEQUENCE;
use async_nats::header::NATS_ROLLUP;
use async_nats::jetstream::Context as JetStream;
use async_nats::jetstream::consumer::DeliverPolicy;
use async_nats::jetstream::consumer::pull::OrderedConfig;
use async_nats::jetstream::context::CreateStreamError;
use async_nats::jetstream::stream;
use async_nats::jetstream::stream::LastRawMessageErrorKind;
use async_nats::jetstream::stream::PersistenceMode;
use async_nats::jetstream::stream::RawMessageErrorKind;
use async_nats::jetstream::stream::RetentionPolicy;
use async_nats::jetstream::stream::StorageType;
use async_nats::jetstream::stream::Stream;
use bytes::Bytes;
use duplicate::duplicate;
use futures_util::StreamExt as _;
use futures_util::TryFutureExt as _;
use futures_util::TryStreamExt as _;
use futures_util::future::Either;
use futures_util::future::select;
use futures_util::future::try_join;
use teatro::grain::Grain;
use teatro::grain::Handle;
use teatro::grain::LocalHandle;
use teatro::grain::Message;
use teatro::grain::Pinned;
use teatro::persistence::ChannelId;
use teatro::system::log::Append;
use teatro::system::log::ForgetEntries;
use teatro::system::log::Identify;
use teatro::system::log::Identity;
use teatro::system::log::Line;
use teatro::system::log::LinePage;
use teatro::system::log::Lines;
use teatro::system::log::LogApi;
use teatro::system::log::Logged;
use teatro::system::log::Read;
use teatro_silo::binding::Binding;
use teatro_silo::seed::Domain;
use teatro_silo::seed::Seed;

use self::fence::Fence;
use self::fence::Found;
use self::fence::Owner;
use self::fence::Refusal;
use self::fence::Seen;
use self::index::Index;
pub use crate::config::LogConfig;
use crate::headers::decimal;
use crate::headers::required;
use crate::headers::wire_len;
use crate::server::decided;
use crate::server::outdated;
use crate::timer::Timer;

/// The header that a consumer without payloads tells their size in.
const SIZE: &str = "Nats-Msg-Size";

/// The header that names the subject whose last sequence a write expects,
/// where that is not its own.
const EXPECTED_SUBJECT: &str = "Nats-Expected-Last-Subject-Sequence-Subject";

/// Why a [`NatsLog`] could not be opened, or failed a turn.
///
/// See [writes without an answer](crate::log#writes-without-an-answer) and
/// [one silo per stream](crate::log#one-silo-per-stream).
#[derive(Debug)]
#[non_exhaustive]
pub enum LogError {
    /// The stream could not be reached or created.
    Stream(CreateStreamError),
    /// A stream of that name exists that would break a promise of the log, by
    /// the setting named.
    Unsuitable(&'static str),
    /// The client is connected to a nats-server older than 2.14, which lacks
    /// what the log needs.
    OldServer,
    /// Another log was opened on the stream since, by another silo with the
    /// same settings or by this one. This log does not
    /// write while the mark of the other one is the last.
    TakenOver,
    /// The stream is no longer the one the channel knows, or the log's identity
    /// was [renewed](NatsLog::renew_identity). The channel has to ask for the
    /// [`Identity`] before anything else.
    Replaced,
    /// A message is larger than the servers take, or the key of its grain
    /// longer than [`LogConfig::max_key_len`]. Nothing of the [`Append`] was
    /// stored.
    TooLarge,
    /// The message at this sequence is not one a log writes.
    Unreadable(u64),
    /// An entry the stream listed cannot be read from it.
    Missing(u64),
    /// The servers did not answer in time.
    TimedOut,
    /// A request failed.
    Request(async_nats::Error),
}

impl fmt::Display for LogError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Stream(_) => f.write_str("opening the log's stream failed"),
            Self::Unsuitable(setting) => {
                write!(f, "the stream cannot hold a log because of its {setting}")
            }
            Self::OldServer => f.write_str("the log needs nats-server 2.14 or later"),
            Self::TakenOver => f.write_str("the log's stream was taken over by another silo"),
            Self::Replaced => f.write_str(
                "the log has a new identity: its stream was replaced or lost entries, or it was renewed",
            ),
            Self::TooLarge => f.write_str("a message or its key is too large for the log"),
            Self::Unreadable(at) => write!(f, "message {at} of the stream is not one of a log"),
            Self::Missing(at) => write!(f, "entry {at} of the log is missing from its stream"),
            Self::TimedOut => f.write_str("NATS did not answer the log in time"),
            Self::Request(_) => f.write_str("a request of the log failed"),
        }
    }
}

impl core::error::Error for LogError {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::Stream(error) => Some(error),
            Self::Request(error) => Some(&**error),
            Self::Unsuitable(_)
            | Self::OldServer
            | Self::TakenOver
            | Self::Replaced
            | Self::TooLarge
            | Self::Unreadable(_)
            | Self::Missing(_)
            | Self::TimedOut => None,
        }
    }
}

impl From<async_nats::Error> for LogError {
    fn from(error: async_nats::Error) -> Self {
        Self::Request(error)
    }
}

impl LogError {
    fn request(error: impl Into<async_nats::Error>) -> Self {
        Self::Request(error.into())
    }

    /// Whether trying again cannot help.
    const fn is_final(&self) -> bool {
        matches!(
            self,
            Self::TakenOver | Self::Unsuitable(_) | Self::OldServer | Self::Unreadable(_)
        )
    }
}

/// The stream that a log creates where there is none.
fn created(config: &LogConfig) -> stream::Config {
    stream::Config {
        name: config.stream.clone().into_owned(),
        subjects: vec![subjects(config)],
        num_replicas: config.replicas,
        allow_rollup: true,
        allow_atomic_publish: true,
        ..Default::default()
    }
}

/// The setting for which a stream cannot hold a log on `subjects`, if any.
fn unsuitable(config: &stream::Config, subjects: &str) -> Option<&'static str> {
    let persists = matches!(config.persist_mode, None | Some(PersistenceMode::Default));
    [
        (config.subjects == [subjects], "subjects"),
        (config.storage == StorageType::File, "storage"),
        (config.retention == RetentionPolicy::Limits, "retention"),
        (config.max_age.is_zero(), "max_age"),
        (config.max_messages <= 0, "max_msgs"),
        (config.max_bytes <= 0, "max_bytes"),
        (config.max_messages_per_subject <= 0, "max_msgs_per_subject"),
        (config.allow_atomic_publish, "allow_atomic"),
        (config.allow_rollup, "allow_rollup_hdrs"),
        (!config.allow_message_counter, "allow_msg_counter"),
        (!config.deny_delete, "deny_delete"),
        (!config.deny_purge, "deny_purge"),
        (!config.sealed, "sealed"),
        (!config.no_ack, "no_ack"),
        (persists, "persist_mode"),
        (config.mirror.is_none(), "mirror"),
        (config.sources.as_ref().is_none_or(Vec::is_empty), "sources"),
        (config.subject_transform.is_none(), "subject_transform"),
        (config.republish.is_none(), "republish"),
    ]
    .into_iter()
    .find_map(|(suits, setting)| (!suits).then_some(setting))
}

/// What `work` answers, if it does so within `limit`.
async fn within<T>(
    timer: &Timer,
    limit: Duration,
    work: impl Future<Output = Result<T, LogError>>,
) -> Result<T, LogError> {
    match select(pin!(work), timer.sleep(limit)).await {
        Either::Left((answer, _)) => answer,
        Either::Right(_) => Err(LogError::TimedOut),
    }
}

/// The [`LogApi`] grain on NATS: it keeps the messages of a persistent
/// channel in a `JetStream` stream until they are settled, so that they
/// outlive the silo. A silo pins one, serving the key `()`.
///
/// Every silo needs a stream of its own, see
/// [keeping a channel](crate::log#keeping-a-channel).
#[derive(teatro::LocalDispatch, teatro::Dispatch)]
pub struct NatsLog {
    jetstream: JetStream,
    stream: Stream,
    settings: LogConfig,
    timer: Timer,
    seed: Seed,
    /// How many values were drawn from the seed.
    draws: u64,
    fence: Fence,
    index: Index,
    /// Whether the index has to be built anew.
    stale: bool,
    /// The line and size of each message of the last append, while nobody
    /// knows whether it was stored.
    sent: Vec<(Line, usize)>,
    /// The id of the last batch.
    batch: String,
}

impl fmt::Debug for NatsLog {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NatsLog")
            .field("settings", &self.settings)
            .field("fence", &self.fence)
            .finish_non_exhaustive()
    }
}

impl Grain for NatsLog {
    type Interface = LogApi;
    type Error = LogError;
}

impl Pinned for NatsLog {}

impl NatsLog {
    /// Open the log, creating its stream if missing, and list its entries.
    /// Whoever had it open before cannot write to it any more.
    ///
    /// # Errors
    ///
    /// Fails if the stream cannot be reached, created or read, or if it
    /// exists with settings that would break a promise of the log.
    pub async fn open<B>(
        jetstream: &JetStream,
        binding: &B,
        config: &LogConfig,
        seed: Seed,
    ) -> Result<Self, LogError>
    where
        B: Binding + Clone + Send + Sync,
        B::Sleep: Send + 'static,
    {
        let timer = Timer::new(binding);
        let stream = within(&timer, config.request_timeout, async {
            let found = jetstream.get_stream(config.stream.as_ref()).await;
            if outdated(jetstream) {
                return Err(LogError::OldServer);
            }
            let stream = match found {
                Ok(stream) => stream,
                Err(_missing) => jetstream
                    .get_or_create_stream(created(config))
                    .await
                    .map_err(LogError::Stream)?,
            };
            if outdated(jetstream) {
                return Err(LogError::OldServer);
            }
            Ok(stream)
        })
        .await?;
        let last = stream.cached_info().state.last_sequence;
        let owner = Owner(seed.mix(Domain::Session, &[last, 0, 2]));
        let mut log = Self {
            jetstream: jetstream.clone(),
            stream,
            settings: config.clone(),
            timer,
            fence: Fence::new(owner, drawn(&seed, last, 0)),
            seed,
            draws: 1,
            index: Index::default(),
            stale: true,
            sent: Vec::new(),
            batch: String::new(),
        };
        log.ready().await?;
        Ok(log)
    }

    /// Draw a new identity for the log and keep it. See
    /// [renewing the identity](crate::log#renewing-the-identity).
    ///
    /// # Errors
    ///
    /// Fails if NATS does not confirm it: call it until it succeeds.
    pub async fn renew_identity(&mut self) -> Result<ChannelId, LogError> {
        self.fence.doubt();
        let channel = self.drawn(self.fence.mark());
        self.settle(Some(channel)).await?;
        Ok(channel)
    }

    fn drawn(&mut self, last: u64) -> ChannelId {
        self.draws = self.draws.saturating_add(1);
        drawn(&self.seed, last, self.draws)
    }

    /// End every doubt and list the entries if need be, for a channel that
    /// knows which log this is.
    async fn ready(&mut self) -> Result<(), LogError> {
        self.settle(None).await?;
        if !self.fence.is_told() {
            return Err(LogError::Replaced);
        }
        if self.stale {
            let listed = self.list().await;
            self.index = listed.inspect_err(|_| self.fence.doubt())?;
            self.stale = false;
        }
        Ok(())
    }

    /// Store a mark, if anything is in doubt: once that is done, what was
    /// sent before it is stored or never will be. It gives the log the
    /// identity `renewed`, if there is one.
    async fn settle(&mut self, renewed: Option<ChannelId>) -> Result<(), LogError> {
        let deadline = self.timer.now().saturating_add(self.settings.settle_for);
        let mut outranked = false;
        while self.fence.in_doubt() {
            let timer = self.timer.clone();
            let left = deadline.saturating_sub(timer.now());
            let limit = left.min(self.settings.request_timeout);
            // A try that the deadline cuts short says nothing of its own.
            if limit == self.settings.request_timeout {
                outranked = false;
            }
            match within(&timer, limit, self.mark(renewed, &mut outranked)).await {
                Ok(()) => {}
                Err(error) if error.is_final() => return Err(error),
                Err(_) if outranked && timer.now() >= deadline => return Err(LogError::TakenOver),
                Err(error) if timer.now() >= deadline => return Err(error),
                Err(_) => timer.sleep(self.settings.settle_every).await,
            }
        }
        Ok(())
    }

    /// Try once to store a mark, over the stream as some server says it is.
    /// Tells in `outranked` whether the last mark is another log's, though it
    /// is older than the own one.
    async fn mark(
        &mut self,
        renewed: Option<ChannelId>,
        outranked: &mut bool,
    ) -> Result<(), LogError> {
        let subject = entry::mark_subject(&self.settings.prefix);
        let last_mark = async {
            match self.stream.get_last_raw_message_by_subject(&subject).await {
                Ok(found) => Ok(Some(found)),
                Err(error) if error.kind() == LastRawMessageErrorKind::NoMessageFound => Ok(None),
                Err(error) => Err(LogError::request(error)),
            }
        };
        let info = self.stream.get_info().map_err(LogError::request);
        let (info, last_mark) = try_join(info, last_mark).await?;
        if let Some(setting) = unsuitable(&info.config, &subjects(&self.settings)) {
            return Err(LogError::Unsuitable(setting));
        }
        let last_mark = last_mark.map(|found| {
            let mark = entry::read_mark(&found.headers);
            let mark = mark.map_err(|_| LogError::Unreadable(found.sequence))?;
            Ok::<_, LogError>((found.sequence, mark))
        });
        let seen = Seen {
            last: info.state.last_sequence,
            mark: last_mark.transpose()?,
        };
        let appended = match self.fence.awaited(seen) {
            Some(at) => self.ends_batch(at).await?,
            None => false,
        };
        let drawn = self.drawn(seen.last);
        let proposed = self.fence.propose(seen, appended, drawn);
        *outranked = matches!(proposed, Err(Refusal::Stale));
        let mut proposal = proposed.map_err(|refusal| match refusal {
            Refusal::TakenOver => LogError::TakenOver,
            Refusal::Stale => LogError::request("the last mark is an older one of another log"),
        })?;
        if let Some(renewed) = renewed {
            proposal.mark.channel = renewed;
        }
        let mut headers = entry::write_mark(&proposal.mark);
        headers.insert(NATS_ROLLUP, "sub");
        headers.insert(NATS_EXPECTED_LAST_SEQUENCE, proposal.last.to_string());
        headers.insert(
            NATS_EXPECTED_LAST_SUBJECT_SEQUENCE,
            proposal.last_mark().to_string(),
        );
        let at = self.publish(subject, headers, Bytes::new()).await?;
        // No await from here on, so that a turn dropped half way leaves the
        // fence and the index as they belong together.
        let sent = mem::take(&mut self.sent);
        match self.fence.settled(&proposal, at).ok_or_else(misplaced)? {
            Found::Known => {}
            Found::Appended(first) => self.enter(first, sent),
            Found::Other => self.stale = true,
        }
        Ok(())
    }

    /// Whether the message at `position` belongs to the last batch sent.
    async fn ends_batch(&self, position: u64) -> Result<bool, LogError> {
        match self.stream.get_raw_message(position).await {
            Ok(found) => {
                let batch = found.headers.get(NATS_BATCH_ID);
                Ok(batch.is_some_and(|batch| batch.as_str() == self.batch))
            }
            Err(error) if error.kind() == RawMessageErrorKind::NoMessageFound => Ok(false),
            Err(error) => Err(LogError::request(error)),
        }
    }

    /// Store one message, or a batch by its last one. Answers its sequence.
    async fn publish(
        &self,
        subject: String,
        headers: HeaderMap,
        payload: Bytes,
    ) -> Result<u64, LogError> {
        let sent = self
            .jetstream
            .publish_with_headers(subject, headers, payload);
        let stored = sent.await.map_err(LogError::request)?;
        Ok(stored.await.map_err(LogError::request)?.sequence)
    }

    /// Send a batch, whose last message has the servers store it.
    async fn send(&self, batch: &[(String, HeaderMap, Bytes)]) -> Result<u64, LogError> {
        let (commit, staged) = batch.split_last().ok_or(LogError::TooLarge)?;
        let client = self.jetstream.client();
        for (subject, headers, payload) in staged.iter().cloned() {
            let sent = client.publish_with_headers(subject, headers, payload);
            sent.await.map_err(LogError::request)?;
        }
        let (subject, headers, payload) = commit.clone();
        self.publish(subject, headers, payload).await
    }

    fn enter(&mut self, first: u64, sent: Vec<(Line, usize)>) {
        for (at, (line, size)) in (first..).zip(sent) {
            self.index.insert(line, at, size);
        }
    }

    /// Every entry up to the last mark of this log. That one has to arrive,
    /// as the server that lists them may be behind the one that stored it.
    async fn list(&self) -> Result<Index, LogError> {
        let limit = self.settings.request_timeout;
        let mut messages = within(&self.timer, limit, async {
            let config = OrderedConfig {
                deliver_policy: DeliverPolicy::All,
                headers_only: true,
                ..Default::default()
            };
            let consumer = self.stream.create_consumer(config);
            let consumer = consumer.await.map_err(LogError::request)?;
            consumer.messages().await.map_err(LogError::request)
        })
        .await?;
        let mark = self.fence.mark();
        let subject = entry::mark_subject(&self.settings.prefix);
        let mut index = Index::default();
        loop {
            let next = async {
                let next = messages.next().await.ok_or("the list ended early");
                next.map_err(LogError::request)?.map_err(LogError::request)
            };
            let message = within(&self.timer, limit, next).await?;
            let at = message.info()?.stream_sequence;
            if at == mark {
                return Ok(index);
            }
            if at > mark {
                return Err(LogError::Missing(mark));
            }
            // An older mark, where the server is behind.
            if message.subject.as_str() == subject {
                continue;
            }
            let line = entry::line(&self.settings.prefix, &message.subject);
            let size = message
                .headers
                .as_ref()
                .map(|told| required(told, SIZE, decimal));
            let (Some(line), Some(Ok(size))) = (line, size) else {
                return Err(LogError::Unreadable(at));
            };
            index.insert(line, at, size);
        }
    }

    /// The entry of `subject` at `position`, as the leader of the stream has
    /// it.
    async fn entry(&self, subject: &str, position: u64) -> Result<Logged, LogError> {
        let found = async {
            let found = self.stream.get_raw_message(position).await;
            found.map_err(|error| {
                if error.kind() == RawMessageErrorKind::NoMessageFound {
                    LogError::Missing(position)
                } else {
                    LogError::request(error)
                }
            })
        };
        let found = within(&self.timer, self.settings.request_timeout, found).await?;
        if found.subject.as_str() != subject {
            return Err(LogError::Missing(position));
        }
        entry::read(position, &found.headers, found.payload.into())
            .map_err(|_| LogError::Unreadable(position))
    }

    async fn entries(&mut self, read: &Read) -> Result<Vec<Logged>, LogError> {
        self.ready().await?;
        let subject = entry::subject(&self.settings.prefix, &read.line);
        let found = futures_util::stream::iter(self.index.pick(read))
            .map(|position| self.entry(&subject, position))
            .buffered(self.settings.concurrent_reads.get())
            .try_collect()
            .await;
        if matches!(found, Err(LogError::Missing(_))) {
            self.stale = true;
            self.fence.doubt();
        }
        found
    }

    #[cfg_attr(
        feature = "tracing",
        tracing::instrument(
            target = "teatro::grain",
            level = "debug",
            name = "message_log",
            skip_all,
            err,
        )
    )]
    async fn identify(&mut self, Identify: Identify) -> Result<Identity, LogError> {
        self.settle(None).await?;
        Ok(self.fence.tell())
    }

    /// One atomic batch, which the servers store with its last message or not
    /// at all.
    #[cfg_attr(
        feature = "tracing",
        tracing::instrument(
            target = "teatro::grain",
            level = "debug",
            name = "message_log",
            skip_all,
            err,
        )
    )]
    async fn append(&mut self, append: Append) -> Result<Option<u64>, LogError> {
        let messages = append.messages;
        let Some(last) = messages.len().checked_sub(1) else {
            return Ok(None);
        };
        self.ready().await?;
        let count = u64::try_from(messages.len()).map_err(|_| LogError::TooLarge)?;
        self.draws = self.draws.saturating_add(1);
        let batch = format!("{}-{}", self.fence.owner(), self.draws);
        let expected = self.fence.last();
        let mark = self.fence.mark();
        let mark_subject = entry::mark_subject(&self.settings.prefix);
        let largest = self.jetstream.client().max_payload();
        let mut sent = Vec::with_capacity(messages.len());
        let mut batched = Vec::with_capacity(messages.len());
        for (at, message) in messages.into_iter().enumerate() {
            if message.line.key.len() > self.settings.max_key_len {
                return Err(LogError::TooLarge);
            }
            let mut headers = entry::write(message.message, message.expires);
            headers.insert(NATS_BATCH_ID, batch.as_str());
            headers.insert(NATS_BATCH_SEQUENCE, at.saturating_add(1).to_string());
            if at == 0 {
                headers.insert(NATS_EXPECTED_LAST_SEQUENCE, expected.to_string());
                headers.insert(NATS_EXPECTED_LAST_SUBJECT_SEQUENCE, mark.to_string());
                headers.insert(EXPECTED_SUBJECT, mark_subject.as_str());
            }
            if at == last {
                headers.insert(NATS_BATCH_COMMIT, NATS_BATCH_COMMIT_FINAL);
            }
            let size = message.payload.len();
            if wire_len(&headers).saturating_add(size) > largest {
                return Err(LogError::TooLarge);
            }
            let subject = entry::subject(&self.settings.prefix, &message.line);
            batched.push((subject, headers, Bytes::from(message.payload)));
            sent.push((message.line, size));
        }
        // From here on, a turn that ends early leaves the append in doubt.
        self.fence.append(count);
        self.sent = sent;
        self.batch = batch;
        // A leader answers a write before it is done with the mark that the
        // write expected, and may refuse the next one until then. It stored
        // nothing of that, so the batch may be sent again under the same id.
        let limit = self.settings.request_timeout;
        let deadline = self.timer.now().saturating_add(self.settings.settle_for);
        let attempt = || within(&self.timer, limit, self.send(&batched));
        let at = decided(&self.timer, deadline, self.settings.settle_every, attempt).await?;
        let first = self.fence.appended(at).ok_or_else(misplaced)?;
        let sent = mem::take(&mut self.sent);
        self.enter(first, sent);
        Ok(Some(first))
    }

    #[cfg_attr(
        feature = "tracing",
        tracing::instrument(
            target = "teatro::grain",
            level = "debug",
            name = "message_log",
            skip_all,
            err,
        )
    )]
    async fn lines(&mut self, lines: Lines) -> Result<LinePage, LogError> {
        self.ready().await?;
        Ok(self.index.page(lines.after.as_ref(), lines.limit))
    }

    /// Where an entry is missing, the index was wrong, and is built anew once.
    #[cfg_attr(
        feature = "tracing",
        tracing::instrument(
            target = "teatro::grain",
            level = "debug",
            name = "message_log",
            skip_all,
            err,
        )
    )]
    async fn read(&mut self, read: Read) -> Result<Vec<Logged>, LogError> {
        match self.entries(&read).await {
            Err(LogError::Missing(_)) => self.entries(&read).await,
            found => found,
        }
    }

    #[cfg_attr(
        feature = "tracing",
        tracing::instrument(
            target = "teatro::grain",
            level = "debug",
            name = "message_log",
            skip_all,
            err,
        )
    )]
    async fn forget(&mut self, forget: ForgetEntries) -> Result<(), LogError> {
        self.ready().await?;
        let ForgetEntries { line, positions } = forget;
        let (found, oldest) = self.index.within(&line, &positions);
        let Some(last) = found.last() else {
            return Ok(());
        };
        let subject = entry::subject(&self.settings.prefix, &line);
        if oldest {
            // A purge keeps the message at the sequence it is given.
            let purge = self
                .stream
                .purge()
                .filter(subject)
                .sequence(last.saturating_add(1))
                .into_future()
                .map_err(LogError::request);
            within(&self.timer, self.settings.request_timeout, purge).await?;
            self.index.remove(&line, &found);
            return Ok(());
        }
        for position in found {
            let delete = self.stream.delete_message(position);
            let delete = delete.map_err(LogError::request);
            let deleted = within(&self.timer, self.settings.request_timeout, delete).await;
            // It fails for a message that is gone already.
            if !matches!(deleted, Ok(true)) {
                match self.entry(&subject, position).await {
                    Err(LogError::Missing(_)) => {}
                    _ => return Err(deleted.err().unwrap_or(LogError::TimedOut)),
                }
            }
            self.index.remove(&line, &[position]);
        }
        Ok(())
    }
}

duplicate! {
    [
        handle_trait  maybe_send message         method;
        [LocalHandle] []         [Identify]      [identify];
        [LocalHandle] []         [Append]        [append];
        [LocalHandle] []         [Lines]         [lines];
        [LocalHandle] []         [Read]          [read];
        [LocalHandle] []         [ForgetEntries] [forget];
        [Handle]      [+ Send]   [Identify]      [identify];
        [Handle]      [+ Send]   [Append]        [append];
        [Handle]      [+ Send]   [Lines]         [lines];
        [Handle]      [+ Send]   [Read]          [read];
        [Handle]      [+ Send]   [ForgetEntries] [forget];
    ]
    impl<C> handle_trait<message, C> for NatsLog {
        fn handle(
            &mut self,
            msg: message,
            _: &mut C,
        ) -> impl Future<Output = Result<<message as Message>::Reply, LogError>> maybe_send {
            self.method(msg)
        }
    }
}

/// A server answered for a write with a sequence that it cannot have.
fn misplaced() -> LogError {
    LogError::request("a write was stored at an unexpected sequence")
}

fn subjects(config: &LogConfig) -> String {
    format!("{}.>", config.prefix)
}

fn drawn(seed: &Seed, last: u64, draws: u64) -> ChannelId {
    let draw = |part| seed.mix(Domain::Session, &[last, draws, part]);
    let mut channel = [0; 16];
    let (high, low) = channel.split_at_mut(8);
    high.copy_from_slice(&draw(0).to_be_bytes());
    low.copy_from_slice(&draw(1).to_be_bytes());
    ChannelId::from_bytes(channel)
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    fn config() -> LogConfig {
        LogConfig::builder().stream("log").build()
    }

    #[test]
    fn a_stream_as_the_log_creates_it_suits() {
        assert_eq!(unsuitable(&created(&config()), &subjects(&config())), None);
    }

    #[rstest]
    #[case("subjects", |it: &mut stream::Config| it.subjects.push("more".into()))]
    #[case("storage", |it: &mut stream::Config| it.storage = StorageType::Memory)]
    #[case("retention", |it: &mut stream::Config| it.retention = RetentionPolicy::WorkQueue)]
    #[case("max_age", |it: &mut stream::Config| it.max_age = Duration::from_secs(1))]
    #[case("max_msgs", |it: &mut stream::Config| it.max_messages = 1)]
    #[case("max_bytes", |it: &mut stream::Config| it.max_bytes = 1)]
    #[case("max_msgs_per_subject", |it: &mut stream::Config| it.max_messages_per_subject = 1)]
    #[case("allow_atomic", |it: &mut stream::Config| it.allow_atomic_publish = false)]
    #[case("allow_rollup_hdrs", |it: &mut stream::Config| it.allow_rollup = false)]
    #[case("allow_msg_counter", |it: &mut stream::Config| it.allow_message_counter = true)]
    #[case("deny_delete", |it: &mut stream::Config| it.deny_delete = true)]
    #[case("deny_purge", |it: &mut stream::Config| it.deny_purge = true)]
    #[case("sealed", |it: &mut stream::Config| it.sealed = true)]
    #[case("no_ack", |it: &mut stream::Config| it.no_ack = true)]
    #[case("persist_mode", |it: &mut stream::Config| it.persist_mode = Some(PersistenceMode::Async))]
    #[case("mirror", |it: &mut stream::Config| it.mirror = Some(stream::Source::default()))]
    #[case("sources", |it: &mut stream::Config| it.sources = Some(vec![stream::Source::default()]))]
    #[case("subject_transform", |it: &mut stream::Config| {
        it.subject_transform = Some(stream::SubjectTransform {
            source: "a".into(),
            destination: "b".into(),
        });
    })]
    #[case("republish", |it: &mut stream::Config| {
        it.republish = Some(stream::Republish {
            source: "a".into(),
            destination: "b".into(),
            headers_only: false,
        });
    })]
    fn a_stream_that_breaks_a_promise_does_not_suit(
        #[case] setting: &str,
        #[case] change: fn(&mut stream::Config),
    ) {
        let mut stream = created(&config());
        change(&mut stream);
        assert_eq!(unsuitable(&stream, &subjects(&config())), Some(setting));
    }
}
