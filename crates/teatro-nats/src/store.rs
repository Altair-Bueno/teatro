//! Grain state, kept in a `JetStream` key-value bucket.
//!
//! A [`NatsStore`] is one bucket that all silos open. It hands each silo one
//! [`StoreGrain`] for each stored type, and a [`ScanGrain`] where stored grains
//! have to be found. A grain's saved state follows it to whichever silo
//! activates it next: after a drain, a fence, a crash or an idle retirement
//! alike.
//!
//! What any store must do is told in
//! [`teatro::system::store`]. This page says what NATS makes different.
//!
//! # Opening a bucket
//!
//! [`NatsStore::open`] creates the bucket that [`StoreConfig::bucket`] names,
//! if it is missing. Hand the store to `host_stored`, as the
//! [silo of the crate page](crate#a-silo) does.
//!
//! ```no_run
//! # use async_nats::jetstream::Context;
//! # use teatro_nats::store::{BucketError, NatsStore, StoreConfig};
//! # use teatro_postcard::Postcard;
//! # use teatro_tokio::Tokio;
//! async fn open(js: &Context, binding: &Tokio) -> Result<NatsStore<Postcard>, BucketError> {
//!     let settings = StoreConfig::builder().bucket("shop-grains").replicas(3).build();
//!     NatsStore::open(js, binding, Postcard, &settings).await
//! }
//! ```
//!
//! An existing bucket keeps its own settings, and
//! [`replicas`](StoreConfig::replicas) is not applied to it. It is refused if
//! its entries expire, or if it does not allow message TTLs, without which the
//! marker of a cleared grain could not expire. Buckets made by hand, or by a
//! version of this crate that let markers stand for good, may lack them. Allow
//! them on the stream of the bucket, which is named `KV_` and the bucket:
//! `nats stream edit KV_teatro-grains --allow-msg-ttl`, or
//! [`update_stream`](async_nats::jetstream::Context::update_stream) with
//! `allow_message_ttl` set. They cannot be disallowed again. Markers already in
//! the bucket stay until their grain is saved again, or `nats kv compact`
//! removes them. Nothing else of a bucket made by hand is checked, such as its
//! storage or its size limits.
//!
//! # Finding stored grains
//!
//! To find grains without knowing their keys, pin
//! [`NatsStore::scanner`] next to the store grain, and ask it one
//! [`Scan`] for each page.
//!
//! ```no_run
//! # use core::num::NonZeroUsize;
//! # use serde::{Deserialize, Serialize};
//! # use teatro::grain::{Grain, GrainId, Virtual};
//! # use teatro::messaging::NoReply;
//! # use teatro::placement::Anywhere;
//! # use teatro::system::spawn::SpawnApi;
//! # use teatro::system::store::{Scan, ScanApi};
//! # use teatro_nats::store::{NatsStore, ScanGrain};
//! # use teatro_postcard::Postcard;
//! # use teatro_silo::binding::SendTask;
//! # use teatro_silo::host::{Host, HostConfig};
//! # use teatro_silo::lifecycle::Boot;
//! # use teatro_silo::silo::{Client, Silo, SiloConfig};
//! # use teatro_silo::{Standalone, shared};
//! # use teatro_tokio::Tokio;
//! # #[teatro::interface(name = "doc.counter", version = 1, key = u32, placement = Anywhere)]
//! # trait CounterApi {}
//! # #[derive(Default, Clone, Serialize, Deserialize, teatro::Dispatch)]
//! # struct Counter(u32);
//! # impl Grain for Counter {
//! #     type Interface = CounterApi;
//! #     type Error = NoReply;
//! # }
//! # impl Virtual for Counter {}
//! # struct Node {
//! #     binding: Tokio,
//! #     config: SiloConfig,
//! #     spawner: Host<SpawnApi<SendTask>, Self>,
//! #     found: Host<ScanApi<Counter>, Self>,
//! # }
//! # impl Silo for Node {
//! #     type Binding = Tokio;
//! #     type Flavor = teatro_silo::binding::Shared;
//! #     type Cluster = Standalone;
//! #     fn binding(&self) -> &Tokio {
//! #         &self.binding
//! #     }
//! #     fn config(&self) -> &SiloConfig {
//! #         &self.config
//! #     }
//! # }
//! # teatro_silo::routes!(Node {
//! #     SpawnApi<SendTask> => spawner,
//! #     ScanApi<Counter> => found,
//! # });
//! # teatro_silo::tasks!(Node {
//! #     pinned ScanGrain<Counter, Postcard>,
//! # });
//! // Where the silo is built, with `ScanApi<Counter> => found` in its routes.
//! fn scanner(boot: &mut Boot<Node>, store: &NatsStore<Postcard>) -> Host<ScanApi<Counter>, Node> {
//!     let grain: ScanGrain<Counter, Postcard> = store.scanner();
//!     shared::pin_all(boot, HostConfig::default(), grain)
//! }
//!
//! async fn busy(client: Client<Node>) -> Result<(), Box<dyn std::error::Error>> {
//!     let scanner = GrainId::<ScanApi<Counter>>::new(());
//!     let mut cursor = None;
//!     loop {
//!         let scan = Scan::new(NonZeroUsize::MIN.saturating_add(99), |counter: &Counter| {
//!             counter.0 > 10
//!         });
//!         let asked = client.request(&scanner, scan.after(cursor)).await;
//!         let page = asked.map_err(|undelivered| undelivered.error())?.reply().await?;
//!         println!("{:?}", page.ids);
//!         cursor = page.next;
//!         if cursor.is_none() {
//!             return Ok(());
//!         }
//!     }
//! }
//! ```
//!
//! A page reads the entries of the bucket in the order they were written,
//! through a consumer of its own, which it removes again. What the replica of
//! the consumer does not have yet, it asks the leader for, entry by entry, so
//! that no confirmed save is passed over. A turn dropped half way leaves the
//! consumer behind for [`StoreConfig::scan_inactive_threshold`]. Markers of
//! cleared grains count towards the limit of a page.
//!
//! A scan ends with the last entry written before its first page, so a grain
//! saved while it runs is left out if it was not read yet. A grain may be found
//! more than once, and by an older value: a replica may lag, and a bucket made
//! with a longer history keeps older values. A page fails its turn when
//! `JetStream` fails it, or after [`StoreConfig::scan_timeout`].
//!
//! # Entries and tags
//!
//! Every grain type shares the bucket. An entry is named after the fingerprint
//! of the grain's interface, which leaves out the version, and its key, encoded
//! with the codec and written in hex. Reading values written by an earlier
//! version of the grain is the codec's job.
//!
//! The [`ETag`] of a grain is the revision of its
//! entry. Revisions grow across the whole bucket and are never used twice, so a
//! tag never matches a grain cleared and saved again. A cleared grain leaves a
//! marker, which the server removes after [`StoreConfig::marker_ttl`]; nothing
//! is left of the grain then.
//!
//! A save or a clear told of a [`Conflict`]
//! may have met its own write: one that was stored although its answer said
//! otherwise is sent again, and refused.
//!
//! # Failures and cost
//!
//! Grains are read from the leader of the bucket. Reads of NATS buckets usually
//! go to any replica and may miss the latest write, which a grain moving to
//! another silo must not. So every load asks the leader, and every save waits
//! until the servers confirm it. One [`StoreGrain`] serves many grains of its
//! type at once.
//!
//! A turn that `JetStream` fails, or does not answer within the timeout of its
//! context, gets no reply. A write that timed out may still have happened.
//!
//! A saved grain is as durable as the NATS servers are configured to make it.
//! By default they confirm a write before flushing it, which they do every two
//! minutes. So saves confirmed since then may be lost when the machine of a
//! lone server fails, or those of several replicas at once. Keep replicas on
//! machines that do not fail together, and set the servers' `sync_interval` to
//! `always` where that is not enough; it makes writes much slower.
//!
//! # Servers
//!
//! `JetStream` must be on, and every server that keeps the bucket must be
//! nats-server 2.14 or later. Older ones may lose saves they confirmed: some
//! 2.11 releases erase a grain that is saved anew as its marker expires, and
//! replicas may expire markers each on its own and then refuse later writes.
//! Only the server the client is connected to is checked, as it does not tell
//! the version of the others.

use alloc::sync::Arc;
use core::fmt;
use core::future::Future;
use core::marker::PhantomData;
use core::num::NonZeroUsize;
use core::pin::pin;
use core::time::Duration;

use async_nats::jetstream::Context as JetStream;
use async_nats::jetstream::consumer::AckPolicy;
use async_nats::jetstream::consumer::Consumer;
use async_nats::jetstream::consumer::DeliverPolicy;
use async_nats::jetstream::consumer::pull;
use async_nats::jetstream::context::CreateKeyValueError;
use async_nats::jetstream::kv;
use async_nats::jetstream::kv::UpdateErrorKind;
use async_nats::jetstream::message::StreamMessage;
use async_nats::jetstream::stream::LastRawMessageErrorKind;
use async_nats::jetstream::stream::RawMessageErrorKind;
use bytes::Bytes;
use derive_where::derive_where;
use duplicate::duplicate;
use futures_util::StreamExt as _;
use futures_util::future::Either;
use futures_util::future::select;
use teatro::Activation;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::LocalDispatch;
use teatro::LocalQuery;
use teatro::Message;
use teatro::Pinned;
use teatro::Query;
use teatro::Virtual;
use teatro::runtime::Decode;
use teatro::runtime::Encode;
use teatro::runtime::Fingerprint;
use teatro::system::Clear;
use teatro::system::Conflict;
use teatro::system::ETag;
use teatro::system::Load;
use teatro::system::Save;
use teatro::system::Saved;
use teatro::system::Scan;
use teatro::system::ScanApi;
use teatro::system::ScanCursor;
use teatro::system::ScanPage;
use teatro::system::StoreApi;
use teatro_silo::Binding;

pub use crate::config::StoreConfig;
use crate::server::OPERATION;
use crate::server::decided;
use crate::server::outdated;
use crate::timer::Timer;
use crate::trace;
use crate::wire::encode;

/// Why the bucket of a [`NatsStore`] could not be opened.
///
/// See [opening a bucket](crate::store#opening-a-bucket).
#[derive(Debug)]
#[non_exhaustive]
pub enum BucketError {
    /// The bucket could not be reached or created.
    Create(CreateKeyValueError),
    /// A bucket of that name exists whose entries expire, so it would lose
    /// grains.
    Expiring,
    /// A bucket of that name exists that does not allow message TTLs, so
    /// the marker of a cleared grain could not expire. [Opening a
    /// bucket](crate::store#opening-a-bucket) says how to allow them.
    LastingMarkers,
    /// The client is connected to a nats-server older than 2.14, which may
    /// lose saved grains where the marker of a cleared one expires.
    OldServer,
}

impl fmt::Display for BucketError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Create(_) => "opening the bucket failed",
            Self::Expiring => "the entries of the bucket expire",
            Self::LastingMarkers => "the bucket does not allow message TTLs",
            Self::OldServer => "the bucket needs nats-server 2.14 or later",
        })
    }
}

impl core::error::Error for BucketError {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::Create(error) => Some(error),
            Self::Expiring | Self::LastingMarkers | Self::OldServer => None,
        }
    }
}

/// Why a store turn failed. The runtime reports it to the caller as
/// [`NoReply`](teatro::messaging::NoReply).
///
/// See [failures and cost](crate::store#failures-and-cost).
#[derive(Debug)]
#[non_exhaustive]
pub enum StoreError {
    /// `JetStream` failed the read or the write, or did not answer in time.
    /// A write that timed out may still have happened.
    JetStream(async_nats::Error),
    /// The codec could not encode the grain or its key within the
    /// configured length.
    Encode,
    /// The stored value is not a valid encoding of the grain.
    Decode,
    /// The cursor of a scan is none this store issued.
    Cursor,
}

impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::JetStream(_) => "JetStream failed the request",
            Self::Encode => "cannot encode the grain or its key",
            Self::Decode => "cannot decode the stored grain",
            Self::Cursor => "cannot read the cursor of the scan",
        })
    }
}

impl core::error::Error for StoreError {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::JetStream(error) => Some(&**error),
            Self::Encode | Self::Decode | Self::Cursor => None,
        }
    }
}

/// Where a scan reads on, as its cursor keeps it.
#[derive(Debug, Clone, Copy)]
struct Position {
    /// The sequence of the first entry of the next page.
    next: u64,
    /// The last sequence of the stream when the scan began, where it ends.
    /// Entries saved later have a live activation, and following them could
    /// go on for ever.
    end: u64,
}

impl TryFrom<&ScanCursor> for Position {
    type Error = StoreError;

    fn try_from(cursor: &ScanCursor) -> Result<Self, StoreError> {
        let parts = cursor.as_bytes().split_first_chunk::<8>();
        let (next, end) = parts.ok_or(StoreError::Cursor)?;
        let end = end.try_into().map_err(|_length| StoreError::Cursor)?;
        Ok(Self {
            next: u64::from_be_bytes(*next),
            end: u64::from_be_bytes(end),
        })
    }
}

impl From<Position> for ScanCursor {
    fn from(Position { next, end }: Position) -> Self {
        Self::new([next.to_be_bytes(), end.to_be_bytes()].concat())
    }
}

/// The subjects and values of the entries of a page that hold a grain, and
/// where the next page starts.
type Page = (Vec<(String, Bytes)>, Option<Position>);

struct Shared<D> {
    bucket: kv::Store,
    marker_ttl: Duration,
    codec: D,
    max_key_len: usize,
    max_encoded_len: usize,
    initial_buffer_len: usize,
    resend_every: Duration,
    resend_for: Duration,
    scan_timeout: Duration,
    scan_inactive_threshold: Duration,
    timer: Timer,
}

/// Grain state in a `JetStream` key-value bucket, shared by the silos that
/// open it. It hands out the store grains of a silo, and cloning it is cheap.
///
/// See [opening a bucket](crate::store#opening-a-bucket) for how to use it,
/// and [failures and cost](crate::store#failures-and-cost) for what a saved
/// grain survives.
#[derive_where(Clone)]
pub struct NatsStore<D> {
    shared: Arc<Shared<D>>,
}

impl<D> fmt::Debug for NatsStore<D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NatsStore")
            .field("bucket", &self.shared.bucket.name)
            .finish_non_exhaustive()
    }
}

impl<D> NatsStore<D> {
    /// Keep grains in the bucket `settings` name, creating it if missing,
    /// and encode them and their keys with `codec`. The store waits on the
    /// clock of `binding`, the one its silo runs on.
    ///
    /// See [opening a bucket](crate::store#opening-a-bucket).
    ///
    /// # Errors
    ///
    /// When `JetStream` cannot be reached or refuses to create the bucket,
    /// when the client's server is older than 2.14, or when the bucket
    /// exists and its entries expire or it does not allow message TTLs. A
    /// cluster electing the bucket's leader may fail for a moment: try
    /// again.
    pub async fn open<B>(
        jetstream: &JetStream,
        binding: &B,
        codec: D,
        settings: &StoreConfig,
    ) -> Result<Self, BucketError>
    where
        B: Binding + Clone + Send + Sync,
        B::Sleep: Send + 'static,
    {
        let marker_ttl = whole_seconds(settings.marker_ttl);
        let found = jetstream.get_key_value(settings.bucket.as_ref()).await;
        if outdated(jetstream) {
            return Err(BucketError::OldServer);
        }
        let bucket = match found {
            Ok(bucket) => bucket,
            Err(_missing) => jetstream
                .create_key_value(kv::Config {
                    bucket: settings.bucket.clone().into_owned(),
                    history: 1,
                    num_replicas: settings.replicas,
                    limit_markers: Some(marker_ttl),
                    ..Default::default()
                })
                .await
                .map_err(BucketError::Create)?,
        };
        if outdated(jetstream) {
            return Err(BucketError::OldServer);
        }
        let found = &bucket.stream.cached_info().config;
        if !found.max_age.is_zero() {
            return Err(BucketError::Expiring);
        }
        if !found.allow_message_ttl {
            return Err(BucketError::LastingMarkers);
        }
        Ok(Self {
            shared: Arc::new(Shared {
                bucket,
                marker_ttl,
                codec,
                max_key_len: settings.max_key_len,
                max_encoded_len: settings.max_encoded_len,
                initial_buffer_len: settings.initial_buffer_len,
                resend_every: settings.resend_every,
                resend_for: settings.resend_for,
                scan_timeout: settings.scan_timeout,
                scan_inactive_threshold: settings.scan_inactive_threshold,
                timer: Timer::new(binding),
            }),
        })
    }

    /// The store grain for virtual grains of type `G`, for the silo to pin
    /// for all keys.
    #[must_use]
    pub fn grain<G: Virtual>(&self) -> StoreGrain<G, D> {
        StoreGrain {
            shared: Arc::clone(&self.shared),
            grain: PhantomData,
        }
    }

    /// The grain finding the grains of type `G` that the store grain of
    /// [`grain`](Self::grain) stored, for the silo to pin next to it.
    #[must_use]
    pub fn scanner<G: Virtual>(&self) -> ScanGrain<G, D> {
        ScanGrain {
            shared: Arc::clone(&self.shared),
            grain: PhantomData,
        }
    }
}

impl<G: Virtual, D> teatro_silo::Scans<G> for NatsStore<D> {
    type Scanner = ScanGrain<G, D>;

    fn scanner(&self) -> ScanGrain<G, D> {
        Self::scanner::<G>(self)
    }
}

impl<G: Virtual, D> teatro_silo::Stores<G> for NatsStore<D> {
    type Grain = StoreGrain<G, D>;

    fn grain(&self) -> StoreGrain<G, D> {
        Self::grain::<G>(self)
    }
}

/// The [`StoreApi<G>`] grain of a [`NatsStore`]: one pinned instance per
/// silo serves every grain of type `G`, several at once.
///
/// See [failures and cost](crate::store#failures-and-cost).
#[derive(LocalDispatch, Dispatch)]
#[dispatch(reads)]
pub struct StoreGrain<G, D> {
    shared: Arc<Shared<D>>,
    grain: PhantomData<fn() -> G>,
}

impl<G, D> fmt::Debug for StoreGrain<G, D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StoreGrain")
            .field("bucket", &self.shared.bucket.name)
            .finish_non_exhaustive()
    }
}

impl<G: Virtual, D: 'static> Grain for StoreGrain<G, D> {
    type Interface = StoreApi<G>;
    type Error = StoreError;
}

impl<G: Virtual, D: 'static> Pinned for StoreGrain<G, D> {}

type KeyOf<G> = <<G as Grain>::Interface as GrainInterface>::Key;

/// The [`ScanApi<G>`] grain of a [`NatsStore`]: it finds the grains of type
/// `G` that the store grain of [`NatsStore::grain`] saved, in pages.
///
/// See [finding stored grains](crate::store#finding-stored-grains).
#[derive(LocalDispatch, Dispatch)]
#[dispatch(reads)]
pub struct ScanGrain<G, D> {
    shared: Arc<Shared<D>>,
    grain: PhantomData<fn() -> G>,
}

impl<G, D> fmt::Debug for ScanGrain<G, D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScanGrain")
            .field("bucket", &self.shared.bucket.name)
            .finish_non_exhaustive()
    }
}

impl<G: Virtual, D: 'static> Grain for ScanGrain<G, D> {
    type Interface = ScanApi<G>;
    type Error = StoreError;
}

impl<G: Virtual, D: 'static> Pinned for ScanGrain<G, D> {}

/// `ttl` as servers take it: in whole seconds, rounded up, and at least one.
fn whole_seconds(ttl: Duration) -> Duration {
    let whole = ttl
        .as_secs()
        .saturating_add(u64::from(ttl.subsec_nanos() > 0));
    Duration::from_secs(whole.max(1))
}

fn failed(error: impl Into<async_nats::Error>) -> StoreError {
    let error = error.into();
    trace::grain("reading or writing grain state", &error);
    StoreError::JetStream(error)
}

/// `step` of a page of a scan, unless `timeout` ends first.
async fn within<T>(
    step: impl Future<Output = Result<T, StoreError>>,
    timeout: &mut (impl Future<Output = ()> + Unpin),
) -> Result<T, StoreError> {
    match select(pin!(step), timeout).await {
        Either::Left((done, _)) => done,
        Either::Right(_) => Err(failed("the page of a scan timed out")),
    }
}

/// What a bucket holds under an entry.
enum Held {
    /// It was never written, or cleared and its marker expired.
    Nothing,
    /// The marker of a cleared grain, and its revision.
    Cleared(ETag),
    /// An encoded grain, and its revision.
    Value(Bytes, ETag),
}

impl<D> Shared<D> {
    fn entry<G: Virtual>(&self, key: &KeyOf<G>) -> Result<String, StoreError>
    where
        D: Encode<KeyOf<G>>,
    {
        let key = encode(&self.codec, key, self.initial_buffer_len, self.max_key_len)
            .ok_or(StoreError::Encode)?;
        let interface = Fingerprint::interface::<G::Interface>().get();
        Ok(format!("{interface:016x}.k{}", hex::encode(key)))
    }

    /// What the bucket's leader holds under `entry`.
    async fn read(&self, entry: &str) -> Result<Held, StoreError> {
        let subject = format!("{}{entry}", self.bucket.prefix);
        match self
            .bucket
            .stream
            .get_last_raw_message_by_subject(&subject)
            .await
        {
            Ok(found) if found.headers.get(OPERATION).is_some() => {
                Ok(Held::Cleared(ETag(found.sequence)))
            }
            Ok(found) => Ok(Held::Value(found.payload, ETag(found.sequence))),
            Err(error) => match error.kind() {
                LastRawMessageErrorKind::NoMessageFound => Ok(Held::Nothing),
                LastRawMessageErrorKind::InvalidSubject
                | LastRawMessageErrorKind::JetStream(_)
                | LastRawMessageErrorKind::Other => Err(failed(error)),
            },
        }
    }

    /// Read at most `limit` entries under `subjects` from `from` on, out of
    /// `consumer` and then from the leader. A consumer lives on one replica,
    /// which may lag, so only the leader ends a scan.
    async fn read_page(
        &self,
        consumer: &Consumer<pull::Config>,
        subjects: &str,
        Position { mut next, end }: Position,
        limit: NonZeroUsize,
    ) -> Result<Page, StoreError> {
        let mut held = Vec::new();
        let mut room = limit.get();
        let pending = consumer.cached_info().num_pending;
        if pending > 0 {
            let most = usize::try_from(pending).map_or(room, |pending| pending.min(room));
            let fetch = consumer.fetch().max_messages(most).messages().await;
            let mut messages = fetch.map_err(failed)?;
            let mut delivered = 0;
            while let Some(message) = messages.next().await {
                let message = message.map_err(failed)?;
                let info = message.info().map_err(failed)?;
                let sequence = info.stream_sequence;
                delivered += 1;
                if info.consumer_sequence != delivered {
                    return Err(failed("an entry of a page of a scan was lost"));
                }
                if sequence > end {
                    break;
                }
                // A replica that lags may start its consumer too early.
                if sequence < next {
                    continue;
                }
                let marker = message
                    .headers
                    .as_ref()
                    .and_then(|found| found.get(OPERATION));
                if marker.is_none() {
                    held.push((message.subject.to_string(), message.payload.clone()));
                }
                next = sequence + 1;
                room -= 1;
            }
        }
        while next <= end && room > 0 {
            let found = self.first_from(subjects, next).await?;
            let Some(found) = found.filter(|found| found.sequence <= end) else {
                return Ok((held, None));
            };
            if found.headers.get(OPERATION).is_none() {
                held.push((found.subject.to_string(), found.payload));
            }
            next = found.sequence + 1;
            room -= 1;
        }
        Ok((held, (next <= end).then_some(Position { next, end })))
    }

    /// The first entry under `subjects` from the sequence `from` on, as the
    /// bucket's leader has it.
    async fn first_from(
        &self,
        subjects: &str,
        from: u64,
    ) -> Result<Option<StreamMessage>, StoreError> {
        let stream = &self.bucket.stream;
        match stream
            .get_first_raw_message_by_subject(subjects, from)
            .await
        {
            Ok(found) => Ok(Some(found)),
            Err(error) => match error.kind() {
                RawMessageErrorKind::NoMessageFound => Ok(None),
                RawMessageErrorKind::InvalidSubject
                | RawMessageErrorKind::JetStream(_)
                | RawMessageErrorKind::Other => Err(failed(error)),
            },
        }
    }

    /// Read at most `limit` entries under `subjects`, from `from` or else
    /// from the first one.
    async fn page(
        &self,
        subjects: String,
        from: Option<Position>,
        limit: NonZeroUsize,
    ) -> Result<Page, StoreError> {
        let mut timeout = pin!(self.timer.sleep(self.scan_timeout));
        let start = async {
            let from = if let Some(from) = from {
                from
            } else {
                let info = self.bucket.stream.get_info().await.map_err(failed)?;
                Position {
                    next: 1,
                    end: info.state.last_sequence,
                }
            };
            if from.next > from.end {
                return Ok(None);
            }
            let consumer = pull::Config {
                deliver_policy: DeliverPolicy::ByStartSequence {
                    start_sequence: from.next,
                },
                ack_policy: AckPolicy::None,
                filter_subject: subjects.clone(),
                inactive_threshold: self.scan_inactive_threshold,
                memory_storage: true,
                ..Default::default()
            };
            let consumer = self.bucket.stream.create_consumer(consumer).await;
            Ok(Some((consumer.map_err(failed)?, from)))
        };
        let Some((consumer, from)) = within(start, &mut timeout).await? else {
            return Ok((Vec::new(), None));
        };
        let page = within(
            self.read_page(&consumer, &subjects, from, limit),
            &mut timeout,
        )
        .await;
        let name = &consumer.cached_info().name;
        if let Err(error) = self.bucket.stream.delete_consumer(name).await {
            trace::grain("removing the consumer of a scan", error);
        }
        page
    }

    /// Until when the writes made now are sent again while the servers
    /// refuse them as another one is undecided.
    fn deadline(&self) -> Duration {
        self.timer.now().saturating_add(self.resend_for)
    }

    /// Write `value` if the last revision of `entry` is still `expected`,
    /// which is zero for an entry holding nothing.
    async fn write(
        &self,
        entry: &str,
        value: Bytes,
        ETag(expected): ETag,
        deadline: Duration,
    ) -> Result<Result<ETag, Conflict>, StoreError> {
        let update = || self.bucket.update(entry, value.clone(), expected);
        match decided(&self.timer, deadline, self.resend_every, update).await {
            Ok(revision) => Ok(Ok(ETag(revision))),
            Err(error) if error.kind() == UpdateErrorKind::WrongLastRevision => Ok(Err(Conflict)),
            Err(error) => Err(failed(error)),
        }
    }

    async fn save(
        &self,
        entry: &str,
        value: Bytes,
        expected: Option<ETag>,
    ) -> Result<Result<ETag, Conflict>, StoreError> {
        let deadline = self.deadline();
        if let Some(expected) = expected {
            return self.write(entry, value, expected, deadline).await;
        }
        let created = self.write(entry, value.clone(), ETag(0), deadline).await?;
        if created.is_ok() {
            return Ok(created);
        }
        let held = self.read(entry).await?;
        self.start_over(entry, value, held, deadline).await
    }

    /// Save a new grain to an entry that was not empty, and then `held` this.
    /// A marker may expire before it is read and before it is written over,
    /// which is no conflict: the entry is empty then.
    async fn start_over(
        &self,
        entry: &str,
        value: Bytes,
        held: Held,
        deadline: Duration,
    ) -> Result<Result<ETag, Conflict>, StoreError> {
        match held {
            Held::Value(..) => return Ok(Err(Conflict)),
            Held::Cleared(marker) => {
                let replaced = self.write(entry, value.clone(), marker, deadline).await?;
                if replaced.is_ok() {
                    return Ok(replaced);
                }
            }
            Held::Nothing => {}
        }
        self.write(entry, value, ETag(0), deadline).await
    }

    /// Replace the grain with a marker that expires. It must be a purge:
    /// where a marker of another kind expires, servers write one of their
    /// own, which may erase a grain saved meanwhile. Expecting no grain, only
    /// look, as a load does.
    async fn clear(
        &self,
        entry: &str,
        expected: Option<ETag>,
    ) -> Result<Result<(), Conflict>, StoreError> {
        let Some(ETag(expected)) = expected else {
            return Ok(match self.read(entry).await? {
                Held::Nothing | Held::Cleared(_) => Ok(()),
                Held::Value(..) => Err(Conflict),
            });
        };
        let purge = || {
            self.bucket
                .purge_expect_revision_with_ttl(entry, expected, self.marker_ttl)
        };
        match decided(&self.timer, self.deadline(), self.resend_every, purge).await {
            Ok(()) => Ok(Ok(())),
            Err(error) if error.kind() == UpdateErrorKind::WrongLastRevision => Ok(Err(Conflict)),
            Err(error) => Err(failed(error)),
        }
    }
}

impl<G, D> StoreGrain<G, D>
where
    G: Virtual,
    D: Encode<G> + Decode<G> + Encode<KeyOf<G>>,
{
    async fn load(
        &self,
        entry: Result<String, StoreError>,
    ) -> Result<Option<(G, ETag)>, StoreError> {
        let entry = entry?;
        let shared = &*self.shared;
        match shared.read(&entry).await? {
            Held::Nothing | Held::Cleared(_) => Ok(None),
            Held::Value(value, tag) => {
                let grain = shared.codec.decode(&value);
                Ok(Some((grain.map_err(|_error| StoreError::Decode)?, tag)))
            }
        }
    }

    async fn save(
        &self,
        entry: Result<String, StoreError>,
        Save { grain, expected }: Save<G>,
    ) -> Result<Saved<G>, StoreError> {
        let entry = entry?;
        let shared = &*self.shared;
        let value = encode(
            &shared.codec,
            &grain,
            shared.initial_buffer_len,
            shared.max_encoded_len,
        )
        .ok_or(StoreError::Encode)?;
        let outcome = shared.save(&entry, value.into(), expected).await?;
        Ok(Saved { grain, outcome })
    }

    async fn clear(
        &self,
        entry: Result<String, StoreError>,
        Clear { expected, .. }: Clear<G>,
    ) -> Result<Result<(), Conflict>, StoreError> {
        let entry = entry?;
        self.shared.clear(&entry, expected).await
    }
}

duplicate! {
[
    query_trait maybe_send shared_bounds message binding method;
    [LocalQuery] [] [] [Load<G>] [_] [load(entry)];
    [LocalQuery] [] [] [Save<G>] [msg] [save(entry, msg)];
    [LocalQuery] [] [] [Clear<G>] [msg] [clear(entry, msg)];
    [Query] [+ Send] [G: Send, D: Send + Sync, C: Send,] [Load<G>] [_] [load(entry)];
    [Query] [+ Send] [G: Send, D: Send + Sync, C: Send,] [Save<G>] [msg] [save(entry, msg)];
    [Query] [+ Send] [G: Send, D: Send + Sync, C: Send,] [Clear<G>] [msg] [clear(entry, msg)];
]
impl<G, D, C> query_trait<message, C> for StoreGrain<G, D>
where
    G: Virtual,
    D: Encode<G> + Decode<G> + Encode<KeyOf<G>> + 'static,
    C: Activation<Interface = StoreApi<G>>,
    shared_bounds
{
    fn query(
        &self,
        binding: message,
        cx: &mut C,
    ) -> impl Future<Output = Result<<message as Message>::Reply, StoreError>> maybe_send {
        let entry = self.shared.entry::<G>(cx.id().key().key());
        self.method
    }
}}

impl<G, D> ScanGrain<G, D>
where
    G: Virtual,
    D: Decode<G> + Decode<KeyOf<G>>,
{
    async fn scan(&self, scan: Scan<G>) -> Result<ScanPage<G::Interface>, StoreError> {
        let from = scan.cursor().map(Position::try_from).transpose()?;
        let interface = Fingerprint::interface::<G::Interface>().get();
        let entries = format!("{}{interface:016x}.", self.shared.bucket.prefix);
        let (held, next) = self
            .shared
            .page(format!("{entries}*"), from, scan.limit())
            .await?;
        let ids = held
            .into_iter()
            .filter_map(|(subject, value)| {
                let entry = subject.strip_prefix(&entries);
                let found = entry
                    .ok_or(StoreError::Decode)
                    .and_then(|entry| self.found(&scan, entry, &value));
                found
                    .inspect_err(|_unreadable| {
                        trace::unreadable(<G::Interface as GrainInterface>::NAME);
                    })
                    .ok()
                    .flatten()
            })
            .collect();
        Ok(ScanPage {
            ids,
            next: next.map(ScanCursor::from),
        })
    }

    /// The id of the grain of one entry, if `scan` looks for it.
    fn found(
        &self,
        scan: &Scan<G>,
        entry: &str,
        value: &[u8],
    ) -> Result<Option<GrainId<G::Interface>>, StoreError> {
        let codec = &self.shared.codec;
        let grain: G = codec.decode(value).map_err(|_error| StoreError::Decode)?;
        if !scan.matches(&grain) {
            return Ok(None);
        }
        let key = entry
            .strip_prefix('k')
            .and_then(|key| hex::decode(key).ok());
        let key = key.ok_or(StoreError::Decode)?;
        let key = codec.decode(&key).map_err(|_error| StoreError::Decode)?;
        Ok(Some(GrainId::new(key)))
    }
}

duplicate! {
[
    query_trait maybe_send shared_bounds;
    [LocalQuery] [] [];
    [Query] [+ Send] [G: Send, D: Send + Sync, C: Send, KeyOf<G>: Send,];
]
impl<G, D, C> query_trait<Scan<G>, C> for ScanGrain<G, D>
where
    G: Virtual,
    D: Decode<G> + Decode<KeyOf<G>> + 'static,
    shared_bounds
{
    fn query(
        &self,
        msg: Scan<G>,
        _: &mut C,
    ) -> impl Future<Output = Result<ScanPage<G::Interface>, StoreError>> maybe_send {
        self.scan(msg)
    }
}}

#[cfg(test)]
mod tests {
    use alloc::sync::Arc;
    use core::time::Duration;

    use async_nats::jetstream;
    use futures_util::StreamExt as _;
    use rstest::rstest;
    use serde::Deserialize;
    use serde::Serialize;
    use teatro::Anywhere;
    use teatro::Grain;
    use teatro::NoReply;
    use teatro::Virtual;
    use teatro::system::Clear;
    use teatro::system::Conflict;
    use teatro::system::ETag;
    use teatro::system::Save;
    use teatro_fixtures::Nats;
    use teatro_fixtures::nats;
    use teatro_postcard::Postcard;
    use teatro_tokio::Tokio;

    use super::AckPolicy;
    use super::Consumer;
    use super::DeliverPolicy;
    use super::Held;
    use super::NatsStore;
    use super::NonZeroUsize;
    use super::Position;
    use super::ScanCursor;
    use super::Shared;
    use super::pull;
    use super::whole_seconds;
    use crate::golden::records;
    use crate::store::StoreConfig;

    #[test]
    fn markers_last_whole_seconds_of_at_least_one() {
        let millis = Duration::from_millis;
        for (asked, given) in [(0, 1_000), (1, 1_000), (1_001, 2_000), (3_000, 3_000)] {
            assert_eq!(whole_seconds(millis(asked)), millis(given), "{asked} ms");
        }
    }

    /// A scan returns where to go on, and the caller may hand that to a
    /// silo of another version, which then refuses it or skips and repeats
    /// grains.
    #[test]
    fn scan_cursors_keep_their_bytes() {
        let cursor = ScanCursor::from(Position {
            next: 0x0102_0304_0506_0708,
            end: 0x1112_1314_1516_1718,
        });

        insta::assert_snapshot!(hex::encode(cursor.as_bytes()));
    }

    #[teatro::interface(name = "nats.store.counter", version = 1, key = u32, placement = Anywhere)]
    trait CounterApi {}

    #[derive(Default, Serialize, Deserialize)]
    struct Counter(u64);

    impl Grain for Counter {
        type Interface = CounterApi;
        type Error = NoReply;
    }

    impl Virtual for Counter {}

    /// What the bucket holds once `count` was saved as grain 1, and cleared
    /// again if `clear` says so.
    async fn kept(server: &Nats, count: u64, clear: bool) -> String {
        let jetstream = jetstream::new(server.connect().await);
        let binding = Tokio::current().unwrap();
        let settings = StoreConfig::default();
        let store = NatsStore::open(&jetstream, &binding, Postcard, &settings).await;
        let store = store.unwrap();
        let grain = store.grain::<Counter>();
        let entry = || store.shared.entry::<Counter>(&1);
        let save = Save {
            grain: Counter(count),
            expected: None,
        };
        let tag = grain.save(entry(), save).await.unwrap().outcome.unwrap();
        if clear {
            let cleared = grain.clear(entry(), Clear::new(Some(tag))).await;
            assert_eq!(cleared.unwrap(), Ok(()));
        }
        records(
            server.connect().await,
            "KV_teatro-grains",
            "$KV.teatro-grains.",
            &[],
        )
        .await
    }

    /// Saved grains outlive every silo. A version that names the entry
    /// otherwise does not find them and starts each grain afresh, and one
    /// that reads the value otherwise cannot load them.
    #[rstest]
    #[tokio::test]
    async fn saved_grains_keep_their_entry(#[future(awt)] nats: Option<Nats>) {
        let Some(server) = nats else { return };

        insta::assert_snapshot!(kept(&server, 300, false).await);
    }

    /// A cleared grain leaves a marker until it expires. A version that does
    /// not read it as one takes the grain for saved with no bytes, and what
    /// comes of loading that is up to its codec.
    #[rstest]
    #[tokio::test]
    async fn cleared_grains_keep_their_marker(#[future(awt)] nats: Option<Nats>) {
        let Some(server) = nats else { return };

        insta::assert_snapshot!(kept(&server, 300, true).await);
    }

    async fn shared(server: &Nats) -> Arc<Shared<Postcard>> {
        let jetstream = jetstream::new(server.connect().await);
        let binding = Tokio::current().unwrap();
        let settings = StoreConfig::default();
        let store = NatsStore::open(&jetstream, &binding, Postcard, &settings).await;
        store.unwrap().shared
    }

    /// The entry is empty by the time a save, refused over a marker, reads
    /// it or writes over the marker it read.
    #[rstest]
    #[case::before_it_is_read(Held::Nothing)]
    #[case::before_it_is_written_over(Held::Cleared(ETag(1)))]
    #[tokio::test]
    async fn markers_expiring_under_a_save_are_no_conflict(
        #[future(awt)] nats: Option<Nats>,
        #[case] held: Held,
    ) {
        let Some(server) = nats else { return };
        let shared = shared(&server).await;
        let saved = shared.start_over("grain", "new".into(), held, shared.deadline());
        let saved = saved.await;
        let tag = saved.unwrap().unwrap();
        let found = shared.read("grain").await.unwrap();
        assert!(matches!(found, Held::Value(value, at) if value == "new" && at == tag));
    }

    /// Another silo saved the grain meanwhile.
    #[rstest]
    #[case::after_nothing(Held::Nothing)]
    #[case::after_a_marker(Held::Cleared(ETag(7)))]
    #[tokio::test]
    async fn starting_over_spares_what_another_silo_saved(
        #[future(awt)] nats: Option<Nats>,
        #[case] held: Held,
    ) {
        let Some(server) = nats else { return };
        let shared = shared(&server).await;
        let theirs = shared.save("grain", "theirs".into(), None).await;
        let theirs = theirs.unwrap().unwrap();
        let ours = shared.start_over("grain", "ours".into(), held, shared.deadline());
        let ours = ours.await;
        assert_eq!(ours.unwrap(), Err(Conflict));
        let found = shared.read("grain").await.unwrap();
        assert!(matches!(found, Held::Value(value, at) if value == "theirs" && at == theirs));
    }

    /// The subjects of the entries of [`entries`].
    fn subjects(shared: &Shared<Postcard>) -> String {
        format!("{}type.*", shared.bucket.prefix)
    }

    async fn entries(shared: &Shared<Postcard>, names: &[&str]) {
        for name in names {
            let entry = format!("type.{name}");
            let saved = shared.save(&entry, "grain".into(), None).await;
            saved.unwrap().unwrap();
        }
    }

    /// A consumer of the entries from the first one on.
    async fn consumer(shared: &Shared<Postcard>) -> Consumer<pull::Config> {
        let config = pull::Config {
            deliver_policy: DeliverPolicy::ByStartSequence { start_sequence: 1 },
            ack_policy: AckPolicy::None,
            filter_subject: subjects(shared),
            ..Default::default()
        };
        shared.bucket.stream.create_consumer(config).await.unwrap()
    }

    /// The names of the entries of a page, and where the next one starts.
    async fn page(
        shared: &Shared<Postcard>,
        consumer: &Consumer<pull::Config>,
        from: Position,
        limit: usize,
    ) -> (Vec<String>, Option<u64>) {
        let limit = NonZeroUsize::new(limit).unwrap();
        let subjects = subjects(shared);
        let page = shared.read_page(consumer, &subjects, from, limit);
        let (held, next) = page.await.unwrap();
        let prefix = format!("{}type.", shared.bucket.prefix);
        let names = held
            .iter()
            .map(|(subject, _)| subject.strip_prefix(&prefix).unwrap().to_owned());
        (names.collect(), next.map(|next| next.next))
    }

    /// A consumer lives on one replica, which may not have what the leader
    /// confirmed: here it was told of nothing.
    #[rstest]
    #[case::the_rest(10, &["a", "b", "c"], None)]
    #[case::up_to_the_limit(2, &["a", "b"], Some(3))]
    #[tokio::test]
    async fn a_consumer_behind_the_leader_does_not_end_a_scan(
        #[future(awt)] nats: Option<Nats>,
        #[case] limit: usize,
        #[case] held: &[&str],
        #[case] next: Option<u64>,
    ) {
        let Some(server) = nats else { return };
        let shared = shared(&server).await;
        let behind = consumer(&shared).await;
        entries(&shared, &["a", "b", "c"]).await;
        assert_eq!(behind.cached_info().num_pending, 0);
        let from = Position { next: 1, end: 3 };
        let (names, after) = page(&shared, &behind, from, limit).await;
        assert_eq!(
            (names, after),
            (held.iter().map(|n| (*n).to_owned()).collect(), next)
        );
    }

    /// A consumer of a replica that lags may start before what was asked.
    #[rstest]
    #[tokio::test]
    async fn entries_before_the_cursor_are_not_read_again(#[future(awt)] nats: Option<Nats>) {
        let Some(server) = nats else { return };
        let shared = shared(&server).await;
        entries(&shared, &["a", "b", "c"]).await;
        let early = consumer(&shared).await;
        let from = Position { next: 3, end: 3 };
        let found = page(&shared, &early, from, 10).await;
        assert_eq!(found, (vec!["c".to_owned()], None));
    }

    /// The consumer delivered an entry that never arrived at the page.
    #[rstest]
    #[tokio::test]
    async fn a_lost_delivery_fails_the_page(#[future(awt)] nats: Option<Nats>) {
        let Some(server) = nats else { return };
        let shared = shared(&server).await;
        entries(&shared, &["a", "b"]).await;
        let consumer = consumer(&shared).await;
        let mut first = consumer.fetch().max_messages(1).messages().await.unwrap();
        first.next().await.unwrap().unwrap();
        let from = Position { next: 1, end: 2 };
        let limit = NonZeroUsize::MIN;
        let subjects = subjects(&shared);
        let page = shared.read_page(&consumer, &subjects, from, limit);
        assert!(page.await.is_err());
    }
}
