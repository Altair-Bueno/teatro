use alloc::sync::Arc;
use core::fmt;
use core::future::Future;
use core::marker::PhantomData;
use core::time::Duration;

use async_nats::jetstream::Context as JetStream;
use async_nats::jetstream::context::CreateKeyValueError;
use async_nats::jetstream::kv;
use async_nats::jetstream::kv::UpdateErrorKind;
use async_nats::jetstream::stream::LastRawMessageErrorKind;
use bytes::Bytes;
use derive_where::derive_where;
use duplicate::duplicate;
use teatro::Activation;
use teatro::Dispatch;
use teatro::Grain;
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
use teatro::system::StoreApi;
use teatro_silo::Binding;

use crate::config::StoreConfig;
use crate::server::OPERATION;
use crate::server::decided;
use crate::server::outdated;
use crate::timer::Timer;
use crate::trace;
use crate::wire::encode;

/// Why the bucket of a [`NatsStore`] could not be opened.
#[derive(Debug)]
#[non_exhaustive]
pub enum BucketError {
    /// The bucket could not be reached or created.
    Create(CreateKeyValueError),
    /// A bucket of that name exists whose entries expire, so it would lose
    /// grains.
    Expiring,
    /// A bucket of that name exists that does not allow message TTLs, so
    /// the marker of a cleared grain could not expire. [`NatsStore::open`]
    /// says how to change that.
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
/// [`NoReply`](teatro::NoReply).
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
}

impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::JetStream(_) => "JetStream failed the request",
            Self::Encode => "cannot encode the grain or its key",
            Self::Decode => "cannot decode the stored grain",
        })
    }
}

impl core::error::Error for StoreError {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::JetStream(error) => Some(&**error),
            Self::Encode | Self::Decode => None,
        }
    }
}

struct Shared<D> {
    bucket: kv::Store,
    marker_ttl: Duration,
    codec: D,
    max_key_len: usize,
    max_encoded_len: usize,
    initial_buffer_len: usize,
    resend_every: Duration,
    resend_for: Duration,
    timer: Timer,
}

/// Grain state in a `JetStream` key-value bucket, handing out the store
/// grains of a silo. Silos opening the same bucket share it, so a grain
/// whose silo died is activated on another one with the state it saved.
/// Cloning the store is cheap.
///
/// Silos that open the same bucket all see its entries, so a grain's state
/// follows it to whichever silo activates it next: after a drain, a fence, a
/// crash or an idle retirement alike.
///
/// Every grain type shares the bucket. A grain's entry is named after the
/// fingerprint of its interface, which leaves out the version, and its key,
/// encoded with the codec and written in hex. Reading values written by an
/// earlier version of the grain is the codec's job.
///
/// A save or a clear told of a [`Conflict`] may have met its own write: one
/// that was stored although its answer said otherwise is sent again, and
/// refused.
///
/// The [`ETag`] of a grain is the revision of its entry. Revisions grow
/// across the whole bucket and are never used twice, so a tag never matches
/// a grain cleared and saved again. A cleared grain leaves a marker in the
/// bucket, which the server removes after
/// [`StoreConfig::marker_ttl`]; nothing is left of the grain then.
///
/// Grains are read from the bucket's leader. Reads of NATS buckets usually
/// go to any replica and may miss the latest write, which a grain moving to
/// another silo must not.
///
/// A saved grain is as durable as the NATS servers are configured to make
/// it. By default they confirm a write before flushing it, which they do
/// every two minutes, so saves confirmed since may be lost when the machine
/// of a lone server fails, or those of several replicas at once. Keep
/// replicas on machines that do not fail together, and set the servers'
/// `sync_interval` to `always` where that is not enough; it makes writes
/// much slower.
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
    /// A bucket created by hand, or by a version of this crate that let
    /// markers stand for good, may not allow message TTLs, and is refused.
    /// Allow them on its stream, named `KV_` and the bucket, and it opens
    /// with the grains it holds: `nats stream edit KV_teatro-grains
    /// --allow-msg-ttl`, or
    /// [`update_stream`](async_nats::jetstream::Context::update_stream) with
    /// `allow_message_ttl` set. They cannot be disallowed again. Markers
    /// already in the bucket stay until their grain is saved again, or
    /// `nats kv compact` removes them.
    ///
    /// Every nats-server that keeps the bucket must be 2.14 or later. Older
    /// ones may lose saves they confirmed: some 2.11 releases erase a grain
    /// that is saved anew as its marker expires, and replicas may expire
    /// markers each on its own and then refuse later writes. Only the server
    /// the client is connected to is checked, as it does not tell the
    /// version of the others.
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
}

impl<G: Virtual, D> teatro_silo::Stores<G> for NatsStore<D> {
    type Grain = StoreGrain<G, D>;

    fn grain(&self) -> StoreGrain<G, D> {
        Self::grain::<G>(self)
    }
}

/// The [`StoreApi<G>`] grain of a [`NatsStore`]: one pinned instance per
/// silo serves every grain of type `G`, several at once.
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
    /// own, which may erase a grain saved meanwhile.
    async fn clear(&self, entry: &str, expected: ETag) -> Result<Result<(), Conflict>, StoreError> {
        let purge = || {
            self.bucket
                .purge_expect_revision_with_ttl(entry, expected.0, self.marker_ttl)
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

#[cfg(test)]
mod tests {
    use alloc::sync::Arc;
    use core::time::Duration;

    use async_nats::jetstream;
    use rstest::rstest;
    use teatro::runtime::Postcard;
    use teatro::system::Conflict;
    use teatro::system::ETag;
    use teatro_fixtures::Nats;
    use teatro_fixtures::nats;
    use teatro_tokio::Tokio;

    use super::Held;
    use super::NatsStore;
    use super::Shared;
    use super::whole_seconds;
    use crate::StoreConfig;

    #[test]
    fn markers_last_whole_seconds_of_at_least_one() {
        let millis = Duration::from_millis;
        for (asked, given) in [(0, 1_000), (1, 1_000), (1_001, 2_000), (3_000, 3_000)] {
            assert_eq!(whole_seconds(millis(asked)), millis(given), "{asked} ms");
        }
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
}
