use alloc::sync::Arc;
use core::fmt;
use core::future::Future;
use core::marker::PhantomData;

use async_nats::jetstream::Context as JetStream;
use async_nats::jetstream::context::CreateKeyValueError;
use async_nats::jetstream::kv;
use async_nats::jetstream::kv::UpdateErrorKind;
use async_nats::jetstream::stream::LastRawMessageErrorKind;
use bytes::Bytes;
use teatro::Activation;
use teatro::Grain;
use teatro::GrainInterface;
use teatro::Pinned;
use teatro::Virtual;
use teatro::runtime::Access;
use teatro::runtime::Decode;
use teatro::runtime::Dispatch;
use teatro::runtime::Encode;
use teatro::runtime::Fingerprint;
use teatro::runtime::LocalDispatch;
use teatro::runtime::Respond;
use teatro::system::Clear;
use teatro::system::Conflict;
use teatro::system::ETag;
use teatro::system::Load;
use teatro::system::Save;
use teatro::system::Saved;
use teatro::system::StoreApi;
use teatro::system::StoreRequest;

use crate::config::StoreConfig;
use crate::trace;
use crate::wire::encode;

/// The header telling a deleted entry's marker from a value.
const OPERATION: &str = "KV-Operation";

/// Why the bucket of a [`NatsStore`] could not be opened.
#[derive(Debug)]
#[non_exhaustive]
pub enum BucketError {
    /// The bucket could not be reached or created.
    Create(CreateKeyValueError),
    /// A bucket of that name exists whose entries expire, so it would lose
    /// grains.
    Expiring,
}

impl fmt::Display for BucketError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Create(_) => "opening the bucket failed",
            Self::Expiring => "the entries of the bucket expire",
        })
    }
}

impl core::error::Error for BucketError {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::Create(error) => Some(error),
            Self::Expiring => None,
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
    codec: D,
    max_key_len: usize,
    max_encoded_len: usize,
    initial_buffer_len: usize,
}

/// Grain state in a `JetStream` key-value bucket, handing out the store
/// grains of a silo. Silos opening the same bucket share it, so a grain
/// whose silo died is activated on another one with the state it saved.
/// Cloning the store is cheap.
///
/// Every grain type shares the bucket. A grain's entry is named after the
/// fingerprint of its interface, which leaves out the version, and its key,
/// encoded with the codec and written in hex. Reading values written by an
/// earlier version of the grain is the codec's job.
///
/// The [`ETag`] of a grain is the revision of its entry. Revisions grow
/// across the whole bucket, so a tag never matches a grain cleared and saved
/// again. A cleared grain leaves a marker in the bucket.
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
pub struct NatsStore<D> {
    shared: Arc<Shared<D>>,
}

impl<D> Clone for NatsStore<D> {
    fn clone(&self) -> Self {
        Self {
            shared: Arc::clone(&self.shared),
        }
    }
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
    /// and encode them and their keys with `codec`.
    ///
    /// # Errors
    ///
    /// When `JetStream` cannot be reached or refuses to create the bucket,
    /// or the bucket exists and its entries expire. A cluster electing the
    /// bucket's leader may fail for a moment: try again.
    pub async fn open(
        jetstream: &JetStream,
        codec: D,
        settings: &StoreConfig,
    ) -> Result<Self, BucketError> {
        let bucket = match jetstream.get_key_value(settings.bucket.as_ref()).await {
            Ok(bucket) => bucket,
            Err(_missing) => jetstream
                .create_key_value(kv::Config {
                    bucket: settings.bucket.clone().into_owned(),
                    history: 1,
                    num_replicas: settings.replicas,
                    ..Default::default()
                })
                .await
                .map_err(BucketError::Create)?,
        };
        if !bucket.stream.cached_info().config.max_age.is_zero() {
            return Err(BucketError::Expiring);
        }
        Ok(Self {
            shared: Arc::new(Shared {
                bucket,
                codec,
                max_key_len: settings.max_key_len,
                max_encoded_len: settings.max_encoded_len,
                initial_buffer_len: settings.initial_buffer_len,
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

/// The [`StoreApi<G>`] grain of a [`NatsStore`]: one pinned instance per
/// silo serves every grain of type `G`, several at once.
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

fn failed(error: impl Into<async_nats::Error>) -> StoreError {
    let error = error.into();
    trace::grain("reading or writing grain state", &error);
    StoreError::JetStream(error)
}

/// What a bucket holds under an entry.
enum Held {
    /// It was never written.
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

    /// Write `value` if the last revision of `entry` is still `expected`,
    /// which is zero for an entry never written.
    async fn write(
        &self,
        entry: &str,
        value: Bytes,
        ETag(expected): ETag,
    ) -> Result<Result<ETag, Conflict>, StoreError> {
        match self.bucket.update(entry, value, expected).await {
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
        if let Some(expected) = expected {
            return self.write(entry, value, expected).await;
        }
        let created = self.write(entry, value.clone(), ETag(0)).await?;
        if created.is_ok() {
            return Ok(created);
        }
        match self.read(entry).await? {
            Held::Cleared(marker) => self.write(entry, value, marker).await,
            Held::Nothing | Held::Value(..) => Ok(Err(Conflict)),
        }
    }

    async fn clear(&self, entry: &str, expected: ETag) -> Result<Result<(), Conflict>, StoreError> {
        match self
            .bucket
            .delete_expect_revision(entry, Some(expected.0))
            .await
        {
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
    async fn run<R>(
        &self,
        entry: Result<String, StoreError>,
        request: StoreRequest<G>,
        responder: &mut R,
    ) -> Result<(), StoreError>
    where
        R: Respond<Load<G>> + Respond<Save<G>> + Respond<Clear<G>>,
    {
        let entry = entry?;
        let shared = &*self.shared;
        match request {
            StoreRequest::Load(_) => {
                let loaded = match shared.read(&entry).await? {
                    Held::Nothing | Held::Cleared(_) => None,
                    Held::Value(value, tag) => {
                        let grain = shared.codec.decode(&value);
                        Some((grain.map_err(|_error| StoreError::Decode)?, tag))
                    }
                };
                Respond::<Load<G>>::respond(responder, loaded);
            }
            StoreRequest::Save(Save { grain, expected }) => {
                let value = encode(
                    &shared.codec,
                    &grain,
                    shared.initial_buffer_len,
                    shared.max_encoded_len,
                )
                .ok_or(StoreError::Encode)?;
                let outcome = shared.save(&entry, value.into(), expected).await?;
                Respond::<Save<G>>::respond(responder, Saved { grain, outcome });
            }
            StoreRequest::Clear(Clear { expected, .. }) => {
                let outcome = shared.clear(&entry, expected).await?;
                Respond::<Clear<G>>::respond(responder, outcome);
            }
        }
        Ok(())
    }
}

macro_rules! dispatch {
    ($dispatch:ident, [$($send:tt)*], [$($bounds:tt)*]) => {
        impl<G, D, C, R> $dispatch<C, R> for StoreGrain<G, D>
        where
            G: Virtual,
            D: Encode<G> + Decode<G> + Encode<KeyOf<G>> + 'static,
            C: Activation<Interface = StoreApi<G>>,
            R: Respond<Load<G>> + Respond<Save<G>> + Respond<Clear<G>>,
            $($bounds)*
        {
            fn access(_: &StoreRequest<G>) -> Access {
                Access::Read
            }

            fn dispatch(
                &mut self,
                request: StoreRequest<G>,
                cx: &mut C,
                responder: &mut R,
            ) -> impl Future<Output = Result<(), StoreError>> $($send)* {
                let entry = self.shared.entry::<G>(cx.id().key().key());
                self.run(entry, request, responder)
            }

            fn query(
                &self,
                request: StoreRequest<G>,
                cx: &mut C,
                responder: &mut R,
            ) -> impl Future<Output = Result<Result<(), StoreError>, StoreRequest<G>>> $($send)* {
                let entry = self.shared.entry::<G>(cx.id().key().key());
                async move { Ok(self.run(entry, request, responder).await) }
            }
        }
    };
}

dispatch!(LocalDispatch, [], []);
dispatch!(Dispatch, [+ Send], [G: Send, D: Send + Sync, C: Send, R: Send,]);
