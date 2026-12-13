//! Durable [`StoreApi`] grains backed by SQLite through [`turso`].
//!
//! A [`TursoStore`] is a shared handle to one turso connection and a codec.
//! It hands out one [`StoreGrain`] per stored grain type `G`: a
//! [`Pinned`] grain that a silo creates once and that serves every key of
//! [`StoreApi<G>`], learning which grain a turn is about from its context's
//! [`Activation`] id.
//!
//! Every grain type shares one table, `teatro_grains`, keyed by the
//! [`Fingerprint`] of the stored grain's interface and the key encoded with
//! the codec. The fingerprint leaves out the interface version, so stored
//! values survive version bumps; reading values written by an earlier
//! version of `G` is the codec's job.
//!
//! Saves and clears are single conditional statements, so the compare and
//! set on the [`ETag`] is atomic. A turso connection fails statements that
//! step on it from several threads at once, so every grain of a store runs
//! its statements one at a time through an executor-agnostic async lock. A
//! cleared grain leaves a tombstone row whose tag keeps counting, so a tag
//! handed out before a clear never matches a grain saved after it.
//!
//! The crate spawns nothing and owns no executor: every operation is a
//! future the silo's runtime polls.

extern crate alloc;

use alloc::sync::Arc;
use alloc::vec;
use alloc::vec::Vec;
use core::error::Error;
use core::fmt;
use core::future::{Future, ready};
use core::marker::PhantomData;

use async_lock::{Mutex, MutexGuard};
use teatro_core::runtime::{
    Access, Codec, Decode, Dispatch, Encode, Fingerprint, LocalDispatch, Respond,
};
use teatro_core::{Activation, Grain, GrainInterface, Pinned, Virtual};
use teatro_system::{Clear, Conflict, ETag, Load, Save, Saved, StoreApi, StoreRequest};
use turso::{Builder, Connection, IntoParams, Row, Value};

/// Largest encoded grain or key a store accepts unless configured otherwise
/// with [`TursoStore::with_max_encoded_len`]: 1 MiB.
pub const DEFAULT_MAX_ENCODED_LEN: usize = 1 << 20;

const INITIAL_BUFFER_LEN: usize = 256;

const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS teatro_grains (\
    interface INTEGER NOT NULL, \
    key BLOB NOT NULL, \
    value BLOB, \
    etag INTEGER NOT NULL, \
    PRIMARY KEY (interface, key))";

const LOAD: &str = "SELECT value, etag FROM teatro_grains WHERE interface = ?1 AND key = ?2";

const INSERT: &str = "INSERT INTO teatro_grains (interface, key, value, etag) \
    VALUES (?1, ?2, ?3, 1) \
    ON CONFLICT (interface, key) DO UPDATE \
    SET value = excluded.value, etag = teatro_grains.etag + 1 \
    WHERE teatro_grains.value IS NULL \
    RETURNING etag";

const UPDATE: &str = "UPDATE teatro_grains SET value = ?3, etag = etag + 1 \
    WHERE interface = ?1 AND key = ?2 AND etag = ?4 AND value IS NOT NULL \
    RETURNING etag";

const CLEAR: &str = "UPDATE teatro_grains SET value = NULL, etag = etag + 1 \
    WHERE interface = ?1 AND key = ?2 AND etag = ?3 AND value IS NOT NULL \
    RETURNING etag";

/// Why a store turn failed. The runtime reports it to the caller as
/// [`NoReply`](teatro_core::NoReply).
#[derive(Debug)]
#[non_exhaustive]
pub enum StoreError<E> {
    /// The database refused or failed the statement.
    Database(turso::Error),
    /// The codec could not encode the grain or its key within the
    /// configured maximum length.
    Encode(E),
    /// The stored value is not a valid encoding of the grain.
    Decode(E),
    /// A stored row does not have the shape this crate writes.
    Malformed,
}

impl<E: fmt::Display> fmt::Display for StoreError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Database(e) => write!(f, "database error: {e}"),
            Self::Encode(e) => write!(f, "cannot encode grain: {e}"),
            Self::Decode(e) => write!(f, "cannot decode stored grain: {e}"),
            Self::Malformed => f.write_str("malformed stored row"),
        }
    }
}

impl<E: Error + 'static> Error for StoreError<E> {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Database(e) => Some(e),
            Self::Encode(e) | Self::Decode(e) => Some(e),
            Self::Malformed => None,
        }
    }
}

impl<E> From<turso::Error> for StoreError<E> {
    fn from(e: turso::Error) -> Self {
        Self::Database(e)
    }
}

struct Shared<D> {
    connection: Mutex<Connection>,
    codec: D,
}

/// Shared handle to a turso connection and the codec that encodes grains
/// and keys. Cloning it is cheap; every clone uses the same connection.
pub struct TursoStore<D> {
    shared: Arc<Shared<D>>,
    max_encoded_len: usize,
}

impl<D> Clone for TursoStore<D> {
    fn clone(&self) -> Self {
        Self {
            shared: Arc::clone(&self.shared),
            max_encoded_len: self.max_encoded_len,
        }
    }
}

impl<D> fmt::Debug for TursoStore<D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TursoStore")
            .field("max_encoded_len", &self.max_encoded_len)
            .finish_non_exhaustive()
    }
}

impl<D> TursoStore<D> {
    /// Open a fresh in-memory database, lost when the last handle drops.
    ///
    /// # Errors
    ///
    /// Fails if the database cannot be created.
    pub async fn memory(codec: D) -> Result<Self, turso::Error> {
        Self::open(":memory:", codec).await
    }

    /// Open the database file at `path`, creating it if needed;
    /// `":memory:"` opens an in-memory database.
    ///
    /// # Errors
    ///
    /// Fails if the database cannot be opened or its table created.
    pub async fn open(path: &str, codec: D) -> Result<Self, turso::Error> {
        let database = Builder::new_local(path).build().await?;
        Self::new(database.connect()?, codec).await
    }

    /// Use an existing connection, creating the grains table if missing.
    ///
    /// The store must be the connection's only user: a clone of it used
    /// elsewhere bypasses the store's lock and can fail store turns while
    /// both step at once. Use [`connection`](Self::connection) instead.
    ///
    /// # Errors
    ///
    /// Fails if the table cannot be created.
    pub async fn new(connection: Connection, codec: D) -> Result<Self, turso::Error> {
        connection.execute(SCHEMA, ()).await?;
        Ok(Self {
            shared: Arc::new(Shared {
                connection: Mutex::new(connection),
                codec,
            }),
            max_encoded_len: DEFAULT_MAX_ENCODED_LEN,
        })
    }

    /// Accept encoded grains and keys of up to `len` bytes.
    ///
    /// Encoding starts with a small buffer and doubles it after each failure
    /// until it reaches `len`, because a codec cannot report the size it
    /// needs.
    #[must_use]
    pub const fn with_max_encoded_len(mut self, len: usize) -> Self {
        self.max_encoded_len = len;
        self
    }

    /// Lock the connection that grains are stored through. Store turns wait
    /// until the returned guard is dropped.
    pub async fn connection(&self) -> MutexGuard<'_, Connection> {
        self.shared.connection.lock().await
    }

    async fn query_one(
        &self,
        sql: &str,
        params: impl IntoParams,
    ) -> Result<Option<Row>, turso::Error> {
        let connection = self.connection().await;
        let mut rows = connection.query(sql, params).await?;
        let first = rows.next().await?;
        if first.is_some() {
            while rows.next().await?.is_some() {}
        }
        Ok(first)
    }

    /// The store grain for virtual grains of type `G`.
    #[must_use]
    pub fn grain<G: Virtual>(&self) -> StoreGrain<G, D> {
        StoreGrain {
            store: self.clone(),
            grain: PhantomData,
        }
    }

    fn encode<T: ?Sized>(&self, value: &T) -> Result<Vec<u8>, StoreError<D::Error>>
    where
        D: Encode<T>,
    {
        let mut buf = vec![0; INITIAL_BUFFER_LEN.min(self.max_encoded_len)];
        loop {
            match self.shared.codec.encode(value, &mut buf) {
                Ok(len) => {
                    buf.truncate(len);
                    return Ok(buf);
                }
                Err(e) if buf.len() >= self.max_encoded_len => return Err(StoreError::Encode(e)),
                Err(_) => {
                    let len = buf.len().saturating_mul(2).clamp(1, self.max_encoded_len);
                    buf.resize(len, 0);
                }
            }
        }
    }
}

/// The [`StoreApi<G>`] grain of a [`TursoStore`]: one pinned instance per
/// silo serves every grain of type `G`.
///
/// Its context must implement [`Activation`] for [`StoreApi<G>`]: the key of
/// the running activation is the id of the grain to load, save or clear.
/// Every request runs as a write turn.
pub struct StoreGrain<G, D> {
    store: TursoStore<D>,
    grain: PhantomData<fn() -> G>,
}

impl<G, D> fmt::Debug for StoreGrain<G, D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StoreGrain")
            .field("store", &self.store)
            .finish_non_exhaustive()
    }
}

impl<G: Virtual, D: Codec + 'static> Grain for StoreGrain<G, D> {
    type Interface = StoreApi<G>;
    type Error = StoreError<D::Error>;
}

impl<G: Virtual, D: Codec + 'static> Pinned for StoreGrain<G, D> {}

type KeyOf<G> = <<G as Grain>::Interface as GrainInterface>::Key;

const fn interface_of<G: Virtual>() -> i64 {
    Fingerprint::interface::<G::Interface>().get().cast_signed()
}

fn etag_of<E>(value: &Value) -> Result<ETag, StoreError<E>> {
    match value {
        Value::Integer(tag) => u64::try_from(*tag)
            .map(ETag)
            .map_err(|_| StoreError::Malformed),
        Value::Null | Value::Real(_) | Value::Text(_) | Value::Blob(_) => {
            Err(StoreError::Malformed)
        }
    }
}

impl<G, D> StoreGrain<G, D>
where
    G: Virtual,
    D: Codec + Encode<G> + Decode<G> + Encode<KeyOf<G>> + 'static,
{
    fn key<C: Activation<Interface = StoreApi<G>>>(
        &self,
        cx: &C,
    ) -> Result<Vec<u8>, StoreError<D::Error>> {
        self.store.encode(cx.id().key().key())
    }

    async fn load(&self, key: Vec<u8>) -> Result<Option<(G, ETag)>, StoreError<D::Error>> {
        let row = self
            .store
            .query_one(LOAD, (interface_of::<G>(), key))
            .await?;
        let Some(row) = row else {
            return Ok(None);
        };
        let value = match row.get_value(0)? {
            Value::Null => return Ok(None),
            Value::Blob(bytes) => bytes,
            Value::Integer(_) | Value::Real(_) | Value::Text(_) => {
                return Err(StoreError::Malformed);
            }
        };
        let tag = etag_of(&row.get_value(1)?)?;
        let grain = self
            .store
            .shared
            .codec
            .decode(&value)
            .map_err(StoreError::Decode)?;
        Ok(Some((grain, tag)))
    }

    async fn save(&self, key: Vec<u8>, save: Save<G>) -> Result<Saved<G>, StoreError<D::Error>> {
        let Save { grain, expected } = save;
        let value = self.store.encode(&grain)?;
        let row = match expected {
            None => {
                self.store
                    .query_one(INSERT, (interface_of::<G>(), key, value))
                    .await?
            }
            Some(ETag(tag)) => {
                let Ok(tag) = i64::try_from(tag) else {
                    return Ok(Saved {
                        grain,
                        outcome: Err(Conflict),
                    });
                };
                self.store
                    .query_one(UPDATE, (interface_of::<G>(), key, value, tag))
                    .await?
            }
        };
        let outcome = match row {
            Some(row) => Ok(etag_of(&row.get_value(0)?)?),
            None => Err(Conflict),
        };
        Ok(Saved { grain, outcome })
    }

    async fn clear(
        &self,
        key: Vec<u8>,
        Clear { expected, .. }: Clear<G>,
    ) -> Result<Result<(), Conflict>, StoreError<D::Error>> {
        let Ok(tag) = i64::try_from(expected.0) else {
            return Ok(Err(Conflict));
        };
        let row = self
            .store
            .query_one(CLEAR, (interface_of::<G>(), key, tag))
            .await?;
        Ok(row.map(|_| ()).ok_or(Conflict))
    }

    async fn run<R>(
        &self,
        request: StoreRequest<G>,
        key: Result<Vec<u8>, StoreError<D::Error>>,
        responder: &mut R,
    ) -> Result<(), StoreError<D::Error>>
    where
        R: Respond<Load<G>> + Respond<Save<G>> + Respond<Clear<G>>,
    {
        let key = key?;
        match request {
            StoreRequest::Load(_) => {
                let reply = self.load(key).await?;
                Respond::<Load<G>>::respond(responder, reply);
            }
            StoreRequest::Save(save) => {
                let reply = self.save(key, save).await?;
                Respond::<Save<G>>::respond(responder, reply);
            }
            StoreRequest::Clear(clear) => {
                let reply = self.clear(key, clear).await?;
                Respond::<Clear<G>>::respond(responder, reply);
            }
        }
        Ok(())
    }
}

impl<G, D, C, R> LocalDispatch<C, R> for StoreGrain<G, D>
where
    G: Virtual,
    D: Codec + Encode<G> + Decode<G> + Encode<KeyOf<G>> + 'static,
    C: Activation<Interface = StoreApi<G>>,
    R: Respond<Load<G>> + Respond<Save<G>> + Respond<Clear<G>>,
{
    fn access(_: &StoreRequest<G>) -> Access {
        Access::Write
    }

    fn dispatch(
        &mut self,
        request: StoreRequest<G>,
        cx: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<(), Self::Error>> {
        let key = self.key(cx);
        self.run(request, key, responder)
    }

    fn query(
        &self,
        request: StoreRequest<G>,
        _: &mut C,
        _: &mut R,
    ) -> impl Future<Output = Result<Result<(), Self::Error>, StoreRequest<G>>> {
        ready(Err(request))
    }
}

impl<G, D, C, R> Dispatch<C, R> for StoreGrain<G, D>
where
    G: Virtual + Send,
    D: Codec<Error: Send> + Encode<G> + Decode<G> + Encode<KeyOf<G>> + Send + Sync + 'static,
    C: Activation<Interface = StoreApi<G>>,
    R: Respond<Load<G>> + Respond<Save<G>> + Respond<Clear<G>> + Send,
{
    fn access(_: &StoreRequest<G>) -> Access {
        Access::Write
    }

    fn dispatch(
        &mut self,
        request: StoreRequest<G>,
        cx: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send {
        let key = self.key(cx);
        self.run(request, key, responder)
    }

    fn query(
        &self,
        request: StoreRequest<G>,
        _: &mut C,
        _: &mut R,
    ) -> impl Future<Output = Result<Result<(), Self::Error>, StoreRequest<G>>> + Send {
        ready(Err(request))
    }
}
