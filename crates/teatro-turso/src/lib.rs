//! Durable [`StoreApi`] grains backed by SQLite through [`turso`].
//!
//! A [`TursoStore`] is a shared handle to one turso [`Database`] and a codec.
//! It hands out one [`StoreGrain`] per stored grain type `G`: a
//! [`Pinned`] grain that a silo creates once and that serves every key of
//! [`StoreApi<G>`], learning which grain a turn is about from its context's
//! [`Activation`] id.
//!
//! Every store grain owns its own [`Connection`] to the database, so the
//! exclusive `&mut self` of a turn is the only access the connection ever
//! sees, and store grains of different types run their statements in
//! parallel. Connections of one database, in memory or on disk, see the
//! same rows.
//!
//! Every grain type shares one table, `teatro_grains` unless configured
//! otherwise, keyed by the [`Fingerprint`] of the stored grain's interface
//! and the key encoded with the codec. The fingerprint leaves out the
//! interface version, so stored values survive version bumps; reading values
//! written by an earlier version of `G` is the codec's job.
//!
//! Saves and clears are single conditional statements, so the compare and
//! set on the [`ETag`] is atomic even when several connections write the
//! same row. SQLite admits one writer at a time: a statement that finds the
//! database locked retries until the configured busy timeout runs out and
//! then fails its turn, leaving the stored row untouched. A cleared grain
//! leaves a tombstone row whose tag keeps counting, so a tag handed out
//! before a clear never matches a grain saved after it.
//!
//! The crate spawns nothing and owns no executor: every operation is a
//! future the silo's runtime polls.

extern crate alloc;

use alloc::borrow::Cow;
use alloc::format;
use alloc::string::String;
use alloc::sync::Arc;
use alloc::vec;
use alloc::vec::Vec;
use core::error::Error;
use core::fmt;
use core::future::{Future, ready};
use core::marker::PhantomData;
use core::time::Duration;

use teatro_core::runtime::{
    Access, Codec, Decode, Dispatch, Encode, Fingerprint, LocalDispatch, Respond,
};
use teatro_core::{Activation, Grain, GrainInterface, Pinned, Virtual};
use teatro_system::{Clear, Conflict, ETag, Load, Save, Saved, StoreApi, StoreRequest};
use turso::{Builder, Connection, Database, IntoParams, Row, Value};

/// Store settings with the default compile-time defaults.
pub type TursoConfig = TursoConfigWith;

/// Settings of a [`TursoStore`].
///
/// Every numeric value has a builder default given by a const parameter, so
/// a deployment can change the defaults at compile time, as in
/// `TursoConfigWith::<{ 64 << 10 }>::builder()`, and any value at run time
/// through the builder. [`TursoConfig`] names it with the default defaults:
/// encodings of up to 1 MiB, a first encoding buffer of 256 bytes, a busy
/// timeout of 5 seconds and the table `teatro_grains`.
#[derive(Debug, Clone, PartialEq, Eq, bon::Builder)]
pub struct TursoConfigWith<
    const MAX_ENCODED_LEN: usize = 1_048_576,
    const INITIAL_BUFFER_LEN: usize = 256,
    const BUSY_TIMEOUT_MS: u64 = 5_000,
> {
    /// Largest encoded grain or key the store accepts; longer ones fail
    /// their turn.
    #[builder(default = MAX_ENCODED_LEN)]
    max_encoded_len: usize,
    /// Size of the first buffer a grain or key is encoded into. Encoding
    /// doubles the buffer after each failure until it reaches
    /// `max_encoded_len`, because a codec cannot report the size it needs.
    #[builder(default = INITIAL_BUFFER_LEN)]
    initial_buffer_len: usize,
    /// How long a statement retries while another connection holds the
    /// database's write lock before it fails its turn; zero fails at once.
    #[builder(default = Duration::from_millis(BUSY_TIMEOUT_MS))]
    busy_timeout: Duration,
    /// Name of the table every grain type is stored in.
    #[builder(into, default = Cow::Borrowed("teatro_grains"))]
    table: Cow<'static, str>,
}

impl<const M: usize, const I: usize, const B: u64> Default for TursoConfigWith<M, I, B> {
    fn default() -> Self {
        Self::builder().build()
    }
}

/// The store settings a [`TursoStore`] reads, whatever the compile-time
/// defaults of the [`TursoConfigWith`] they came from.
pub trait TursoSettings {
    /// Largest encoded grain or key the store accepts.
    fn max_encoded_len(&self) -> usize;
    /// Size of the first buffer a grain or key is encoded into.
    fn initial_buffer_len(&self) -> usize;
    /// How long a statement waits for the database's write lock.
    fn busy_timeout(&self) -> Duration;
    /// Name of the table every grain type is stored in.
    fn table(&self) -> &str;
}

impl<const M: usize, const I: usize, const B: u64> TursoSettings for TursoConfigWith<M, I, B> {
    fn max_encoded_len(&self) -> usize {
        self.max_encoded_len
    }

    fn initial_buffer_len(&self) -> usize {
        self.initial_buffer_len
    }

    fn busy_timeout(&self) -> Duration {
        self.busy_timeout
    }

    fn table(&self) -> &str {
        &self.table
    }
}

struct Statements {
    load: String,
    insert: String,
    update: String,
    clear: String,
}

impl Statements {
    fn schema(table: &str) -> String {
        format!(
            "CREATE TABLE IF NOT EXISTS {table} (\
             interface INTEGER NOT NULL, \
             key BLOB NOT NULL, \
             value BLOB, \
             etag INTEGER NOT NULL, \
             PRIMARY KEY (interface, key))"
        )
    }

    fn new(table: &str) -> Self {
        Self {
            load: format!("SELECT value, etag FROM {table} WHERE interface = ?1 AND key = ?2"),
            insert: format!(
                "INSERT INTO {table} (interface, key, value, etag) \
                 VALUES (?1, ?2, ?3, 1) \
                 ON CONFLICT (interface, key) DO UPDATE \
                 SET value = excluded.value, etag = {table}.etag + 1 \
                 WHERE {table}.value IS NULL \
                 RETURNING etag"
            ),
            update: format!(
                "UPDATE {table} SET value = ?3, etag = etag + 1 \
                 WHERE interface = ?1 AND key = ?2 AND etag = ?4 AND value IS NOT NULL \
                 RETURNING etag"
            ),
            clear: format!(
                "UPDATE {table} SET value = NULL, etag = etag + 1 \
                 WHERE interface = ?1 AND key = ?2 AND etag = ?3 AND value IS NOT NULL \
                 RETURNING etag"
            ),
        }
    }
}

fn quote_identifier(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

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
    database: Database,
    codec: D,
    statements: Statements,
    max_encoded_len: usize,
    initial_buffer_len: usize,
    busy_timeout: Duration,
}

impl<D> Shared<D> {
    fn encode<T: ?Sized>(&self, value: &T) -> Result<Vec<u8>, StoreError<D::Error>>
    where
        D: Encode<T>,
    {
        let first = self
            .initial_buffer_len
            .clamp(1, self.max_encoded_len.max(1));
        let mut buf = vec![0; first];
        loop {
            match self.codec.encode(value, &mut buf) {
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

/// Shared handle to a turso database and the codec that encodes grains and
/// keys. Cloning it is cheap; every clone uses the same database.
pub struct TursoStore<D> {
    shared: Arc<Shared<D>>,
}

impl<D> Clone for TursoStore<D> {
    fn clone(&self) -> Self {
        Self {
            shared: Arc::clone(&self.shared),
        }
    }
}

impl<D> fmt::Debug for TursoStore<D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TursoStore")
            .field("max_encoded_len", &self.shared.max_encoded_len)
            .field("initial_buffer_len", &self.shared.initial_buffer_len)
            .field("busy_timeout", &self.shared.busy_timeout)
            .finish_non_exhaustive()
    }
}

impl<D> TursoStore<D> {
    /// Open a fresh in-memory database, lost when the last handle and store
    /// grain drop.
    ///
    /// # Errors
    ///
    /// Fails if the database or its table cannot be created.
    pub async fn memory(codec: D, settings: impl TursoSettings) -> Result<Self, turso::Error> {
        Self::open(":memory:", codec, settings).await
    }

    /// Open the database file at `path`, creating it if needed;
    /// `":memory:"` opens an in-memory database.
    ///
    /// # Errors
    ///
    /// Fails if the database cannot be opened or its table created.
    pub async fn open(
        path: &str,
        codec: D,
        settings: impl TursoSettings,
    ) -> Result<Self, turso::Error> {
        let database = Builder::new_local(path).build().await?;
        Self::new(database, codec, settings).await
    }

    /// Store grains in an existing database, creating the grains table if
    /// missing.
    ///
    /// # Errors
    ///
    /// Fails if the database refuses a connection or the table cannot be
    /// created.
    pub async fn new(
        database: Database,
        codec: D,
        settings: impl TursoSettings,
    ) -> Result<Self, turso::Error> {
        let table = quote_identifier(settings.table());
        let connection = database.connect()?;
        connection.execute(Statements::schema(&table), ()).await?;
        Ok(Self {
            shared: Arc::new(Shared {
                database,
                codec,
                statements: Statements::new(&table),
                max_encoded_len: settings.max_encoded_len(),
                initial_buffer_len: settings.initial_buffer_len(),
                busy_timeout: settings.busy_timeout(),
            }),
        })
    }

    /// The database grains are stored in.
    #[must_use]
    pub fn database(&self) -> &Database {
        &self.shared.database
    }

    /// Open a new connection to the database, waiting for its write lock as
    /// long as store grains do. It runs beside the store grains' own
    /// connections; holding a write transaction on it makes their turns
    /// wait and, past the busy timeout, fail.
    ///
    /// # Errors
    ///
    /// Fails if the database refuses the connection.
    pub fn connect(&self) -> Result<Connection, turso::Error> {
        let connection = self.shared.database.connect()?;
        connection.busy_timeout(self.shared.busy_timeout)?;
        Ok(connection)
    }

    /// The store grain for virtual grains of type `G`, with a connection of
    /// its own.
    ///
    /// # Errors
    ///
    /// Fails if the database refuses the connection.
    pub fn grain<G: Virtual>(&self) -> Result<StoreGrain<G, D>, turso::Error> {
        Ok(StoreGrain {
            connection: self.connect()?,
            shared: Arc::clone(&self.shared),
            grain: PhantomData,
        })
    }
}

/// The [`StoreApi<G>`] grain of a [`TursoStore`]: one pinned instance per
/// silo serves every grain of type `G` through its own connection.
///
/// Its context must implement [`Activation`] for [`StoreApi<G>`]: the key of
/// the running activation is the id of the grain to load, save or clear.
/// Every request runs as a write turn.
pub struct StoreGrain<G, D> {
    connection: Connection,
    shared: Arc<Shared<D>>,
    grain: PhantomData<fn() -> G>,
}

impl<G, D> fmt::Debug for StoreGrain<G, D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StoreGrain")
            .field("connection", &self.connection)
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

async fn query_one(
    connection: &mut Connection,
    sql: &str,
    params: impl IntoParams,
) -> Result<Option<Row>, turso::Error> {
    let mut rows = connection.query(sql, params).await?;
    let first = rows.next().await?;
    if first.is_some() {
        while rows.next().await?.is_some() {}
    }
    Ok(first)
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
        self.shared.encode(cx.id().key().key())
    }

    async fn load(&mut self, key: Vec<u8>) -> Result<Option<(G, ETag)>, StoreError<D::Error>> {
        let row = query_one(
            &mut self.connection,
            &self.shared.statements.load,
            (interface_of::<G>(), key),
        )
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
            .shared
            .codec
            .decode(&value)
            .map_err(StoreError::Decode)?;
        Ok(Some((grain, tag)))
    }

    async fn save(
        &mut self,
        key: Vec<u8>,
        save: Save<G>,
    ) -> Result<Saved<G>, StoreError<D::Error>> {
        let Save { grain, expected } = save;
        let value = self.shared.encode(&grain)?;
        let row = match expected {
            None => {
                query_one(
                    &mut self.connection,
                    &self.shared.statements.insert,
                    (interface_of::<G>(), key, value),
                )
                .await?
            }
            Some(ETag(tag)) => {
                let Ok(tag) = i64::try_from(tag) else {
                    return Ok(Saved {
                        grain,
                        outcome: Err(Conflict),
                    });
                };
                query_one(
                    &mut self.connection,
                    &self.shared.statements.update,
                    (interface_of::<G>(), key, value, tag),
                )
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
        &mut self,
        key: Vec<u8>,
        Clear { expected, .. }: Clear<G>,
    ) -> Result<Result<(), Conflict>, StoreError<D::Error>> {
        let Ok(tag) = i64::try_from(expected.0) else {
            return Ok(Err(Conflict));
        };
        let row = query_one(
            &mut self.connection,
            &self.shared.statements.clear,
            (interface_of::<G>(), key, tag),
        )
        .await?;
        Ok(row.map(|_| ()).ok_or(Conflict))
    }

    async fn run<R>(
        &mut self,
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
