//! Durable [`StoreApi`] grains backed by SQLite through [`turso`].
//!
//! Two kinds of grain cooperate:
//!
//! - [`Database`] is a [`Pinned`] grain owning the silo's one [`Connection`] to
//!   the database. It implements the [`DatabaseApi`] capability, whose messages
//!   are byte operations on rows: [`LoadRow`], [`SaveRow`] and [`ClearRow`]. It
//!   knows nothing about grains or codecs.
//! - [`StoreGrain`] is the [`StoreApi<G>`] grain of one stored grain type `G`,
//!   handed out by a [`TursoStore`]. It encodes and decodes `G` and its key
//!   with the store's codec and asks the database grain of its silo to read and
//!   write the bytes, through [`LocalOnSilo`] or [`OnSilo`]. One pinned
//!   instance per silo serves every key of `G`, learning which grain a turn is
//!   about from its context's [`Activation`] id.
//!
//! A silo hosts the database grain once, serving the [`DatabaseApi`] key
//! `()`, next to one store grain per stored type:
//!
//! ```ignore
//! let database = Database::memory(&DatabaseConfig::default()).await?;
//! let store = TursoStore::new(Postcard, &TursoConfig::default());
//! let databases = local::pin_all(&mut boot, HostConfig::default(), database);
//! let devices = local::pin_all(&mut boot, HostConfig::default(), store.grain::<Device>());
//! ```
//!
//! and routes [`DatabaseApi`] to the first host and each [`StoreApi<G>`] to
//! its own.
//!
//! Because every statement of a silo runs in a turn of its one database
//! grain, store grains of different types never contend for SQLite's single
//! write lock: their requests queue in the database grain's mailbox instead
//! of failing as busy or spinning on a busy timeout. A store grain finding
//! that mailbox full waits for room, like any sender. A statement that
//! still finds the database locked, by a connection other than the
//! database grain's, fails its turn at once.
//!
//! Every grain type shares one table, `teatro_grains` unless configured
//! otherwise, keyed by the [`Fingerprint`] of the stored grain's interface
//! and the key encoded with the codec. The fingerprint leaves out the
//! interface version, so stored values survive version bumps; reading values
//! written by an earlier version of `G` is the codec's job.
//!
//! Saves and clears are single conditional statements, so the compare and
//! set on the [`ETag`] is atomic even against other connections writing the
//! same rows. A cleared grain leaves a tombstone row whose tag keeps
//! counting, so a tag handed out before a clear never matches a grain saved
//! after it. A failed database turn reaches the store grain as [`NoReply`],
//! and the store grain fails its own turn, leaving the stored row untouched.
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
use core::future::Future;
use core::future::ready;
use core::marker::PhantomData;

use teatro_core::Accepts;
use teatro_core::Activation;
use teatro_core::Grain;
use teatro_core::GrainInterface;
use teatro_core::LocalOnSilo;
use teatro_core::Message;
use teatro_core::NoReply;
use teatro_core::OnSilo;
use teatro_core::Pinned;
use teatro_core::SiloOnly;
use teatro_core::Virtual;
use teatro_core::runtime::Access;
use teatro_core::runtime::Codec;
use teatro_core::runtime::Decode;
use teatro_core::runtime::Dispatch;
use teatro_core::runtime::Encode;
use teatro_core::runtime::Fingerprint;
use teatro_core::runtime::LocalDispatch;
use teatro_core::runtime::Respond;
use teatro_system::Clear;
use teatro_system::Conflict;
use teatro_system::ETag;
use teatro_system::Load;
use teatro_system::Save;
use teatro_system::Saved;
use teatro_system::StoreApi;
use teatro_system::StoreRequest;
use turso::Builder;
use turso::Connection;
use turso::IntoParams;
use turso::Row;
use turso::Value;

/// Store settings with the default compile-time defaults.
pub type TursoConfig = TursoConfigWith;

/// Settings of a [`TursoStore`]: how its store grains encode grains and
/// keys.
///
/// Every numeric value has a builder default given by a const parameter, so
/// a deployment can change the defaults at compile time, as in
/// `TursoConfigWith::<{ 64 << 10 }>::builder()`, and any value at run time
/// through the builder. [`TursoConfig`] names it with the default defaults:
/// encodings of up to 1 MiB and a first encoding buffer of 256 bytes.
#[derive(Debug, Clone, PartialEq, Eq, bon::Builder)]
pub struct TursoConfigWith<
    const MAX_ENCODED_LEN: usize = 1_048_576,
    const INITIAL_BUFFER_LEN: usize = 256,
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
}

impl<const M: usize, const I: usize> Default for TursoConfigWith<M, I> {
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
}

impl<const M: usize, const I: usize> TursoSettings for TursoConfigWith<M, I> {
    fn max_encoded_len(&self) -> usize {
        self.max_encoded_len
    }

    fn initial_buffer_len(&self) -> usize {
        self.initial_buffer_len
    }
}

/// Settings of a [`Database`] grain.
#[derive(Debug, Clone, PartialEq, Eq, bon::Builder)]
pub struct DatabaseConfig {
    /// Name of the table every row is stored in, `teatro_grains` by
    /// default.
    #[builder(into, default = Cow::Borrowed("teatro_grains"))]
    table: Cow<'static, str>,
}

impl Default for DatabaseConfig {
    fn default() -> Self {
        Self::builder().build()
    }
}

impl DatabaseConfig {
    /// Name of the table every row is stored in.
    #[must_use]
    pub fn table(&self) -> &str {
        &self.table
    }
}

/// The capability of reading and writing stored rows, implemented by the
/// [`Database`] grain a silo hosts. Its only key is `()`: a silo has one
/// database grain, because one connection is what keeps its writes from
/// contending for SQLite's write lock.
#[derive(Debug)]
pub enum DatabaseApi {}

impl GrainInterface for DatabaseApi {
    const NAME: &'static str = "teatro.turso.database";
    const VERSION: u16 = 1;
    type Key = ();
    type Request = DatabaseRequest;
    type Placement = SiloOnly;
}

/// Address of a stored row: the interface of the stored grain and its
/// encoded key.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct RowId {
    /// Fingerprint of the stored grain's interface.
    pub interface: Fingerprint,
    /// The stored grain's key, encoded.
    pub key: Vec<u8>,
}

impl RowId {
    /// The row of the grain of interface `I` whose encoded key is `key`.
    #[must_use]
    pub const fn of<I: GrainInterface>(key: Vec<u8>) -> Self {
        Self {
            interface: Fingerprint::interface::<I>(),
            key,
        }
    }
}

/// Mailbox of [`DatabaseApi`].
#[derive(Debug)]
pub enum DatabaseRequest {
    /// See [`LoadRow`].
    Load(LoadRow),
    /// See [`SaveRow`].
    Save(SaveRow),
    /// See [`ClearRow`].
    Clear(ClearRow),
}

/// Read a row; the reply is its value and tag, or `None` if it was never
/// saved or was cleared.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadRow(pub RowId);

impl Message for LoadRow {
    const NAME: &'static str = "teatro.turso.database.load";
    type Reply = Option<(Vec<u8>, ETag)>;
}

impl From<LoadRow> for DatabaseRequest {
    fn from(msg: LoadRow) -> Self {
        Self::Load(msg)
    }
}

impl Accepts<LoadRow> for DatabaseApi {}

/// Write `value` to a row if its tag still equals `expected`; the reply is
/// the row's new tag.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SaveRow {
    /// The row to write.
    pub row: RowId,
    /// The encoded value.
    pub value: Vec<u8>,
    /// Tag returned by the last load or save; `None` for a row never saved
    /// or cleared since.
    pub expected: Option<ETag>,
}

impl Message for SaveRow {
    const NAME: &'static str = "teatro.turso.database.save";
    type Reply = Result<ETag, Conflict>;
}

impl From<SaveRow> for DatabaseRequest {
    fn from(msg: SaveRow) -> Self {
        Self::Save(msg)
    }
}

impl Accepts<SaveRow> for DatabaseApi {}

/// Clear a row if its tag still equals `expected`, leaving a tombstone
/// whose tag keeps counting.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClearRow {
    /// The row to clear.
    pub row: RowId,
    /// Tag returned by the last load or save.
    pub expected: ETag,
}

impl Message for ClearRow {
    const NAME: &'static str = "teatro.turso.database.clear";
    type Reply = Result<(), Conflict>;
}

impl From<ClearRow> for DatabaseRequest {
    fn from(msg: ClearRow) -> Self {
        Self::Clear(msg)
    }
}

impl Accepts<ClearRow> for DatabaseApi {}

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

/// Why a [`Database`] turn failed. The runtime reports it to the caller as
/// [`NoReply`].
#[derive(Debug)]
#[non_exhaustive]
pub enum DatabaseError {
    /// The database refused or failed the statement.
    Sql(turso::Error),
    /// A stored row does not have the shape this crate writes.
    Malformed,
}

impl fmt::Display for DatabaseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Sql(e) => write!(f, "database error: {e}"),
            Self::Malformed => f.write_str("malformed stored row"),
        }
    }
}

impl Error for DatabaseError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Sql(e) => Some(e),
            Self::Malformed => None,
        }
    }
}

impl From<turso::Error> for DatabaseError {
    fn from(e: turso::Error) -> Self {
        Self::Sql(e)
    }
}

/// The [`DatabaseApi`] grain: a [`Pinned`] grain owning the one connection
/// through which a silo reads and writes stored rows. A silo hosts it once,
/// serving the key `()`. Every request runs as a write turn.
pub struct Database {
    connection: Connection,
    statements: Statements,
}

impl fmt::Debug for Database {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Database")
            .field("connection", &self.connection)
            .finish_non_exhaustive()
    }
}

impl Database {
    /// Open a fresh in-memory database, lost when the grain drops.
    ///
    /// # Errors
    ///
    /// Fails if the database or its table cannot be created.
    pub async fn memory(config: &DatabaseConfig) -> Result<Self, turso::Error> {
        Self::open(":memory:", config).await
    }

    /// Open the database file at `path`, creating it if needed;
    /// `":memory:"` opens an in-memory database.
    ///
    /// # Errors
    ///
    /// Fails if the database cannot be opened or its table created.
    pub async fn open(path: &str, config: &DatabaseConfig) -> Result<Self, turso::Error> {
        let database = Builder::new_local(path).build().await?;
        Self::new(&database, config).await
    }

    /// Connect to an existing database once, creating the table if missing.
    /// Other connections to the same database contend with this one for its
    /// write lock, and their statements fail as busy when they lose.
    ///
    /// # Errors
    ///
    /// Fails if the database refuses a connection or the table cannot be
    /// created.
    pub async fn new(
        database: &turso::Database,
        config: &DatabaseConfig,
    ) -> Result<Self, turso::Error> {
        let table = quote_identifier(config.table());
        let connection = database.connect()?;
        connection.execute(Statements::schema(&table), ()).await?;
        Ok(Self {
            connection,
            statements: Statements::new(&table),
        })
    }

    async fn query_one(
        &mut self,
        sql: fn(&Statements) -> &str,
        params: impl IntoParams,
    ) -> Result<Option<Row>, turso::Error> {
        let mut rows = self.connection.query(sql(&self.statements), params).await?;
        let first = rows.next().await?;
        if first.is_some() {
            while rows.next().await?.is_some() {}
        }
        Ok(first)
    }

    async fn load(&mut self, LoadRow(row): LoadRow) -> Result<LoadReply, DatabaseError> {
        let Some(found) = self
            .query_one(|s| &s.load, (column(row.interface), row.key))
            .await?
        else {
            return Ok(None);
        };
        let value = match found.get_value(0)? {
            Value::Null => return Ok(None),
            Value::Blob(bytes) => bytes,
            Value::Integer(_) | Value::Real(_) | Value::Text(_) => {
                return Err(DatabaseError::Malformed);
            }
        };
        Ok(Some((value, etag_of(&found.get_value(1)?)?)))
    }

    async fn save(&mut self, save: SaveRow) -> Result<Result<ETag, Conflict>, DatabaseError> {
        let SaveRow {
            row,
            value,
            expected,
        } = save;
        let interface = column(row.interface);
        let found = match expected {
            None => {
                self.query_one(|s| &s.insert, (interface, row.key, value))
                    .await?
            }
            Some(ETag(tag)) => {
                let Ok(tag) = i64::try_from(tag) else {
                    return Ok(Err(Conflict));
                };
                self.query_one(|s| &s.update, (interface, row.key, value, tag))
                    .await?
            }
        };
        match found {
            Some(found) => Ok(Ok(etag_of(&found.get_value(0)?)?)),
            None => Ok(Err(Conflict)),
        }
    }

    async fn clear(&mut self, clear: ClearRow) -> Result<Result<(), Conflict>, DatabaseError> {
        let ClearRow { row, expected } = clear;
        let Ok(tag) = i64::try_from(expected.0) else {
            return Ok(Err(Conflict));
        };
        let found = self
            .query_one(|s| &s.clear, (column(row.interface), row.key, tag))
            .await?;
        Ok(found.map(|_| ()).ok_or(Conflict))
    }

    #[cfg_attr(
        feature = "tracing",
        tracing::instrument(
            target = "teatro::grain",
            level = "debug",
            name = "database",
            skip_all,
            err,
        )
    )]
    async fn run<R>(&mut self, request: DatabaseRequest, responder: &mut R) -> DatabaseTurn
    where
        R: Respond<LoadRow> + Respond<SaveRow> + Respond<ClearRow>,
    {
        match request {
            DatabaseRequest::Load(msg) => {
                let reply = self.load(msg).await?;
                Respond::<LoadRow>::respond(responder, reply);
            }
            DatabaseRequest::Save(msg) => {
                let reply = self.save(msg).await?;
                Respond::<SaveRow>::respond(responder, reply);
            }
            DatabaseRequest::Clear(msg) => {
                let reply = self.clear(msg).await?;
                Respond::<ClearRow>::respond(responder, reply);
            }
        }
        Ok(())
    }
}

type LoadReply = <LoadRow as Message>::Reply;

type DatabaseTurn = Result<(), DatabaseError>;

const fn column(interface: Fingerprint) -> i64 {
    interface.get().cast_signed()
}

fn etag_of(value: &Value) -> Result<ETag, DatabaseError> {
    match value {
        Value::Integer(tag) => u64::try_from(*tag)
            .map(ETag)
            .map_err(|_| DatabaseError::Malformed),
        Value::Null | Value::Real(_) | Value::Text(_) | Value::Blob(_) => {
            Err(DatabaseError::Malformed)
        }
    }
}

impl Grain for Database {
    type Interface = DatabaseApi;
    type Error = DatabaseError;
}

impl Pinned for Database {}

impl<C, R> LocalDispatch<C, R> for Database
where
    R: Respond<LoadRow> + Respond<SaveRow> + Respond<ClearRow>,
{
    fn access(_: &DatabaseRequest) -> Access {
        Access::Write
    }

    fn dispatch(
        &mut self,
        request: DatabaseRequest,
        _: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = DatabaseTurn> {
        self.run(request, responder)
    }

    fn query(
        &self,
        request: DatabaseRequest,
        _: &mut C,
        _: &mut R,
    ) -> impl Future<Output = Result<DatabaseTurn, DatabaseRequest>> {
        ready(Err(request))
    }
}

impl<C, R> Dispatch<C, R> for Database
where
    R: Respond<LoadRow> + Respond<SaveRow> + Respond<ClearRow> + Send,
{
    fn access(_: &DatabaseRequest) -> Access {
        Access::Write
    }

    fn dispatch(
        &mut self,
        request: DatabaseRequest,
        _: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = DatabaseTurn> + Send {
        self.run(request, responder)
    }

    fn query(
        &self,
        request: DatabaseRequest,
        _: &mut C,
        _: &mut R,
    ) -> impl Future<Output = Result<DatabaseTurn, DatabaseRequest>> + Send {
        ready(Err(request))
    }
}

/// Why a store turn failed. The runtime reports it to the caller as
/// [`NoReply`].
#[derive(Debug)]
#[non_exhaustive]
pub enum StoreError<E> {
    /// The database grain did not answer: its turn failed, or the silo
    /// could not reach it.
    Database(NoReply),
    /// The codec could not encode the grain or its key within the
    /// configured maximum length.
    Encode(E),
    /// The stored value is not a valid encoding of the grain.
    Decode(E),
}

impl<E: fmt::Display> fmt::Display for StoreError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Database(e) => write!(f, "database grain failed: {e}"),
            Self::Encode(e) => write!(f, "cannot encode grain: {e}"),
            Self::Decode(e) => write!(f, "cannot decode stored grain: {e}"),
        }
    }
}

impl<E: Error + 'static> Error for StoreError<E> {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Database(e) => Some(e),
            Self::Encode(e) | Self::Decode(e) => Some(e),
        }
    }
}

struct Shared<D> {
    codec: D,
    max_encoded_len: usize,
    initial_buffer_len: usize,
}

impl<D: Codec> Shared<D> {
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
                Err(e) if buf.len() >= self.max_encoded_len => {
                    #[cfg(feature = "tracing")]
                    tracing::error!(
                        target: "teatro::grain",
                        max_encoded_len = self.max_encoded_len,
                        "value could not be encoded for the store"
                    );
                    return Err(StoreError::Encode(e));
                }
                Err(_) => {
                    let len = buf.len().saturating_mul(2).clamp(1, self.max_encoded_len);
                    buf.resize(len, 0);
                }
            }
        }
    }
}

/// Shared handle to the codec that encodes grains and keys, handing out
/// the store grains of a silo. Cloning it is cheap; every clone uses the
/// same codec.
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
            .finish_non_exhaustive()
    }
}

impl<D> TursoStore<D> {
    /// Encode grains and keys with `codec`.
    #[must_use]
    pub fn new(codec: D, settings: &impl TursoSettings) -> Self {
        Self {
            shared: Arc::new(Shared {
                codec,
                max_encoded_len: settings.max_encoded_len(),
                initial_buffer_len: settings.initial_buffer_len(),
            }),
        }
    }

    /// The store grain for virtual grains of type `G`, storing them through
    /// the [`Database`] grain of the silo that hosts it.
    #[must_use]
    pub fn grain<G: Virtual>(&self) -> StoreGrain<G, D> {
        StoreGrain {
            shared: Arc::clone(&self.shared),
            grain: PhantomData,
        }
    }
}

/// The [`StoreApi<G>`] grain of a [`TursoStore`]: one pinned instance per
/// silo serves every grain of type `G`.
///
/// Its context must implement [`Activation`] for [`StoreApi<G>`], whose key
/// is the id of the grain to load, save or clear, and [`LocalOnSilo`] or
/// [`OnSilo`] for [`DatabaseApi`] and its messages, through which it reaches
/// the silo's [`Database`] grain. Every request runs as a write turn.
pub struct StoreGrain<G, D> {
    shared: Arc<Shared<D>>,
    grain: PhantomData<fn() -> G>,
}

impl<G, D> fmt::Debug for StoreGrain<G, D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StoreGrain").finish_non_exhaustive()
    }
}

impl<G: Virtual, D: Codec + 'static> Grain for StoreGrain<G, D> {
    type Interface = StoreApi<G>;
    type Error = StoreError<D::Error>;
}

impl<G: Virtual, D: Codec + 'static> Pinned for StoreGrain<G, D> {}

type KeyOf<G> = <<G as Grain>::Interface as GrainInterface>::Key;

impl<G, D> StoreGrain<G, D>
where
    G: Virtual,
    D: Codec + Decode<G> + Encode<KeyOf<G>>,
{
    fn row<C: Activation<Interface = StoreApi<G>>>(
        &self,
        cx: &C,
    ) -> Result<RowId, StoreError<D::Error>> {
        let key = self.shared.encode(cx.id().key().key())?;
        Ok(RowId::of::<G::Interface>(key))
    }

    fn decode(&self, stored: LoadReply) -> Result<Option<(G, ETag)>, StoreError<D::Error>> {
        stored
            .map(|(value, tag)| {
                let grain = self.shared.codec.decode(&value);
                #[cfg(feature = "tracing")]
                if grain.is_err() {
                    tracing::error!(
                        target: "teatro::grain",
                        grain = <G::Interface as GrainInterface>::NAME,
                        "stored grain could not be decoded"
                    );
                }
                grain.map(|grain| (grain, tag)).map_err(StoreError::Decode)
            })
            .transpose()
    }
}

macro_rules! store_turn {
    ($on_silo:ident, $store:ident, $request:ident, $cx:ident, $responder:ident) => {
        async move {
            let row = $store.row($cx)?;
            match $request {
                StoreRequest::Load(_) => {
                    let stored =
                        $on_silo::<DatabaseApi, LoadRow>::call_local($cx, &(), LoadRow(row))
                            .await
                            .map_err(StoreError::Database)?;
                    Respond::<Load<G>>::respond($responder, $store.decode(stored)?);
                }
                StoreRequest::Save(Save { grain, expected }) => {
                    let value = $store.shared.encode(&grain)?;
                    let save = SaveRow {
                        row,
                        value,
                        expected,
                    };
                    let outcome = $on_silo::<DatabaseApi, SaveRow>::call_local($cx, &(), save)
                        .await
                        .map_err(StoreError::Database)?;
                    Respond::<Save<G>>::respond($responder, Saved { grain, outcome });
                }
                StoreRequest::Clear(Clear { expected, .. }) => {
                    let clear = ClearRow { row, expected };
                    let outcome = $on_silo::<DatabaseApi, ClearRow>::call_local($cx, &(), clear)
                        .await
                        .map_err(StoreError::Database)?;
                    Respond::<Clear<G>>::respond($responder, outcome);
                }
            }
            Ok(())
        }
    };
}

impl<G, D, C, R> LocalDispatch<C, R> for StoreGrain<G, D>
where
    G: Virtual,
    D: Codec + Encode<G> + Decode<G> + Encode<KeyOf<G>> + 'static,
    C: Activation<Interface = StoreApi<G>>
        + LocalOnSilo<DatabaseApi, LoadRow>
        + LocalOnSilo<DatabaseApi, SaveRow>
        + LocalOnSilo<DatabaseApi, ClearRow>,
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
        let store = &*self;
        store_turn!(LocalOnSilo, store, request, cx, responder)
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
    C: Activation<Interface = StoreApi<G>>
        + OnSilo<DatabaseApi, LoadRow>
        + OnSilo<DatabaseApi, SaveRow>
        + OnSilo<DatabaseApi, ClearRow>
        + Send,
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
        let store = &*self;
        store_turn!(OnSilo, store, request, cx, responder)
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
