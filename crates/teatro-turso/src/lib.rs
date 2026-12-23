//! Durable [`StoreApi`] grains backed by SQLite through [`turso`].
//!
//! Two kinds of grain cooperate:
//!
//! - [`Database`] is a [`Pinned`] grain owning the silo's one [`Connection`] to
//!   the database. It implements the [`DatabaseApi`] capability, whose messages
//!   are byte operations on rows: [`LoadRow`], [`SaveRow`], [`ClearRow`] and
//!   [`ScanRows`]. It knows nothing about grains or codecs.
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
//! A silo that must find stored grains without knowing their keys also pins
//! [`TursoStore::scanner`], the [`ScanApi<G>`] grain of one type. It asks the
//! database grain for one page of rows at a time, in the order of their
//! encoded keys, and needs a codec that decodes those keys too.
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
//! Saves and clears compare the [`ETag`] in the statement that writes or
//! deletes the row, so they are atomic even against other connections
//! writing the same rows. Clearing a grain deletes its row. No tag is ever
//! issued twice for a row, so one handed out before a clear never matches a
//! grain saved after it: a second table, named after the first with
//! `_cleared` appended, holds one number, the highest tag any cleared grain
//! had, and grains saved as new are tagged above it. A failed database turn
//! reaches the store grain as [`NoReply`], and the store grain fails its own
//! turn, leaving the stored row untouched.
//!
//! Durable reminders live in a table of their own, kept by the
//! [`ReminderTable`] grain: see [`reminders`] for the
//! [`ReminderApi`](teatro::system::ReminderApi) grain and the [`Firings`]
//! that deliver them.
//!
//! The messages of a persistent channel are kept in a database file of their
//! own, by the [`MessageLog`] grain, which implements
//! [`LogApi`](teatro::system::LogApi).
//!
//! The crate spawns nothing and owns no executor: every operation is a
//! future the silo's runtime polls.

extern crate alloc;

mod log;
mod reminders;

use alloc::borrow::Cow;
use alloc::format;
use alloc::string::String;
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::error::Error;
use core::fmt;
use core::future::Future;
use core::marker::PhantomData;
use core::num::NonZeroUsize;

use derive_where::derive_where;
use duplicate::duplicate;
pub use log::LogConfig;
pub use log::MessageLog;
pub use reminders::DropReminder;
pub use reminders::Firing;
pub use reminders::Firings;
pub use reminders::Known;
pub use reminders::LocalDelivery;
pub use reminders::NextFiring;
pub use reminders::ReminderConfig;
pub use reminders::ReminderRow;
pub use reminders::ReminderTable;
pub use reminders::ReminderTableApi;
pub use reminders::ReminderTableConfig;
pub use reminders::SaveReminder;
pub use reminders::SendDelivery;
pub use reminders::SettleReminder;
pub use reminders::TakeReminder;
pub use reminders::Taken;
pub use reminders::TursoReminders;
pub use reminders::WallClock;
pub use reminders::reminders;
use teatro::Activation;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Handle;
use teatro::LocalHandle;
use teatro::LocalOnSilo;
use teatro::Message;
use teatro::NoReply;
use teatro::OnSilo;
use teatro::Pinned;
use teatro::SiloOnly;
use teatro::Virtual;
use teatro::runtime::Codec;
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
use turso::Builder;
use turso::Connection;
use turso::IntoParams;
use turso::Row;
use turso::Value;

/// Settings of a [`TursoStore`]: how its store grains encode grains and
/// keys.
///
/// By default, encodings take up to 1 MiB and the first encoding buffer
/// 256 bytes.
#[derive(Debug, Clone, PartialEq, Eq, bon::Builder)]
pub struct TursoConfig {
    /// Largest encoded grain or key the store accepts; longer ones fail
    /// their turn.
    #[builder(default = 1_048_576)]
    pub max_encoded_len: usize,
    /// Size of the first buffer a grain or key is encoded into. Encoding
    /// doubles the buffer after each failure until it reaches
    /// `max_encoded_len`, because a codec cannot report the size it needs.
    #[builder(default = 256)]
    pub initial_buffer_len: usize,
}

impl Default for TursoConfig {
    fn default() -> Self {
        Self::builder().build()
    }
}

/// Settings of a [`Database`] grain.
#[derive(Debug, Clone, PartialEq, Eq, bon::Builder)]
pub struct DatabaseConfig {
    /// Name of the table every row is stored in, `teatro_grains` by
    /// default. The same name with `_cleared` appended is taken as well, by
    /// a table of one row.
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
///
/// A [`ScanRows`] has to run on the one connection that writes the rows, so
/// it is part of this capability. A grain standing in for [`Database`] whose
/// rows cannot be scanned says so by failing that turn, never by answering a
/// part of them.
#[teatro::interface(
    name = "_teatro.turso.database",
    version = 1,
    key = (),
    placement = SiloOnly,
)]
pub trait DatabaseApi {
    #[accepts]
    #[local]
    fn load(_: LoadRow);
    #[accepts]
    #[local]
    fn save(_: SaveRow);
    #[accepts]
    #[local]
    fn clear(_: ClearRow);
    #[accepts]
    #[local]
    fn scan(_: ScanRows);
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

/// Read a row; the reply is its value and tag, or `None` if it was never
/// saved or was cleared.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadRow(pub RowId);

impl Message for LoadRow {
    const NAME: &'static str = "_teatro.turso.database.load";
    type Reply = Option<(Vec<u8>, ETag)>;
}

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
    const NAME: &'static str = "_teatro.turso.database.save";
    type Reply = Result<ETag, Conflict>;
}

/// Delete a row if its tag still equals `expected`. Its tags are never
/// issued again. Expecting no row writes nothing, and conflicts with one
/// that is there.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClearRow {
    /// The row to clear.
    pub row: RowId,
    /// Tag returned by the last load or save; `None` for a row never saved
    /// or cleared since.
    pub expected: Option<ETag>,
}

impl Message for ClearRow {
    const NAME: &'static str = "_teatro.turso.database.clear";
    type Reply = Result<(), Conflict>;
}

/// Read the next rows of one interface, in the order of their keys.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScanRows {
    /// Fingerprint of the stored grains' interface.
    pub interface: Fingerprint,
    /// The key of the last row read before, or `None` to start with the
    /// first one.
    pub after: Option<Vec<u8>>,
    /// How many rows to read at most.
    pub limit: NonZeroUsize,
}

impl Message for ScanRows {
    const NAME: &'static str = "_teatro.turso.database.scan";
    type Reply = ScannedRows;
}

/// The rows a [`ScanRows`] read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScannedRows {
    /// The encoded key and value of each row. A row whose value is not
    /// bytes is left out, and traced as an error.
    pub rows: Vec<(Vec<u8>, Vec<u8>)>,
    /// The key of the last row read, to read on after it; `None` once there
    /// are no more.
    pub next: Option<Vec<u8>>,
}

struct Statements {
    load: String,
    insert: String,
    update: String,
    /// Keeps the tag of a row about to be deleted from being issued again.
    retire: String,
    /// Deletes a row whose tag was retired.
    delete: String,
    /// The first rows of an interface. Keys that are not blobs sort before
    /// every blob, and no row of this crate has one.
    scan: String,
    scan_after: String,
}

impl Statements {
    /// The table of the rows, and the one holding the highest tag of any
    /// row deleted, which is empty until the first is.
    fn schema(table: &str, cleared: &str) -> [String; 2] {
        [
            format!(
                "CREATE TABLE IF NOT EXISTS {table} (\
                 interface INTEGER NOT NULL, \
                 key BLOB NOT NULL, \
                 value BLOB NOT NULL, \
                 etag INTEGER NOT NULL, \
                 PRIMARY KEY (interface, key))"
            ),
            format!(
                "CREATE TABLE IF NOT EXISTS {cleared} (\
                 id INTEGER PRIMARY KEY CHECK (id = 0), \
                 highest INTEGER NOT NULL)"
            ),
        ]
    }

    fn new(table: &str, cleared: &str) -> Self {
        Self {
            load: format!("SELECT value, etag FROM {table} WHERE interface = ?1 AND key = ?2"),
            insert: format!(
                "INSERT INTO {table} (interface, key, value, etag) \
                 VALUES (?1, ?2, ?3, 1 + coalesce((SELECT highest FROM {cleared}), 0)) \
                 ON CONFLICT (interface, key) DO NOTHING \
                 RETURNING etag"
            ),
            update: format!(
                "UPDATE {table} SET value = ?3, etag = etag + 1 \
                 WHERE interface = ?1 AND key = ?2 AND etag = ?4 \
                 RETURNING etag"
            ),
            retire: format!(
                "INSERT INTO {cleared} (id, highest) \
                 SELECT 0, etag FROM {table} \
                 WHERE interface = ?1 AND key = ?2 AND etag = ?3 \
                 ON CONFLICT (id) DO UPDATE SET highest = excluded.highest \
                 WHERE excluded.highest > highest"
            ),
            delete: format!(
                "DELETE FROM {table} \
                 WHERE interface = ?1 AND key = ?2 AND etag = ?3 \
                 AND etag <= (SELECT highest FROM {cleared}) \
                 RETURNING etag"
            ),
            scan: format!(
                "SELECT key, value FROM {table} \
                 WHERE interface = ?1 AND key >= x'' ORDER BY key LIMIT ?2"
            ),
            scan_after: format!(
                "SELECT key, value FROM {table} \
                 WHERE interface = ?1 AND key > ?2 ORDER BY key LIMIT ?3"
            ),
        }
    }
}

fn quote_identifier(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Why a [`Database`] or [`MessageLog`] turn failed. The runtime reports it
/// to the caller as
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
#[derive(teatro::LocalDispatch, teatro::Dispatch)]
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
    /// Fails if the database or its tables cannot be created.
    pub async fn memory(config: &DatabaseConfig) -> Result<Self, turso::Error> {
        Self::open(":memory:", config).await
    }

    /// Open the database file at `path`, creating it if needed;
    /// `":memory:"` opens an in-memory database.
    ///
    /// # Errors
    ///
    /// Fails if the database cannot be opened or its tables created.
    pub async fn open(path: &str, config: &DatabaseConfig) -> Result<Self, turso::Error> {
        let database = Builder::new_local(path).build().await?;
        Self::new(&database, config).await
    }

    /// Connect to an existing database once, creating the tables if missing.
    /// Other connections to the same database contend with this one for its
    /// write lock, and their statements fail as busy when they lose.
    ///
    /// # Errors
    ///
    /// Fails if the database refuses a connection or the tables cannot be
    /// created.
    pub async fn new(
        database: &turso::Database,
        config: &DatabaseConfig,
    ) -> Result<Self, turso::Error> {
        let cleared = quote_identifier(&format!("{}_cleared", config.table()));
        let table = quote_identifier(config.table());
        let connection = database.connect()?;
        for create in Statements::schema(&table, &cleared) {
            connection.execute(create, ()).await?;
        }
        Ok(Self {
            connection,
            statements: Statements::new(&table, &cleared),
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
    async fn load(&mut self, LoadRow(row): LoadRow) -> Result<LoadReply, DatabaseError> {
        let Some(found) = self
            .query_one(|s| &s.load, (column(row.interface), row.key))
            .await?
        else {
            return Ok(None);
        };
        let Value::Blob(value) = found.get_value(0)? else {
            return Err(DatabaseError::Malformed);
        };
        Ok(Some((value, etag_of(&found.get_value(1)?)?)))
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

    /// Retire the tag, then delete the row under it. Each statement stands
    /// alone, since a turn dropped inside a transaction would leave the
    /// connection in it. Whatever happens in between, a tag retired without
    /// its row being deleted only makes later grains start higher. Expecting
    /// no row, only look for one.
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
    async fn clear(&mut self, clear: ClearRow) -> Result<Result<(), Conflict>, DatabaseError> {
        let ClearRow { row, expected } = clear;
        let interface = column(row.interface);
        let Some(ETag(tag)) = expected else {
            let found = self.query_one(|s| &s.load, (interface, row.key)).await?;
            return Ok(found.map_or(Ok(()), |_| Err(Conflict)));
        };
        let Ok(tag) = i64::try_from(tag) else {
            return Ok(Err(Conflict));
        };
        self.connection
            .execute(&self.statements.retire, (interface, row.key.clone(), tag))
            .await?;
        let found = self
            .query_one(|s| &s.delete, (interface, row.key, tag))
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
    async fn scan(&mut self, scan: ScanRows) -> Result<ScannedRows, DatabaseError> {
        let ScanRows {
            interface,
            after,
            limit,
        } = scan;
        let interface = column(interface);
        let most = i64::try_from(limit.get()).unwrap_or(i64::MAX);
        let mut found = match after {
            None => {
                let first = (interface, most);
                self.connection.query(&self.statements.scan, first).await?
            }
            Some(after) => {
                let next = (interface, after, most);
                self.connection
                    .query(&self.statements.scan_after, next)
                    .await?
            }
        };
        let mut rows = Vec::new();
        let mut last = None;
        let mut read = 0;
        while let Some(row) = found.next().await? {
            read += 1;
            let Value::Blob(key) = row.get_value(0)? else {
                return Err(DatabaseError::Malformed);
            };
            match row.get_value(1)? {
                Value::Blob(value) => rows.push((key.clone(), value)),
                Value::Null | Value::Integer(_) | Value::Real(_) | Value::Text(_) => {
                    #[cfg(feature = "tracing")]
                    tracing::error!(
                        target: "teatro::grain",
                        "a stored row without bytes is left out of a scan"
                    );
                }
            }
            last = Some(key);
        }
        Ok(ScannedRows {
            rows,
            next: last.filter(|_| read == limit.get()),
        })
    }
}

type LoadReply = <LoadRow as Message>::Reply;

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

duplicate! {
    [
        handle_trait maybe_send message method;
        [LocalHandle] [] [LoadRow] [load];
        [LocalHandle] [] [SaveRow] [save];
        [LocalHandle] [] [ClearRow] [clear];
        [LocalHandle] [] [ScanRows] [scan];
        [Handle] [+ Send] [LoadRow] [load];
        [Handle] [+ Send] [SaveRow] [save];
        [Handle] [+ Send] [ClearRow] [clear];
        [Handle] [+ Send] [ScanRows] [scan];
    ]
    impl<C> handle_trait<message, C> for Database {
        fn handle(
            &mut self,
            msg: message,
            _: &mut C,
        ) -> impl Future<Output = Result<<message as Message>::Reply, DatabaseError>> maybe_send {
            self.method(msg)
        }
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
        teatro_silo::encode_growing(self.initial_buffer_len, self.max_encoded_len, |buf| {
            self.codec.encode(value, buf)
        })
        .map_err(|e| {
            #[cfg(feature = "tracing")]
            tracing::error!(
                target: "teatro::grain",
                max_encoded_len = self.max_encoded_len,
                "value could not be encoded for the store"
            );
            StoreError::Encode(e)
        })
    }
}

/// Shared handle to the codec that encodes grains and keys, handing out
/// the store grains of a silo. Cloning it is cheap; every clone uses the
/// same codec.
///
/// Whether a grain's state follows it to another silo depends on the rows
/// the silo's [`Database`] reads, not on this store. Over rows that all
/// silos share, as the cloud silo of the `cloud-to-things` example keeps
/// them, a grain activated on another silo loads what it saved. Over a
/// database file or memory that belongs to one silo, it starts from
/// `Default` there, and its row waits in the old silo's database. That
/// happens after a drain, a fence or a crash, and also after an ordinary
/// idle retirement: a retired activation releases its claim, and the next
/// message may activate the grain on another silo. Grains that cannot leave
/// their silo, placed [`NextTo`](teatro::NextTo) a capability the silo pins
/// or hosted on one silo only, are not affected.
#[derive_where(Clone)]
pub struct TursoStore<D> {
    shared: Arc<Shared<D>>,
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
    pub fn new(codec: D, settings: &TursoConfig) -> Self {
        Self {
            shared: Arc::new(Shared {
                codec,
                max_encoded_len: settings.max_encoded_len,
                initial_buffer_len: settings.initial_buffer_len,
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

    /// The grain finding the grains of type `G` that the store grain of
    /// [`grain`](Self::grain) stored, for the silo to pin next to it. It
    /// reads them through the silo's [`Database`] grain.
    #[must_use]
    pub fn scanner<G: Virtual>(&self) -> ScanGrain<G, D> {
        ScanGrain {
            shared: Arc::clone(&self.shared),
            grain: PhantomData,
        }
    }
}

impl<G: Virtual, D> teatro_silo::Scans<G> for TursoStore<D> {
    type Scanner = ScanGrain<G, D>;

    fn scanner(&self) -> ScanGrain<G, D> {
        Self::scanner::<G>(self)
    }
}

impl<G: Virtual, D> teatro_silo::Stores<G> for TursoStore<D> {
    type Grain = StoreGrain<G, D>;

    fn grain(&self) -> StoreGrain<G, D> {
        Self::grain::<G>(self)
    }
}

/// The [`ScanApi<G>`] grain of a [`TursoStore`]: it finds the grains of
/// type `G` that the store grain of [`TursoStore::grain`] saved, one page of
/// rows for each turn of the [`Database`] grain.
///
/// Its context must implement [`LocalOnSilo`] or [`OnSilo`] for
/// [`DatabaseApi`] and [`ScanRows`]. A row whose value or key the codec cannot
/// read is left out and traced as an error. The cursor is the encoded key of
/// the last row read.
#[derive(teatro::LocalDispatch, teatro::Dispatch)]
pub struct ScanGrain<G, D> {
    shared: Arc<Shared<D>>,
    grain: PhantomData<fn() -> G>,
}

impl<G, D> fmt::Debug for ScanGrain<G, D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScanGrain").finish_non_exhaustive()
    }
}

impl<G: Virtual, D: Codec + 'static> Grain for ScanGrain<G, D> {
    type Interface = ScanApi<G>;
    type Error = StoreError<D::Error>;
}

impl<G: Virtual, D: Codec + 'static> Pinned for ScanGrain<G, D> {}

impl<G, D> ScanGrain<G, D>
where
    G: Virtual,
    D: Codec + Decode<G> + Decode<KeyOf<G>>,
{
    /// The page of the grains in `scanned` that `scan` looks for.
    fn page(&self, scan: &Scan<G>, scanned: ScannedRows) -> ScanPage<G::Interface> {
        let ids = scanned
            .rows
            .into_iter()
            .filter_map(|(key, value)| {
                let found = self.found(scan, &key, &value);
                found
                    .inspect_err(|_error| {
                        #[cfg(feature = "tracing")]
                        tracing::error!(
                            target: "teatro::grain",
                            grain = <G::Interface as GrainInterface>::NAME,
                            "a stored grain that could not be decoded is left out of a scan"
                        );
                    })
                    .ok()
                    .flatten()
            })
            .collect();
        ScanPage {
            ids,
            next: scanned.next.map(ScanCursor::new),
        }
    }

    /// The id of the grain of one row, if `scan` looks for it.
    fn found(
        &self,
        scan: &Scan<G>,
        key: &[u8],
        value: &[u8],
    ) -> Result<Option<GrainId<G::Interface>>, D::Error> {
        let grain: G = self.shared.codec.decode(value)?;
        if !scan.matches(&grain) {
            return Ok(None);
        }
        Ok(Some(GrainId::new(self.shared.codec.decode(key)?)))
    }
}

duplicate! {
    [
        handle_trait on_silo_trait codec_trait maybe_send shared_bounds;
        [LocalHandle] [LocalOnSilo] [Codec] [] [];
        [Handle] [OnSilo] [Codec<Error: Send>] [+ Send] [+ Send + Sync];
    ]
    impl<G, D, C> handle_trait<Scan<G>, C> for ScanGrain<G, D>
    where
        G: Virtual maybe_send,
        D: codec_trait + Decode<G> + Decode<KeyOf<G>> shared_bounds + 'static,
        C: on_silo_trait<DatabaseApi, ScanRows> maybe_send,
    {
        fn handle(
            &mut self,
            scan: Scan<G>,
            cx: &mut C,
        ) -> impl Future<Output = Result<ScanPage<G::Interface>, Self::Error>> maybe_send {
            let store = &*self;
            async move {
                let rows = ScanRows {
                    interface: Fingerprint::interface::<G::Interface>(),
                    after: scan.cursor().map(|cursor| cursor.as_bytes().to_vec()),
                    limit: scan.limit(),
                };
                let scanned = on_silo_trait::<DatabaseApi, ScanRows>::call_local(cx, &(), rows)
                    .await
                    .map_err(|unanswered| StoreError::Database(unanswered.into()))?;
                Ok(store.page(&scan, scanned))
            }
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
#[derive(teatro::LocalDispatch, teatro::Dispatch)]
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

duplicate! {
    [
        handle_trait on_silo_trait codec_trait maybe_send shared_bounds;
        [LocalHandle] [LocalOnSilo] [Codec] [] [];
        [Handle] [OnSilo] [Codec<Error: Send>] [+ Send] [+ Send + Sync];
    ]
    impl<G, D, C> handle_trait<Load<G>, C> for StoreGrain<G, D>
    where
        G: Virtual maybe_send,
        D: codec_trait + Decode<G> + Encode<KeyOf<G>> shared_bounds + 'static,
        C: Activation<Interface = StoreApi<G>> + on_silo_trait<DatabaseApi, LoadRow> maybe_send,
    {
        fn handle(
            &mut self,
            _: Load<G>,
            cx: &mut C,
        ) -> impl Future<Output = Result<Option<(G, ETag)>, Self::Error>> maybe_send {
            let store = &*self;
            async move {
                let row = store.row(cx)?;
                let stored = on_silo_trait::<DatabaseApi, LoadRow>::call_local(cx, &(), LoadRow(row))
                    .await
                    .map_err(|unanswered| StoreError::Database(unanswered.into()))?;
                store.decode(stored)
            }
        }
    }

    impl<G, D, C> handle_trait<Save<G>, C> for StoreGrain<G, D>
    where
        G: Virtual maybe_send,
        D: codec_trait + Encode<G> + Decode<G> + Encode<KeyOf<G>> shared_bounds + 'static,
        C: Activation<Interface = StoreApi<G>> + on_silo_trait<DatabaseApi, SaveRow> maybe_send,
    {
        fn handle(
            &mut self,
            Save { grain, expected }: Save<G>,
            cx: &mut C,
        ) -> impl Future<Output = Result<Saved<G>, Self::Error>> maybe_send {
            let store = &*self;
            async move {
                let row = store.row(cx)?;
                let value = store.shared.encode(&grain)?;
                let save = SaveRow {
                    row,
                    value,
                    expected,
                };
                let outcome = on_silo_trait::<DatabaseApi, SaveRow>::call_local(cx, &(), save)
                    .await
                    .map_err(|unanswered| StoreError::Database(unanswered.into()))?;
                Ok(Saved { grain, outcome })
            }
        }
    }

    impl<G, D, C> handle_trait<Clear<G>, C> for StoreGrain<G, D>
    where
        G: Virtual maybe_send,
        D: codec_trait + Decode<G> + Encode<KeyOf<G>> shared_bounds + 'static,
        C: Activation<Interface = StoreApi<G>> + on_silo_trait<DatabaseApi, ClearRow> maybe_send,
    {
        fn handle(
            &mut self,
            Clear { expected, .. }: Clear<G>,
            cx: &mut C,
        ) -> impl Future<Output = Result<Result<(), Conflict>, Self::Error>> maybe_send {
            let store = &*self;
            async move {
                let row = store.row(cx)?;
                let clear = ClearRow { row, expected };
                on_silo_trait::<DatabaseApi, ClearRow>::call_local(cx, &(), clear)
                    .await
                    .map_err(|unanswered| StoreError::Database(unanswered.into()))
            }
        }
    }
}
