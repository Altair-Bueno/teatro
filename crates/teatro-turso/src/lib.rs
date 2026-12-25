//! Stored grains and channel logs in SQLite, through [`turso`].
//!
//! Pick this crate to keep the state of grains in a database file, or in
//! memory for tests. It has two tools:
//!
//! | You want to | Use |
//! |-------------|-----|
//! | keep the state of virtual grains over restarts | [`TursoStore`] and [`Database`] |
//! | keep one-way messages of a channel until they are handled | [`MessageLog`] |
//!
//! # Storing grains
//!
//! This silo hosts a counter whose state is kept in `grains.db`.
//!
//! ```no_run
//! use serde::Deserialize;
//! use serde::Serialize;
//! use teatro::Dispatch;
//! use teatro::grain::Grain;
//! use teatro::grain::Handle;
//! use teatro::grain::Virtual;
//! use teatro::messaging::NoReply;
//! use teatro::placement::Anywhere;
//! use teatro::system::spawn::SpawnApi;
//! use teatro_postcard::Postcard;
//! use teatro_silo::Boot;
//! use teatro_silo::Client;
//! use teatro_silo::DrainConfig;
//! use teatro_silo::Host;
//! use teatro_silo::HostConfig;
//! use teatro_silo::SendTask;
//! use teatro_silo::Silo;
//! use teatro_silo::SiloConfig;
//! use teatro_silo::Standalone;
//! use teatro_silo::Stored;
//! use teatro_silo::StoredConfig;
//! use teatro_silo::shared;
//! use teatro_tokio::Tokio;
//! use teatro_turso::Database;
//! use teatro_turso::DatabaseApi;
//! use teatro_turso::DatabaseConfig;
//! use teatro_turso::TursoConfig;
//! use teatro_turso::TursoStore;
//!
//! #[teatro::interface(name = "doc.counter", version = 1, key = u32, placement = Anywhere)]
//! trait CounterApi {
//!     fn add(n: u32) -> u32;
//! }
//!
//! #[derive(Default, Clone, Serialize, Deserialize, Dispatch)]
//! struct Counter {
//!     total: u32,
//! }
//!
//! impl Grain for Counter {
//!     type Interface = CounterApi;
//!     type Error = NoReply;
//! }
//!
//! impl Virtual for Counter {}
//!
//! impl<C: Send> Handle<Add, C> for Counter {
//!     async fn handle(&mut self, add: Add, _: &mut C) -> Result<u32, NoReply> {
//!         self.total += add.n;
//!         Ok(self.total)
//!     }
//! }
//!
//! struct Node {
//!     binding: Tokio,
//!     config: SiloConfig,
//!     spawner: Host<SpawnApi<SendTask>, Self>,
//!     counters: Stored<Counter, Self>,
//!     database: Host<DatabaseApi, Self>,
//! }
//!
//! impl Silo for Node {
//!     type Binding = Tokio;
//!     type Flavor = teatro_silo::binding::Shared;
//!     type Cluster = Standalone;
//!
//!     fn binding(&self) -> &Tokio {
//!         &self.binding
//!     }
//!
//!     fn config(&self) -> &SiloConfig {
//!         &self.config
//!     }
//! }
//!
//! teatro_silo::routes!(Node {
//!     SpawnApi<SendTask> => spawner,
//!     stored CounterApi = Counter => counters,
//!     DatabaseApi => database,
//! });
//! teatro_silo::tasks!(Node {
//!     virtual Counter,
//!     pinned teatro_turso::StoreGrain<Counter, Postcard>,
//!     pinned Database,
//! });
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     let database = Database::open("grains.db", &DatabaseConfig::default()).await?;
//!     let store = TursoStore::new(Postcard, &TursoConfig::default());
//!
//!     let mut boot = Boot::new();
//!     let silo: &'static Node = Box::leak(Box::new(Node {
//!         binding: Tokio::new(tokio::runtime::Handle::current()),
//!         config: SiloConfig::default(),
//!         spawner: shared::spawner(&mut boot, HostConfig::default()),
//!         counters: shared::host_stored(&mut boot, StoredConfig::default(), store),
//!         database: shared::pin_all(&mut boot, HostConfig::default(), database),
//!     }));
//!     let running = boot.start(silo)?;
//!     let total = Client::new(silo).grain::<CounterApi>(1_u32).add(1).await?;
//!     println!("{total}");
//!     assert!(running.drain(DrainConfig::default()).await.is_clean());
//!     Ok(())
//! }
//! ```
//!
//! # How the pieces fit
//!
//! A silo pins one [`Database`], which owns its one connection, and routes the
//! [`DatabaseApi`] key `()` to it. A [`TursoStore`] holds the codec and hands
//! out, for each stored grain type, the [`StoreGrain`] that loads and saves
//! it. `host_stored` pins that for you.
//!
//! All statements on stored grains run in turns of the silo's one database
//! grain, so store grains never fight over SQLite's write lock: their requests
//! wait in its mailbox. A statement that finds the database locked by another
//! connection fails its turn at once.
//!
//! - [`TursoStore::scanner`] finds stored grains without knowing their keys,
//!   one page at a time, in the order of the encoded keys. Its codec must
//!   decode keys. It leaves out, and traces as an error, a row whose key or
//!   value it cannot read.
//! - A silo can keep its reminders in the same store: see
//!   [`host_reminders`](teatro_silo::local::host_reminders).
//! - [`DatabaseConfig`] names the table, and [`TursoConfig`] bounds the size of
//!   an encoded grain or key (1 MiB by default).
//!
//! # What is stored
//!
//! One table, `teatro_grains` by default, holds a row for each grain, under
//! the fingerprint of its interface and its encoded key. The fingerprint
//! leaves out the interface version, so values survive a new version: your
//! codec has to read what an older one wrote.
//!
//! Each row has a tag. A save or clear checks it in the statement that writes,
//! so a stale grain cannot overwrite a newer one, even through another
//! connection. A tag is never used twice for a row, also after a clear: a
//! second table, with `_cleared` appended to the name, keeps the highest tag
//! of the cleared rows.
//!
//! # Where state lives
//!
//! A grain finds its state on another silo only if all silos read the same
//! rows, as the cloud silo of the `cloud-to-things` example does. Over a file
//! or memory of one silo, a grain activated elsewhere starts from `Default`,
//! and its row waits in the old silo. That happens after a drain, a fence or a
//! crash, and also after an ordinary idle retirement. Grains that cannot leave
//! their silo, because they are placed
//! [`NextTo`](teatro::placement::NextTo) something the silo pins or are
//! hosted on one silo only, are not affected.
//!
//! # What survives a crash
//!
//! The crate keeps turso's defaults: a write-ahead log that is synced at each
//! commit (`synchronous = FULL`), before the turn is answered.
//!
//! - A saved grain, and an appended message, survive the end of the process and
//!   a crash of the operating system.
//! - Whether they survive a loss of power is up to the drive. turso calls
//!   `fsync`, which on macOS leaves data in the drive's cache.
//! - [`Database::memory`] and [`MessageLog::memory`] keep nothing over a
//!   restart.
//! - A clear is two statements. A crash between them leaves the row, and only
//!   makes later tags start higher.
//! - A save that failed leaves the running silo's row as it was. If it failed
//!   because the sync failed, reopening the file may still find it. Only the
//!   [`MessageLog`] guards against this.
//!
//! # Keeping channel messages
//!
//! A [`MessageLog`] keeps the one-way messages of a persistent channel until
//! they are handled. Give it a database file of its own: it is there to keep
//! messages while the other one fails. A silo pins the log and a
//! [`channel`](teatro_silo::shared::channel), and routes the interfaces to
//! protect `through` the channel. The messages are kept in the codec of its
//! network, as here, or, on a silo that is alone, in the one it returns from
//! [`Silo::codec`](teatro_silo::Silo::codec).
//!
//! ```
//! use serde::Deserialize;
//! use serde::Serialize;
//! use teatro::Dispatch;
//! use teatro::grain::Grain;
//! use teatro::grain::Handle;
//! use teatro::grain::Virtual;
//! use teatro::messaging::NoReply;
//! use teatro::persistence::Settled;
//! use teatro::placement::Anywhere;
//! use teatro::system::log::LogApi;
//! use teatro::system::spawn::SpawnApi;
//! use teatro_postcard::Postcard;
//! use teatro_silo::Boot;
//! use teatro_silo::ChannelApi;
//! use teatro_silo::Cluster;
//! use teatro_silo::Host;
//! use teatro_silo::HostConfig;
//! use teatro_silo::Network;
//! use teatro_silo::ReplayConfig;
//! use teatro_silo::SendTask;
//! use teatro_silo::Silo;
//! use teatro_silo::SiloConfig;
//! use teatro_silo::Stored;
//! use teatro_silo::StoredConfig;
//! use teatro_silo::shared;
//! use teatro_tokio::Tokio;
//! use teatro_turso::Database;
//! use teatro_turso::DatabaseApi;
//! use teatro_turso::DatabaseConfig;
//! use teatro_turso::LogConfig;
//! use teatro_turso::MessageLog;
//! use teatro_turso::TursoConfig;
//! use teatro_turso::TursoStore;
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
//! #[derive(Default, Clone, Serialize, Deserialize, Dispatch)]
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
//!     databases: Host<DatabaseApi, Self>,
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
//!     DatabaseApi => databases,
//!     LogApi => log,
//! });
//! teatro_silo::tasks!(Shop {
//!     virtual Order,
//!     pinned teatro_turso::StoreGrain<Order, Postcard>,
//!     pinned Database,
//!     pinned MessageLog,
//! });
//!
//! async fn shop(
//!     binding: Tokio,
//!     boot: &mut Boot<Shop>,
//!     network: Network<Shop>,
//! ) -> Result<Shop, turso::Error> {
//!     let config = HostConfig::default;
//!     let database = Database::open("shop.db", &DatabaseConfig::default()).await?;
//!     let log = MessageLog::open("shop-log.db", &LogConfig::default()).await?;
//!     let store = TursoStore::new(Postcard, &TursoConfig::default());
//!     Ok(Shop {
//!         binding,
//!         config: SiloConfig::default(),
//!         spawner: shared::spawner(boot, config()),
//!         orders: shared::host_stored(boot, StoredConfig::default(), store),
//!         databases: shared::pin_all(boot, config(), database),
//!         outbox: shared::channel(boot, ReplayConfig::default()),
//!         log: shared::pin_all(boot, config(), log),
//!         network,
//!     })
//! }
//! ```
//!
//! # Running a log
//!
//! - Each [`Append`](teatro::system::log::Append) and each
//!   [`ForgetEntries`](teatro::system::log::ForgetEntries) is one commit, and
//!   so one sync: send together what waits together.
//! - An append stores all of its messages or none. The batch is not bounded,
//!   and is held in memory while it is stored.
//! - After a commit whose sync failed, the next identify or append first writes
//!   a page of its own over what it left, and fails if that fails.
//! - [`Read`](teatro::system::log::Read) shows the entries of a line.
//!   `ForgetEntries` with one position as both ends of its range deletes that
//!   entry. While a silo runs the channel, use
//!   [`Client::delete_entry`](teatro_silo::Client::delete_entry) instead, so
//!   that the channel knows.
//! - A file restored from a backup, or copied, needs
//!   [`MessageLog::renew_identity`] before a silo uses it, or positions are
//!   used again and messages dropped.
//!
//! The crate spawns nothing: every operation is a future the silo's runtime
//! polls.
//!
//! # Features
//!
//! - `tracing`: spans and errors through the `tracing` crate.

extern crate alloc;

mod log;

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
    #[silo_only]
    fn load(_: LoadRow);
    #[accepts]
    #[silo_only]
    fn save(_: SaveRow);
    #[accepts]
    #[silo_only]
    fn clear(_: ClearRow);
    #[accepts]
    #[silo_only]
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
    /// The identity of the [`MessageLog`] was
    /// [renewed](MessageLog::renew_identity), or may have been by a renewal
    /// that failed. The channel has to ask for the
    /// [`Identity`](teatro::system::log::Identity) before anything else. A
    /// [`Database`] has no identity and never fails so.
    Renewed,
}

impl fmt::Display for DatabaseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Sql(e) => write!(f, "database error: {e}"),
            Self::Malformed => f.write_str("malformed stored row"),
            Self::Renewed => f.write_str("the identity of the log was renewed or may have been"),
        }
    }
}

impl Error for DatabaseError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Sql(e) => Some(e),
            Self::Malformed | Self::Renewed => None,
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

/// The codec of stored grains, handing out the store grains of a silo.
///
/// Cloning it is cheap; every clone uses the same codec. Whether a grain's
/// state follows it to another silo depends on the rows the silo's
/// [`Database`] reads, not on this store: see
/// [where state lives](crate#where-state-lives).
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
                let scanned = on_silo_trait::<DatabaseApi, ScanRows>::call_on_silo(cx, &(), rows)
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
                let stored = on_silo_trait::<DatabaseApi, LoadRow>::call_on_silo(cx, &(), LoadRow(row))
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
                let outcome = on_silo_trait::<DatabaseApi, SaveRow>::call_on_silo(cx, &(), save)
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
                on_silo_trait::<DatabaseApi, ClearRow>::call_on_silo(cx, &(), clear)
                    .await
                    .map_err(|unanswered| StoreError::Database(unanswered.into()))
            }
        }
    }
}
