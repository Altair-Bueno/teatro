//! The log of a persistent channel, in a database file of its own.

use alloc::borrow::Cow;
use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;
use core::fmt;
use core::fmt::Write as _;
use core::future::Future;
use core::time::Duration;

use duplicate::duplicate;
use teatro::ChannelId;
use teatro::Grain;
use teatro::Handle;
use teatro::LocalHandle;
use teatro::Message;
use teatro::Pinned;
use teatro::runtime::Fingerprint;
use teatro::system::Append;
use teatro::system::ForgetEntries;
use teatro::system::Identify;
use teatro::system::Identity;
use teatro::system::Line;
use teatro::system::LinePage;
use teatro::system::Lines;
use teatro::system::LogApi;
use teatro::system::Logged;
use teatro::system::Read;
use teatro::system::Waiting;
use turso::Builder;
use turso::Connection;
use turso::IntoParams;
use turso::Row;
use turso::Value;

use crate::DatabaseError;
use crate::column;
use crate::quote_identifier;

/// Settings of a [`MessageLog`] grain.
#[derive(Debug, Clone, PartialEq, Eq, bon::Builder)]
pub struct LogConfig {
    /// Name of the table the entries are stored in, `teatro_log` by default.
    /// The same name with `_line` appended is taken as well, by its index,
    /// and with `_identity`, by a table of one row. turso cannot create the
    /// table of a name with a `"` in it.
    #[builder(into, default = Cow::Borrowed("teatro_log"))]
    table: Cow<'static, str>,
}

impl Default for LogConfig {
    fn default() -> Self {
        Self::builder().build()
    }
}

impl LogConfig {
    /// Name of the table the entries are stored in.
    #[must_use]
    pub fn table(&self) -> &str {
        &self.table
    }
}

struct Statements {
    /// The start of an insert, which each message adds a row of values to.
    append: String,
    identify: String,
    renew: String,
    /// Writes a page that holds nothing the log ever held, over whatever a
    /// commit that failed left behind.
    overwrite: String,
    /// The first line of the interfaces from one on.
    from_interface: String,
    /// The first line of one interface after a key.
    after_key: String,
    /// The first line of the interfaces after one.
    after_interface: String,
    count: String,
    read: String,
    forget: String,
}

impl Statements {
    /// The table of the entries, the index that finds those of one line, and
    /// the table of the identity, with the identity drawn unless it has one.
    ///
    /// `AUTOINCREMENT` keeps the highest position ever given out, in the same
    /// commit as the entries, so none is used again.
    fn schema(table: &str, index: &str, identity: &str) -> [String; 4] {
        [
            format!(
                "CREATE TABLE IF NOT EXISTS {table} (\
                 position INTEGER PRIMARY KEY AUTOINCREMENT, \
                 interface INTEGER NOT NULL, \
                 key BLOB NOT NULL, \
                 message INTEGER NOT NULL, \
                 payload BLOB NOT NULL, \
                 expires BLOB)"
            ),
            format!("CREATE INDEX IF NOT EXISTS {index} ON {table} (interface, key, position)"),
            format!(
                "CREATE TABLE IF NOT EXISTS {identity} (\
                 id INTEGER PRIMARY KEY CHECK (id = 0), \
                 channel BLOB NOT NULL, \
                 overwritten BLOB)"
            ),
            format!(
                "INSERT INTO {identity} (id, channel) VALUES (0, randomblob(16)) \
                 ON CONFLICT (id) DO NOTHING"
            ),
        ]
    }

    fn new(table: &str, identity: &str) -> Self {
        let next = "ORDER BY interface, key, position LIMIT 1";
        Self {
            append: format!(
                "INSERT INTO {table} (interface, key, message, payload, expires) VALUES "
            ),
            overwrite: format!("UPDATE {identity} SET overwritten = randomblob(16) WHERE id = 0"),
            // `AUTOINCREMENT` keeps the highest position of a table there,
            // under its name as SQL reads it, which ignores case.
            identify: format!(
                "SELECT channel, \
                 (SELECT seq FROM sqlite_sequence WHERE name = ?1 COLLATE NOCASE) \
                 FROM {identity} WHERE id = 0"
            ),
            renew: format!(
                "UPDATE {identity} SET channel = randomblob(16) WHERE id = 0 RETURNING channel"
            ),
            from_interface: format!(
                "SELECT interface, key, position FROM {table} WHERE interface >= ?1 {next}"
            ),
            after_key: format!(
                "SELECT interface, key, position FROM {table} \
                 WHERE interface = ?1 AND key > ?2 {next}"
            ),
            after_interface: format!(
                "SELECT interface, key, position FROM {table} WHERE interface > ?1 {next}"
            ),
            count: format!("SELECT count(*) FROM {table} WHERE interface = ?1 AND key = ?2"),
            read: format!(
                "SELECT position, message, payload, expires FROM {table} \
                 WHERE interface = ?1 AND key = ?2 AND position >= ?3 \
                 ORDER BY position LIMIT ?4"
            ),
            forget: format!(
                "DELETE FROM {table} \
                 WHERE interface = ?1 AND key = ?2 AND position BETWEEN ?3 AND ?4"
            ),
        }
    }
}

/// The [`LogApi`] grain: a [`Pinned`] grain owning the connection to the
/// database that keeps the messages of a persistent channel until they are
/// settled. A silo hosts it once, serving the key `()`, and every request
/// runs as a write turn.
///
/// Give it a database file of its own, not the one of the silo's
/// [`Database`](crate::Database): the log is there to keep messages while
/// that one fails.
///
/// A silo pins the log and a [`channel`](teatro_silo::shared::channel), and
/// routes the interfaces whose one-way messages are to outlive it `through`
/// the channel. It also joins a network, as with any cluster:
///
/// ```
/// use serde::{Deserialize, Serialize};
/// use teatro_postcard::Postcard;
/// use teatro::system::{LogApi, SpawnApi};
/// use teatro_silo::{
///     Boot, ChannelApi, Cluster, Host, HostConfig, Network, ReplayConfig, SendTask, Silo,
///     SiloConfig, Stored, StoredConfig, shared,
/// };
/// use teatro_tokio::Tokio;
/// use teatro_turso::{
///     Database, DatabaseApi, DatabaseConfig, LogConfig, MessageLog, TursoConfig, TursoStore,
/// };
///
/// #[teatro::interface(
///     name = "doc.order",
///     version = 1,
///     key = u64,
///     placement = teatro::Anywhere,
///     derive(Clone, Serialize, Deserialize),
/// )]
/// trait OrderApi {
///     #[message(name = "doc.order.add")]
///     fn add(item: u32);
/// }
///
/// #[derive(Default, Clone, Serialize, Deserialize, teatro::Dispatch)]
/// struct Order {
///     items: Vec<u32>,
///     // Saved with the items, so that a message handed over again adds nothing.
///     settled: teatro::Settled,
/// }
///
/// impl teatro::Grain for Order {
///     type Interface = OrderApi;
///     type Error = teatro::NoReply;
/// }
///
/// impl teatro::Virtual for Order {
///     fn settled(&mut self) -> Option<&mut teatro::Settled> {
///         Some(&mut self.settled)
///     }
/// }
///
/// impl<C: Send> teatro::Handle<Add, C> for Order {
///     async fn handle(&mut self, Add { item }: Add, _: &mut C) -> Result<(), teatro::NoReply> {
///         self.items.push(item);
///         Ok(())
///     }
/// }
///
/// enum Shops {}
///
/// impl Cluster for Shops {
///     type Codec = Postcard;
///     type Buffer = Vec<u8>;
///     type Peer = u64;
/// }
///
/// struct Shop {
///     binding: Tokio,
///     config: SiloConfig,
///     spawner: Host<SpawnApi<SendTask>, Self>,
///     orders: Stored<Order, Self>,
///     databases: Host<DatabaseApi, Self>,
///     outbox: Host<ChannelApi<Self>, Self>,
///     log: Host<LogApi, Self>,
///     network: Network<Self>,
/// }
///
/// impl Silo for Shop {
///     type Binding = Tokio;
///     type Cluster = Shops;
///
///     fn binding(&self) -> &Tokio {
///         &self.binding
///     }
///
///     fn config(&self) -> &SiloConfig {
///         &self.config
///     }
///
///     fn network(&self) -> Option<&Network<Self>> {
///         Some(&self.network)
///     }
/// }
///
/// teatro_silo::routes!(Shop {
///     SpawnApi<SendTask> => spawner,
///     through outbox: stored OrderApi = Order => orders,
///     DatabaseApi => databases,
///     LogApi => log,
/// });
///
/// async fn shop(
///     binding: Tokio,
///     boot: &mut Boot<Shop>,
///     network: Network<Shop>,
/// ) -> Result<Shop, turso::Error> {
///     let config = HostConfig::default;
///     let database = Database::open("shop.db", &DatabaseConfig::default()).await?;
///     let log = MessageLog::open("shop-log.db", &LogConfig::default()).await?;
///     let store = TursoStore::new(Postcard, &TursoConfig::default());
///     Ok(Shop {
///         binding,
///         config: SiloConfig::default(),
///         spawner: shared::spawner(boot, config()),
///         orders: shared::host_stored(boot, StoredConfig::default(), store),
///         databases: shared::pin_all(boot, config(), database),
///         outbox: shared::channel(boot, ReplayConfig::default()),
///         log: shared::pin_all(boot, config(), log),
///         network,
///     })
/// }
/// ```
///
/// # Durability
///
/// With turso's defaults, which this grain keeps, the database writes ahead
/// into a log and syncs it at every commit (`synchronous = FULL`), before the
/// turn is answered. A stored message thus survives the end of the process
/// and a crash of the operating system. Whether it survives a loss of power is
/// up to the drive: turso calls `fsync`, which on macOS leaves the data in the
/// drive's cache.
///
/// Each [`Append`] and each [`ForgetEntries`] is one commit, and so one sync,
/// however many messages it carries: send together what waits together.
///
/// # Commits that fail
///
/// A commit whose sync fails is undone here, but what it wrote stays in the
/// write-ahead log of the database, where opening the file again would find
/// it and make it true after all. So the next [`Identify`] or [`Append`]
/// first commits a page of its own over it, and fails if that fails; the
/// first one of a grain does so too. Recovery stops at the first frame whose
/// checksum does not follow from the one before, which none of an older
/// commit does after that page, as it holds random bytes.
///
/// turso's MVCC keeps another log, so [`new`](Self::new) refuses a database
/// that uses it.
///
/// # Size of a request
///
/// An [`Append`] is one statement, so that it stores all of its messages or
/// none. turso bounds neither its rows nor its parameters, so the whole batch
/// is stored however large it is; it is held in memory while it is.
///
/// # For operators
///
/// [`Read`] shows the entries of a line, and [`ForgetEntries`] with the
/// position of one as both ends of its range deletes it. While a silo runs the
/// channel, delete with `Client::delete_entry` of teatro-silo instead, so that
/// the channel knows of it.
///
/// A file restored from a backup, or copied, needs
/// [`renew_identity`](Self::renew_identity) before a silo uses it.
#[derive(teatro::LocalDispatch, teatro::Dispatch)]
pub struct MessageLog {
    connection: Connection,
    statements: Statements,
    /// The name of the table of the entries, unquoted.
    table: String,
    /// Whether a commit may have left frames that opening the file again
    /// would still recover.
    doubt: bool,
}

impl fmt::Debug for MessageLog {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MessageLog")
            .field("connection", &self.connection)
            .finish_non_exhaustive()
    }
}

impl MessageLog {
    /// A fresh log in memory, lost when the grain drops: for tests, as it
    /// keeps nothing over a restart.
    ///
    /// # Errors
    ///
    /// Fails if the database or its tables cannot be created.
    pub async fn memory(config: &LogConfig) -> Result<Self, turso::Error> {
        Self::open(":memory:", config).await
    }

    /// Open the log in the database file at `path`, creating it if needed.
    ///
    /// # Errors
    ///
    /// Fails if the database cannot be opened or its tables created.
    pub async fn open(path: &str, config: &LogConfig) -> Result<Self, turso::Error> {
        let database = Builder::new_local(path).build().await?;
        Self::new(&database, config).await
    }

    /// Connect to an existing database once, creating the tables if missing,
    /// and drawing the identity of a log that has none yet.
    ///
    /// # Errors
    ///
    /// Fails if the database refuses a connection, does not journal through a
    /// write-ahead log, or cannot create the tables.
    ///
    /// The log is only tested with a database that does its I/O before the
    /// call that asks for it returns, as turso's default one does, and not with
    /// one such as `with_io("io_uring")`, which lets a turn be dropped half way
    /// through its commit.
    pub async fn new(database: &turso::Database, config: &LogConfig) -> Result<Self, turso::Error> {
        let table = quote_identifier(config.table());
        let index = quote_identifier(&format!("{}_line", config.table()));
        let identity = quote_identifier(&format!("{}_identity", config.table()));
        let connection = database.connect()?;
        let mut mode = connection.query("PRAGMA journal_mode", ()).await?;
        while let Some(row) = mode.next().await? {
            if !matches!(row.get_value(0)?, Value::Text(mode) if mode == "wal") {
                let refused = "a message log needs the write-ahead log";
                return Err(turso::Error::Misuse(refused.into()));
            }
        }
        for create in Statements::schema(&table, &index, &identity) {
            connection.execute(create, ()).await?;
        }
        Ok(Self {
            connection,
            statements: Statements::new(&table, &identity),
            table: config.table().into(),
            doubt: true,
        })
    }

    /// Draw a new identity for the log and keep it, for one restored from a
    /// backup or copied: under the old identity, positions that grains settled
    /// already would be given out again and those messages dropped. Call it
    /// before a silo hosts the grain, as a channel asks for the identity once
    /// it starts.
    ///
    /// # Errors
    ///
    /// Fails if the database cannot store it, and then the log may have
    /// either identity once opened again: call it until it succeeds.
    pub async fn renew_identity(&mut self) -> Result<ChannelId, DatabaseError> {
        self.doubt = true;
        let found = self.query_one(|s| &s.renew, ()).await?;
        // Its page holds random bytes as well.
        self.doubt = false;
        channel_of(found.as_ref())
    }

    /// Commit over whatever a failed commit left, if one may have. Until that
    /// succeeds, what such a commit stored is unknown.
    async fn settle(&mut self) -> Result<(), DatabaseError> {
        if self.doubt {
            let overwrite = self.connection.prepare_cached(&self.statements.overwrite);
            if overwrite.await?.execute(()).await? != 1 {
                return Err(DatabaseError::Malformed);
            }
            self.doubt = false;
        }
        Ok(())
    }

    async fn query_one(
        &mut self,
        sql: fn(&Statements) -> &str,
        params: impl IntoParams,
    ) -> Result<Option<Row>, turso::Error> {
        let sql = sql(&self.statements);
        let mut rows = self
            .connection
            .prepare_cached(sql)
            .await?
            .query(params)
            .await?;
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
            name = "message_log",
            skip_all,
            err,
        )
    )]
    async fn identify(&mut self, Identify: Identify) -> Result<Identity, DatabaseError> {
        self.settle().await?;
        let table = (self.table.clone(),);
        let found = self.query_one(|s| &s.identify, table).await?;
        let channel = channel_of(found.as_ref())?;
        let newest = found.map(|row| row.get_value(1)).transpose()?;
        let newest = match newest {
            None | Some(Value::Null) => None,
            Some(newest) => Some(unsigned(&newest)?),
        };
        Ok(Identity { channel, newest })
    }

    /// One statement, which stores all of its rows or none, also when the turn
    /// is dropped half way.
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
    async fn append(&mut self, append: Append) -> Result<Option<u64>, DatabaseError> {
        let messages = append.messages;
        let count = messages.len();
        if count == 0 {
            return Ok(None);
        }
        self.settle().await?;
        let mut sql = self.statements.append.clone();
        let mut params = Vec::with_capacity(count.saturating_mul(5));
        for (at, message) in messages.into_iter().enumerate() {
            let separator = if at == 0 { "" } else { "," };
            // Writing to a string cannot fail.
            let _infallible = write!(sql, "{separator}(?, ?, ?, ?, ?)");
            params.extend([
                Value::Integer(column(message.line.interface)),
                Value::Blob(message.line.key),
                Value::Integer(column(message.message)),
                Value::Blob(message.payload),
                message.expires.map_or(Value::Null, instant_value),
            ]);
        }
        // Also when the turn is dropped, which leaves this set.
        self.doubt = true;
        self.connection.execute(sql, params).await?;
        self.doubt = false;
        // The rows of one statement take positions one after the other.
        u64::try_from(self.connection.last_insert_rowid())
            .ok()
            .zip(u64::try_from(count - 1).ok())
            .and_then(|(last, before)| last.checked_sub(before))
            .map(Some)
            .ok_or(DatabaseError::Malformed)
    }

    /// One seek and one count for each line of the page, so that the entries
    /// of other lines cost nothing.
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
    async fn lines(&mut self, lines: Lines) -> Result<LinePage, DatabaseError> {
        let Lines { mut after, limit } = lines;
        let mut page = Vec::new();
        while page.len() < limit.get() {
            let found = match &after {
                None => self.query_one(|s| &s.from_interface, (i64::MIN,)).await?,
                Some(line) => {
                    let interface = column(line.interface);
                    let next = (interface, line.key.clone());
                    match self.query_one(|s| &s.after_key, next).await? {
                        Some(found) => Some(found),
                        None => self.query_one(|s| &s.after_interface, (interface,)).await?,
                    }
                }
            };
            let Some(found) = found else {
                return Ok(LinePage {
                    lines: page,
                    next: None,
                });
            };
            let (Value::Integer(interface), Value::Blob(key)) =
                (found.get_value(0)?, found.get_value(1)?)
            else {
                return Err(DatabaseError::Malformed);
            };
            let first = unsigned(&found.get_value(2)?)?;
            let counted = (interface, key.clone());
            let counted = self.query_one(|s| &s.count, counted).await?;
            let entries = counted.ok_or(DatabaseError::Malformed)?.get_value(0)?;
            let entries =
                usize::try_from(unsigned(&entries)?).map_err(|_| DatabaseError::Malformed)?;
            let line = Line {
                interface: fingerprint(interface),
                key,
            };
            after = Some(line.clone());
            page.push(Waiting {
                line,
                entries,
                first,
            });
        }
        Ok(LinePage {
            lines: page,
            next: after,
        })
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
    async fn read(&mut self, read: Read) -> Result<Vec<Logged>, DatabaseError> {
        let Read {
            line,
            from,
            entries,
            bytes,
        } = read;
        let mut logged = Vec::new();
        // No position is that high.
        let Ok(from) = i64::try_from(from) else {
            return Ok(logged);
        };
        let most = i64::try_from(entries.get()).unwrap_or(i64::MAX);
        let params = (column(line.interface), line.key, from, most);
        let statement = self.connection.prepare_cached(&self.statements.read);
        let mut rows = statement.await?.query(params).await?;
        let mut left = bytes;
        while let Some(row) = rows.next().await? {
            let Value::Blob(payload) = row.get_value(2)? else {
                return Err(DatabaseError::Malformed);
            };
            if payload.len() > left && !logged.is_empty() {
                break;
            }
            left = left.saturating_sub(payload.len());
            let Value::Integer(message) = row.get_value(1)? else {
                return Err(DatabaseError::Malformed);
            };
            logged.push(Logged {
                position: unsigned(&row.get_value(0)?)?,
                message: fingerprint(message),
                payload,
                expires: instant_of(&row.get_value(3)?)?,
            });
        }
        Ok(logged)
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
    async fn forget(&mut self, forget: ForgetEntries) -> Result<(), DatabaseError> {
        let ForgetEntries { line, positions } = forget;
        if positions.is_empty() {
            return Ok(());
        }
        let (start, end) = positions.into_inner();
        let Ok(start) = i64::try_from(start) else {
            return Ok(());
        };
        let end = i64::try_from(end).unwrap_or(i64::MAX);
        let params = (column(line.interface), line.key, start, end);
        let statement = self.connection.prepare_cached(&self.statements.forget);
        statement.await?.execute(params).await?;
        Ok(())
    }
}

fn fingerprint(column: i64) -> Fingerprint {
    Fingerprint::from(column.cast_unsigned())
}

fn unsigned(value: &Value) -> Result<u64, DatabaseError> {
    value
        .as_integer()
        .and_then(|&integer| u64::try_from(integer).ok())
        .ok_or(DatabaseError::Malformed)
}

fn channel_of(found: Option<&Row>) -> Result<ChannelId, DatabaseError> {
    let Some(Value::Blob(bytes)) = found.map(|row| row.get_value(0)).transpose()? else {
        return Err(DatabaseError::Malformed);
    };
    let bytes = bytes.try_into().map_err(|_| DatabaseError::Malformed)?;
    Ok(ChannelId::from_bytes(bytes))
}

/// An instant as its seconds and nanoseconds, which holds every one exactly.
fn instant_value(instant: Duration) -> Value {
    let seconds = instant.as_secs().to_be_bytes();
    let nanos = instant.subsec_nanos().to_be_bytes();
    Value::Blob([&seconds[..], &nanos[..]].concat())
}

fn instant_of(value: &Value) -> Result<Option<Duration>, DatabaseError> {
    let bytes = match value {
        Value::Null => return Ok(None),
        Value::Blob(bytes) => bytes,
        Value::Integer(_) | Value::Real(_) | Value::Text(_) => {
            return Err(DatabaseError::Malformed);
        }
    };
    bytes
        .split_first_chunk()
        .and_then(|(seconds, nanos)| {
            let seconds = u64::from_be_bytes(*seconds);
            let nanos = u32::from_be_bytes(nanos.try_into().ok()?);
            Some(Some(
                Duration::new(seconds, 0).checked_add(Duration::from_nanos(nanos.into()))?,
            ))
        })
        .ok_or(DatabaseError::Malformed)
}

impl Grain for MessageLog {
    type Interface = LogApi;
    type Error = DatabaseError;
}

impl Pinned for MessageLog {}

duplicate! {
    [
        handle_trait maybe_send message method;
        [LocalHandle] [] [Identify] [identify];
        [LocalHandle] [] [Append] [append];
        [LocalHandle] [] [Lines] [lines];
        [LocalHandle] [] [Read] [read];
        [LocalHandle] [] [ForgetEntries] [forget];
        [Handle] [+ Send] [Identify] [identify];
        [Handle] [+ Send] [Append] [append];
        [Handle] [+ Send] [Lines] [lines];
        [Handle] [+ Send] [Read] [read];
        [Handle] [+ Send] [ForgetEntries] [forget];
    ]
    impl<C> handle_trait<message, C> for MessageLog {
        fn handle(
            &mut self,
            msg: message,
            _: &mut C,
        ) -> impl Future<Output = Result<<message as Message>::Reply, DatabaseError>> maybe_send {
            self.method(msg)
        }
    }
}
