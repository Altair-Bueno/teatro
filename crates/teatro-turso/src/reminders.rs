//! Durable reminders kept by the [`ReminderTable`] grain.
//!
//! Each reminder is one row of the reminder table: the grain it reminds,
//! its name, the message stored encoded, when it is due and, for a
//! periodic one, its period. Registering or removing a reminder bumps the
//! row's generation, and a removed reminder leaves a tombstone so that its
//! generation keeps counting: a firing still under way when its reminder is
//! registered again or removed settles nothing.
//!
//! The table lives in a database of its own, apart from the [`Database`]
//! grain's: a second connection writing to the same file would make the
//! statements of one of them fail as busy.
//!
//! [`Database`]: crate::Database
//!
//! [`TursoReminders`] is the [`ReminderApi`] grain the silo pins; it only
//! writes rows. [`Firings`] takes due rows one by one, holding each for the
//! settings' `ack_wait`, delivers them outside any grain turn, and settles
//! them: a delivered one-shot is removed, a delivered periodic one moves to
//! its next slot on its own pace, and a failed one is tried again after the
//! settings' `retry_every`. Rows are held rather than locked, so a silo
//! that stops while delivering one leaves it to be delivered again once the
//! hold ends.

use alloc::borrow::Cow;
use alloc::boxed::Box;
use alloc::format;
use alloc::string::String;
use alloc::sync::Arc;
use alloc::vec;
use alloc::vec::Vec;
use core::fmt;
use core::future::Future;
use core::future::poll_fn;
use core::hash::Hash;
use core::marker::PhantomData;
use core::pin::Pin;
use core::pin::pin;
use core::time::Duration;
use std::collections::HashMap;
use std::collections::HashSet;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use derive_where::derive_where;
use duplicate::duplicate;
use futures_util::StreamExt as _;
use futures_util::future::Either;
use futures_util::future::select;
use futures_util::stream;
use teatro::Activation as _;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Handle;
use teatro::LocalHandle;
use teatro::LocalOnSilo;
use teatro::LocalQuery;
use teatro::Message;
use teatro::NoReply;
use teatro::OnSilo;
use teatro::Pinned;
use teatro::Query;
use teatro::SiloOnly;
use teatro::runtime::Decode;
use teatro::runtime::DecodeMail;
use teatro::runtime::Encode;
use teatro::runtime::Fingerprint;
use teatro::runtime::Pick;
use teatro::system::LinkApi;
use teatro::system::Register;
use teatro::system::ReminderApi;
use teatro::system::ReminderName;
use teatro::system::Schedule;
use teatro::system::Unregister;
use teatro_silo::ActivatorApi;
use teatro_silo::Binding;
use teatro_silo::BufferOf;
use teatro_silo::CallsApi;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::Cluster;
use teatro_silo::CodecOf;
use teatro_silo::Cx;
use teatro_silo::Envelope;
use teatro_silo::Mail;
use teatro_silo::Mailbox;
use teatro_silo::PeerOf;
use teatro_silo::ReplyReceiver;
use teatro_silo::ReplySender;
use teatro_silo::Resolution;
use teatro_silo::Resolver;
use teatro_silo::Route;
use teatro_silo::SendChannels;
use teatro_silo::Silo;
use teatro_silo::fatal;
use turso::Builder;
use turso::Connection;
use turso::IntoParams;
use turso::Row;
use turso::Value;

use crate::DatabaseError;
use crate::column;
use crate::quote_identifier;

/// Settings of the reminders a silo keeps in its [`ReminderTable`].
///
/// Reminders are due at instants of a [`WallClock`], counted in whole
/// milliseconds: periods that are not whole milliseconds are refused.
#[derive(Debug, Clone, PartialEq, Eq, bon::Builder)]
pub struct ReminderConfig {
    /// How many fired reminders of one interface a silo delivers at once.
    #[builder(default = Capacity::from_const(64))]
    pub in_flight: Capacity,
    /// How long a fired reminder is held for the silo delivering it. A silo
    /// still delivering one holds it again every half of it, so it does
    /// not bound how long grains take; one that stopped leaves the reminder
    /// to be delivered again once the hold ends.
    #[builder(default = Duration::from_secs(30))]
    pub ack_wait: Duration,
    /// How long after a failed delivery the next one comes, and after the
    /// database failed a silo looks for due reminders again.
    #[builder(default = Duration::from_secs(5))]
    pub retry_every: Duration,
    /// How many times a fired reminder is delivered before it is given up.
    /// A periodic reminder then waits for its next period.
    #[builder(default = Capacity::Unbounded)]
    pub delivery_attempts: Capacity,
    /// Longest a silo waits before looking for due reminders again. It
    /// hears of those its own reminder grain registers at once; this finds
    /// those other connections to the database wrote.
    #[builder(default = Duration::from_secs(10))]
    pub scan_every: Duration,
    /// Longest encoded grain key a reminder may have.
    #[builder(default = 1_024)]
    pub max_key_len: usize,
    /// Size of the first buffer a key is encoded into, doubled until the key
    /// fits or reaches `max_key_len`.
    #[builder(default = 64)]
    pub initial_buffer_len: usize,
}

impl Default for ReminderConfig {
    fn default() -> Self {
        Self::builder().build()
    }
}

/// The time since the Unix epoch, as a silo's binding tells it: an instant
/// of the wall clock, advanced by the binding's monotonic clock from the
/// moment it was read. Reminders are stored at its instants, so they keep
/// their time across restarts, and wait through the binding.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WallClock {
    epoch: Duration,
    monotonic: Duration,
}

impl WallClock {
    /// The system's wall clock, read now and advanced by `binding`.
    #[must_use]
    pub fn system(binding: &impl Binding) -> Self {
        let epoch = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        Self::starting_at(epoch, binding)
    }

    /// A clock telling `since_epoch` now, advanced by `binding`.
    #[must_use]
    pub fn starting_at(since_epoch: Duration, binding: &impl Binding) -> Self {
        Self {
            epoch: since_epoch,
            monotonic: binding.now(),
        }
    }

    /// Milliseconds since the Unix epoch, now.
    fn millis(&self, binding: &impl Binding) -> u64 {
        let now = self
            .epoch
            .saturating_add(binding.now().saturating_sub(self.monotonic));
        u64::try_from(now.as_millis()).unwrap_or(u64::MAX)
    }
}

/// The latest instant, in milliseconds since the Unix epoch, a reminder may
/// be due at: the largest the database stores.
const LATEST: u64 = i64::MAX.cast_unsigned();

/// Address of a stored reminder: the interface of the grain it reminds, the
/// grain's encoded key and the reminder's name.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ReminderRow {
    /// Fingerprint of the reminded grain's interface.
    pub interface: Fingerprint,
    /// The reminded grain's key, encoded.
    pub key: Vec<u8>,
    /// The reminder's name.
    pub name: ReminderName,
}

/// Register or replace a reminder, with no attempts made: deliver `message`,
/// encoded as `payload`, at `due`, and every `period` after it when given.
/// Instants and periods are milliseconds, instants since the Unix epoch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SaveReminder {
    /// The reminder.
    pub row: ReminderRow,
    /// The message delivered.
    pub message: Fingerprint,
    /// Its encoding.
    pub payload: Vec<u8>,
    /// When it is first delivered.
    pub due: u64,
    /// How long apart deliveries are; `None` for a one-shot.
    pub period: Option<u64>,
}

impl Message for SaveReminder {
    const NAME: &'static str = "_teatro.turso.database.save-reminder";
    type Reply = ();
}

/// Remove a reminder, if it exists.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DropReminder(pub ReminderRow);

impl Message for DropReminder {
    const NAME: &'static str = "_teatro.turso.database.drop-reminder";
    type Reply = ();
}

/// Take the reminder of grains of `interface` due the longest at `now`,
/// counting an attempt and holding it until `hold_until`: until then no
/// other take finds it, unless it is settled. Instants are milliseconds
/// since the Unix epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TakeReminder {
    /// Fingerprint of the interface of the reminded grains.
    pub interface: Fingerprint,
    /// The current instant.
    pub now: u64,
    /// When another take may find the reminder again.
    pub hold_until: u64,
}

impl Message for TakeReminder {
    const NAME: &'static str = "_teatro.turso.database.take-reminder";
    type Reply = Taken;
}

/// What a [`TakeReminder`] found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Taken {
    /// A reminder to deliver.
    Firing(Firing),
    /// None is due; the next one is due at this instant, if any.
    Idle(Option<u64>),
}

/// A reminder taken for delivery.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Firing {
    /// The reminder.
    pub row: ReminderRow,
    /// Its generation, which registering it again bumps.
    pub generation: u64,
    /// The message to deliver.
    pub message: Fingerprint,
    /// Its encoding.
    pub payload: Vec<u8>,
    /// The instant the firing was due at, retries aside.
    pub slot: u64,
    /// How long apart deliveries are; `None` for a one-shot.
    pub period: Option<u64>,
    /// How many times this firing was taken, this one included.
    pub attempts: u64,
}

/// Settle a reminder taken for delivery: move it to `next`, or remove it
/// when `None`. Nothing changes if it was registered again or removed since
/// it was taken, which its `generation` tells.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SettleReminder {
    /// The reminder.
    pub row: ReminderRow,
    /// Its generation when it was taken.
    pub generation: u64,
    /// When it is due next.
    pub next: Option<NextFiring>,
}

impl Message for SettleReminder {
    const NAME: &'static str = "_teatro.turso.database.settle-reminder";
    type Reply = ();
}

/// When a settled reminder is due next.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NextFiring {
    /// The instant its firing is due at, retries aside.
    pub slot: u64,
    /// The instant it is taken again.
    pub due: u64,
    /// How many times this firing was taken.
    pub attempts: u64,
}

/// The capability of keeping reminders, implemented by the
/// [`ReminderTable`] grain a silo hosts. Its only key is `()`.
#[teatro::interface(
    name = "_teatro.turso.reminder-table",
    version = 1,
    key = (),
    placement = SiloOnly,
)]
pub trait ReminderTableApi {
    #[accepts]
    #[local]
    fn save_reminder(_: SaveReminder);
    #[accepts]
    #[local]
    fn drop_reminder(_: DropReminder);
    #[accepts]
    #[local]
    fn take_reminder(_: TakeReminder);
    #[accepts]
    #[local]
    fn settle_reminder(_: SettleReminder);
}

/// Settings of a [`ReminderTable`] grain.
#[derive(Debug, Clone, PartialEq, Eq, bon::Builder)]
pub struct ReminderTableConfig {
    /// Name of the table reminders are kept in, `teatro_reminders` by
    /// default.
    #[builder(into, default = Cow::Borrowed("teatro_reminders"))]
    pub table: Cow<'static, str>,
}

impl Default for ReminderTableConfig {
    fn default() -> Self {
        Self::builder().build()
    }
}

/// The statements of the reminder table.
struct Statements {
    save: String,
    drop: String,
    take: String,
    hold: String,
    next: String,
    settle: String,
    remove: String,
}

impl Statements {
    /// Create the reminder table called `table` if missing.
    async fn create(connection: &Connection, table: &str) -> Result<Self, turso::Error> {
        let index = quote_identifier(&format!("{table}_due"));
        let table = quote_identifier(table);
        connection
            .execute(
                format!(
                    "CREATE TABLE IF NOT EXISTS {table} (\
                     interface INTEGER NOT NULL, \
                     key BLOB NOT NULL, \
                     name INTEGER NOT NULL, \
                     message INTEGER NOT NULL, \
                     payload BLOB, \
                     period INTEGER, \
                     slot INTEGER NOT NULL, \
                     due INTEGER, \
                     attempts INTEGER NOT NULL, \
                     generation INTEGER NOT NULL, \
                     PRIMARY KEY (interface, key, name))"
                ),
                (),
            )
            .await?;
        connection
            .execute(
                format!("CREATE INDEX IF NOT EXISTS {index} ON {table} (interface, due)"),
                (),
            )
            .await?;
        let row = "interface = ?1 AND key = ?2 AND name = ?3";
        Ok(Self {
            save: format!(
                "INSERT INTO {table} \
                 (interface, key, name, message, payload, period, slot, due, attempts, generation) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?7, 0, 1) \
                 ON CONFLICT (interface, key, name) DO UPDATE \
                 SET message = excluded.message, payload = excluded.payload, \
                 period = excluded.period, slot = excluded.slot, due = excluded.due, \
                 attempts = 0, generation = {table}.generation + 1"
            ),
            drop: format!(
                "UPDATE {table} SET payload = NULL, due = NULL, generation = generation + 1 \
                 WHERE {row} AND due IS NOT NULL"
            ),
            take: format!(
                "SELECT key, name, message, payload, period, slot, generation, attempts FROM {table} \
                 WHERE interface = ?1 AND due <= ?2 ORDER BY due LIMIT 1"
            ),
            hold: format!(
                "UPDATE {table} SET due = ?5, attempts = ?7 \
                 WHERE {row} AND generation = ?4 AND due <= ?6"
            ),
            next: format!("SELECT MIN(due) FROM {table} WHERE interface = ?1"),
            settle: format!(
                "UPDATE {table} SET slot = ?5, due = ?6, attempts = ?7 \
                 WHERE {row} AND generation = ?4"
            ),
            remove: format!(
                "UPDATE {table} SET payload = NULL, due = NULL, generation = generation + 1 \
                 WHERE {row} AND generation = ?4"
            ),
        })
    }
}

/// The first row `sql` yields, reading the others to the end.
async fn first(
    connection: &Connection,
    sql: &str,
    params: impl IntoParams,
) -> Result<Option<Row>, turso::Error> {
    let mut rows = connection.query(sql, params).await?;
    let found = rows.next().await?;
    if found.is_some() {
        while rows.next().await?.is_some() {}
    }
    Ok(found)
}

fn integer(value: &Value) -> Result<i64, DatabaseError> {
    match value {
        Value::Integer(integer) => Ok(*integer),
        Value::Null | Value::Real(_) | Value::Text(_) | Value::Blob(_) => {
            Err(DatabaseError::Malformed)
        }
    }
}

fn optional(value: &Value) -> Result<Option<i64>, DatabaseError> {
    match value {
        Value::Null => Ok(None),
        Value::Integer(integer) => Ok(Some(*integer)),
        Value::Real(_) | Value::Text(_) | Value::Blob(_) => Err(DatabaseError::Malformed),
    }
}

fn blob(value: Value) -> Result<Vec<u8>, DatabaseError> {
    match value {
        Value::Blob(bytes) => Ok(bytes),
        Value::Null | Value::Integer(_) | Value::Real(_) | Value::Text(_) => {
            Err(DatabaseError::Malformed)
        }
    }
}

const fn name_column(name: ReminderName) -> i64 {
    name.get().cast_signed()
}

/// The [`ReminderTableApi`] grain: a [`Pinned`] grain owning the one
/// connection through which a silo keeps its reminders. A silo hosts it
/// once, serving the key `()`. Every request runs as a write turn.
///
/// Open it on a database file of its own rather than the [`Database`]'s:
/// both write, and SQLite lets one connection write to a file at a time.
///
/// [`Database`]: crate::Database
#[derive(teatro::LocalDispatch, teatro::Dispatch)]
pub struct ReminderTable {
    connection: Connection,
    statements: Statements,
}

impl fmt::Debug for ReminderTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReminderTable")
            .field("connection", &self.connection)
            .finish_non_exhaustive()
    }
}

impl Grain for ReminderTable {
    type Interface = ReminderTableApi;
    type Error = DatabaseError;
}

impl Pinned for ReminderTable {}

impl ReminderTable {
    /// Open a fresh in-memory database, lost when the grain drops.
    ///
    /// # Errors
    ///
    /// Fails if the database or its table cannot be created.
    pub async fn memory(config: &ReminderTableConfig) -> Result<Self, turso::Error> {
        Self::open(":memory:", config).await
    }

    /// Open the database file at `path`, creating it if needed;
    /// `":memory:"` opens an in-memory database.
    ///
    /// # Errors
    ///
    /// Fails if the database cannot be opened or its table created.
    pub async fn open(path: &str, config: &ReminderTableConfig) -> Result<Self, turso::Error> {
        let database = Builder::new_local(path).build().await?;
        Self::new(&database, config).await
    }

    /// Connect to an existing database once, creating the table if missing.
    ///
    /// # Errors
    ///
    /// Fails if the database refuses a connection or the table cannot be
    /// created.
    pub async fn new(
        database: &turso::Database,
        config: &ReminderTableConfig,
    ) -> Result<Self, turso::Error> {
        let connection = database.connect()?;
        let statements = Statements::create(&connection, &config.table).await?;
        Ok(Self {
            connection,
            statements,
        })
    }

    async fn save_reminder(&mut self, save: SaveReminder) -> Result<(), DatabaseError> {
        let SaveReminder {
            row,
            message,
            payload,
            due,
            period,
        } = save;
        let params = (
            column(row.interface),
            row.key,
            name_column(row.name),
            column(message),
            payload,
            period.map(u64::cast_signed),
            due.cast_signed(),
        );
        self.connection
            .execute(&self.statements.save, params)
            .await?;
        Ok(())
    }

    async fn drop_reminder(
        &mut self,
        DropReminder(row): DropReminder,
    ) -> Result<(), DatabaseError> {
        let params = (column(row.interface), row.key, name_column(row.name));
        self.connection
            .execute(&self.statements.drop, params)
            .await?;
        Ok(())
    }

    async fn take_reminder(&mut self, take: TakeReminder) -> Result<Taken, DatabaseError> {
        let interface = column(take.interface);
        let now = take.now.cast_signed();
        let found = first(&self.connection, &self.statements.take, (interface, now)).await?;
        let Some(found) = found else {
            let next = first(&self.connection, &self.statements.next, (interface,)).await?;
            let next = match next {
                Some(next) => optional(&next.get_value(0)?)?.map(i64::cast_unsigned),
                None => None,
            };
            return Ok(Taken::Idle(next));
        };
        let key = blob(found.get_value(0)?)?;
        let name = integer(&found.get_value(1)?)?;
        let generation = integer(&found.get_value(6)?)?;
        let attempts = integer(&found.get_value(7)?)?.saturating_add(1);
        let params = (
            interface,
            key.clone(),
            name,
            generation,
            take.hold_until.cast_signed(),
            now,
            attempts,
        );
        if self
            .connection
            .execute(&self.statements.hold, params)
            .await?
            == 0
        {
            return Ok(Taken::Idle(Some(take.now)));
        }
        Ok(Taken::Firing(Firing {
            row: ReminderRow {
                interface: take.interface,
                key,
                name: ReminderName::from(name.cast_unsigned()),
            },
            generation: generation.cast_unsigned(),
            message: Fingerprint::from(integer(&found.get_value(2)?)?.cast_unsigned()),
            payload: blob(found.get_value(3)?)?,
            period: optional(&found.get_value(4)?)?.map(i64::cast_unsigned),
            slot: integer(&found.get_value(5)?)?.cast_unsigned(),
            attempts: attempts.cast_unsigned(),
        }))
    }

    async fn settle_reminder(&mut self, settle: SettleReminder) -> Result<(), DatabaseError> {
        let SettleReminder {
            row,
            generation,
            next,
        } = settle;
        let row = (
            column(row.interface),
            row.key,
            name_column(row.name),
            generation.cast_signed(),
        );
        match next {
            None => {
                self.connection
                    .execute(&self.statements.remove, row)
                    .await?
            }
            Some(NextFiring {
                slot,
                due,
                attempts,
            }) => {
                let (interface, key, name, generation) = row;
                let params = (
                    interface,
                    key,
                    name,
                    generation,
                    slot.cast_signed(),
                    due.cast_signed(),
                    attempts.cast_signed(),
                );
                self.connection
                    .execute(&self.statements.settle, params)
                    .await?
            }
        };
        Ok(())
    }
}

duplicate! {
    [
        handle_trait maybe_send message method;
        [LocalHandle] [] [SaveReminder] [save_reminder];
        [LocalHandle] [] [DropReminder] [drop_reminder];
        [LocalHandle] [] [TakeReminder] [take_reminder];
        [LocalHandle] [] [SettleReminder] [settle_reminder];
        [Handle] [+ Send] [SaveReminder] [save_reminder];
        [Handle] [+ Send] [DropReminder] [drop_reminder];
        [Handle] [+ Send] [TakeReminder] [take_reminder];
        [Handle] [+ Send] [SettleReminder] [settle_reminder];
    ]
    impl<C> handle_trait<message, C> for ReminderTable {
        fn handle(
            &mut self,
            msg: message,
            _: &mut C,
        ) -> impl Future<Output = Result<<message as Message>::Reply, DatabaseError>> maybe_send {
            self.method(msg)
        }
    }
}

/// Delivers a message stored encoded to a grain, telling whether the grain
/// answered it.
type Deliver<I, S, F> = fn(&'static S, <I as GrainInterface>::Key, BufferOf<S>) -> F;

/// A delivery under way on the current thread, telling whether the grain
/// answered.
pub type LocalDelivery = Pin<Box<dyn Future<Output = bool>>>;

/// A delivery under way on any thread, telling whether the grain answered.
pub type SendDelivery = Pin<Box<dyn Future<Output = bool> + Send>>;

/// The messages that reminders of grains of interface `I` may deliver from
/// silo `S`. Reminders with other messages are refused.
///
/// Silos whose [`ReminderTable`]s share a database share its reminders. One
/// that runs its [`Firings`] must know every message any of them registers: a
/// reminder it takes and does not know uses up an attempt, and may be given
/// up. A silo that cannot does not run them: it drops those [`reminders`]
/// returned.
///
/// `F` is [`SendDelivery`] for silos hosting grains on any thread, and
/// [`LocalDelivery`] for silos keeping them on one.
#[derive_where(Default)]
pub struct Known<I: GrainInterface, S: Silo, F> {
    messages: HashMap<Fingerprint, Deliver<I, S, F>>,
}

impl<I: GrainInterface, S: Silo, F> fmt::Debug for Known<I, S, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_set().entries(self.messages.keys()).finish()
    }
}

impl<I: GrainInterface, S: Silo> Known<I, S, SendDelivery> {
    /// Also deliver message `M`, of any interface the grains of `I` this
    /// silo routes implement. `N` says which, and is always inferred.
    #[must_use]
    pub fn knowing<M, N>(mut self) -> Self
    where
        <S as Route<I>>::Implements: Pick<M, N>,
        I: GrainInterface<Key: Hash + Send>,
        M: Message,
        CodecOf<S>: Encode<I::Key>,
        S: Route<I, Implements: DecodeMail<CodecOf<S>>> + Sync,
        Mail<I, S>: Send,
        <S::Binding as Binding>::Channels: SendChannels,
        <S::Binding as Binding>::Sleep: Send,
        Envelope<I, S, Mail<I, S>>: Send,
        Envelope<ActivatorApi<I, S, Mail<I, S>>, S>: Send,
        Mailbox<I, S, Mail<I, S>>: Send,
        Mailbox<ActivatorApi<I, S, Mail<I, S>>, S>: Send,
        Resolution<I, S, Mail<I, S>>: Send,
        Resolver<I, S, Mail<I, S>>: Send,
        ReplySender<S>: Send,
        ReplyReceiver<S>: Send,
        Mailbox<CallsApi<S>, S>: Send,
        Envelope<CallsApi<S>, S>: Send,
        Mailbox<LinkApi<<S::Cluster as Cluster>::Buffer, PeerOf<S>>, S>: Send,
        Envelope<LinkApi<<S::Cluster as Cluster>::Buffer, PeerOf<S>>, S>: Send,
    {
        self.messages
            .insert(Fingerprint::message::<M>(), |silo, key, payload| {
                let to = GrainId::<I>::new(key);
                let answered = Client::new(silo).request_encoded::<I, M>(&to, payload);
                Box::pin(async move { answered.await.is_ok() })
            });
        self
    }
}

impl<I: GrainInterface, S: Silo> Known<I, S, LocalDelivery> {
    /// Also deliver message `M`, of any interface the grains of `I` this
    /// silo routes implement. `N` says which, and is always inferred.
    #[must_use]
    pub fn knowing<M, N>(mut self) -> Self
    where
        <S as Route<I>>::Implements: Pick<M, N>,
        I: GrainInterface<Key: Hash>,
        M: Message,
        CodecOf<S>: Encode<I::Key>,
        S: Route<I, Implements: DecodeMail<CodecOf<S>>>,
    {
        self.messages
            .insert(Fingerprint::message::<M>(), |silo, key, payload| {
                let to = GrainId::<I>::new(key);
                let answered = Client::new(silo).request_encoded_local::<I, M>(&to, payload);
                Box::pin(async move { answered.await.is_ok() })
            });
        self
    }
}

type ChannelsOf<S> = <<S as Silo>::Binding as Binding>::Channels;

/// Tells the [`Firings`] of its silo that a reminder was registered.
type Wake<S> = <ChannelsOf<S> as Channels>::Sender<()>;

/// What [`Firings`] hears registrations on.
type Woken<S> = <ChannelsOf<S> as Channels>::Receiver<()>;

/// The reminders of grains of interface `I` kept in the [`Database`](crate::Database) of
/// silo `S`: the grain for the silo to pin for all keys, and the firings for
/// it to deliver once started.
///
/// `codec` is the codec of the silo's cluster, as messages reach the grain
/// already written with it, and `clock` the clock reminders are due by.
pub fn reminders<I, S, F>(
    codec: CodecOf<S>,
    clock: WallClock,
    known: Known<I, S, F>,
    settings: &ReminderConfig,
) -> (TursoReminders<I, S>, Firings<I, S, F>)
where
    I: GrainInterface,
    S: Silo,
{
    let (wake, woken) = ChannelsOf::<S>::channel(Capacity::ONE);
    let codec = Arc::new(codec);
    let grain = TursoReminders {
        codec: Arc::clone(&codec),
        messages: known.messages.keys().copied().collect(),
        clock,
        wake: wake.clone(),
        max_key_len: settings.max_key_len,
        initial_buffer_len: settings.initial_buffer_len,
        interface: PhantomData,
    };
    let firings = Firings {
        woken,
        plan: Plan {
            codec,
            known,
            clock,
            wake,
            in_flight: settings.in_flight,
            ack_wait: settings.ack_wait,
            retry_every: settings.retry_every,
            attempts: settings.delivery_attempts,
            scan_every: settings.scan_every,
        },
    };
    (grain, firings)
}

/// The [`ReminderApi`] grain of grains of interface `I`, keeping their
/// reminders in the [`Database`](crate::Database) of silo `S`, from [`reminders`]. One
/// pinned instance serves every reminder of `I` on its silo.
///
/// It refuses messages its [`Known`] does not list, periods that are not
/// whole milliseconds, and instants too far away to store.
#[derive(teatro::LocalDispatch, teatro::Dispatch)]
#[dispatch(reads)]
pub struct TursoReminders<I: GrainInterface, S: Silo> {
    codec: Arc<CodecOf<S>>,
    messages: HashSet<Fingerprint>,
    clock: WallClock,
    wake: Wake<S>,
    max_key_len: usize,
    initial_buffer_len: usize,
    interface: PhantomData<fn() -> I>,
}

impl<I: GrainInterface, S: Silo> fmt::Debug for TursoReminders<I, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TursoReminders")
            .field("interface", &I::NAME)
            .field("messages", &self.messages)
            .finish_non_exhaustive()
    }
}

impl<I: GrainInterface, S: Silo> Grain for TursoReminders<I, S> {
    type Interface = ReminderApi<I, BufferOf<S>>;
    type Error = NoReply;
}

impl<I: GrainInterface, S: Silo> Pinned for TursoReminders<I, S> {}

/// When `schedule`, set at `now`, is first due and how long apart it fires,
/// in milliseconds; `None` for periods that are not whole milliseconds and
/// instants too far away to store.
fn timing(schedule: Schedule, now: u64) -> Option<(u64, Option<u64>)> {
    let millis = |span: Duration| u64::try_from(span.as_nanos().div_ceil(1_000_000)).ok();
    let (after, period) = match schedule {
        Schedule::Once(after) => (millis(after)?, None),
        Schedule::Every(period) => {
            let whole =
                period >= Duration::from_millis(1) && period.subsec_nanos() % 1_000_000 == 0;
            let period = millis(period).filter(|_| whole)?;
            (period, Some(period))
        }
    };
    let due = now.checked_add(after).filter(|due| *due <= LATEST)?;
    Some((due, period))
}

impl<I: GrainInterface, S: Silo> TursoReminders<I, S>
where
    CodecOf<S>: Encode<I::Key>,
{
    fn row(&self, key: &I::Key, name: ReminderName) -> Result<ReminderRow, NoReply> {
        let mut buf = vec![0; self.initial_buffer_len.clamp(1, self.max_key_len.max(1))];
        let key = loop {
            match self.codec.encode(key, &mut buf) {
                Ok(len) => {
                    buf.truncate(len);
                    break buf;
                }
                Err(_) if buf.len() >= self.max_key_len => return Err(NoReply),
                Err(_) => {
                    let len = buf.len().saturating_mul(2).clamp(1, self.max_key_len);
                    buf.resize(len, 0);
                }
            }
        };
        Ok(ReminderRow {
            interface: Fingerprint::interface::<I>(),
            key,
            name,
        })
    }

    fn save(
        &self,
        binding: &S::Binding,
        (target, name): &(GrainId<I>, ReminderName),
        register: &Register<BufferOf<S>>,
    ) -> Result<SaveReminder, NoReply> {
        if !self.messages.contains(&register.message) {
            return Err(NoReply);
        }
        let (due, period) = timing(register.schedule, self.clock.millis(binding)).ok_or(NoReply)?;
        Ok(SaveReminder {
            row: self.row(target.key(), *name)?,
            message: register.message,
            payload: register.payload.as_ref().to_vec(),
            due,
            period,
        })
    }
}

duplicate! {
[
    query_trait on_silo maybe_send shared_bounds;
    [LocalQuery] [LocalOnSilo] [] [];
    [Query] [OnSilo] [+ Send] [S: Sync, I::Key: Send + Sync, Wake<S>: Send + Sync,];
]
impl<I, S> query_trait<Register<BufferOf<S>>, Cx<S, ReminderApi<I, BufferOf<S>>>>
    for TursoReminders<I, S>
where
    I: GrainInterface,
    S: Silo,
    CodecOf<S>: Encode<I::Key>,
    Cx<S, ReminderApi<I, BufferOf<S>>>: on_silo<ReminderTableApi, SaveReminder>,
    shared_bounds
{
    fn query(
        &self,
        register: Register<BufferOf<S>>,
        cx: &mut Cx<S, ReminderApi<I, BufferOf<S>>>,
    ) -> impl Future<Output = Result<(), NoReply>> maybe_send {
        let save = self.save(cx.silo().binding(), cx.id().key(), &register);
        async move {
            on_silo::<ReminderTableApi, SaveReminder>::call_local(cx, &(), save?).await?;
            let _already_woken = ChannelsOf::<S>::try_send(&self.wake, ());
            Ok(())
        }
    }
}

impl<I, S, C> query_trait<Unregister, C> for TursoReminders<I, S>
where
    I: GrainInterface,
    S: Silo,
    CodecOf<S>: Encode<I::Key>,
    C: on_silo<ReminderTableApi, DropReminder>
        + teatro::Activation<Interface = ReminderApi<I, BufferOf<S>>> maybe_send,
    shared_bounds
{
    fn query(
        &self,
        Unregister: Unregister,
        cx: &mut C,
    ) -> impl Future<Output = Result<(), NoReply>> maybe_send {
        let (target, name) = cx.id().key();
        let row = self.row(target.key(), *name);
        async move { Ok(on_silo::<ReminderTableApi, DropReminder>::call_local(cx, &(), DropReminder(row?)).await?) }
    }
}
}

/// The fired reminders of grains of interface `I`, from [`reminders`], for
/// silo `S` to deliver.
///
/// Each is delivered until its grain answers it: again after the settings'
/// `retry_every` when the grain fails or cannot be reached, and once its
/// hold ends when the silo stops working on it. Grains may therefore see a
/// firing twice. A periodic reminder fires once for all the periods that
/// passed while nobody delivered it, and then keeps its pace.
pub struct Firings<I: GrainInterface, S: Silo, F> {
    woken: Woken<S>,
    plan: Plan<I, S, F>,
}

impl<I: GrainInterface, S: Silo, F> fmt::Debug for Firings<I, S, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Firings")
            .field("interface", &I::NAME)
            .field("known", &self.plan.known)
            .field("in_flight", &self.plan.in_flight)
            .finish_non_exhaustive()
    }
}

/// How [`Firings`] deliver and settle reminders.
struct Plan<I: GrainInterface, S: Silo, F> {
    codec: Arc<CodecOf<S>>,
    known: Known<I, S, F>,
    clock: WallClock,
    wake: Wake<S>,
    in_flight: Capacity,
    ack_wait: Duration,
    retry_every: Duration,
    attempts: Capacity,
    scan_every: Duration,
}

fn millis(span: Duration) -> u64 {
    u64::try_from(span.as_millis()).unwrap_or(u64::MAX)
}

impl<I: GrainInterface, S: Silo, F> Plan<I, S, F> {
    /// When `firing`, delivered or given up at `now`, is due next: the
    /// first slot of its pace after `now`, or never for a one-shot.
    fn following(firing: &Firing, now: u64) -> Option<NextFiring> {
        let period = firing.period?.max(1);
        let passed = now.saturating_sub(firing.slot) / period;
        let slot = passed
            .saturating_add(1)
            .saturating_mul(period)
            .saturating_add(firing.slot)
            .min(LATEST);
        Some(NextFiring {
            slot,
            due: slot,
            attempts: 0,
        })
    }

    /// When `firing`, which `delivered` or not at `now`, is due next.
    fn next(&self, firing: &Firing, delivered: bool, now: u64) -> Option<NextFiring> {
        let last = self.attempts.limit().is_some_and(|most| {
            usize::try_from(firing.attempts).map_or(true, |attempts| attempts >= most)
        });
        if delivered || last {
            return Self::following(firing, now);
        }
        Some(NextFiring {
            slot: firing.slot,
            due: now.saturating_add(millis(self.retry_every)).min(LATEST),
            attempts: firing.attempts,
        })
    }

    /// The delivery of `firing`, or `None` when this silo cannot deliver it.
    fn deliver(&self, silo: &'static S, firing: &Firing) -> Option<F>
    where
        CodecOf<S>: Decode<I::Key>,
    {
        let deliver = self.known.deliver(firing.message)?;
        let key: I::Key = self.codec.decode(&firing.row.key).ok()?;
        Some(deliver(silo, key, firing.payload.clone().into()))
    }

    /// How long to wait for the next firing, due at `next`, at `now`.
    fn pause(&self, next: Option<u64>, now: u64) -> Duration {
        next.map_or(self.scan_every, |next| {
            Duration::from_millis(next.saturating_sub(now)).min(self.scan_every)
        })
    }
}

impl<I: GrainInterface, S: Silo, F> Known<I, S, F> {
    fn deliver(&self, message: Fingerprint) -> Option<Deliver<I, S, F>> {
        self.messages.get(&message).copied()
    }
}

duplicate! {
[
    flavor request maybe_send shared_bounds;
    [LocalDelivery] [request_local] [] [];
    [
        SendDelivery
    ] [
        request
    ] [
        + Send
    ] [
        S: Sync,
        I::Key: Send + Sync,
        CodecOf<S>: Send + Sync,
        Woken<S>: Send,
        Wake<S>: Send + Sync,
        <S::Binding as Binding>::Channels: SendChannels,
        <S::Binding as Binding>::Sleep: Send,
        Mail<ReminderTableApi, S>: Send,
        Envelope<ReminderTableApi, S, Mail<ReminderTableApi, S>>: Send,
        Envelope<ActivatorApi<ReminderTableApi, S, Mail<ReminderTableApi, S>>, S>: Send,
        Mailbox<ReminderTableApi, S, Mail<ReminderTableApi, S>>: Send,
        Mailbox<ActivatorApi<ReminderTableApi, S, Mail<ReminderTableApi, S>>, S>: Send,
        Resolution<ReminderTableApi, S, Mail<ReminderTableApi, S>>: Send,
        Resolver<ReminderTableApi, S, Mail<ReminderTableApi, S>>: Send,
        ReplySender<S>: Send,
        ReplyReceiver<S>: Send,
        Mailbox<CallsApi<S>, S>: Send,
        Envelope<CallsApi<S>, S>: Send,
        Mailbox<LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        Envelope<LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
    ];
]
impl<I, S> Firings<I, S, flavor>
where
    I: GrainInterface,
    S: Silo + Route<ReminderTableApi>,
    CodecOf<S>: Decode<I::Key>,
    shared_bounds
{
    /// Deliver fired reminders to their grains through `silo`, which must
    /// have started, until `shutdown` resolves and those under way are
    /// settled. While the database fails, it keeps trying to reach it again.
    ///
    /// Resolve `shutdown`, and await this, before
    /// [draining](teatro_silo::Running::drain) the silo: a draining silo
    /// starts no grains, so its deliveries fail and count as attempts.
    ///
    /// Firings are taken one by one, so that none waits in this silo for
    /// room while its hold runs out.
    ///
    /// A panic while it runs, such as of the codec, ends the process, as one
    /// in a grain does.
    pub async fn run(self, silo: &'static S, shutdown: impl Future<Output = ()> maybe_send) {
        fatal("the turso firings", self.hand_out(silo, shutdown)).await;
    }

    /// The loop of [`run`](Self::run).
    async fn hand_out(self, silo: &'static S, shutdown: impl Future<Output = ()> maybe_send) {
        let Self { woken, plan } = self;
        let plan = &plan;
        let firings = stream::unfold(woken, move |mut woken| async move {
            let firing = plan.take(silo, &mut woken).await;
            Some((firing, woken))
        });
        firings
            .take_until(shutdown)
            .for_each_concurrent(plan.in_flight.limit(), |firing| plan.settle(silo, firing))
            .await;
    }
}

impl<I, S> Plan<I, S, flavor>
where
    I: GrainInterface,
    S: Silo + Route<ReminderTableApi>,
    CodecOf<S>: Decode<I::Key>,
    shared_bounds
{
    fn ask<M>(silo: &'static S, msg: M) -> impl Future<Output = Result<M::Reply, NoReply>> maybe_send
    where
        M: Message<Reply: Send> maybe_send,
        ReminderTableApi: teatro::Receives<M>,
        <ReminderTableApi as GrainInterface>::Placement: teatro_silo::Sends<S, ReminderTableApi, M>
            + teatro_silo::Awaits<S, ReminderTableApi, M>,
    {
        let asked = Client::new(silo).request(&GrainId::<ReminderTableApi>::new(()), msg);
        async move { Ok(asked.await.map_err(|_| NoReply)?.reply().await?) }
    }

    /// The next firing due, waiting for it.
    async fn take(&self, silo: &'static S, woken: &mut Woken<S>) -> Firing {
        let binding = silo.binding();
        loop {
            let now = self.clock.millis(binding);
            let take = TakeReminder {
                interface: Fingerprint::interface::<I>(),
                now,
                hold_until: now.saturating_add(millis(self.ack_wait)).min(LATEST),
            };
            let pause = match Self::ask(silo, take).await {
                Ok(Taken::Firing(firing)) => return firing,
                Ok(Taken::Idle(next)) => self.pause(next, now),
                Err(NoReply) => self.retry_every,
            };
            if pause.is_zero() {
                continue;
            }
            let slept = pin!(binding.sleep(pause));
            let heard = pin!(poll_fn(|cx| ChannelsOf::<S>::poll_recv(woken, cx)));
            if let Either::Right((None, slept)) = select(slept, heard).await {
                slept.await;
            }
        }
    }

    /// Deliver `firing` once and settle it, holding it longer while the
    /// delivery lasts.
    async fn settle(&self, silo: &'static S, firing: Firing) {
        let binding = silo.binding();
        let delivered = match self.deliver(silo, &firing) {
            Some(delivery) => {
                let mut delivery = pin!(delivery);
                loop {
                    let waited = pin!(binding.sleep(self.ack_wait / 2));
                    match select(&mut delivery, waited).await {
                        Either::Left((delivered, _)) => break delivered,
                        Either::Right(((), _)) => {
                            let now = self.clock.millis(binding);
                            let hold = SettleReminder {
                                row: firing.row.clone(),
                                generation: firing.generation,
                                next: Some(NextFiring {
                                    slot: firing.slot,
                                    due: now.saturating_add(millis(self.ack_wait)).min(LATEST),
                                    attempts: firing.attempts,
                                }),
                            };
                            let _held_again_if_answered = Self::ask(silo, hold).await;
                        }
                    }
                }
            }
            None => false,
        };
        let next = self.next(&firing, delivered, self.clock.millis(binding));
        let settle = SettleReminder {
            row: firing.row,
            generation: firing.generation,
            next,
        };
        let _delivered_again_once_held_if_unsettled = Self::ask(silo, settle).await;
        let _already_woken = ChannelsOf::<S>::try_send(&self.wake, ());
    }
}
}
