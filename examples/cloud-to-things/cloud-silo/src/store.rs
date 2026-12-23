//! Storage every cloud silo shares, wherever it runs: the rows of
//! `teatro-turso`'s store grains, kept in etcd instead of `SQLite`.
//!
//! The store grains only know the [`DatabaseApi`] capability, so a silo
//! changes where its grains are kept by hosting another grain for it.

use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;
use core::fmt::Write as _;
use core::future::Future;
use core::future::ready;
use core::time::Duration;

use etcd_client::Client;
use etcd_client::Compare;
use etcd_client::CompareOp;
use etcd_client::Txn;
use etcd_client::TxnOp;
use teatro::Dispatch;
use teatro::Grain;
use teatro::NoReply;
use teatro::Pinned;
use teatro::Query;
use teatro::system::Conflict;
use teatro::system::ETag;
use teatro_etcd::EtcdConfig;
use teatro_turso::ClearRow;
use teatro_turso::DatabaseApi;
use teatro_turso::LoadRow;
use teatro_turso::RowId;
use teatro_turso::SaveRow;
use teatro_turso::ScanRows;
use teatro_turso::ScannedRows;
use tokio::time::timeout;

/// The rows of a cluster, in the etcd holding its directory. A row's tag is
/// the revision etcd last changed it at, which no later row repeats.
///
/// Every request runs as a read turn, because etcd orders the changes: rows
/// are loaded and saved alongside each other.
///
/// No silo of the example asks which rows there are, so a [`ScanRows`] gets
/// no reply.
#[derive(Clone, Dispatch)]
#[dispatch(reads)]
pub struct EtcdRows {
    client: Client,
    base: String,
    patience: Duration,
}

impl core::fmt::Debug for EtcdRows {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("EtcdRows")
            .field("base", &self.base)
            .finish_non_exhaustive()
    }
}

impl EtcdRows {
    /// Keep rows in the etcd and cluster of `settings`, connecting as the
    /// directory does.
    ///
    /// # Errors
    ///
    /// When etcd cannot be reached.
    pub async fn connect(settings: &EtcdConfig) -> Result<Self, etcd_client::Error> {
        let options = settings.connect_options();
        Ok(Self {
            client: Client::connect(&settings.endpoints, Some(options)).await?,
            base: format!("/{}/{}/grains", settings.prefix, settings.cluster),
            patience: settings.request_timeout,
        })
    }

    fn key(&self, RowId { interface, key }: &RowId) -> String {
        let mut path = format!("{}/{:016x}/", self.base, interface.get());
        for byte in key {
            let _infallible = write!(path, "{byte:02x}");
        }
        path
    }

    async fn load(&self, LoadRow(row): LoadRow) -> Result<Option<(Vec<u8>, ETag)>, NoReply> {
        let mut client = self.client.clone();
        let found = timeout(self.patience, client.get(self.key(&row), None))
            .await
            .map_err(|_elapsed| NoReply)?
            .map_err(|_unreachable| NoReply)?;
        found
            .kvs()
            .first()
            .map(|row| Ok((row.value().to_vec(), tag(row.mod_revision())?)))
            .transpose()
    }

    /// Run `change` if the row at `key` is still as `expected`, and return
    /// its revision.
    async fn change(
        &self,
        key: String,
        expected: Option<ETag>,
        change: TxnOp,
    ) -> Result<Result<ETag, Conflict>, NoReply> {
        let unchanged = match expected {
            Some(ETag(tag)) => {
                let revision = i64::try_from(tag).map_err(|_not_ours| NoReply)?;
                Compare::mod_revision(key, CompareOp::Equal, revision)
            }
            None => Compare::create_revision(key, CompareOp::Equal, 0),
        };
        let mut client = self.client.clone();
        let txn = Txn::new().when([unchanged]).and_then([change]);
        let done = timeout(self.patience, client.txn(txn))
            .await
            .map_err(|_elapsed| NoReply)?
            .map_err(|_unreachable| NoReply)?;
        if !done.succeeded() {
            return Ok(Err(Conflict));
        }
        tag(done.header().ok_or(NoReply)?.revision()).map(Ok)
    }

    async fn save(&self, save: SaveRow) -> Result<Result<ETag, Conflict>, NoReply> {
        let SaveRow {
            row,
            value,
            expected,
        } = save;
        let key = self.key(&row);
        let put = TxnOp::put(key.clone(), value, None);
        self.change(key, expected, put).await
    }

    async fn clear(
        &self,
        ClearRow { row, expected }: ClearRow,
    ) -> Result<Result<(), Conflict>, NoReply> {
        let key = self.key(&row);
        let delete = TxnOp::delete(key.clone(), None);
        let cleared = self.change(key, Some(expected), delete).await?;
        Ok(cleared.map(|_revision| ()))
    }
}

fn tag(revision: i64) -> Result<ETag, NoReply> {
    u64::try_from(revision)
        .map(ETag)
        .map_err(|_negative| NoReply)
}

impl Grain for EtcdRows {
    type Interface = DatabaseApi;
    type Error = NoReply;
}

impl Pinned for EtcdRows {}

impl<C> Query<LoadRow, C> for EtcdRows {
    fn query(
        &self,
        load: LoadRow,
        _: &mut C,
    ) -> impl Future<Output = Result<Option<(Vec<u8>, ETag)>, NoReply>> + Send {
        self.load(load)
    }
}

impl<C> Query<SaveRow, C> for EtcdRows {
    fn query(
        &self,
        save: SaveRow,
        _: &mut C,
    ) -> impl Future<Output = Result<Result<ETag, Conflict>, NoReply>> + Send {
        self.save(save)
    }
}

impl<C> Query<ScanRows, C> for EtcdRows {
    fn query(
        &self,
        _: ScanRows,
        _: &mut C,
    ) -> impl Future<Output = Result<ScannedRows, NoReply>> + Send {
        ready(Err(NoReply))
    }
}

impl<C> Query<ClearRow, C> for EtcdRows {
    fn query(
        &self,
        clear: ClearRow,
        _: &mut C,
    ) -> impl Future<Output = Result<Result<(), Conflict>, NoReply>> + Send {
        self.clear(clear)
    }
}
