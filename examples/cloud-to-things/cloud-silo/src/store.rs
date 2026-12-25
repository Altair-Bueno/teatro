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
use core::time::Duration;

use etcd_client::Client;
use etcd_client::Compare;
use etcd_client::CompareOp;
use etcd_client::Error;
use etcd_client::GetOptions;
use etcd_client::GetResponse;
use etcd_client::Txn;
use etcd_client::TxnOp;
use teatro::Grain;
use teatro::LocalDispatch;
use teatro::LocalQuery;
use teatro::NoReply;
use teatro::Pinned;
use teatro::runtime::Fingerprint;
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
use tonic::Code;

/// The rows of a cluster, in the etcd holding its directory. A row's tag is
/// the revision etcd last changed it at, which no later row repeats.
///
/// Every request runs as a read turn, because etcd orders the changes: rows
/// are loaded and saved alongside each other.
///
/// A [`ScanRows`] reads a page with one range request, or with smaller ones
/// if the values of a page are more than the client takes in one message. A
/// key among the rows that stands for no row's key is left out, and traced as
/// an error; a page of nothing but such keys is read past in the same turn.
#[derive(Clone, LocalDispatch)]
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
    pub async fn connect(settings: &EtcdConfig) -> Result<Self, Error> {
        let options = settings.connect_options();
        Ok(Self {
            client: Client::connect(&settings.endpoints, Some(options)).await?,
            base: format!("/{}/{}/grains", settings.prefix, settings.cluster),
            patience: settings.request_timeout,
        })
    }

    fn key(&self, RowId { interface, key }: &RowId) -> String {
        let mut path = self.prefix(*interface);
        for byte in key {
            let _infallible = write!(path, "{byte:02x}");
        }
        path
    }

    /// What the keys of the rows of `interface` start with.
    fn prefix(&self, interface: Fingerprint) -> String {
        format!("{}/{:016x}/", self.base, interface.get())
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

    /// The keys from `from` to before `end`, `limit` of them at most, or
    /// fewer if the reply would be more than the client takes.
    async fn range(
        &self,
        from: &[u8],
        end: &[u8],
        mut limit: usize,
    ) -> Result<GetResponse, NoReply> {
        loop {
            let options = GetOptions::new()
                .with_range(end)
                .with_limit(i64::try_from(limit).unwrap_or(i64::MAX));
            let mut client = self.client.clone();
            let found = timeout(self.patience, client.get(from, Some(options)))
                .await
                .map_err(|_elapsed| NoReply)?;
            match found {
                Ok(found) => return Ok(found),
                Err(Error::GRpcStatus(status))
                    if status.code() == Code::OutOfRange && limit > 1 =>
                {
                    limit /= 2;
                }
                Err(_unreachable) => return Err(NoReply),
            }
        }
    }

    async fn scan(&self, scan: ScanRows) -> Result<ScannedRows, NoReply> {
        let ScanRows {
            interface,
            after,
            limit,
        } = scan;
        let prefix = self.prefix(interface);
        // The first key past every one that starts with the prefix.
        let mut end = prefix.clone().into_bytes();
        if let Some(last) = end.last_mut() {
            *last += 1;
        }
        let mut from = match after {
            None => prefix.clone().into_bytes(),
            Some(key) => after_key(self.key(&RowId { interface, key }).into_bytes()),
        };
        loop {
            let found = self.range(&from, &end, limit.get()).await?;
            let mut rows = Vec::new();
            for row in found.kvs() {
                match row.key().strip_prefix(prefix.as_bytes()).and_then(unhex) {
                    Some(key) => rows.push((key, row.value().to_vec())),
                    None => {
                        tracing::error!(
                            target: "teatro::grain",
                            "a key that names no row is left out of a scan"
                        );
                    }
                }
            }
            let more = found.more();
            // Only a row's key can be a cursor, so read on until there is
            // one. Each request starts after the last, so this ends.
            match found.kvs().last() {
                Some(last) if more && rows.is_empty() => from = after_key(last.key().to_vec()),
                _ => {
                    let next = rows.last().filter(|_| more).map(|(key, _)| key.clone());
                    return Ok(ScannedRows { rows, next });
                }
            }
        }
    }

    async fn clear(
        &self,
        ClearRow { row, expected }: ClearRow,
    ) -> Result<Result<(), Conflict>, NoReply> {
        let key = self.key(&row);
        let delete = TxnOp::delete(key.clone(), None);
        let cleared = self.change(key, expected, delete).await?;
        Ok(cleared.map(|_revision| ()))
    }
}

/// The first key after `key`.
fn after_key(mut key: Vec<u8>) -> Vec<u8> {
    key.push(0);
    key
}

/// The bytes `hex` spells as [`EtcdRows::key`] writes them: two lower-case
/// digits each, so that keys sort as their bytes do.
fn unhex(hex: &[u8]) -> Option<Vec<u8>> {
    const fn digit(digit: u8) -> Option<u8> {
        match digit {
            b'0'..=b'9' => Some(digit - b'0'),
            b'a'..=b'f' => Some(digit - b'a' + 10),
            _ => None,
        }
    }
    let (pairs, []) = hex.as_chunks::<2>() else {
        return None;
    };
    pairs
        .iter()
        .map(|&[high, low]| Some(digit(high)? << 4 | digit(low)?))
        .collect()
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

impl<C> LocalQuery<LoadRow, C> for EtcdRows {
    fn query(
        &self,
        load: LoadRow,
        _: &mut C,
    ) -> impl Future<Output = Result<Option<(Vec<u8>, ETag)>, NoReply>> {
        self.load(load)
    }
}

impl<C> LocalQuery<SaveRow, C> for EtcdRows {
    fn query(
        &self,
        save: SaveRow,
        _: &mut C,
    ) -> impl Future<Output = Result<Result<ETag, Conflict>, NoReply>> {
        self.save(save)
    }
}

impl<C> LocalQuery<ScanRows, C> for EtcdRows {
    fn query(
        &self,
        scan: ScanRows,
        _: &mut C,
    ) -> impl Future<Output = Result<ScannedRows, NoReply>> {
        self.scan(scan)
    }
}

impl<C> LocalQuery<ClearRow, C> for EtcdRows {
    fn query(
        &self,
        clear: ClearRow,
        _: &mut C,
    ) -> impl Future<Output = Result<Result<(), Conflict>, NoReply>> {
        self.clear(clear)
    }
}
