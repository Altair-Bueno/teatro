//! The rows a cloud silo keeps in etcd, read page by page.

#![expect(clippy::unwrap_used, reason = "tests fail loudly")]

use core::num::NonZeroUsize;

use cloud_to_things_api::ClimateApi;
use cloud_to_things_api::InstallationApi;
use cloud_to_things_cloud_silo::store::EtcdRows;
use etcd_client::Client;
use rstest::rstest;
use teatro::GrainInterface;
use teatro::LocalQuery;
use teatro::runtime::Fingerprint;
use teatro::system::ETag;
use teatro_etcd::EtcdConfig;
use teatro_fixtures::Etcd;
use teatro_fixtures::etcd;
use teatro_turso::ClearRow;
use teatro_turso::RowId;
use teatro_turso::SaveRow;
use teatro_turso::ScanRows;
use teatro_turso::ScannedRows;

/// The rows of one etcd, and a client writing what they would not.
struct Table {
    rows: EtcdRows,
    raw: Client,
}

impl Table {
    async fn new(server: &Etcd) -> Self {
        let settings = EtcdConfig::builder()
            .endpoints(vec![server.endpoint().to_owned()])
            .cluster("hvac")
            .build();
        let rows = EtcdRows::connect(&settings).await.unwrap();
        let raw = Client::connect([server.endpoint()], None).await.unwrap();
        Self { rows, raw }
    }

    async fn save(&self, key: &[u8], value: &[u8]) -> ETag {
        self.save_in::<InstallationApi>(key, value).await
    }

    async fn save_in<I: GrainInterface>(&self, key: &[u8], value: &[u8]) -> ETag {
        let save = SaveRow {
            row: RowId::of::<I>(key.to_vec()),
            value: value.to_vec(),
            expected: None,
        };
        let saved = LocalQuery::<SaveRow, ()>::query(&self.rows, save, &mut ()).await;
        saved.unwrap().unwrap()
    }

    async fn clear(&self, key: &[u8], tag: ETag) {
        let clear = ClearRow {
            row: RowId::of::<InstallationApi>(key.to_vec()),
            expected: Some(tag),
        };
        let cleared = LocalQuery::<ClearRow, ()>::query(&self.rows, clear, &mut ()).await;
        cleared.unwrap().unwrap();
    }

    /// Write `suffix` under the rows of the interface `offset` away from that
    /// of the installations.
    async fn put_raw(&mut self, offset: i64, suffix: &str) {
        let interface = Fingerprint::interface::<InstallationApi>().get();
        let interface = interface.wrapping_add_signed(offset);
        let key = format!("/teatro/hvac/grains/{interface:016x}/{suffix}");
        self.raw.put(key, "raw", None).await.unwrap();
    }

    async fn page(&self, after: Option<Vec<u8>>, limit: usize) -> ScannedRows {
        let scan = ScanRows {
            interface: Fingerprint::interface::<InstallationApi>(),
            after,
            limit: NonZeroUsize::new(limit).unwrap(),
        };
        let scanned = LocalQuery::<ScanRows, ()>::query(&self.rows, scan, &mut ()).await;
        scanned.unwrap()
    }

    /// Every page of `limit` rows, from the one after `after` on.
    async fn pages(&self, mut after: Option<Vec<u8>>, limit: usize) -> Vec<(Vec<u8>, Vec<u8>)> {
        let mut rows = Vec::new();
        for _page in 0..100 {
            let page = self.page(after, limit).await;
            assert!(page.rows.len() <= limit, "a page holds {}", page.rows.len());
            rows.extend(page.rows);
            after = page.next;
            if after.is_none() {
                break;
            }
        }
        assert_eq!(after, None, "the scan does not end");
        rows
    }
}

fn keys(rows: &[(Vec<u8>, Vec<u8>)]) -> Vec<&[u8]> {
    rows.iter().map(|(key, _)| key.as_slice()).collect()
}

/// Keys in order: the empty one, prefixes of one another, the extreme bytes.
const KEYS: [&[u8]; 8] = [
    &[],
    &[0x00],
    &[0x00, 0x00],
    &[0x00, 0xff],
    &[0x01],
    &[0x10, 0x00],
    &[0xff],
    &[0xff, 0xff, 0x00],
];

#[rstest]
#[case::by_one(1)]
#[case::by_three(3)]
#[case::the_last_one_full(4)]
#[case::in_one(100)]
#[tokio::test(flavor = "multi_thread")]
async fn every_row_is_read_once_and_in_order(
    #[future(awt)] etcd: Option<Etcd>,
    #[case] limit: usize,
) {
    let Some(server) = etcd else {
        return;
    };
    let table = Table::new(&server).await;
    for key in KEYS.iter().rev() {
        table.save(key, &[b"value of ", *key].concat()).await;
    }
    let expected: Vec<_> = KEYS
        .iter()
        .map(|key| (key.to_vec(), [b"value of ", *key].concat()))
        .collect();
    assert_eq!(table.pages(None, limit).await, expected);
}

#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_last_page_that_is_exactly_full_says_that_it_is_the_last(
    #[future(awt)] etcd: Option<Etcd>,
) {
    let Some(server) = etcd else {
        return;
    };
    let table = Table::new(&server).await;
    for key in 0..4 {
        table.save(&[key], b"v").await;
    }
    let first = table.page(None, 2).await;
    assert_eq!(first.next, Some(vec![1]));
    let last = table.page(first.next, 2).await;
    assert_eq!(keys(&last.rows), [[2], [3]]);
    assert_eq!(last.next, None);
}

#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn the_rows_of_other_interfaces_are_left_out(#[future(awt)] etcd: Option<Etcd>) {
    let Some(server) = etcd else {
        return;
    };
    let mut table = Table::new(&server).await;
    let nothing = table.page(None, 2).await;
    assert_eq!((nothing.rows, nothing.next), (vec![], None));
    table.put_raw(-1, "ff").await;
    table.put_raw(1, "").await;
    table.put_raw(1, "00").await;
    table.save_in::<ClimateApi>(&[1], b"climate").await;
    table.save(&[1], b"installation").await;
    let rows = table.pages(None, 1).await;
    assert_eq!(rows, [(vec![1], b"installation".to_vec())]);
}

#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_row_cleared_or_added_between_two_pages_does_not_upset_the_scan(
    #[future(awt)] etcd: Option<Etcd>,
) {
    let Some(server) = etcd else {
        return;
    };
    let table = Table::new(&server).await;
    table.save(&[1], b"v").await;
    let second = table.save(&[2], b"v").await;
    let third = table.save(&[3], b"v").await;
    table.save(&[5], b"v").await;
    let first = table.page(None, 2).await;
    assert_eq!(keys(&first.rows), [[1], [2]]);
    // The cursor's own row, and one the scan did not reach yet.
    table.clear(&[2], second).await;
    table.clear(&[3], third).await;
    table.save(&[0], b"behind the cursor").await;
    table.save(&[4], b"ahead of it").await;
    assert_eq!(keys(&table.pages(first.next, 2).await), [[4], [5]]);
}

#[rstest]
#[case::by_one(1)]
#[case::by_two(2)]
#[case::in_one(100)]
#[tokio::test(flavor = "multi_thread")]
async fn keys_that_are_no_rows_neither_end_the_scan_nor_stall_it(
    #[future(awt)] etcd: Option<Etcd>,
    #[case] limit: usize,
) {
    let Some(server) = etcd else {
        return;
    };
    let mut table = Table::new(&server).await;
    // Ahead of the first row, between the two and behind the last, each more
    // than a page of them: odd lengths, other letters and capitals, which
    // sort unlike the bytes they would stand for.
    let foreign = [
        "!", "0", "0/", "0A", "10/", "100", "1000000", "1g", "z0", "zz", "zzz",
    ];
    for suffix in foreign {
        table.put_raw(0, suffix).await;
    }
    table.save(&[0x10], b"v").await;
    table.save(&[0x20], b"v").await;
    assert_eq!(keys(&table.pages(None, limit).await), [[0x10], [0x20]]);
}

#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn rows_too_large_to_be_answered_at_once_are_read_in_smaller_pages(
    #[future(awt)] etcd: Option<Etcd>,
) {
    let Some(server) = etcd else {
        return;
    };
    let table = Table::new(&server).await;
    // A client takes messages of 4 MiB at most.
    let large = vec![7; 1_048_576];
    for key in 0..6 {
        table.save(&[key], &large).await;
    }
    for limit in [6, usize::MAX] {
        let rows = table.pages(None, limit).await;
        assert_eq!(keys(&rows), [[0], [1], [2], [3], [4], [5]]);
        assert!(rows.iter().all(|(_, value)| *value == large));
    }
}
