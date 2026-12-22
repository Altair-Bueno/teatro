//! The logs of a test's servers are kept when it fails, and only then.

#![expect(clippy::unwrap_used, reason = "tests fail loudly")]

use core::time::Duration;
use std::path::Path;

use async_nats::jetstream;
use teatro_fixtures::Etcd;
use teatro_fixtures::EtcdSetup;
use teatro_fixtures::Nats;
use teatro_fixtures::NatsCluster;
use teatro_fixtures::NatsClusterSetup;
use teatro_fixtures::NatsSetup;
use teatro_fixtures::Scratch;
use teatro_fixtures::ScratchSetup;

/// What a nats-server logs first.
const STARTS: &str = "Starting nats-server";

fn root() -> (Scratch, ScratchSetup) {
    let root = Scratch::new("root", &ScratchSetup::default()).unwrap();
    let setup = ScratchSetup::builder()
        .root(root.path().to_path_buf())
        .build();
    (root, setup)
}

fn entries(dir: &Path) -> Vec<std::path::PathBuf> {
    std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect()
}

/// The name and text of every file kept in the directories of the test runs
/// under `root`, in order.
fn kept(root: &Scratch) -> Vec<(String, String)> {
    let mut kept: Vec<_> = entries(root.path())
        .iter()
        .flat_map(|run| entries(run))
        .flat_map(|dir| entries(&dir))
        .map(|file| {
            let name = file.file_name().unwrap().to_string_lossy().into_owned();
            (name, std::fs::read_to_string(&file).unwrap())
        })
        .collect();
    kept.sort();
    kept
}

/// How `test` failed; `None` when it did not, as it lacked its server.
async fn failure(test: impl Future<Output = ()> + Send + 'static) -> Option<String> {
    let panicked = tokio::spawn(test).await.err()?.into_panic();
    Some(match panicked.downcast::<String>() {
        Ok(said) => *said,
        Err(other) => (*other.downcast::<&str>().unwrap()).to_owned(),
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_test_keeps_the_log_of_a_nats_server_from_before_its_restart() {
    let (root, scratch) = root();
    let failed = failure(async {
        let setup = NatsSetup::builder().scratch(scratch).build();
        let Some(mut nats) = Nats::start(setup).await else {
            return;
        };
        nats.crash().await;
        nats.restart().await;
        panic!("on purpose");
    });
    let Some(said) = failed.await else { return };

    assert_eq!(said, "on purpose");
    let kept = kept(&root);
    let [(name, log)] = kept.as_slice() else {
        panic!("not one log: {kept:?}");
    };
    assert_eq!(name, "nats-server.log");
    assert_eq!(log.matches(STARTS).count(), 2, "{log}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_test_keeps_the_logs_of_every_server_of_a_cluster() {
    let (root, scratch) = root();
    let failed = failure(async {
        let setup = NatsClusterSetup::builder().scratch(scratch).build();
        let Some(mut cluster) = NatsCluster::start(setup).await else {
            return;
        };
        let stream = jetstream::stream::Config {
            name: "replicated".to_owned(),
            num_replicas: 3,
            ..Default::default()
        };
        jetstream::new(cluster.connect().await)
            .create_stream(stream)
            .await
            .unwrap();
        cluster.crash_leader("replicated", Duration::ZERO).await;
        panic!("on purpose");
    });
    let Some(said) = failed.await else { return };

    assert_eq!(said, "on purpose");
    let kept = kept(&root);
    let names: Vec<&str> = kept.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(names, ["n0.log", "n1.log", "n2.log"]);
    let mut starts: Vec<usize> = kept
        .iter()
        .map(|(_, log)| log.matches(STARTS).count())
        .collect();
    starts.sort_unstable();
    assert_eq!(starts, [1, 1, 2]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_test_keeps_the_log_of_etcd() {
    let (root, scratch) = root();
    let failed = failure(async {
        let setup = EtcdSetup::builder().scratch(scratch).build();
        let Some(_etcd) = Etcd::start(setup).await else {
            return;
        };
        panic!("on purpose");
    });
    let Some(said) = failed.await else { return };

    assert_eq!(said, "on purpose");
    let kept = kept(&root);
    let [(name, log)] = kept.as_slice() else {
        panic!("not one log: {kept:?}");
    };
    assert_eq!(name, "etcd.log");
    assert_ne!(log, "");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_test_that_passes_leaves_nothing_behind() {
    let (root, scratch) = root();
    let nats = NatsSetup::builder().scratch(scratch.clone()).build();
    let etcd = EtcdSetup::builder().scratch(scratch.clone()).build();
    let cluster = NatsClusterSetup::builder().scratch(scratch).build();

    drop(Nats::start(nats).await);
    drop(Etcd::start(etcd).await);
    drop(NatsCluster::start(cluster).await);

    assert_eq!(entries(root.path()), Vec::<std::path::PathBuf>::new());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn servers_that_are_not_ready_in_time_say_why() {
    let (_nats_root, scratch) = root();
    let nats = NatsSetup::builder()
        .scratch(scratch)
        .ready_within(Duration::ZERO)
        .build();
    if let Some(said) = failure(async { drop(Nats::start(nats).await) }).await {
        let expected = "within 0ns: it did not report where it listens";
        assert!(said.ends_with(expected), "{said}");
    }

    let (_etcd_root, scratch) = root();
    let etcd = EtcdSetup::builder()
        .scratch(scratch)
        .ready_within(Duration::ZERO)
        .build();
    if let Some(said) = failure(async { drop(Etcd::start(etcd).await) }).await {
        assert!(said.contains("within 0ns: "), "{said}");
    }
}
