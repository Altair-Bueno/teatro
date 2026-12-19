//! Tests keep their files in cargo's target directory, where `cargo clean`
//! removes what a killed test leaves behind.

use std::path::Path;

use rstest::rstest;
use teatro_fixtures::Etcd;
use teatro_fixtures::EtcdSetup;
use teatro_fixtures::Nats;
use teatro_fixtures::NatsCluster;
use teatro_fixtures::Scratch;
use teatro_fixtures::ScratchSetup;
use teatro_fixtures::etcd;
use teatro_fixtures::nats;
use teatro_fixtures::nats_cluster;

/// Where cargo tells integration tests to keep their files.
fn target() -> &'static Path {
    Path::new(env!("CARGO_TARGET_TMPDIR"))
}

#[test]
fn scratch_directories_are_made_in_the_target_directory() {
    let scratch = Scratch::new("test", &ScratchSetup::default()).unwrap();

    assert!(scratch.path().is_dir());
    assert!(
        scratch.path().starts_with(target()),
        "{} is not in {}",
        scratch.path().display(),
        target().display()
    );
}

#[test]
fn scratch_directories_are_wiped_when_dropped() {
    let root = Scratch::new("root", &ScratchSetup::default()).unwrap();
    let setup = ScratchSetup::builder()
        .root(root.path().to_path_buf())
        .build();
    let scratch = Scratch::new("test", &setup).unwrap();
    let path = scratch.path().to_path_buf();
    std::fs::write(path.join("file"), "kept").unwrap();

    drop(scratch);

    assert!(!path.exists());
    assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
}

#[test]
fn a_test_run_keeps_its_directory_while_a_test_uses_it() {
    let root = Scratch::new("root", &ScratchSetup::default()).unwrap();
    let setup = ScratchSetup::builder()
        .root(root.path().to_path_buf())
        .build();
    let first = Scratch::new("test", &setup).unwrap();
    let second = Scratch::new("test", &setup).unwrap();

    drop(first);

    assert!(second.path().is_dir());
    drop(second);
    assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn etcd_runs_in_the_target_directory(#[future(awt)] etcd: Option<Etcd>) {
    let Some(etcd) = etcd else {
        return;
    };

    assert!(etcd.dir().starts_with(target()), "{etcd:?}");
    assert!(etcd.dir().join("data").is_dir(), "{etcd:?}");
    let mut client = etcd.client().await.unwrap();
    assert!(client.get("/", None).await.is_ok());
    let dir = etcd.dir().to_path_buf();
    drop(etcd);
    assert!(!dir.exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn etcd_runs_elsewhere_when_its_socket_path_would_be_too_long() {
    let root = Scratch::new("root", &ScratchSetup::default()).unwrap();
    let deep = root.path().join("a".repeat(104));
    let setup = EtcdSetup::builder()
        .scratch(ScratchSetup::builder().root(deep.clone()).build())
        .build();
    let Some(etcd) = Etcd::start(setup).await else {
        return;
    };

    assert!(!etcd.dir().starts_with(&deep), "{etcd:?}");
    let mut client = etcd.client().await.unwrap();
    assert!(client.get("/", None).await.is_ok());
    let dir = etcd.dir().to_path_buf();
    drop(etcd);
    assert!(!dir.exists());
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nats_runs_in_the_target_directory(#[future(awt)] nats: Option<Nats>) {
    let Some(nats) = nats else {
        return;
    };

    assert!(nats.dir().starts_with(target()), "{nats:?}");
    let dir = nats.dir().to_path_buf();
    drop(nats);
    assert!(!dir.exists());
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nats_clusters_run_in_the_target_directory(
    #[future(awt)] nats_cluster: Option<NatsCluster>,
) {
    let Some(cluster) = nats_cluster else {
        return;
    };

    assert!(cluster.dir().starts_with(target()), "{cluster:?}");
    let dir = cluster.dir().to_path_buf();
    drop(cluster);
    assert!(!dir.exists());
}
