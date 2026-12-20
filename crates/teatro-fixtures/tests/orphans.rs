//! The servers of a test that is killed die with it.

#![expect(clippy::unwrap_used, reason = "test fixtures fail loudly")]

use core::time::Duration;
use std::process::Command;
use std::process::Stdio;

use teatro_fixtures::Etcd;
use teatro_fixtures::EtcdSetup;
use teatro_fixtures::Nats;
use teatro_fixtures::NatsCluster;
use teatro_fixtures::NatsClusterSetup;
use teatro_fixtures::NatsSetup;
use teatro_fixtures::Patience;
use tokio::io::AsyncBufReadExt as _;

const CHILD: &str = "TEATRO_FIXTURES_ORPHANS_CHILD";

fn alive(pid: u32) -> bool {
    Command::new("kill")
        .args(["-0", &pid.to_string()])
        .stderr(Stdio::null())
        .status()
        .unwrap()
        .success()
}

/// Run as a child process of [`servers_die_with_a_killed_test`], which kills
/// it; does nothing in a normal run.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hold_servers_until_killed() {
    if std::env::var_os(CHILD).is_none() {
        return;
    }
    let nats = Nats::start(NatsSetup::default()).await;
    let etcd = Etcd::start(EtcdSetup::default()).await;
    let cluster = NatsCluster::start(NatsClusterSetup::default()).await;
    let pids: Vec<u32> = [
        nats.as_ref().and_then(Nats::pid),
        etcd.as_ref().and_then(Etcd::pid),
    ]
    .into_iter()
    .flatten()
    .chain(cluster.iter().flat_map(NatsCluster::pids))
    .collect();
    println!("servers {pids:?}");
    tokio::time::sleep(Duration::from_secs(600)).await;
    drop((nats, etcd, cluster));
}

#[tokio::test]
async fn servers_die_with_a_killed_test() {
    if std::env::var_os(CHILD).is_some() {
        return;
    }
    let mut child = tokio::process::Command::new(std::env::current_exe().unwrap())
        .env(CHILD, "1")
        .args(["--exact", "hold_servers_until_killed", "--nocapture"])
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let mut lines = tokio::io::BufReader::new(stdout).lines();
    let mut pids = Vec::new();
    while let Some(line) = lines.next_line().await.unwrap() {
        if let Some(list) = line
            .strip_prefix("servers [")
            .and_then(|rest| rest.strip_suffix(']'))
        {
            pids = list
                .split(", ")
                .filter(|pid| !pid.is_empty())
                .map(|pid| pid.parse::<u32>().unwrap())
                .collect();
            break;
        }
    }
    if pids.is_empty() {
        child.kill().await.unwrap();
        return;
    }
    assert!(pids.iter().all(|&pid| alive(pid)));

    child.kill().await.unwrap();

    let patience = Patience::builder()
        .within(Duration::from_secs(20))
        .every(Duration::from_millis(50))
        .build();
    let gone = patience
        .eventually(async || pids.iter().all(|&pid| !alive(pid)))
        .await;
    let left: Vec<u32> = pids.iter().copied().filter(|&pid| alive(pid)).collect();
    for pid in &left {
        let _cleanup = Command::new("kill").args(["-9", &pid.to_string()]).status();
    }
    assert!(gone, "servers outlived their test: {left:?}");
}
