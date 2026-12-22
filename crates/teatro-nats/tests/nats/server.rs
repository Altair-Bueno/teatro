use core::time::Duration;

pub(crate) use teatro_fixtures::Nats as Server;
pub(crate) use teatro_fixtures::NatsCluster as Trio;
pub(crate) use teatro_fixtures::nats;
pub(crate) use teatro_fixtures::nats_cluster;
use tokio::io::AsyncBufReadExt as _;
use tokio::io::AsyncWriteExt as _;
use tokio::io::BufReader;
use tokio::io::copy;
use tokio::io::copy_bidirectional;
use tokio::net::TcpListener;
use tokio::net::TcpStream;
use tokio::task::JoinHandle;
use tokio::task::JoinSet;

pub(crate) async fn connect(address: impl async_nats::ToServerAddrs) -> async_nats::Client {
    async_nats::ConnectOptions::new()
        .reconnect_delay_callback(|_attempts| Duration::from_millis(50))
        .connect(address)
        .await
        .unwrap()
}

/// A way to the server at `address` that ends when the task is aborted.
pub(crate) async fn proxy(address: &str) -> (String, JoinHandle<()>) {
    let target = address.trim_start_matches("nats://").to_owned();
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let address = format!("nats://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        let mut carried = JoinSet::new();
        while let Ok((mut inbound, _)) = listener.accept().await {
            let target = target.clone();
            carried.spawn(async move {
                if let Ok(mut outbound) = TcpStream::connect(target).await {
                    let _copied = copy_bidirectional(&mut inbound, &mut outbound).await;
                }
            });
        }
    });
    (address, task)
}

/// A way to `server` that has it pass for version `version`, by what it
/// says of itself to clients, once as they connect and again later.
pub(crate) async fn posing(server: &Server, version: &'static str) -> (String, JoinHandle<()>) {
    let target = server.address();
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let address = format!("nats://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        let mut carried = JoinSet::new();
        while let Ok((inbound, _)) = listener.accept().await {
            let outbound = TcpStream::connect(target.trim_start_matches("nats://"));
            let (from_server, mut to_server) = outbound.await.unwrap().into_split();
            let (mut from_client, mut to_client) = inbound.into_split();
            carried.spawn(async move { drop(copy(&mut from_client, &mut to_server).await) });
            carried.spawn(async move {
                let mut from_server = BufReader::new(from_server);
                let mut line = Vec::new();
                while from_server
                    .read_until(b'\n', &mut line)
                    .await
                    .is_ok_and(|n| n > 0)
                {
                    if line.starts_with(b"INFO ") {
                        line = String::from_utf8(line)
                            .unwrap()
                            .replace(
                                "\"version\":\"",
                                &format!("\"version\":\"{version}\",\"_\":\""),
                            )
                            .into_bytes();
                    }
                    if to_client.write_all(&line).await.is_err() {
                        return;
                    }
                    line.clear();
                }
            });
        }
    });
    (address, task)
}
