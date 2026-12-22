use core::time::Duration;

pub(crate) use teatro_fixtures::Nats as Server;
pub(crate) use teatro_fixtures::NatsCluster as Trio;
pub(crate) use teatro_fixtures::nats;
pub(crate) use teatro_fixtures::nats_cluster;
use tokio::io::AsyncBufReadExt as _;
use tokio::io::AsyncReadExt as _;
use tokio::io::AsyncWriteExt as _;
use tokio::io::BufReader;
use tokio::io::copy;
use tokio::io::copy_bidirectional;
use tokio::net::TcpListener;
use tokio::net::TcpStream;
use tokio::net::tcp::OwnedReadHalf;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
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

/// A message a client sent through [`withholding`].
pub(crate) struct Withheld {
    /// Hears once the message was kept back.
    pub(crate) kept: oneshot::Receiver<()>,
    /// Passes the message on, after all that was sent meanwhile.
    pub(crate) pass: oneshot::Sender<()>,
}

/// The next line a client sent, with its payload if it publishes one.
async fn command(from_client: &mut BufReader<OwnedReadHalf>) -> Option<Vec<u8>> {
    let mut command = Vec::new();
    let read = from_client.read_until(b'\n', &mut command).await;
    read.ok().filter(|n| *n > 0)?;
    if command.starts_with(b"PUB ") || command.starts_with(b"HPUB ") {
        let line = String::from_utf8_lossy(&command);
        let len: usize = line.split_whitespace().last()?.parse().unwrap();
        let mut payload = vec![0; len + 2];
        from_client.read_exact(&mut payload).await.ok()?;
        command.extend(payload);
    }
    Some(command)
}

/// A way to `server` for one connection that keeps back the first message
/// `chosen` picks, and passes all others on.
pub(crate) async fn withholding(
    server: &Server,
    chosen: impl Fn(&str) -> bool + Send + 'static,
) -> (String, Withheld) {
    let target = server.address();
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let address = format!("nats://{}", listener.local_addr().unwrap());
    let (keeps, kept) = oneshot::channel();
    let (pass, passed) = oneshot::channel::<()>();
    tokio::spawn(async move {
        let (inbound, _) = listener.accept().await.unwrap();
        let outbound = TcpStream::connect(target.trim_start_matches("nats://"));
        let (mut from_server, mut to_server) = outbound.await.unwrap().into_split();
        let (from_client, mut to_client) = inbound.into_split();
        tokio::spawn(async move { drop(copy(&mut from_server, &mut to_client).await) });
        let (sender, mut commands) = mpsc::unbounded_channel::<Vec<u8>>();
        tokio::spawn(async move {
            while let Some(command) = commands.recv().await {
                if to_server.write_all(&command).await.is_err() {
                    return;
                }
            }
        });
        let mut from_client = BufReader::new(from_client);
        let mut trap = Some((keeps, passed));
        while let Some(command) = command(&mut from_client).await {
            if chosen(&String::from_utf8_lossy(&command))
                && let Some((keeps, passed)) = trap.take()
            {
                let sender = sender.clone();
                tokio::spawn(async move {
                    let _test_gone = keeps.send(());
                    if passed.await.is_ok() {
                        let _client_gone = sender.send(command);
                    }
                });
            } else if sender.send(command).is_err() {
                return;
            }
        }
    });
    (address, Withheld { kept, pass })
}
