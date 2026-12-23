use core::net::SocketAddr;
use std::path::PathBuf;

use tokio::io::copy_bidirectional;
use tokio::net::TcpListener;
use tokio::net::TcpStream;
use tokio::net::UnixStream;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::task::JoinSet;

/// Forwards every connection to `127.0.0.1` on the returned port to the
/// unix socket at `socket`, until the task is aborted, which cuts every
/// connection it carries.
pub(crate) async fn forward(socket: PathBuf) -> (u16, JoinHandle<()>) {
    let listener = TcpListener::bind(("127.0.0.1", 0))
        .await
        .unwrap_or_else(|error| panic!("no local port to listen on: {error}"));
    let port = listener
        .local_addr()
        .unwrap_or_else(|error| panic!("the listener has no address: {error}"))
        .port();
    let task = tokio::spawn(async move {
        let mut carried = JoinSet::new();
        while let Ok((mut inbound, _)) = listener.accept().await {
            let socket = socket.clone();
            carried.spawn(async move {
                if let Ok(mut outbound) = UnixStream::connect(socket).await {
                    let _copied = copy_bidirectional(&mut inbound, &mut outbound).await;
                }
            });
        }
    });
    (port, task)
}

/// Forwards every connection to `127.0.0.1` on the returned port to the
/// last address `targets` gave, until the task is aborted, which cuts every
/// connection it carries. While there is no address it accepts each
/// connection and closes it at once.
pub(crate) async fn forward_tcp(
    mut targets: mpsc::UnboundedReceiver<Option<SocketAddr>>,
) -> (u16, JoinHandle<()>) {
    let listener = TcpListener::bind(("127.0.0.1", 0))
        .await
        .unwrap_or_else(|error| panic!("no local port to listen on: {error}"));
    let port = listener
        .local_addr()
        .unwrap_or_else(|error| panic!("the listener has no address: {error}"))
        .port();
    let task = tokio::spawn(async move {
        let mut carried = JoinSet::new();
        let mut target = None;
        while let Ok((mut inbound, _)) = listener.accept().await {
            while let Ok(latest) = targets.try_recv() {
                target = latest;
            }
            let Some(target) = target else { continue };
            carried.spawn(async move {
                if let Ok(mut outbound) = TcpStream::connect(target).await {
                    let _copied = copy_bidirectional(&mut inbound, &mut outbound).await;
                }
            });
        }
    });
    (port, task)
}

/// Forwards every connection to `127.0.0.1` on the returned port to
/// `target`, until `stalls` says to stall: from then on it passes nothing
/// on and keeps open every connection it carries or is asked for, so the
/// server seems to hang rather than to be gone. Aborting the task cuts
/// them all.
pub(crate) async fn forward_stalling(
    target: SocketAddr,
    mut stalls: mpsc::UnboundedReceiver<()>,
) -> (u16, JoinHandle<()>) {
    let listener = TcpListener::bind(("127.0.0.1", 0))
        .await
        .unwrap_or_else(|error| panic!("no local port to listen on: {error}"));
    let port = listener
        .local_addr()
        .unwrap_or_else(|error| panic!("the listener has no address: {error}"))
        .port();
    let task = tokio::spawn(async move {
        let mut carried = JoinSet::new();
        let mut stops: Vec<mpsc::UnboundedSender<()>> = Vec::new();
        let mut held = Vec::new();
        let mut stalling = false;
        let mut steered = true;
        loop {
            tokio::select! {
                accepted = listener.accept() => {
                    let Ok((mut inbound, _)) = accepted else { break };
                    if stalling {
                        held.push(inbound);
                        continue;
                    }
                    let (stop, mut stopped) = mpsc::unbounded_channel::<()>();
                    stops.push(stop);
                    carried.spawn(async move {
                        let Ok(mut outbound) = TcpStream::connect(target).await else {
                            return;
                        };
                        tokio::select! {
                            _copied = copy_bidirectional(&mut inbound, &mut outbound) => {}
                            Some(()) = stopped.recv() => core::future::pending::<()>().await,
                        }
                    });
                }
                told = stalls.recv(), if steered && !stalling => {
                    if told.is_some() {
                        stalling = true;
                        for stop in stops.drain(..) {
                            let _ended_already = stop.send(());
                        }
                    } else {
                        steered = false;
                    }
                }
            }
        }
    });
    (port, task)
}
