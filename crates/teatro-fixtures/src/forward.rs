use std::path::PathBuf;

use tokio::io::copy_bidirectional;
use tokio::net::TcpListener;
use tokio::net::UnixStream;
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
