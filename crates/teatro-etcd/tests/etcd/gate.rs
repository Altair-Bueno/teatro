//! A gate before etcd that the test steers and watches over channels.

#![expect(
    clippy::unwrap_used,
    reason = "a gate that cannot reach etcd fails the test"
)]

use core::future::pending;
use core::net::SocketAddr;

use tokio::io::copy;
use tokio::io::copy_bidirectional;
use tokio::io::sink;
use tokio::net::TcpListener;
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::task::JoinSet;

/// What a [`gate`] does with its connections.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Gate {
    /// It passes those it takes from now on to etcd.
    Open,
    /// It cuts those it passes on, and holds new ones open without ever
    /// answering.
    Silent,
    /// It holds those it passes on open, but passes nothing more on them in
    /// either direction. It passes new ones on.
    Hung,
    /// It passes to etcd what comes on those it passes on, but none of what
    /// etcd answers. It passes new ones on.
    Mute,
    /// It cuts those it passes on, and passes new ones to this etcd instead.
    To(SocketAddr),
}

/// What became of a connection a [`gate`] holds without answering.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Held {
    Taken,
    /// The client closed it. The gate never does.
    Dropped,
}

/// Holds `client` open until it closes, telling `held` of both.
async fn hold(mut client: TcpStream, held: mpsc::UnboundedSender<Held>) {
    let _test_gone = held.send(Held::Taken);
    let _reset = copy(&mut client, &mut sink()).await;
    let _test_gone = held.send(Held::Dropped);
}

/// Passes to `etcd` what `client` sends until it closes, and nothing back,
/// telling `held` as [`hold`] does.
async fn mute(mut client: TcpStream, mut etcd: TcpStream, held: mpsc::UnboundedSender<Held>) {
    let _test_gone = held.send(Held::Taken);
    let (mut answers, mut requests) = etcd.split();
    let mut unheard = sink();
    tokio::select! {
        _closed = copy(&mut client, &mut requests) => {}
        () = async {
            let _etcd_closed = copy(&mut answers, &mut unheard).await;
            pending::<()>().await;
        } => {}
    }
    let _test_gone = held.send(Held::Dropped);
}

/// Stands before the etcd at `etcd`, open at first, and does as `told`
/// until nobody can tell it any more. Returns where it listens.
pub(crate) async fn gate(
    mut etcd: SocketAddr,
    mut told: mpsc::UnboundedReceiver<Gate>,
    held: mpsc::UnboundedSender<Held>,
) -> SocketAddr {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let mut passed = JoinSet::new();
        let mut holding = JoinSet::new();
        let mut hangs: Vec<mpsc::UnboundedSender<Gate>> = Vec::new();
        let mut now = Gate::Open;
        loop {
            tokio::select! {
                biased;
                next = told.recv() => {
                    let Some(next) = next else { break };
                    now = next;
                    match now {
                        Gate::Open => {}
                        Gate::Silent => passed.shutdown().await,
                        Gate::To(other) => {
                            etcd = other;
                            passed.shutdown().await;
                        }
                        Gate::Hung | Gate::Mute => for hang in hangs.drain(..) {
                            let _ended_already = hang.send(now);
                        },
                    }
                }
                taken = listener.accept() => {
                    let (mut client, _) = taken.unwrap();
                    let held = held.clone();
                    if now == Gate::Silent {
                        holding.spawn(hold(client, held));
                        continue;
                    }
                    let (hang, mut told_to_hang) = mpsc::unbounded_channel();
                    hangs.push(hang);
                    passed.spawn(async move {
                        let mut etcd = TcpStream::connect(etcd).await.unwrap();
                        let told = tokio::select! {
                            _cut = copy_bidirectional(&mut client, &mut etcd) => return,
                            Some(told) = told_to_hang.recv() => told,
                        };
                        if told == Gate::Mute {
                            mute(client, etcd, held).await;
                        } else {
                            hold(client, held).await;
                        }
                    });
                }
            }
        }
    });
    address
}
