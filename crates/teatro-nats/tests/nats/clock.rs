//! A clock the test steps.

use alloc::boxed::Box;
use core::future::Future;
use core::pin::Pin;
use core::time::Duration;
use std::sync::mpsc;

use teatro_silo::Binding;
use teatro_tokio::Tokio;
use tokio::sync::mpsc as channel;
use tokio::sync::oneshot;

/// The pause before a refused write is sent again.
pub(crate) const PAUSE: Duration = Duration::from_millis(100);
/// How long a refused write is sent again: [`PAUSES`] pauses.
pub(crate) const RESEND_FOR: Duration = Duration::from_secs(1);
pub(crate) const PAUSES: usize = 10;

/// What is asked of the thread that keeps the time.
enum Tick {
    Now(mpsc::Sender<Duration>),
    Sleep(Duration, oneshot::Sender<()>),
    Step(Duration),
    Watch(channel::UnboundedSender<()>),
}

/// A clock that stands still but for the steps of the test, which alone end
/// its sleeps.
#[derive(Clone)]
pub(crate) struct Stepped {
    ticks: mpsc::Sender<Tick>,
}

impl Stepped {
    pub(crate) fn new() -> Self {
        let (ticks, asked) = mpsc::channel();
        std::thread::spawn(move || {
            let mut now = Duration::ZERO;
            let mut sleeping: Vec<(Duration, oneshot::Sender<()>)> = Vec::new();
            let mut watcher: Option<channel::UnboundedSender<()>> = None;
            for tick in asked {
                match tick {
                    Tick::Now(reply) => reply.send(now).unwrap(),
                    Tick::Sleep(limit, woken) => {
                        sleeping.push((now + limit, woken));
                        if let Some(watcher) = watcher.as_ref().filter(|_| limit == PAUSE) {
                            let _nobody_watches = watcher.send(());
                        }
                    }
                    Tick::Step(by) => {
                        now += by;
                        for (_, woken) in sleeping.extract_if(.., |(until, _)| *until <= now) {
                            let _nobody_waits = woken.send(());
                        }
                    }
                    Tick::Watch(by) => watcher = Some(by),
                }
            }
        });
        Self { ticks }
    }

    pub(crate) fn step(&self, by: Duration) {
        self.ticks.send(Tick::Step(by)).unwrap();
    }

    /// Hears of every sleep of a [`PAUSE`] begun from now on.
    pub(crate) fn pauses(&self) -> Pauses {
        let (watcher, begun) = channel::unbounded_channel();
        self.ticks.send(Tick::Watch(watcher)).unwrap();
        Pauses {
            clock: self.clone(),
            begun,
        }
    }
}

impl Binding for Stepped {
    type Channels = <Tokio as Binding>::Channels;
    type Handles = <Tokio as Binding>::Handles;
    type Sleep = Pin<Box<dyn Future<Output = ()> + Send>>;

    fn now(&self) -> Duration {
        let (reply, now) = mpsc::channel();
        self.ticks.send(Tick::Now(reply)).unwrap();
        now.recv().unwrap()
    }

    fn sleep(&self, duration: Duration) -> Self::Sleep {
        let (wake, woken) = oneshot::channel();
        self.ticks.send(Tick::Sleep(duration, wake)).unwrap();
        Box::pin(async move { woken.await.unwrap() })
    }

    /// It runs no tasks.
    fn end(&self) -> impl Future<Output = ()> {
        core::future::ready(())
    }
}

/// The pauses before refused writes are sent again, as the test sees them.
pub(crate) struct Pauses {
    clock: Stepped,
    begun: channel::UnboundedReceiver<()>,
}

impl Pauses {
    /// Wait until the next pause began.
    pub(crate) async fn next(&mut self) {
        self.begun.recv().await.unwrap();
    }

    /// End the pause.
    pub(crate) fn end(&self) {
        self.clock.step(PAUSE);
    }

    /// `reply`, which pauses `count` times.
    pub(crate) async fn through<T>(&mut self, count: usize, reply: impl Future<Output = T>) -> T {
        let (reply, ()) = answered(async {
            tokio::join!(reply, async {
                for _ in 0..count {
                    self.next().await;
                    self.end();
                }
            })
        })
        .await;
        assert!(self.begun.try_recv().is_err(), "it paused once more");
        reply
    }
}

/// `reply`, which must not wait for the server or the clock.
pub(crate) async fn answered<T>(reply: impl Future<Output = T>) -> T {
    let reply = tokio::time::timeout(Duration::from_secs(30), reply).await;
    let Ok(reply) = reply else {
        panic!("still waiting");
    };
    reply
}
