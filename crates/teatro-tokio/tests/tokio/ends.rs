//! The end of the tasks of a binding on the threads of a runtime. What every
//! binding does on one thread is in the conformance suite.

use core::future::pending;
use core::future::poll_fn;

use teatro_silo::Binding as _;
use teatro_silo::SendTask;
use teatro_silo::Spawn;
use teatro_tokio::Tokio;
use tokio::sync::mpsc;

/// Tells of its drop.
struct Dropped(mpsc::UnboundedSender<()>);

impl Drop for Dropped {
    fn drop(&mut self) {
        let _nobody_asks = self.0.send(());
    }
}

/// A task that tells `ran` that it waits for `wakes`, and again once the other
/// end of that is gone, never ends, and drops `held` with itself. It says the
/// first only when it has nothing left to do in that poll, which could see the
/// end of others otherwise.
fn endless(
    ran: &mpsc::UnboundedSender<()>,
    mut wakes: mpsc::Receiver<()>,
    held: impl Send + 'static,
) -> SendTask {
    let ran = ran.clone();
    Box::pin(async move {
        let _dropped_with_it = held;
        let mut waits = false;
        let _woken = poll_fn(|cx| {
            let woken = wakes.poll_recv(cx);
            if woken.is_pending() && !waits {
                waits = true;
                let _test_gone = ran.send(());
            }
            woken
        })
        .await;
        let _test_gone = ran.send(());
        pending::<()>().await;
    })
}

/// Many tasks, each waiting for a channel whose other end the one before it
/// holds: all are dropped by the time the end completes, though none would
/// end, and none sees another go.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tasks_on_many_threads_end_without_running_again() {
    const TASKS: usize = 500;
    let binding = Tokio::current().unwrap();
    let (ran, mut runs) = mpsc::unbounded_channel();
    let (dropped, mut drops) = mpsc::unbounded_channel();
    let (_first, mut wakes) = mpsc::channel(1);
    for _ in 0..TASKS {
        let (wake, next) = mpsc::channel(1);
        let task = endless(&ran, wakes, (wake, Dropped(dropped.clone())));
        wakes = next;
        assert!(Spawn::spawn(&binding, task).is_ok());
    }
    for _ in 0..TASKS {
        runs.recv().await.unwrap();
    }
    binding.end().await;
    let mut gone = 0;
    while drops.try_recv().is_ok() {
        gone += 1;
    }
    assert_eq!(gone, TASKS, "a task outlived the end");
    assert!(runs.try_recv().is_err(), "a task saw another go");
    binding.end().await;
}

/// The end leaves the tasks of a clone and those whose handle the caller has,
/// and takes no task any more.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ends_leave_the_tasks_of_others() {
    let binding = Tokio::current().unwrap();
    let other = binding.clone();
    let (ran, mut runs) = mpsc::unbounded_channel();
    let (wake, wakes) = mpsc::channel(1);
    assert!(Spawn::spawn(&other, endless(&ran, wakes, ())).is_ok());
    runs.recv().await.unwrap();
    let (go, mut going) = mpsc::channel::<()>(1);
    let mine = binding.spawn(async move { going.recv().await });
    binding.end().await;
    let (_wake, wakes) = mpsc::channel(1);
    assert!(Spawn::spawn(&binding, endless(&ran, wakes, ())).is_err());
    let (_wake, wakes) = mpsc::channel(1);
    assert!(binding.offer(endless(&ran, wakes, ())).await.is_err());
    drop(wake);
    runs.recv().await.unwrap();
    go.send(()).await.unwrap();
    assert_eq!(mine.await.unwrap(), Some(()));
    assert!(runs.try_recv().is_err(), "a task ran after its end");
}
