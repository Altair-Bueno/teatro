//! The end of the tasks of a binding, and of the embassy task driving them.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::future::pending;
use core::pin::pin;
use core::time::Duration;
use std::sync::mpsc;
use std::sync::mpsc::Receiver;
use std::sync::mpsc::Sender;

use embassy_executor::Executor;
use embassy_executor::Spawner;
use embassy_time::Timer;
use futures_util::FutureExt as _;
use futures_util::future::join;
use teatro_embassy::Embassy;
use teatro_embassy::Tasks;
use teatro_embassy::drive;
use teatro_silo::Binding as _;
use teatro_silo::LocalTask;
use teatro_silo::SpawnLocal as _;

use crate::clock;
use crate::pool;

/// Four tasks wait to be picked up.
type Small = Embassy<4, 4>;

/// Longer than any of these tests, unless what it guards is broken.
const LONG: Duration = Duration::from_secs(30);

/// Tells of its drop.
struct Dropped(Sender<()>);

impl Drop for Dropped {
    fn drop(&mut self) {
        let _nobody_asks = self.0.send(());
    }
}

/// A task that never ends, and what hears that it ran and that it was dropped.
fn endless() -> (LocalTask, Receiver<()>, Receiver<()>) {
    let (ran, runs) = mpsc::channel();
    let (dropped, drops) = mpsc::channel();
    let dropped = Dropped(dropped);
    let task = Box::pin(async move {
        let _dropped = dropped;
        let _nobody_asks = ran.send(());
        pending::<()>().await;
    });
    (task, runs, drops)
}

/// Tasks that fill the queue before the driving task first runs never run, and
/// their end waits for that task to drop them.
#[test]
fn tasks_that_fill_the_queue_end_before_they_ran() {
    let (binding, tasks) = Small::new();
    let watched: Vec<_> = (0..4)
        .map(|_| {
            let (task, runs, drops) = endless();
            assert!(binding.spawn_local(task).is_ok());
            (runs, drops)
        })
        .collect();
    assert!(binding.spawn_local(endless().0).is_err(), "it has room");
    let mut end = Box::pin(binding.end());
    assert_eq!(end.as_mut().now_or_never(), None);
    let mut driving = Box::pin(drive(tasks));
    assert_eq!(driving.as_mut().now_or_never(), Some(()));
    assert_eq!(end.as_mut().now_or_never(), Some(()));
    for (runs, drops) in watched {
        assert_eq!(runs.try_iter().count(), 0, "a task ran after its end");
        assert_eq!(drops.try_iter().count(), 1);
    }
}

/// Sleeps end once nobody is left to wake them: those that were kept, those
/// that asked and were not taken in yet, and those begun later.
#[test]
fn sleeps_end_once_their_tasks_are_gone() {
    let (binding, tasks) = Small::new();
    let begun = binding.now();
    pool::run(tasks, async move {
        let kept = pin!(binding.sleep(LONG));
        let ending = async {
            binding.sleep(Duration::from_millis(5)).await;
            binding.end().await;
        };
        join(kept, ending).await;
        binding.sleep(LONG).await;
        assert!(binding.now() < begun + LONG, "a sleep went on");
    });

    let (binding, tasks) = Small::new();
    let begun = binding.now();
    let asking = futures_util::future::join_all((0..9).map(|_| binding.sleep(LONG)));
    let (gone, goes) = futures_util::future::abortable(pending::<()>());
    let leaving = async move {
        goes.abort();
        let _aborted = gone.await;
        drop(tasks);
    };
    futures_executor::block_on(join(asking, leaving));
    assert!(binding.now() < begun + LONG, "a sleep went on");
}

/// A pool of one: it can be spawned again only once it returned.
#[embassy_executor::task]
async fn silo(tasks: Tasks) {
    drive(tasks).await;
}

#[embassy_executor::task]
async fn starts_again(spawner: Spawner, done: Sender<()>) {
    for _start in 0..3 {
        let (binding, tasks): (Embassy, Tasks) = Embassy::new();
        let driving = silo(tasks).map(|driving| spawner.spawn(driving));
        assert!(driving.is_ok(), "the last one did not return");
        let (task, runs, drops) = endless();
        assert!(binding.offer_local(task).await.is_ok());
        binding.sleep(Duration::from_millis(5)).await;
        assert_eq!(runs.try_iter().count(), 1);
        binding.end().await;
        assert_eq!(drops.try_iter().count(), 1);
    }
    let _nobody_asks = done.send(());
}

/// Has a timer due at every advance of the clock, so that each wakes the
/// executor.
#[embassy_executor::task]
async fn ticker() -> ! {
    loop {
        Timer::after(clock::STEP).await;
    }
}

/// The embassy task that drives a silo can be spawned again once the tasks of
/// the silo ended, on the same executor.
#[test]
fn the_driving_task_can_be_spawned_again() {
    let (done, finished) = mpsc::channel();
    let executor: &'static mut Executor = Box::leak(Box::new(Executor::new()));
    executor.run_until(
        |spawner| {
            spawner.spawn(starts_again(spawner, done).unwrap());
            spawner.spawn(ticker().unwrap());
        },
        || {
            let ended = finished.try_recv().is_ok();
            if !ended {
                clock::advance();
            }
            ended
        },
    );
}
