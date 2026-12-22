//! The sleeps of the binding, which the task driving a silo keeps.

#![expect(clippy::unwrap_used, reason = "the pool outlives its spawner")]

use alloc::boxed::Box;
use alloc::sync::Arc;
use core::future::Future;
use core::future::poll_fn;
use core::iter;
use core::pin::pin;
use core::task::Context;
use core::task::Poll;
use core::time::Duration;
use std::sync::mpsc;
use std::sync::mpsc::Receiver;
use std::sync::mpsc::Sender;

use futures_executor::LocalPool;
use futures_util::StreamExt as _;
use futures_util::future::Either;
use futures_util::future::join_all;
use futures_util::future::select;
use futures_util::stream::FuturesUnordered;
use futures_util::task::ArcWake;
use futures_util::task::LocalSpawnExt as _;
use futures_util::task::waker;
use teatro_embassy::Embassy;
use teatro_embassy::drive;
use teatro_silo::Binding as _;

/// The driving task takes in four sleeps at a time.
type Small = Embassy<4, 4>;

const SHORT: Duration = Duration::from_millis(5);
/// Longer than any of these tests, unless what it guards is broken.
const LONG: Duration = Duration::from_secs(30);

/// Runs `test` next to the driving task, polled only when it is woken, and
/// returns how often the driving task was polled.
fn run<const T: usize, F>(test: impl FnOnce(Embassy<4, T>) -> F) -> usize
where
    F: Future<Output = ()> + 'static,
{
    let (binding, tasks) = Embassy::new();
    let (polled, polls) = mpsc::channel();
    let mut pool = LocalPool::new();
    let mut driving = Box::pin(drive(tasks));
    let counted = poll_fn(move |cx| {
        let _ended = polled.send(());
        driving.as_mut().poll(cx).map(|never| match never {})
    });
    pool.spawner().spawn_local(counted).unwrap();
    pool.run_until(alone(test(binding)).next());
    polls.try_iter().count()
}

/// `task` with a waker of its own, so that waking another does not poll it.
fn alone<T: Future>(task: T) -> FuturesUnordered<T> {
    iter::once(task).collect()
}

/// Reports when the last of its wakers is dropped.
struct Forgotten(Sender<()>);

impl ArcWake for Forgotten {
    fn wake_by_ref(_: &Arc<Self>) {}
}

impl Drop for Forgotten {
    fn drop(&mut self) {
        let _nobody_asks = self.0.send(());
    }
}

/// Polls `sleep` once in a task of its own, which is dropped with its waker.
fn poll_elsewhere(sleep: impl Future<Output = ()>) -> Receiver<()> {
    let (forgotten, forgets) = mpsc::channel();
    let waker = waker(Arc::new(Forgotten(forgotten)));
    let _pending = pin!(sleep).poll(&mut Context::from_waker(&waker));
    forgets
}

#[test]
fn dropped_sleeps_are_forgotten_before_their_deadline() {
    run(|binding: Small| async move {
        // Those behind a sleep still waited for are not met by chance.
        let mut earlier = binding.sleep(LONG / 2);
        let _forgets = poll_elsewhere(&mut earlier);
        let mut kept = Vec::new();
        for _ in 0..1000 {
            kept.push(poll_elsewhere(binding.sleep(LONG)));
            binding.sleep(Duration::from_micros(1)).await;
        }
        let kept = kept.iter().filter(|kept| kept.try_recv().is_err());
        let kept = kept.count();
        assert!(kept < 10, "{kept} dropped sleeps are kept");
    });
}

/// Neither the driving task nor those that sleep are polled again and again
/// while they wait.
#[test]
fn many_sleeps_end_on_time_without_a_busy_loop() {
    const MANY: usize = 1000;
    let (polled, polls) = mpsc::channel();
    let driven = run(|binding: Embassy<4, MANY>| async move {
        let sleeps = (1..=MANY).rev().map(|n| {
            let (binding, polled) = (binding.clone(), polled.clone());
            async move {
                let wait = SHORT + Duration::from_micros(10) * u32::try_from(n).unwrap();
                let due = binding.now() + wait;
                let mut sleep = pin!(binding.sleep(wait));
                poll_fn(|cx| {
                    let _counted = polled.send(());
                    sleep.as_mut().poll(cx)
                })
                .await;
                assert!(binding.now() >= due, "sleep {n} ended early");
            }
        });
        join_all(sleeps).await;
    });
    let polls = polls.try_iter().count();
    assert!(polls <= 2 * MANY, "the sleeps were polled {polls} times");
    assert!(driven < 5 * MANY, "their driver was polled {driven} times");
}

#[test]
fn a_sleep_moved_to_another_task_ends_there() {
    run(|binding: Small| async move {
        let mut sleep = binding.sleep(SHORT);
        let _forgets = poll_elsewhere(&mut sleep);
        sleep.await;
    });
}

#[test]
fn sleeps_end_on_time_when_the_tasks_of_others_are_dropped() {
    run(|binding: Small| async move {
        let started = binding.now();
        let (before, after) = (binding.sleep(SHORT), binding.sleep(SHORT * 3));
        let (mut before, mut after) = (pin!(before), pin!(after));
        let _pending = select(&mut before, core::future::ready(())).await;
        let _forgets = poll_elsewhere(binding.sleep(SHORT * 2));
        let _pending = select(&mut after, core::future::ready(())).await;
        before.await;
        assert!(binding.now() >= started + SHORT);
        after.await;
        assert!(binding.now() >= started + SHORT * 3);
    });
}

#[test]
fn a_sleep_earlier_than_those_waiting_ends_first() {
    run(|binding: Small| async move {
        let long = pin!(binding.sleep(LONG));
        let short = async {
            binding.sleep(SHORT).await;
            binding.sleep(SHORT).await;
        };
        assert!(matches!(select(long, pin!(short)).await, Either::Right(_)));
    });
}

/// Sleeps of tasks beside the driving one, five times as many as the
/// binding has room to take in and to wake at once.
#[test]
fn sleeps_that_found_no_room_to_ask_all_end() {
    run(|binding: Small| async move {
        join_all((0..40).map(|_| binding.sleep(SHORT))).await;
    });
}

/// A sleep polled before the driving task first runs ends once it does.
#[test]
fn a_sleep_that_asked_before_the_driving_task_runs_ends() {
    let (binding, tasks) = Small::new();
    let mut pool = LocalPool::new();
    let mut sleep = alone(binding.sleep(SHORT));
    let _pending = pool.run_until(poll_fn(|cx| Poll::Ready(sleep.poll_next_unpin(cx))));
    pool.spawner()
        .spawn_local(async move { drive(tasks).await })
        .unwrap();
    pool.run_until(sleep.next());
}
