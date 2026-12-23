//! The sleeps of the binding, which the task driving a silo keeps.

use alloc::boxed::Box;
use alloc::sync::Arc;
use core::future::Future;
use core::future::poll_fn;
use core::future::ready;
use core::pin::pin;
use core::task::Context;
use core::time::Duration;
use std::sync::mpsc;
use std::sync::mpsc::Receiver;
use std::sync::mpsc::Sender;

use futures_util::future::Either;
use futures_util::future::join_all;
use futures_util::future::select;
use futures_util::task::ArcWake;
use futures_util::task::waker;
use teatro_embassy::Embassy;
use teatro_embassy::EmbassyChannels;
use teatro_embassy::drive;
use teatro_silo::Binding as _;
use teatro_silo::Capacity;
use teatro_silo::Channels as _;

use crate::clock;
use crate::pool;

/// The driving task takes in four sleeps at a time.
type Small = Embassy<4, 4>;

const SHORT: Duration = Duration::from_millis(5);
/// Longer than any of these tests, unless what it guards is broken.
const LONG: Duration = Duration::from_secs(30);

/// Runs `test` next to the driving task, and returns how often that was
/// polled.
fn run<const T: usize, F>(test: impl FnOnce(Embassy<4, T>) -> F) -> usize
where
    F: Future<Output = ()> + 'static,
{
    let (binding, tasks) = Embassy::new();
    let (polled, polls) = mpsc::channel();
    let mut driving = Box::pin(drive(tasks));
    let counted = poll_fn(move |cx| {
        let _ended = polled.send(());
        driving.as_mut().poll(cx).map(|never| match never {})
    });
    pool::run_beside(counted, test(binding));
    polls.try_iter().count()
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
    let polled = pin!(sleep).poll(&mut Context::from_waker(&waker));
    assert!(polled.is_pending());
    forgets
}

/// The driving task looks for dropped sleeps once it keeps one more than
/// twice those that lived at its last look, two here at most.
#[test]
fn dropped_sleeps_are_forgotten_before_their_deadline() {
    run(|binding: Small| async move {
        // Those behind a sleep still waited for are not met by chance.
        let mut earlier = binding.sleep(LONG / 2);
        let _forgets = poll_elsewhere(&mut earlier);
        let mut kept = Vec::new();
        for _ in 0..1000 {
            kept.push(poll_elsewhere(binding.sleep(LONG)));
            binding.sleep(Duration::from_millis(1)).await;
        }
        let kept = kept.iter().filter(|kept| kept.try_recv().is_err());
        let kept = kept.count();
        assert!(kept <= 5, "{kept} dropped sleeps are kept");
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
                let wait = Duration::from_millis(u64::try_from(n).unwrap());
                let mut sleep = pin!(binding.sleep(wait));
                poll_fn(|cx| {
                    let _counted = polled.send(());
                    sleep.as_mut().poll(cx)
                })
                .await;
                assert_eq!(binding.now(), wait);
            }
        });
        join_all(sleeps).await;
    });
    let polls = polls.try_iter().count();
    assert!(polls <= 2 * MANY, "the sleeps were polled {polls} times");
    assert!(driven < 5 * MANY, "their driver was polled {driven} times");
}

/// The clock moves by whole milliseconds, so a sleep just longer than some
/// of them lasts one more.
#[test]
fn sleeps_are_never_cut_short() {
    run(|binding: Small| async move {
        binding.sleep(SHORT + Duration::from_nanos(1)).await;
        assert_eq!(binding.now(), SHORT + Duration::from_millis(1));
    });
}

#[test]
fn a_sleep_moved_to_another_task_ends_there() {
    run(|binding: Small| async move {
        let mut sleep = binding.sleep(SHORT);
        let _forgets = poll_elsewhere(&mut sleep);
        sleep.await;
        assert_eq!(binding.now(), SHORT);
    });
}

#[test]
fn sleeps_end_on_time_when_the_tasks_of_others_are_dropped() {
    run(|binding: Small| async move {
        let (before, after) = (binding.sleep(SHORT), binding.sleep(SHORT * 3));
        let (mut before, mut after) = (pin!(before), pin!(after));
        let _pending = select(&mut before, ready(())).await;
        let _forgets = poll_elsewhere(binding.sleep(SHORT * 2));
        let _pending = select(&mut after, ready(())).await;
        before.await;
        assert_eq!(binding.now(), SHORT);
        after.await;
        assert_eq!(binding.now(), SHORT * 3);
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
        assert_eq!(binding.now(), SHORT * 2);
    });
}

/// Far more sleeps than the driving task takes in at a time. It is polled
/// at most twice for each time it takes in as many as it has room for: to
/// do so, and once more for what woke it meanwhile.
#[test]
fn sleeps_that_found_no_room_to_ask_all_end() {
    const MANY: usize = 400;
    const ROOM: usize = 4;
    let driven = run(|binding: Embassy<4, ROOM>| async move {
        join_all((0..MANY).map(|_| binding.sleep(SHORT))).await;
        assert_eq!(binding.now(), SHORT);
    });
    let bound = 2 * MANY / ROOM;
    assert!(driven <= bound, "their driver was polled {driven} times");
}

/// A sleep polled before the driving task first runs ends once it does.
#[test]
fn a_sleep_that_asked_before_the_driving_task_runs_ends() {
    let (binding, tasks) = Small::new();
    let (start, mut started) = EmbassyChannels::<4>::channel(Capacity::ONE);
    let driving = async move {
        assert_eq!(EmbassyChannels::recv(&mut started).await, Some(()));
        drive(tasks).await;
    };
    pool::run_beside(driving, async move {
        let sleep = pin!(binding.sleep(SHORT));
        let Either::Right(((), sleep)) = select(sleep, ready(())).await else {
            panic!("the sleep ended at once");
        };
        assert!(EmbassyChannels::try_send(&start, ()).is_ok());
        sleep.await;
        assert_eq!(binding.now(), SHORT);
    });
}

#[test]
fn the_time_since_the_epoch_is_told_once_given_and_advances() {
    run(|binding: Embassy<4>| async move {
        assert_eq!(binding.since_epoch(), None);
        binding.sleep(SHORT).await;
        let binding = binding.with_since_epoch(clock::SINCE_EPOCH);
        assert_eq!(binding.since_epoch(), Some(clock::SINCE_EPOCH));
        binding.sleep(SHORT).await;
        assert_eq!(binding.since_epoch(), Some(clock::SINCE_EPOCH + SHORT));
    });
}
