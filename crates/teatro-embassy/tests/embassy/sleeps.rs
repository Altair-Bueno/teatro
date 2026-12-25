//! The sleeps of the binding, which the task driving a silo keeps.

#![expect(clippy::unwrap_used, reason = "the other end outlives its user")]

use alloc::boxed::Box;
use alloc::sync::Arc;
use alloc::task::Wake;
use core::future::Future;
use core::future::poll_fn;
use core::future::ready;
use core::pin::Pin;
use core::pin::pin;
use core::task::Context;
use core::task::Waker;
use core::time::Duration;
use std::sync::mpsc;
use std::sync::mpsc::Receiver;
use std::sync::mpsc::Sender;

use embassy_time::Timer;
use futures_util::FutureExt as _;
use futures_util::future::Either;
use futures_util::future::join_all;
use futures_util::future::select;
use futures_util::task::ArcWake;
use futures_util::task::waker;
use send_wrapper::SendWrapper;
use teatro_embassy::Embassy;
use teatro_embassy::EmbassyChannels;
use teatro_embassy::Sleep;
use teatro_embassy::drive;
use teatro_silo::Binding as _;
use teatro_silo::Capacity;
use teatro_silo::Channels as _;

use crate::clock;
use crate::pool;
use crate::waiting::wakes;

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
        driving.as_mut().poll(cx)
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

#[test]
fn sleeps_dropped_before_the_driving_task_runs_are_forgotten() {
    let (binding, _tasks) = Small::new();
    let kept: Vec<_> = (0..1000)
        .map(|_| poll_elsewhere(binding.sleep(LONG)))
        .collect();
    let kept = kept.iter().filter(|kept| kept.try_recv().is_err()).count();
    assert!(kept <= 5, "{kept} dropped sleeps are kept");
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

/// Far more sleeps than the queue of tasks holds, all asking before the
/// driving task runs again. It is polled as it starts, once to take them in,
/// once when they are due, and once when the binding is dropped.
#[test]
fn the_driving_task_takes_in_all_sleeps_at_once_and_waits_until_they_are_due() {
    let driven = run(|binding: Small| async move {
        join_all((0..400).map(|_| binding.sleep(SHORT))).await;
        assert_eq!(binding.now(), SHORT);
    });
    assert_eq!(driven, 4, "how often the driving task was polled");
}

/// More sleeps than the queue of tasks holds, whose owner does not go on
/// polling them, neither while they wait nor once they are due.
#[test]
fn sleeps_that_nobody_polls_hold_up_no_others() {
    run(|binding: Small| async move {
        let mut kept: Vec<_> = (0..20).map(|_| Box::pin(binding.sleep(SHORT))).collect();
        let _forgets: Vec<_> = kept.iter_mut().map(poll_elsewhere).collect();
        for slept in 1..=3 {
            let end = Timer::after_millis(100);
            let _either = select(pin!(binding.sleep(SHORT)), end).await;
            assert_eq!(binding.now(), SHORT * slept, "a sleep was held up");
        }
    });
}

/// Runs a closure whenever it is woken, as an executor that runs its tasks
/// inside `wake` does.
struct OnWake(SendWrapper<Box<dyn Fn()>>);

impl Wake for OnWake {
    fn wake(self: Arc<Self>) {
        (self.0)();
    }
}

/// Runs a closure when its last waker is dropped, as an executor that drops a
/// task with its waker does.
struct OnDrop(Option<SendWrapper<Box<dyn FnOnce()>>>);

impl ArcWake for OnDrop {
    fn wake_by_ref(_: &Arc<Self>) {}
}

impl Drop for OnDrop {
    fn drop(&mut self) {
        if let Some(run) = self.0.take() {
            run.take()();
        }
    }
}

fn poll_once(future: &mut Pin<Box<impl Future>>, waker: &Waker) {
    let polled = future.as_mut().poll(&mut Context::from_waker(waker));
    assert!(polled.is_pending());
}

/// Moves the clock by [`SHORT`].
fn pass_short() {
    for _ in 0..5 {
        clock::advance();
    }
}

/// A sleep of twice [`SHORT`] that asks when the closure runs, and what is told
/// once it is woken. It is kept until the closure is dropped.
fn asks_later(binding: &Small) -> (impl Fn() + 'static, Receiver<()>) {
    let (tally, woken) = wakes();
    let waker = Waker::from(tally);
    let (keep, kept) = mpsc::channel();
    keep.send(Box::pin(binding.sleep(SHORT * 2))).unwrap();
    let ask = move || {
        let mut sleep = kept.try_recv().unwrap();
        poll_once(&mut sleep, &waker);
        keep.send(sleep).unwrap();
    };
    (ask, woken)
}

#[test]
fn a_sleep_that_asks_while_another_is_woken_wakes_the_driving_task() {
    let (binding, tasks) = Small::new();
    let mut driving = Box::pin(drive(tasks));
    let (tally, turns) = wakes();
    let driver = Waker::from(tally);
    let (ask, woken) = asks_later(&binding);
    let mut first = Box::pin(binding.sleep(SHORT));
    let asking = Waker::from(Arc::new(OnWake(SendWrapper::new(Box::new(ask)))));
    poll_once(&mut first, &asking);
    poll_once(&mut driving, &driver);
    pass_short();
    assert_eq!(turns.try_iter().count(), 1, "the first is due");

    poll_once(&mut driving, &driver);
    assert_eq!(turns.try_iter().count(), 1, "the second asked meanwhile");
    poll_once(&mut driving, &driver);
    pass_short();
    poll_once(&mut driving, &driver);
    assert_eq!(woken.try_iter().count(), 1);
}

/// Whether the driving task took them in or not.
#[test]
fn sleeps_polled_as_they_are_woken_end_with_the_tasks_of_their_silo() {
    let (binding, tasks) = Small::new();
    let mut driving = Box::pin(drive(tasks));
    let (ended, ends) = mpsc::channel();
    for driven in [true, false] {
        let (keep, kept) = mpsc::channel();
        let ended = ended.clone();
        let poll = move || {
            let mut sleep: Pin<Box<Sleep>> = kept.try_recv().unwrap();
            let polled = sleep.as_mut().poll(&mut Context::from_waker(Waker::noop()));
            ended.send(polled.is_ready()).unwrap();
        };
        let polling = Waker::from(Arc::new(OnWake(SendWrapper::new(Box::new(poll)))));
        let mut sleep = Box::pin(binding.sleep(LONG));
        poll_once(&mut sleep, &polling);
        keep.send(sleep).unwrap();
        if driven {
            poll_once(&mut driving, Waker::noop());
        }
    }
    drop(driving);
    assert_eq!(ends.try_iter().collect::<Vec<_>>(), [true, true]);
}

/// It asks as the waker of a dropped sleep is forgotten, which the driving task
/// does while it takes in others.
#[test]
fn a_sleep_that_asks_while_others_are_taken_in_wakes_the_driving_task() {
    let (binding, tasks) = Small::new();
    let mut driving = Box::pin(drive(tasks));
    let (tally, turns) = wakes();
    let driver = Waker::from(tally);
    let (ask, woken) = asks_later(&binding);
    let (asked, asks) = mpsc::channel();
    let ask = move || {
        ask();
        // Keeps the sleep.
        asked.send(ask).unwrap();
    };
    let asking = waker(Arc::new(OnDrop(Some(SendWrapper::new(Box::new(ask))))));
    let mut kept: Vec<_> = (0..3).map(|_| Box::pin(binding.sleep(LONG))).collect();
    let (earliest, later) = kept.split_first_mut().unwrap();
    poll_once(earliest, Waker::noop());
    poll_once(&mut Box::pin(binding.sleep(LONG)), &asking);
    drop(asking);
    poll_once(&mut driving, &driver);
    assert!(asks.try_recv().is_err(), "it is not forgotten yet");

    for sleep in later {
        poll_once(sleep, Waker::noop());
    }
    assert_eq!(turns.try_iter().count(), 1, "one wake for both");
    poll_once(&mut driving, &driver);
    let _kept = asks.try_recv().unwrap();
    assert_eq!(turns.try_iter().count(), 1, "another asked meanwhile");
    poll_once(&mut driving, &driver);
    pass_short();
    pass_short();
    poll_once(&mut driving, &driver);
    assert_eq!(woken.try_iter().count(), 1);
}

#[test]
fn a_driving_task_that_runs_inside_its_wake_takes_in_the_sleep_that_woke_it() {
    let (binding, tasks) = Small::new();
    let (tally, turns) = wakes();
    let driver = Waker::from(tally);
    let mut driving = Box::pin(drive(tasks));
    let (keep, kept) = mpsc::channel();
    let inside = keep.clone();
    let run = move || {
        // It may be woken as it runs.
        let Ok(mut driving) = kept.try_recv() else {
            return;
        };
        poll_once(&mut driving, &driver);
        inside.send(driving).unwrap();
    };
    let inline = Waker::from(Arc::new(OnWake(SendWrapper::new(Box::new(run)))));
    poll_once(&mut driving, &inline);
    keep.send(driving).unwrap();

    let (tally, woken) = wakes();
    let mut sleep = Box::pin(binding.sleep(SHORT));
    poll_once(&mut sleep, &Waker::from(tally));
    pass_short();
    assert_eq!(
        turns.try_iter().count(),
        1,
        "it keeps the time of the sleep"
    );
    inline.wake_by_ref();
    assert_eq!(woken.try_iter().count(), 1);
}

#[test]
fn sleeps_that_asked_are_freed_with_the_tasks_and_later_ones_end_at_once() {
    let (binding, tasks) = Small::new();
    let asked = poll_elsewhere(binding.sleep(LONG));
    assert!(asked.try_recv().is_err(), "it waits for the driving task");
    drop(tasks);
    assert_eq!(asked.try_recv(), Ok(()));
    assert_eq!(binding.sleep(LONG).now_or_never(), Some(()));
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
