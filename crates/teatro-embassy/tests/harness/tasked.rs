//! The harness of the conformance suite on a real embassy executor: each
//! scenario runs as an embassy task next to the task driving the silo, on the
//! std platform executor, which stops once the scenario task reports on its
//! channel.
//!
//! Time comes from the test [`clock`]. With its `scheduler-priority` feature
//! the executor polls until no task is woken before it asks whether to stop,
//! so that is where the clock advances. It then blocks until something is
//! woken, which the [`ticker`] task is by every advance.

#![expect(
    clippy::redundant_pub_crate,
    reason = "rustc's unreachable_pub asks for pub(crate) on crate-internal items"
)]
#![expect(clippy::unwrap_used, reason = "the harness sets up each test")]

use alloc::boxed::Box;
use core::future::Future;
use core::pin::Pin;
use std::sync::mpsc;
use std::sync::mpsc::Sender;

use embassy_executor::Executor;
use embassy_executor::Spawner;
use embassy_time::Timer;
use teatro_embassy::Embassy;
use teatro_embassy::Tasks;
use teatro_embassy::drive;

use crate::clock;

const SUITE_CAPACITY: usize = 96;

#[embassy_executor::task(pool_size = 64)]
async fn silo(tasks: Tasks<SUITE_CAPACITY>) -> ! {
    drive(tasks).await
}

#[embassy_executor::task(pool_size = 64)]
async fn scenario(test: Pin<Box<dyn Future<Output = ()>>>, done: Sender<()>) {
    test.await;
    done.send(()).unwrap();
}

/// Has a timer due at every advance of the clock, so that each wakes the
/// executor.
#[embassy_executor::task]
async fn ticker() -> ! {
    loop {
        Timer::after(clock::STEP).await;
    }
}

pub(crate) struct Harness;

impl teatro_conformance::Harness for Harness {
    type Binding = Embassy<SUITE_CAPACITY, SUITE_CAPACITY>;

    fn seed() -> teatro_silo::Seed {
        teatro_silo::Seed::from_bytes([0x7e; 16])
    }

    fn run<F, T>(test: F)
    where
        F: FnOnce(Self::Binding) -> T,
        T: Future<Output = ()> + 'static,
    {
        let (done, finished) = mpsc::channel();
        let executor: &'static mut Executor = Box::leak(Box::new(Executor::new()));
        let (binding, tasks) = Embassy::new();
        let binding = binding.with_since_epoch(clock::SINCE_EPOCH);
        let test: Pin<Box<dyn Future<Output = ()>>> = Box::pin(test(binding));
        executor.run_until(
            |spawner: Spawner| {
                spawner.spawn(silo(tasks).unwrap());
                spawner.spawn(scenario(test, done).unwrap());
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
}

impl teatro_conformance::reminders::ReminderHarness for Harness {
    const EXACT_CLOCK: bool = true;
}
