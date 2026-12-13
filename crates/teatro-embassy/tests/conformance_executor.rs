//! The conformance suite on a real embassy executor: each scenario runs as
//! an embassy task next to the task driving the silo, on the std platform
//! executor, which stops once the scenario task raises its flag.

#![expect(clippy::unwrap_used, reason = "the harness sets up each test")]

extern crate alloc;

use alloc::boxed::Box;
use core::future::Future;
use core::pin::Pin;
use core::sync::atomic::{AtomicBool, Ordering};

use embassy_executor::{Executor, Spawner};
use teatro_embassy::{Embassy, Tasks, drive};

const SUITE_CAPACITY: usize = 32;

#[embassy_executor::task(pool_size = 32)]
async fn silo(tasks: Tasks<SUITE_CAPACITY>) -> ! {
    drive(tasks).await
}

#[embassy_executor::task(pool_size = 32)]
async fn scenario(test: Pin<Box<dyn Future<Output = ()>>>, done: &'static AtomicBool) {
    test.await;
    done.store(true, Ordering::Release);
}

struct Harness;

impl teatro_silo::conformance::Harness for Harness {
    type Binding = Embassy<SUITE_CAPACITY, SUITE_CAPACITY>;

    fn run<F, T>(test: F)
    where
        F: FnOnce(Self::Binding) -> T,
        T: Future<Output = ()> + 'static,
    {
        let done: &'static AtomicBool = Box::leak(Box::new(AtomicBool::new(false)));
        let executor: &'static mut Executor = Box::leak(Box::new(Executor::new()));
        let (binding, tasks) = Embassy::new();
        let test: Pin<Box<dyn Future<Output = ()>>> = Box::pin(test(binding));
        executor.run_until(
            |spawner: Spawner| {
                spawner.spawn(silo(tasks).unwrap());
                spawner.spawn(scenario(test, done).unwrap());
            },
            || done.load(Ordering::Acquire),
        );
    }
}

teatro_silo::conformance_tests!(Harness);
