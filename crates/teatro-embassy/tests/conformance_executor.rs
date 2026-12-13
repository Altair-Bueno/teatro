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
use teatro_embassy::{Driver, Embassy, drive};

#[embassy_executor::task(pool_size = 32)]
async fn silo(driver: &'static Driver) -> ! {
    drive(driver).await
}

#[embassy_executor::task(pool_size = 32)]
async fn scenario(test: Pin<Box<dyn Future<Output = ()>>>, done: &'static AtomicBool) {
    test.await;
    done.store(true, Ordering::Release);
}

struct Harness;

impl teatro_silo::conformance::Harness for Harness {
    type Binding = Embassy;

    fn run<F, T>(test: F)
    where
        F: FnOnce(Embassy) -> T,
        T: Future<Output = ()> + 'static,
    {
        let done: &'static AtomicBool = Box::leak(Box::new(AtomicBool::new(false)));
        let executor: &'static mut Executor = Box::leak(Box::new(Executor::new()));
        let binding = Embassy::new();
        let test: Pin<Box<dyn Future<Output = ()>>> = Box::pin(test(binding));
        executor.run_until(
            |spawner: Spawner| {
                spawner.spawn(silo(binding.driver()).unwrap());
                spawner.spawn(scenario(test, done).unwrap());
            },
            || done.load(Ordering::Acquire),
        );
    }
}

teatro_silo::conformance_tests!(Harness);
