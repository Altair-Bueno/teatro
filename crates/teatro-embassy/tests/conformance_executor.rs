//! The conformance suite on a real embassy executor: each scenario runs as
//! an embassy task next to the task driving the silo, on the std platform
//! executor, which stops once the scenario task reports on its channel.

#![expect(clippy::unwrap_used, reason = "the harness sets up each test")]

extern crate alloc;

use alloc::boxed::Box;
use core::future::Future;
use core::pin::Pin;
use std::sync::mpsc;
use std::sync::mpsc::Sender;

use embassy_executor::Executor;
use embassy_executor::Spawner;
use teatro_embassy::Embassy;
use teatro_embassy::Tasks;
use teatro_embassy::drive;

const SUITE_CAPACITY: usize = 48;

#[embassy_executor::task(pool_size = 64)]
async fn silo(tasks: Tasks<SUITE_CAPACITY>) -> ! {
    drive(tasks).await
}

#[embassy_executor::task(pool_size = 64)]
async fn scenario(test: Pin<Box<dyn Future<Output = ()>>>, done: Sender<()>) {
    test.await;
    done.send(()).unwrap();
}

struct Harness;

impl teatro_silo::conformance::Harness for Harness {
    type Binding = Embassy<SUITE_CAPACITY, SUITE_CAPACITY>;

    fn entropy() -> u64 {
        getrandom::u64().unwrap_or_default()
    }

    fn run<F, T>(test: F)
    where
        F: FnOnce(Self::Binding) -> T,
        T: Future<Output = ()> + 'static,
    {
        let (done, finished) = mpsc::channel();
        let executor: &'static mut Executor = Box::leak(Box::new(Executor::new()));
        let (binding, tasks) = Embassy::new();
        let test: Pin<Box<dyn Future<Output = ()>>> = Box::pin(test(binding));
        executor.run_until(
            |spawner: Spawner| {
                spawner.spawn(silo(tasks).unwrap());
                spawner.spawn(scenario(test, done).unwrap());
            },
            || finished.try_recv().is_ok(),
        );
    }
}

impl teatro_silo::conformance::timers::TimerHarness for Harness {
    type Timers = teatro_embassy::Timers<
        teatro_silo::conformance::timers::BellApi,
        teatro_silo::conformance::timers::BellMail,
    >;
}

teatro_silo::conformance_tests!(Harness);

teatro_silo::timer_tests!(Harness);
