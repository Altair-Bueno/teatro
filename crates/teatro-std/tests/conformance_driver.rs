//! The conformance suite on a binding that cannot spawn: every activation
//! runs inside one `LocalDriver` future, as on embassy.

extern crate alloc;

use alloc::boxed::Box;
use core::future::Future;
use core::pin::pin;
use core::time::Duration;
use std::time::Instant;

use futures_util::future::{Either, select};
use teatro_silo::{Binding, LocalDriver, LocalTask, SpawnLocal};
use teatro_std::{RawMutex, StdChannels, block_on};

struct Driven {
    origin: Instant,
    driver: &'static LocalDriver<RawMutex>,
}

impl Binding for Driven {
    type RawMutex = RawMutex;
    type Channels = StdChannels;
    type Sleep = futures_timer::Delay;

    fn now(&self) -> Duration {
        self.origin.elapsed()
    }

    fn sleep(&self, duration: Duration) -> Self::Sleep {
        futures_timer::Delay::new(duration)
    }
}

impl SpawnLocal for Driven {
    fn spawn_local(&self, task: LocalTask) {
        self.driver.spawn(task);
    }
}

struct Harness;

impl teatro_silo::conformance::Harness for Harness {
    type Binding = Driven;

    fn run<F, T>(test: F)
    where
        F: FnOnce(Driven) -> T,
        T: Future<Output = ()> + 'static,
    {
        let driver: &'static LocalDriver<RawMutex> = Box::leak(Box::new(LocalDriver::new()));
        let binding = Driven {
            origin: Instant::now(),
            driver,
        };
        let test = pin!(test(binding));
        match block_on(select(test, pin!(driver.run()))) {
            Either::Left(((), _)) => {}
            Either::Right((never, _)) => match never {},
        }
    }
}

teatro_silo::conformance_tests!(Harness);
