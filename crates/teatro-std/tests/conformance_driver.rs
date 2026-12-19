//! The conformance suite on a binding that cannot spawn: every activation
//! runs inside one `LocalTasks` future, as on embassy.

use core::future::Future;
use core::pin::pin;
use core::time::Duration;
use std::time::Instant;

use futures_util::future::Either;
use futures_util::future::select;
use teatro_silo::Binding;
use teatro_silo::Capacity;
use teatro_silo::LocalDriver;
use teatro_silo::LocalTask;
use teatro_silo::SpawnLocal;
use teatro_std::StdChannels;
use teatro_std::block_on;

#[derive(Clone)]
struct Driven {
    origin: Instant,
    driver: LocalDriver<StdChannels>,
}

impl Binding for Driven {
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
    fn spawn_local(&self, task: LocalTask) -> Result<(), LocalTask> {
        self.driver.spawn(task)
    }
}

struct Harness;

impl teatro_silo::conformance::Harness for Harness {
    type Binding = Driven;

    fn entropy() -> u64 {
        teatro_std::entropy()
    }

    fn run<F, T>(test: F)
    where
        F: FnOnce(Driven) -> T,
        T: Future<Output = ()> + 'static,
    {
        let (driver, tasks) = LocalDriver::new(Capacity::Unbounded);
        let binding = Driven {
            origin: Instant::now(),
            driver,
        };
        let test = pin!(test(binding));
        match block_on(select(test, pin!(tasks.run()))) {
            Either::Left(((), _)) => {}
            Either::Right((never, _)) => match never {},
        }
    }
}

impl teatro_silo::conformance::timers::TimerHarness for Harness {
    type Timers = teatro_std::Timers<
        teatro_silo::conformance::timers::BellApi,
        teatro_silo::conformance::timers::BellMail,
    >;
}

teatro_silo::conformance_tests!(Harness);

teatro_silo::timer_tests!(Harness);
