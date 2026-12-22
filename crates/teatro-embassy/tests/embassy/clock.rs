//! The clock of these tests, which moves only when no task can run.
//!
//! `embassy-time` links one time driver into a binary, and here it is its
//! [`MockDriver`]: time stands still until a harness advances it, which it
//! does one [`STEP`] at a time, and only once every task waits. So a wait
//! costs no real time, and a busy machine cannot make one run out.
//!
//! That clock belongs to the process. Two tests at once in one process
//! would move each other's, so these tests count on nextest, which gives
//! each a process of its own.

#![expect(clippy::unwrap_used, reason = "the pool outlives its spawner")]

use core::future::Future;
use std::sync::mpsc;

use embassy_time::Duration;
use embassy_time::MockDriver;
use futures_executor::LocalPool;
use futures_util::task::LocalSpawnExt as _;
use teatro_embassy::Tasks;
use teatro_embassy::drive;

/// How far the clock moves at once. The mock driver does not tell when the
/// next timer is due, so timers fire on a multiple of this.
pub(crate) const STEP: Duration = Duration::from_millis(1);

/// The time since the Unix epoch as a suite's silo starts.
pub(crate) const SINCE_EPOCH: core::time::Duration = core::time::Duration::from_secs(1_800_000_000);

/// Moves the clock one [`STEP`], waking the timers then due. Call it only
/// when no task can run.
pub(crate) fn advance() {
    MockDriver::get().advance(STEP);
}

/// Runs `test` next to the driver of `tasks` until it ends, advancing the
/// clock whenever both wait.
pub(crate) fn run<const T: usize>(tasks: Tasks<T>, test: impl Future<Output = ()> + 'static) {
    run_beside(async move { drive(tasks).await }, test);
}

/// [`run`] with a future of the test's own as the driver.
pub(crate) fn run_beside(
    driving: impl Future<Output = ()> + 'static,
    test: impl Future<Output = ()> + 'static,
) {
    let (done, finished) = mpsc::channel();
    let mut pool = LocalPool::new();
    let spawner = pool.spawner();
    spawner.spawn_local(driving).unwrap();
    spawner
        .spawn_local(async move {
            test.await;
            done.send(()).unwrap();
        })
        .unwrap();
    loop {
        pool.run_until_stalled();
        if finished.try_recv().is_ok() {
            return;
        }
        advance();
    }
}
