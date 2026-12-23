//! A pool of futures running a test next to a driver, on the test [`clock`].

#![expect(clippy::unwrap_used, reason = "the pool outlives its spawner")]
#![expect(
    clippy::redundant_pub_crate,
    reason = "rustc's unreachable_pub asks for pub(crate) on crate-internal items"
)]

use core::future::Future;
use std::sync::mpsc;

use futures_executor::LocalPool;
use futures_util::task::LocalSpawnExt as _;
use teatro_embassy::Tasks;
use teatro_embassy::drive;

use crate::clock;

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
        clock::advance();
    }
}
