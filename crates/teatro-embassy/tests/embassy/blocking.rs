//! Work that holds its thread has none of its own here: it runs in place.

use core::num::NonZeroUsize;
use std::thread;

use teatro::LocalBlocking as _;
use teatro_conformance::blocking::Quarry;
use teatro_embassy::Embassy;
use teatro_silo::PoolConfig;

use crate::pool;

#[test]
fn blocking_work_runs_on_the_thread_of_the_silo() {
    let (binding, tasks) = Embassy::<4, 16>::new();
    let config = PoolConfig::builder().members(NonZeroUsize::MIN).build();
    let (mut client, _running) = Quarry::start(binding, config);
    pool::run(tasks, async move {
        let here = thread::current().id();
        let there = client.blocking(|| thread::current().id()).await;
        assert_eq!(there, Ok(here));
    });
}
