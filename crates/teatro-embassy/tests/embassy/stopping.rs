//! A silo stops, and the embassy task that drove it returns, so that the same
//! task drives the next one.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "test fixtures fail loudly"
)]

use std::sync::mpsc;
use std::sync::mpsc::Sender;

use embassy_executor::Executor;
use embassy_executor::Spawner;
use embassy_time::Timer;
use teatro::GrainId;
use teatro_conformance::Add;
use teatro_conformance::CounterApi;
use teatro_conformance::Kit;
use teatro_embassy::Embassy;
use teatro_embassy::Tasks;
use teatro_embassy::drive;
use teatro_silo::Client;
use teatro_silo::DrainConfig;
use teatro_silo::Drained;
use teatro_silo::HostConfig;

use crate::clock;

const CAPACITY: usize = 96;

/// How many silos run one after the other.
const SILOS: u32 = 3;

/// Room for one silo: a second cannot start before the first one's returned.
#[embassy_executor::task]
async fn silo(tasks: Tasks<CAPACITY>, returned: Sender<()>) {
    drive(tasks).await;
    returned.send(()).unwrap();
}

#[embassy_executor::task]
async fn scenario(spawner: Spawner, done: Sender<()>) {
    for turn in 1..=SILOS {
        let (binding, tasks) = Embassy::<CAPACITY, CAPACITY>::new();
        let (returning, returned) = mpsc::channel();
        spawner.spawn(silo(tasks, returning).expect("the last silo's task still runs"));
        let host = HostConfig::default;
        let (kit, running) = Kit::running(binding, host(), host());
        let grain = GrainId::<CounterApi>::new(1);
        let asked = Client::new(&kit).request_local(&grain, Add(turn)).await;
        assert_eq!(asked.unwrap().reply().await, Ok(turn));
        let drained = running.stop(DrainConfig::default()).await;
        assert_eq!(drained, Drained::default());
        Timer::after(clock::STEP).await;
        assert_eq!(returned.try_recv(), Ok(()), "silo {turn} is still driven");
    }
    done.send(()).unwrap();
}

#[test]
fn one_embassy_task_drives_a_silo_after_another() {
    let (done, finished) = mpsc::channel();
    let executor: &'static mut Executor = Box::leak(Box::new(Executor::new()));
    executor.run_until(
        |spawner| spawner.spawn(scenario(spawner, done).unwrap()),
        || {
            let ended = finished.try_recv().is_ok();
            if !ended {
                clock::advance();
            }
            ended
        },
    );
}
