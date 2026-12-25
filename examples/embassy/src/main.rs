//! Runs the silo on a computer: embassy's executor on top of the operating
//! system, and a `tracing` subscriber that prints to standard output. A board
//! has its own of each.

use core::error::Error;
use std::sync::mpsc;
use std::sync::mpsc::Sender;

use embassy_executor::Executor;
use teatro_embassy::Embassy;
use teatro_embassy::Tasks;
use teatro_embassy::drive;

// An embassy task is allocated statically, so there is no task for each
// activation: this one runs every activation of the silo.
#[embassy_executor::task]
async fn silo(tasks: Tasks) -> ! {
    drive(tasks).await
}

#[embassy_executor::task]
async fn app(binding: Embassy, done: Sender<Result<(), String>>) {
    let ran = embassy_hello::run(binding).await;
    // Nobody is left to tell when the receiver is gone.
    let _sent = done.send(ran.map_err(|error| error.to_string()));
}

fn main() -> Result<(), Box<dyn Error>> {
    tracing_subscriber::fmt()
        .compact()
        .without_time()
        .with_target(false)
        .init();

    let (binding, tasks) = Embassy::new();
    let (done, finished) = mpsc::channel();
    let silo = silo(tasks)?;
    let app = app(binding, done)?;

    // A board runs its executor forever. Here it stops once `app` is done.
    let mut ran = None;
    Box::leak(Box::new(Executor::new())).run_until(
        |spawner| {
            spawner.spawn(silo);
            spawner.spawn(app);
        },
        || {
            ran = finished.try_recv().ok();
            ran.is_some()
        },
    );
    ran.ok_or("the executor stopped early")??;
    Ok(())
}
