//! What the binding's channel capacity `N` does to queues the silo leaves
//! unbounded, and of its task capacity `T` to the driver: both hold that
//! many values and hand further ones back.

use core::pin::pin;
use core::time::Duration;

use futures_executor::block_on;
use futures_util::future::{Either, select};
use teatro::GrainId;
use teatro_embassy::{Embassy, drive};
use teatro_silo::conformance::{Add, CounterApi, Get, Kit};
use teatro_silo::{Binding as _, Client, Silo as _, SpawnLocal as _};

#[test]
fn an_unbounded_activator_mailbox_holds_n_requests() {
    let (binding, tasks) = Embassy::<4, 16>::new();
    let silo = Kit::start(binding, None);
    let client = Client::new(silo);
    let grain = GrainId::<CounterApi>::new(1);
    let taken: u32 = (0..10)
        .map(|_| u32::from(client.post(&grain, Add(1)).is_ok()))
        .sum();
    assert_eq!(taken, 4, "the activator takes N requests at a time");
    let total = async {
        silo.binding().sleep(Duration::from_millis(50)).await;
        client.request(&grain, Get).unwrap().reply().await
    };
    match block_on(select(pin!(total), pin!(drive(tasks)))) {
        Either::Left((total, _)) => assert_eq!(total, Ok(taken)),
        Either::Right((never, _)) => match never {},
    }
}

#[test]
fn a_full_task_queue_hands_the_task_back() {
    let (binding, _tasks) = Embassy::<8, 1>::new();
    assert!(binding.spawn_local(Box::pin(async {})).is_ok());
    assert!(binding.spawn_local(Box::pin(async {})).is_err());
}
