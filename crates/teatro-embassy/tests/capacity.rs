//! What the binding's channel capacity `N` does to queues the silo leaves
//! unbounded, and of its task capacity `T` to the driver: both hold that
//! many values and hand further ones back.

use core::pin::pin;
use core::time::Duration;

use futures_executor::block_on;
use futures_util::future::Either;
use futures_util::future::join_all;
use futures_util::future::select;
use teatro::GrainId;
use teatro_embassy::Embassy;
use teatro_embassy::drive;
use teatro_silo::Binding as _;
use teatro_silo::Client;
use teatro_silo::Silo as _;
use teatro_silo::SpawnLocal as _;
use teatro_silo::conformance::Add;
use teatro_silo::conformance::CounterApi;
use teatro_silo::conformance::Get;
use teatro_silo::conformance::Kit;

#[test]
fn senders_wait_for_an_unbounded_activator_mailbox_holding_n_requests() {
    let (binding, tasks) = Embassy::<4, 16>::new();
    let silo = Kit::start(binding, None);
    let client = Client::new(silo);
    let grain = GrainId::<CounterApi>::new(1);
    let total = async {
        let posts = join_all((0..10).map(|_| client.post_local(&grain, Add(1)))).await;
        assert!(posts.iter().all(Result::is_ok), "a sender lost its message");
        silo.binding().sleep(Duration::from_millis(50)).await;
        client
            .request_local(&grain, Get)
            .await
            .unwrap()
            .reply()
            .await
    };
    match block_on(select(pin!(total), pin!(drive(tasks)))) {
        Either::Left((total, _)) => assert_eq!(total, Ok(10)),
        Either::Right((never, _)) => match never {},
    }
}

#[test]
fn a_full_task_queue_hands_the_task_back() {
    let (binding, _tasks) = Embassy::<8, 1>::new();
    assert!(binding.spawn_local(Box::pin(async {})).is_ok());
    assert!(binding.spawn_local(Box::pin(async {})).is_err());
}

/// The spawner grain is one of the tasks the driver runs, so the room it
/// waits for must come from the driver reading its queue again.
#[test]
fn activations_a_full_task_queue_has_no_room_for_start_later() {
    let (binding, tasks) = Embassy::<64, 16>::new();
    let client = Client::new(Kit::start(binding, None));
    let served = async {
        let asked = (100..160).map(|key| async move {
            let grain = GrainId::<CounterApi>::new(key);
            let asked = client.request_local(&grain, Add(1)).await;
            asked.expect("the request was handed back").reply().await
        });
        join_all(asked).await
    };
    match block_on(select(pin!(served), pin!(drive(tasks)))) {
        Either::Left((served, _)) => assert_eq!(served, [Ok(1); 60]),
        Either::Right((never, _)) => match never {},
    }
}
