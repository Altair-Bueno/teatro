//! What the binding's channel capacity `N` does to queues the silo leaves
//! unbounded, and of its task capacity `T` to the driver: both hold that
//! many values and hand further ones back.

use core::future::Future;
use core::time::Duration;

use futures_util::future::join_all;
use teatro::GrainId;
use teatro_conformance::Add;
use teatro_conformance::CounterApi;
use teatro_conformance::Get;
use teatro_conformance::Harness;
use teatro_conformance::Kit;
use teatro_conformance::losses;
use teatro_embassy::Embassy;
use teatro_silo::Binding as _;
use teatro_silo::Client;
use teatro_silo::Seed;
use teatro_silo::Silo as _;
use teatro_silo::SpawnLocal as _;

use crate::clock;
use crate::pool;

#[test]
fn senders_wait_for_an_unbounded_activator_mailbox_holding_n_requests() {
    let (binding, tasks) = Embassy::<4, 16>::new();
    let silo = Kit::start(binding, None);
    let client = Client::new(&silo);
    let grain = GrainId::<CounterApi>::new(1);
    pool::run(tasks, async move {
        let posts = join_all((0..10).map(|_| client.post_local(&grain, Add(1)))).await;
        assert!(posts.iter().all(Result::is_ok), "a sender lost its message");
        silo.binding().sleep(Duration::from_millis(50)).await;
        let asked = client.request_local(&grain, Get).await;
        assert_eq!(asked.unwrap().reply().await, Ok(10));
    });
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
    let client = Client::new(&Kit::start(binding, None));
    pool::run(tasks, async move {
        let client = &client;
        let asked = (100..160).map(|key| async move {
            let grain = GrainId::<CounterApi>::new(key);
            let asked = client.request_local(&grain, Add(1)).await;
            asked.expect("the request was handed back").reply().await
        });
        assert_eq!(join_all(asked).await, [Ok(1); 60]);
    });
}

/// The suite's silos on channels that hold `N` values: with 8, fewer than the
/// fleet of [`losses`] has grains.
struct Narrow<const N: usize>;

impl<const N: usize> Harness for Narrow<N> {
    type Binding = Embassy<N, 64>;

    fn seed() -> Seed {
        Seed::from_bytes([0x7e; 16])
    }

    fn run<F, T>(test: F)
    where
        F: FnOnce(Self::Binding) -> T,
        T: Future<Output = ()> + 'static,
    {
        let (binding, tasks) = Embassy::new();
        let binding = binding.with_since_epoch(clock::SINCE_EPOCH);
        pool::run(tasks, test(binding));
    }
}

#[test]
fn drains_hand_on_for_more_grains_than_their_channel_holds() {
    Narrow::<8>::run(losses::drains_hand_on_for_more_grains_than_a_channel_holds::<Narrow<8>>);
}

#[test]
fn drains_outwait_an_earlier_window_on_channels_of_three() {
    Narrow::<3>::run(losses::drains_outwait_the_window_of_an_earlier_one::<Narrow<3>>);
}

#[test]
fn drains_tell_of_turns_lost_before_their_first_poll_on_channels_of_three() {
    Narrow::<3>::run(losses::drains_tell_of_turns_lost_before_their_first_poll::<Narrow<3>>);
}

#[test]
fn drains_count_more_unsaved_grains_than_their_channel_holds() {
    Narrow::<8>::run(losses::drains_count_more_unsaved_grains_than_a_channel_holds::<Narrow<8>>);
}

#[test]
fn drains_outwait_the_lookups_an_earlier_one_leaves_on_channels_of_three() {
    Narrow::<3>::run(losses::drains_outwait_the_lookups_an_earlier_one_leaves::<Narrow<3>>);
}
