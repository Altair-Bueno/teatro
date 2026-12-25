//! Calls and messages to grains on other silos.

use core::time::Duration;

use futures_util::future::join;
use teatro::CallError;
use teatro::GrainId;
use teatro_silo::Binding as _;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;

use crate::Activations;
use crate::Add;
use crate::CounterApi;
use crate::Fail;
use crate::Harness;
use crate::Pair;
use crate::RESPONSE_TIMEOUT;
use crate::Role;
use crate::Tuning;
use crate::advertised;
use crate::ask;
use crate::cluster;
use crate::count;
use crate::drain_fully;
use crate::draining_cluster;
use crate::eventually;
use crate::tuned_cluster;

/// A call to a grain hosted only by another silo crosses to it, and the
/// grain keeps a single activation there.
pub async fn calls_reach_grains_on_other_silos<H: Harness>(binding: H::Binding) {
    let (left, right) = cluster::<H>(binding.clone(), Role::Remote, Role::Host, None);
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    advertised(&binding, left).await;
    assert_eq!(ask::<_, CounterApi, _>(left, 7, Add(2)).await, Ok(2));
    assert_eq!(ask::<_, CounterApi, _>(left, 7, Add(3)).await, Ok(5));
    assert_eq!(count(right, 7).await, Ok(5));
    assert_eq!(ask::<_, CounterApi, _>(left, 7, Activations).await, Ok(1));
}

/// A one-way message to a grain on another silo arrives.
pub async fn one_way_messages_reach_other_silos<H: Harness>(binding: H::Binding) {
    let (left, right) = cluster::<H>(binding.clone(), Role::Remote, Role::Host, None);
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    advertised(&binding, left).await;
    let sent = left
        .post_local(&GrainId::<CounterApi>::new(8), Add(3))
        .await;
    assert!(sent.is_ok(), "the message was not delivered");
    assert!(eventually(&binding, || async { count(right, 8).await == Ok(3) }).await);
}

/// A turn that fails on another silo answers its caller with no reply
/// before the response timeout.
pub async fn failed_turns_on_other_silos_answer_no_reply<H: Harness>(binding: H::Binding) {
    let (left, _right) = cluster::<H>(binding.clone(), Role::Remote, Role::Host, None);
    let left = &Client::new(&left);
    advertised(&binding, left).await;
    let asked = binding.now();
    assert_eq!(
        ask::<_, CounterApi, _>(left, 4, Fail).await,
        Err(CallError::NoReply)
    );
    assert!(binding.now().saturating_sub(asked) < RESPONSE_TIMEOUT);
}

/// Silos that draw the same correlation ids, as every silo does, counting
/// up from 0, still answer each other's calls made at once: an id only
/// needs to be unique among the calls its caller awaits.
pub async fn silos_drawing_the_same_call_ids_answer_each_other<H: Harness>(binding: H::Binding) {
    let (left, right) = cluster::<H>(binding.clone(), Role::Host, Role::Host, None);
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    advertised(&binding, left).await;
    assert_eq!(ask::<_, CounterApi, _>(left, 21, Add(1)).await, Ok(1));
    assert_eq!(ask::<_, CounterApi, _>(right, 22, Add(1)).await, Ok(1));
    let crossed = join(
        ask::<_, CounterApi, _>(right, 21, Add(2)),
        ask::<_, CounterApi, _>(left, 22, Add(3)),
    )
    .await;
    assert_eq!(crossed, (Ok(3), Ok(4)));
    assert_eq!(ask::<_, CounterApi, _>(left, 21, Activations).await, Ok(1));
    assert_eq!(ask::<_, CounterApi, _>(right, 22, Activations).await, Ok(1));
}

/// Silos that both may host a grain and both call it at once agree on
/// one activation.
pub async fn grains_have_one_activation_across_silos<H: Harness>(binding: H::Binding) {
    let (left, right) = cluster::<H>(binding, Role::Host, Role::Host, None);
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    let (from_left, from_right) = join(
        ask::<_, CounterApi, _>(left, 5, Add(1)),
        ask::<_, CounterApi, _>(right, 5, Add(1)),
    )
    .await;
    assert!(
        from_left.is_ok() && from_right.is_ok(),
        "{from_left:?} {from_right:?}"
    );
    assert_eq!(count(left, 5).await, Ok(2));
    assert_eq!(count(right, 5).await, Ok(2));
    assert_eq!(ask::<_, CounterApi, _>(right, 5, Activations).await, Ok(1));
}

/// A grain whose activation retired is claimed by the next silo that calls
/// it, which loads what the first one saved.
pub async fn retired_grains_move_to_their_next_caller<H: Harness>(binding: H::Binding) {
    let idle = Duration::from_millis(20);
    let (left, right) = cluster::<H>(binding.clone(), Role::Host, Role::Host, Some(idle));
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    assert_eq!(ask::<_, CounterApi, _>(right, 9, Add(4)).await, Ok(4));
    binding.sleep(idle * 10).await;
    assert_eq!(ask::<_, CounterApi, _>(left, 9, Add(1)).await, Ok(5));
    assert_eq!(ask::<_, CounterApi, _>(left, 9, Activations).await, Ok(2));
    assert_eq!(count(right, 9).await, Ok(5));
}

/// A drained silo releases the grains it held, so the next caller claims
/// them and loads what they saved.
pub async fn drained_silos_hand_their_grains_over<H: Harness>(binding: H::Binding) {
    let (left, right, running) = draining_cluster::<H>(
        binding,
        Role::Host,
        Role::Host,
        None,
        ClusterConfig::default(),
    );
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    assert_eq!(ask::<_, CounterApi, _>(right, 6, Add(4)).await, Ok(4));
    drain_fully(&running).await;
    assert_eq!(ask::<_, CounterApi, _>(left, 6, Add(1)).await, Ok(5));
    assert_eq!(ask::<_, CounterApi, _>(left, 6, Activations).await, Ok(2));
}

/// [`draining_cluster`] of two hosts, each silo keeping the counters' saved
/// state in a store of its own rather than sharing one.
pub(crate) fn per_silo_cluster<H: Harness>(
    binding: H::Binding,
    idle: Option<Duration>,
) -> Pair<H::Binding> {
    let tuning = Tuning {
        per_silo_stores: true,
        ..Tuning::LOOSE
    };
    let roles = (Role::Host, Role::Host);
    tuned_cluster::<H>(
        binding,
        roles,
        idle,
        ClusterConfig::default(),
        tuning,
        None,
        None,
    )
}

/// With a store of each silo's own, a grain whose silo drained is next
/// activated on another silo and starts from `Default` there: the state
/// stays in the store of the silo that drained.
/// [`drained_silos_hand_their_grains_over`] is the case of a shared store.
pub async fn memory_stored_grains_start_fresh_after_their_silo_drained<H: Harness>(
    binding: H::Binding,
) {
    let (left, right, running) = per_silo_cluster::<H>(binding, None);
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    assert_eq!(ask::<_, CounterApi, _>(right, 6, Add(4)).await, Ok(4));
    drain_fully(&running).await;
    assert_eq!(ask::<_, CounterApi, _>(left, 6, Add(1)).await, Ok(1));
    assert_eq!(ask::<_, CounterApi, _>(left, 6, Activations).await, Ok(1));
}

/// With a store of each silo's own, a grain that idled out is next
/// activated on the silo that calls it, which has no state for it: it
/// starts from `Default` there, without any drain. The silo that calls
/// claims the grain itself (`prefer_own_silo`, the default).
/// [`retired_grains_move_to_their_next_caller`] is the case of a shared
/// store.
pub async fn per_silo_stored_grains_may_start_fresh_after_idling_out<H: Harness>(
    binding: H::Binding,
) {
    let idle = Duration::from_millis(20);
    let (left, right, _running) = per_silo_cluster::<H>(binding.clone(), Some(idle));
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    assert_eq!(ask::<_, CounterApi, _>(right, 9, Add(4)).await, Ok(4));
    binding.sleep(idle * 10).await;
    assert_eq!(ask::<_, CounterApi, _>(left, 9, Add(1)).await, Ok(1));
    assert_eq!(ask::<_, CounterApi, _>(left, 9, Activations).await, Ok(1));
}
