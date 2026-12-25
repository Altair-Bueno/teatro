//! Full spawners and links between silos.

use alloc::vec::Vec;
use core::pin::pin;
use core::time::Duration;

use futures_util::future::Either;
use futures_util::future::join;
use futures_util::future::select;
use teatro::GrainId;
use teatro::runtime::Fingerprint;
use teatro::system::Kind;
use teatro::system::Receive;
use teatro_silo::Binding;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;
use teatro_silo::Declined;

use crate::Add;
use crate::Busy;
use crate::CounterApi;
use crate::Get;
use crate::Harness;
use crate::Holding;
use crate::LastReport;
use crate::NobodyApi;
use crate::RESPONSE_TIMEOUT;
use crate::RIGHT;
use crate::Role;
use crate::SpawnGate;
use crate::Survey;
use crate::Tight;
use crate::Tuning;
use crate::UNCLAIMED;
use crate::UNSERVED;
use crate::add_one;
use crate::ask;
use crate::count;
use crate::eventually;
use crate::from_right;
use crate::hold_the_spawner;
use crate::raw;
use crate::reply;
use crate::steered_cluster;
use crate::succession;
use crate::watched_holding;
use crate::watched_with;

/// A request to a grain no silo holds yet is served while the silo's
/// spawner has no room: the directory's answer to the grain's claim still
/// reaches the activator.
pub async fn claims_answered_while_the_spawner_is_full_are_not_lost<H: Harness>(
    binding: H::Binding,
) {
    let capacities = (Capacity::ONE, Capacity::Unbounded);
    let mut succession = succession::<H>(binding.clone(), capacities).await;
    let right = &Client::new(&succession.right);
    succession.hold_the_spawner().await;
    let (added, _running) = join(ask::<_, CounterApi, _>(right, UNCLAIMED, Add(1)), async {
        binding.sleep(RESPONSE_TIMEOUT / 10).await;
        succession.release()
    })
    .await;
    assert_eq!(added, Ok(1), "the request was not served");
}

/// How long the counters of the spawner scenarios stay busy, so that they
/// do not idle out while the spawner of [`RIGHT`] is held.
pub(crate) const HOLDING: Duration = Duration::from_millis(50);

/// The outcome of a call reaches the grain that made it while the silo's
/// spawner has no room.
pub async fn outcomes_answered_while_the_spawner_is_full_are_not_lost<H: Harness>(
    binding: H::Binding,
) {
    let capacities = (Capacity::ONE, Capacity::Unbounded);
    let mut succession = succession::<H>(binding.clone(), capacities).await;
    let right = &Client::new(&succession.right);
    let (key, other) = (72, 73);
    assert_eq!(ask::<_, CounterApi, _>(right, key, Add(1)).await, Ok(1));
    assert_eq!(ask::<_, CounterApi, _>(right, other, Add(3)).await, Ok(3));
    for counter in [key, other] {
        let busy = Busy { duration: HOLDING };
        let posted = right
            .post_local(&GrainId::<CounterApi>::new(counter), busy)
            .await;
        assert!(posted.is_ok(), "counter {counter} took no busy turn");
    }
    succession.hold_the_spawner().await;
    let surveyed = right
        .request_local(&GrainId::<CounterApi>::new(key), Survey { other })
        .await
        .ok();
    binding.sleep(HOLDING * 2).await;
    let _running = succession.release();
    assert_eq!(reply(surveyed).await, Ok(()));
    let reported = eventually(&binding, || async {
        ask::<_, CounterApi, _>(right, key, LastReport).await == Ok(Some(Ok(3)))
    })
    .await;
    assert!(
        reported,
        "the outcome never reached the grain: {:?}",
        ask::<_, CounterApi, _>(right, key, LastReport).await
    );
}

/// A gate for the spawner of a silo, and the test's ends of it: where it asks
/// the spawner to hold its next task, learns that it holds one, and lets it go.
pub(crate) fn spawn_gate<B: Binding>() -> (SpawnGate<B>, SpawnHold<B>) {
    let (holds, held_next) = B::Channels::channel(Capacity::Unbounded);
    let (entered, held) = B::Channels::channel(Capacity::Unbounded);
    let (unhold, release) = B::Channels::channel(Capacity::Unbounded);
    let gate = SpawnGate {
        holds: held_next,
        entered,
        release,
    };
    (gate, (holds, held, unhold))
}

/// The test's ends of a [`spawn_gate`].
pub(crate) type SpawnHold<B> = (
    <<B as Binding>::Channels as Channels>::Sender<()>,
    <<B as Binding>::Channels as Channels>::Receiver<()>,
    <<B as Binding>::Channels as Channels>::Sender<()>,
);

/// Silos whose spawner's mailbox holds one task.
pub(crate) const TIGHT_SPAWNER: Tuning = Tuning {
    tight: Tight {
        spawner: Capacity::ONE,
        ..Tight::LOOSE
    },
    ..Tuning::LOOSE
};

/// A call from another silo is answered while the spawner of the silo
/// holding its grain has no room.
pub async fn replies_to_other_silos_while_the_spawner_is_full_are_answered<H: Harness>(
    binding: H::Binding,
) {
    let (spawns, (holds, mut held, unhold)) = spawn_gate::<H::Binding>();
    let (left, right, _running) = steered_cluster::<H>(
        binding,
        (Role::Host, Role::Host),
        None,
        ClusterConfig::default(),
        TIGHT_SPAWNER,
        (None, (None, None), None, None, Some(spawns)),
    );
    let key = 74;
    let added = ask::<_, CounterApi, _>(&Client::new(&right), key, Add(1)).await;
    assert_eq!(added, Ok(1));
    hold_the_spawner(&right, &holds, &mut held).await;
    let added = ask::<_, CounterApi, _>(&Client::new(&left), key, Add(1)).await;
    drop(unhold);
    assert_eq!(added, Ok(2), "the call from another silo was not answered");
}

/// A reply that found its silo's spawner full, and waits for room at a full
/// link, holds up none of the frames its silo takes in: a call it cannot take
/// is declined meanwhile, and the reply leaves as soon as the link has room.
pub async fn replies_waiting_at_a_full_link_hold_up_no_refusal<H: Harness>(binding: H::Binding) {
    let (spawns, (holds, mut held, unhold)) = spawn_gate::<H::Binding>();
    let (offer, mut handed) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let tuning = Tuning {
        links: Capacity::ONE,
        ..TIGHT_SPAWNER
    };
    let ((left, mut to_right, _third), _running) = watched_holding::<H>(
        binding.clone(),
        Role::Host,
        ClusterConfig::default(),
        tuning,
        (None, None, Some(spawns), None, None),
        Some(Holding::InTurn(offer, true)),
    );
    let client = &Client::new(&left);
    let key = 75;
    // No grain needs the spawner once it is held, not even the counter that
    // hears of the refused calls.
    for counter in [key, UNSERVED] {
        assert_eq!(count(client, counter).await, Ok(0));
    }
    hold_the_spawner(&left, &holds, &mut held).await;
    // The ingress reads the queue of its peers and the silo's own in turn, so
    // the second frame it takes in finds everything queued before both done.
    let settled = || async {
        for _ in 0..2 {
            from_right(&left, add_one(key, Kind::Reply(u64::MAX))).await;
        }
    };
    // The link holds the first reply, the second fills its mailbox, and the
    // third waits for room there.
    from_right(&left, add_one(key, Kind::Call(1))).await;
    let first = <H::Binding as Binding>::Channels::recv(&mut handed).await;
    assert!(first.is_some(), "the link was handed no frame");
    for id in [2, 3] {
        from_right(&left, add_one(key, Kind::Call(id))).await;
        assert_eq!(count(client, key).await, Ok(u32::try_from(id).unwrap_or(0)));
        settled().await;
    }
    let get = Fingerprint::message::<Get>();
    let unserved = raw::<NobodyApi>(1, get, Kind::Call(4), Vec::new());
    let declined = pin!(client.receive_local(RIGHT, unserved));
    let too_long = pin!(binding.sleep(RESPONSE_TIMEOUT / 2));
    let declined = select(declined, too_long).await;
    assert!(
        matches!(declined, Either::Left((Err(Declined::Busy), _))),
        "a waiting reply held up the call behind it"
    );
    let mut answers = Vec::new();
    let answered = async {
        let mut next = first;
        while let Some(decide) = next {
            let _link_gone = <H::Binding as Binding>::Channels::try_send(&decide, true);
            let sent = <H::Binding as Binding>::Channels::recv(&mut to_right).await;
            let Some((Receive { frame, .. }, receipt)) = sent else {
                return;
            };
            let _link_gone = <H::Binding as Binding>::Channels::try_send(&receipt, Ok(None));
            answers.push(frame.header.kind);
            if answers.len() == 3 {
                return;
            }
            next = <H::Binding as Binding>::Channels::recv(&mut handed).await;
        }
    };
    let _gave_up = select(pin!(answered), pin!(binding.sleep(RESPONSE_TIMEOUT * 4))).await;
    drop(unhold);
    assert_eq!(answers, [1, 2, 3].map(Kind::Reply));
}

/// A call from another silo to an interface this silo does not serve is
/// declined at once, even while the silo's spawner has no
/// room.
pub async fn calls_nobody_here_serves_are_declined_while_the_spawner_is_full<H: Harness>(
    binding: H::Binding,
) {
    let tuning = Tuning {
        tight: Tight {
            spawner: Capacity::ONE,
            ..Tight::LOOSE
        },
        ..Tuning::LOOSE
    };
    let (holds, held_next) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (spawn_entered, mut held) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (unhold, spawn_released) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let spawns = SpawnGate {
        holds: held_next,
        entered: spawn_entered,
        release: spawn_released,
    };
    let (left, _right, _third) = watched_with::<H>(
        binding.clone(),
        tuning,
        (None, None, Some(spawns), None, None),
    );
    hold_the_spawner(&left, &holds, &mut held).await;
    let get = Fingerprint::message::<Get>();
    let call = raw::<NobodyApi>(1, get, Kind::Call(9), Vec::new());
    let declined = Client::new(&left).receive_local(RIGHT, call).await;
    assert_eq!(declined, Err(Declined::Busy));
    drop(unhold);
}
