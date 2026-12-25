//! Grains that move on as their silo drains.

use core::time::Duration;

use futures_util::future::join;
use teatro::CallError;
use teatro::GrainId;
use teatro_silo::Binding;
use teatro_silo::Channels as _;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;
use teatro_silo::DrainConfig;
use teatro_silo::Drained;

use crate::Activations;
use crate::Add;
use crate::Busy;
use crate::CounterApi;
use crate::EchoApi;
use crate::HELD;
use crate::Harness;
use crate::Kit;
use crate::NEVER_RECEIVED;
use crate::Note;
use crate::Poke;
use crate::QUEUED;
use crate::REFUSED;
use crate::RESPONSE_TIMEOUT;
use crate::Relay;
use crate::Role;
use crate::advertised;
use crate::ask;
use crate::count;
use crate::drain_fully;
use crate::draining_cluster;
use crate::eventually;
use crate::gated_cluster;
use crate::reply;

/// How long the busy turn lasts that keeps a grain of the drain scenarios
/// retiring.
pub(crate) const RETIRING: Duration = Duration::from_millis(100);

/// Whether counter `key`, seen from `client`, comes to count `total`, and
/// still does a while later.
pub(crate) async fn settles_at<B: Binding>(
    binding: &B,
    client: &Client<Kit<B>>,
    key: u32,
    total: u32,
) -> bool {
    let reached = eventually(
        binding,
        || async move { count(client, key).await == Ok(total) },
    )
    .await;
    binding.sleep(RETIRING).await;
    reached && count(client, key).await == Ok(total)
}

/// A call from another silo to a grain whose silo drains reaches the
/// grain's next activation and gets its reply, and one-way messages sent
/// meanwhile each arrive once, without waiting to ask again. The call takes
/// no place, so it may overtake one-way messages sent before it.
pub async fn calls_from_other_silos_during_a_drain_get_their_reply<H: Harness>(
    binding: H::Binding,
) {
    let config = ClusterConfig::default();
    let fenced_retry = config.fenced_retry;
    let (left, right, running) =
        draining_cluster::<H>(binding.clone(), Role::Host, Role::Host, None, config);
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    advertised(&binding, left).await;
    let key = 41;
    assert_eq!(ask::<_, CounterApi, _>(right, key, Add(4)).await, Ok(4));
    assert_eq!(ask::<_, CounterApi, _>(left, key, Add(1)).await, Ok(5));
    let grain = GrainId::<CounterApi>::new(key);
    let busy = right
        .request_local(&grain, Busy { duration: RETIRING })
        .await
        .ok();
    let ((posted, called, took), ()) = join(
        async {
            binding.sleep(RETIRING / 4).await;
            let sent = binding.now();
            let mut posted = 0;
            for _ in 0..QUEUED {
                if left.post_local(&grain, Add(1)).await.is_ok() {
                    posted += 1;
                }
            }
            let called = ask::<_, CounterApi, _>(left, key, Add(1)).await;
            (posted, called, binding.now().saturating_sub(sent))
        },
        async {
            binding.sleep(RETIRING / 8).await;
            drain_fully(&running).await;
        },
    )
    .await;
    assert_eq!(reply(busy).await, Ok(()));
    assert_eq!(posted, QUEUED, "one-way messages were undelivered");
    assert!(
        called.is_ok_and(|count| (6..=5 + QUEUED + 1).contains(&count)),
        "{called:?}"
    );
    assert!(
        took < fenced_retry,
        "the senders waited {took:?} to ask again"
    );
    assert!(settles_at(&binding, left, key, 5 + QUEUED + 1).await);
    assert_eq!(ask::<_, CounterApi, _>(left, key, Activations).await, Ok(2));
    assert_eq!(count(left, NEVER_RECEIVED).await, Ok(0));
    assert_eq!(count(left, REFUSED).await, Ok(0));
}

/// A pinned grain on a draining silo reaches a virtual grain that already
/// moved to another silo, through its new location once learnt, without
/// waiting to ask again.
pub async fn pinned_grains_reach_moved_grains_while_their_silo_drains<H: Harness>(
    binding: H::Binding,
) {
    let config = ClusterConfig::default();
    let fenced_retry = config.fenced_retry;
    let (left, right, running) =
        draining_cluster::<H>(binding.clone(), Role::Host, Role::Host, None, config);
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    advertised(&binding, left).await;
    let (moved, staying) = (42, 43);
    assert_eq!(ask::<_, CounterApi, _>(right, moved, Add(4)).await, Ok(4));
    let busy = right
        .request_local(
            &GrainId::<CounterApi>::new(staying),
            Busy {
                duration: RETIRING * 2,
            },
        )
        .await
        .ok();
    let (relayed, ()) = join(
        async {
            binding.sleep(RETIRING / 2).await;
            let moved_on = ask::<_, CounterApi, _>(left, moved, Add(1)).await;
            let sent = binding.now();
            let first = ask::<_, EchoApi, _>(right, 1, Relay { to: moved, n: 1 }).await;
            let again = ask::<_, EchoApi, _>(right, 1, Relay { to: moved, n: 1 }).await;
            (moved_on, first, again, binding.now().saturating_sub(sent))
        },
        drain_fully(&running),
    )
    .await;
    let (moved_on, first, again, took) = relayed;
    assert_eq!(reply(busy).await, Ok(()));
    assert_eq!(moved_on, Ok(5));
    assert_eq!((first, again), (Ok(true), Ok(true)));
    assert!(took < fenced_retry, "the pinned grain waited {took:?}");
    assert!(settles_at(&binding, left, moved, 7).await);
    assert_eq!(
        ask::<_, CounterApi, _>(left, moved, Activations).await,
        Ok(2)
    );
}

/// The last turns of a grain retiring from a draining silo reach another
/// grain of that silo that already retired, at its next activation on
/// another silo.
pub async fn last_turns_of_a_draining_silo_reach_their_grains_elsewhere<H: Harness>(
    binding: H::Binding,
) {
    let (left, right, running) = draining_cluster::<H>(
        binding.clone(),
        Role::Host,
        Role::Host,
        None,
        ClusterConfig::default(),
    );
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    advertised(&binding, left).await;
    let (last, retired) = (44, 45);
    assert_eq!(ask::<_, CounterApi, _>(right, retired, Add(4)).await, Ok(4));
    let grain = GrainId::<CounterApi>::new(last);
    let busy = right
        .request_local(&grain, Busy { duration: RETIRING })
        .await
        .ok();
    let poke = right
        .request_local(&grain, Poke { other: retired })
        .await
        .ok();
    drain_fully(&running).await;
    assert_eq!(reply(busy).await, Ok(()));
    assert_eq!(
        reply(poke).await,
        Ok(()),
        "the last turn's message was undelivered"
    );
    assert!(settles_at(&binding, left, retired, 5).await);
    assert_eq!(
        ask::<_, CounterApi, _>(left, retired, Activations).await,
        Ok(2)
    );
}

/// Requests reaching a grain while its activation on a draining silo still
/// retires, held by its last save, wait for it to end, and the grain's next
/// activation, on another silo, answers each of them once.
pub async fn requests_to_a_retiring_grain_wait_for_its_next_activation<H: Harness>(
    binding: H::Binding,
) {
    let ((left, silo, running), (mut entering, release)) = gated_cluster::<H>(binding.clone());
    let (left, right) = (&Client::new(&left), &Client::new(&silo));
    advertised(&binding, left).await;
    assert_eq!(
        ask::<_, CounterApi, _>(right, HELD, Note { n: 1 }).await,
        Ok(1)
    );
    let ((), asked) = join(drain_fully(&running), async move {
        assert_eq!(
            <H::Binding as Binding>::Channels::recv(&mut entering).await,
            Some(HELD),
            "the retiring activation never saved"
        );
        let (here, there, ()) = futures_util::future::join3(
            ask::<_, CounterApi, _>(right, HELD, Add(1)),
            ask::<_, CounterApi, _>(left, HELD, Add(1)),
            async move {
                binding.sleep(RESPONSE_TIMEOUT / 10).await;
                drop(release);
            },
        )
        .await;
        (here, there)
    })
    .await;
    assert!(
        matches!(asked, (Ok(2), Ok(3)) | (Ok(3), Ok(2))),
        "the waiting requests were answered {asked:?}"
    );
    assert_eq!(count(left, HELD).await, Ok(3));
    assert_eq!(
        ask::<_, CounterApi, _>(left, HELD, Activations).await,
        Ok(2)
    );
}

/// A one-way message from a draining silo to a grain it retired, which no
/// silo holds yet, reaches the grain on the other silo even while that
/// silo still remembers the grain on the draining one: it is not sent back
/// and lost.
pub async fn one_way_messages_from_a_draining_silo_reach_grains_remembered_on_it<H: Harness>(
    binding: H::Binding,
) {
    let (left, right, running) = draining_cluster::<H>(
        binding.clone(),
        Role::Host,
        Role::Host,
        None,
        ClusterConfig::default(),
    );
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    advertised(&binding, left).await;
    let (remembered, staying) = (47, 48);
    assert_eq!(
        ask::<_, CounterApi, _>(right, remembered, Add(4)).await,
        Ok(4)
    );
    assert_eq!(
        ask::<_, CounterApi, _>(left, remembered, Add(1)).await,
        Ok(5)
    );
    let busy = right
        .request_local(
            &GrainId::<CounterApi>::new(staying),
            Busy {
                duration: RETIRING * 2,
            },
        )
        .await
        .ok();
    let (relayed, ()) = join(
        async {
            binding.sleep(RETIRING / 2).await;
            ask::<_, EchoApi, _>(
                right,
                1,
                Relay {
                    to: remembered,
                    n: 1,
                },
            )
            .await
        },
        drain_fully(&running),
    )
    .await;
    assert_eq!(reply(busy).await, Ok(()));
    assert_eq!(relayed, Ok(true));
    assert!(settles_at(&binding, left, remembered, 6).await);
    assert_eq!(count(left, NEVER_RECEIVED).await, Ok(0));
}

/// When no other silo may host a grain, a sender on its draining silo
/// waits for one until its message's deadline, and fails only then. The
/// drain, which had taken the message in, says that it was cut short.
pub async fn draining_the_last_host_fails_only_at_the_deadline<H: Harness>(binding: H::Binding) {
    let config = ClusterConfig::builder()
        .fenced_retry(Duration::from_millis(20))
        .build();
    let (_left, right, running) =
        draining_cluster::<H>(binding.clone(), Role::Remote, Role::Host, None, config);
    let right = &Client::new(&right);
    let key = 46;
    assert_eq!(ask::<_, CounterApi, _>(right, key, Add(1)).await, Ok(1));
    let busy = right
        .request_local(
            &GrainId::<CounterApi>::new(key),
            Busy { duration: RETIRING },
        )
        .await
        .ok();
    let ((added, waited), drained) = join(
        async {
            binding.sleep(RETIRING / 4).await;
            let sent = binding.now();
            let added = ask::<_, CounterApi, _>(right, key, Add(1)).await;
            (added, binding.now().saturating_sub(sent))
        },
        async {
            binding.sleep(RETIRING / 8).await;
            running.drain(DrainConfig::default()).await
        },
    )
    .await;
    assert_eq!(reply(busy).await, Ok(()));
    assert_eq!(
        drained,
        Drained {
            cut_short: true,
            ..Drained::default()
        }
    );
    assert!(
        matches!(added, Err(CallError::Refused(_) | CallError::NoReply)),
        "{added:?}"
    );
    assert!(
        waited >= RESPONSE_TIMEOUT.saturating_sub(Duration::from_millis(50)),
        "the sender gave up after {waited:?}"
    );
}
