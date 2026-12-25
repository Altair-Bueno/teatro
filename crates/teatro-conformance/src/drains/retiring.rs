//! What reaches a grain retiring from a draining silo.

use core::pin::pin;
use core::task::Poll;
use core::time::Duration;

use futures_util::future::Either;
use futures_util::future::join;
use futures_util::future::select;
use teatro::GrainId;
use teatro::runtime::Fingerprint;
use teatro::system::Fate;
use teatro::system::Kind;
use teatro_silo::Binding;
use teatro_silo::Capacity;
use teatro_silo::Channels as _;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;
use teatro_silo::DrainConfig;
use teatro_silo::Drained;

use crate::Add;
use crate::Busy;
use crate::CONFLICTING;
use crate::CounterApi;
use crate::Cut;
use crate::Harness;
use crate::LEFT;
use crate::LastReport;
use crate::Mishap;
use crate::Note;
use crate::Poke;
use crate::RESPONSE_TIMEOUT;
use crate::RETIRING;
use crate::RIGHT;
use crate::Role;
use crate::Slow;
use crate::Steer;
use crate::Survey;
use crate::Tap;
use crate::Tuning;
use crate::WINDOW;
use crate::add_one;
use crate::advertised;
use crate::alongside;
use crate::ask;
use crate::claim_as;
use crate::count;
use crate::drain_fully;
use crate::drain_within;
use crate::draining_cluster;
use crate::eventually;
use crate::hooked_cluster_steered;
use crate::once;
use crate::reply;
use crate::retired;
use crate::settles_at;
use crate::severable_cluster;
use crate::severable_cluster_with;

/// A drain waits for the requests its silo received but did not look at
/// yet: here a call from another silo, and a message sent again after a
/// fenced silo refused it, are queued for the silo's ingress at the very
/// moment the drain is done with the silo's activations.
pub async fn requests_queued_as_a_drain_ends_are_handed_on_before_it_returns<H: Harness>(
    binding: H::Binding,
) {
    let config = ClusterConfig::builder()
        .fenced_retry(Duration::from_millis(20))
        .build();
    let (hold, mut holding) = <H::Binding as Binding>::Channels::channel(Capacity::ONE);
    let (plan, plans) = <H::Binding as Binding>::Channels::channel(Capacity::ONE);
    let (seen, mut crossed) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let steer = Steer {
        unfollowed: false,
        interface: Fingerprint::interface::<CounterApi>(),
        plans,
        seen,
    };
    let ((left, right, running), sever, deciding) =
        hooked_cluster_steered::<H>(binding.clone(), config, Some(steer), hold);
    let scenario = async {
        let (left, right) = (&Client::new(&left), &Client::new(&right));
        advertised(&binding, left).await;
        let (key, elsewhere) = (95, 47);
        assert_eq!(count(left, key).await, Ok(0));
        claim_as(right, RIGHT, elsewhere).await;
        let _kept = <H::Binding as Binding>::Channels::try_send(&plan, Mishap::Keep);
        let asked = left
            .request_local(&GrainId::<CounterApi>::new(elsewhere), Add(1))
            .await
            .ok();
        let called = <H::Binding as Binding>::Channels::recv(&mut crossed).await;
        let Some(called) = called else {
            unreachable!("the silo outlives the scenario");
        };
        let mut draining = pin!(running.drain(DrainConfig::default()));
        let release = <H::Binding as Binding>::Channels::try_recv(&mut holding);
        assert!(release.is_some(), "the drain began without its hook");
        retired(draining.as_mut(), right, key).await;
        let mut receiving = pin!(right.receive_local(LEFT, add_one(key, called)));
        assert_eq!(once(&mut receiving).await, Poll::Pending);
        let mut again = add_one(key, Kind::Send);
        again.peer = Some(RIGHT);
        let mut settling = pin!(right.settle_local(LEFT, again, Fate::Unreachable, Duration::ZERO));
        let _settled_or_waits = once(&mut settling).await;
        if let Some(release) = release {
            let _drain_gone = <H::Binding as Binding>::Channels::try_send(&release, ());
        }
        let drained = draining.await;
        let _decider_gone = <H::Binding as Binding>::Channels::try_send(&sever, ());
        assert!(drained.is_clean(), "the drain ended {drained:?}");
        let answered = reply(asked).await;
        assert!(
            answered.is_ok(),
            "the drain ended {drained:?}, and the caller got {answered:?}"
        );
        assert!(
            settles_at(&binding, left, key, 2).await,
            "the message sent again was lost"
        );
    };
    alongside(scenario, deciding).await;
}

/// A write from another silo that waited behind the reads of a grain on a
/// draining silo, and that never ran there because the turns the grain
/// deferred could not be saved before it, is handed on before the drain
/// returns: the grain's next activation answers it.
pub async fn writes_behind_a_failed_save_are_answered_before_the_drain_returns<H: Harness>(
    binding: H::Binding,
) {
    let tuning = Tuning {
        defer_for: Some(RETIRING / 4),
        ..Tuning::LOOSE
    };
    let ((left, right, running), sever, deciding) = severable_cluster_with::<H>(
        binding.clone(),
        Cut::Refusing,
        ClusterConfig::default(),
        tuning,
        None,
    );
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    let scenario = async {
        advertised(&binding, left).await;
        assert_eq!(count(right, CONFLICTING).await, Ok(0));
        assert_eq!(count(left, CONFLICTING).await, Ok(0));
        let grain = GrainId::<CounterApi>::new(CONFLICTING);
        let noted = right.request_local(&grain, Note { n: 1 }).await.ok();
        let slow = Slow { duration: RETIRING };
        let read = right.request_local(&grain, slow).await.ok();
        let asked = binding.now();
        let ((added, waited), drained) = join(
            async {
                let added = ask::<_, CounterApi, _>(left, CONFLICTING, Add(1)).await;
                (added, binding.now().saturating_sub(asked))
            },
            async {
                binding.sleep(RETIRING / 2).await;
                let drained = running.drain(DrainConfig::default()).await;
                let _decider_gone = <H::Binding as Binding>::Channels::try_send(&sever, ());
                drained
            },
        )
        .await;
        assert_eq!(reply(noted).await, Ok(1));
        assert!(
            reply(read).await.is_ok(),
            "the read before the write failed"
        );
        assert_eq!(
            drained,
            Drained {
                cut_short: false,
                unsaved: 1,
                unfinished: 0,
                unwoken: 0,
                kept: 0,
            }
        );
        assert_eq!(added, Ok(1));
        assert!(
            waited < RESPONSE_TIMEOUT / 2,
            "the caller was answered after {waited:?}"
        );
    };
    alongside(scenario, deciding).await;
}

/// The replies of the last turns of a grain that outlasted a first drain's
/// window leave before a second drain returns.
pub async fn replies_of_the_last_turns_leave_before_a_second_drain_returns<H: Harness>(
    binding: H::Binding,
) {
    let ((left, right, running), sever, deciding) =
        severable_cluster::<H>(binding.clone(), Cut::Refusing);
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    let scenario = async {
        advertised(&binding, left).await;
        let key = 85;
        assert_eq!(ask::<_, CounterApi, _>(right, key, Add(4)).await, Ok(4));
        assert_eq!(ask::<_, CounterApi, _>(left, key, Add(1)).await, Ok(5));
        let slow = Slow {
            duration: WINDOW * 3,
        };
        let (asked, ()) = join(ask::<_, CounterApi, _>(left, key, slow), async {
            binding.sleep(RETIRING / 8).await;
            let first = drain_within(&running).await;
            assert!(first.cut_short, "the first drain ended {first:?}");
            drain_fully(&running).await;
            let _decider_gone = <H::Binding as Binding>::Channels::try_send(&sever, ());
        })
        .await;
        assert_eq!(
            asked,
            Ok(5),
            "the reply of a last turn had not left when the second drain returned"
        );
    };
    alongside(scenario, deciding).await;
}

/// A drain returns only once every sender waiting on the draining silo for
/// a grain's next location was answered and sent on, so that stopping the
/// executor once it returned loses none of them: here the links of the
/// draining silo refuse every frame from the moment the drain returned.
pub async fn drains_return_once_their_waiting_senders_are_answered<H: Harness>(
    binding: H::Binding,
) {
    let ((left, right, running), sever, deciding) =
        severable_cluster::<H>(binding.clone(), Cut::Refusing);
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    let deciding = pin!(deciding);
    let scenario = pin!(async {
        advertised(&binding, left).await;
        let key = 49;
        assert_eq!(ask::<_, CounterApi, _>(right, key, Add(4)).await, Ok(4));
        assert_eq!(ask::<_, CounterApi, _>(left, key, Add(1)).await, Ok(5));
        let busy = right
            .request_local(
                &GrainId::<CounterApi>::new(key),
                Busy { duration: RETIRING },
            )
            .await
            .ok();
        let (asked, ()) = join(
            async {
                binding.sleep(RETIRING / 4).await;
                ask::<_, CounterApi, _>(left, key, Add(1)).await
            },
            async {
                binding.sleep(RETIRING / 8).await;
                drain_fully(&running).await;
                let _decider_gone = <H::Binding as Binding>::Channels::try_send(&sever, ());
            },
        )
        .await;
        assert_eq!(reply(busy).await, Ok(()));
        assert_eq!(
            asked,
            Ok(6),
            "the drain returned while a sender still waited for the grain's next location"
        );
        assert!(settles_at(&binding, left, key, 6).await);
    });
    let Either::Left(((), _)) = select(scenario, deciding).await else {
        unreachable!("the links of the draining silo outlive the scenario");
    };
}

/// A grain's last turn on a draining silo that sends to the grain itself
/// gets its message to the grain's next activation on another silo, and
/// does not hold the drain until the message's deadline.
pub async fn last_turns_sending_to_their_own_grain_reach_its_next_activation<H: Harness>(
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
    let key = 50;
    assert_eq!(ask::<_, CounterApi, _>(right, key, Add(4)).await, Ok(4));
    let grain = GrainId::<CounterApi>::new(key);
    let busy = right
        .request_local(&grain, Busy { duration: RETIRING })
        .await
        .ok();
    let poke = right.request_local(&grain, Poke { other: key }).await.ok();
    let started = binding.now();
    drain_fully(&running).await;
    let held = binding.now().saturating_sub(started);
    assert_eq!(reply(busy).await, Ok(()));
    assert_eq!(
        reply(poke).await,
        Ok(()),
        "the last turn's message to its own grain was undelivered"
    );
    assert!(
        held < RESPONSE_TIMEOUT,
        "the drain was held {held:?} by a last turn sending to its own grain"
    );
    assert!(settles_at(&binding, left, key, 5).await);
}

/// A request that cannot cross to another silo, sent on a draining silo to
/// a grain whose activation there still retires, is not taken in to be
/// handed on to the grain's next silo, where it could never go: its sender
/// gets it back once the activation ended, as the sender of a request to
/// a grain another silo holds does, and the grain never counts it.
pub async fn silo_only_requests_to_a_grain_retiring_from_a_draining_silo_come_back<H: Harness>(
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
    let key = 54;
    assert_eq!(ask::<_, CounterApi, _>(right, key, Add(4)).await, Ok(4));
    let grain = GrainId::<CounterApi>::new(key);
    let busy = right
        .request_local(&grain, Busy { duration: RETIRING })
        .await
        .ok();
    let (tapped, ()) = join(
        async {
            binding.sleep(RETIRING / 4).await;
            right.deliver_local(&grain, Tap.into()).await
        },
        async {
            binding.sleep(RETIRING / 8).await;
            drain_fully(&running).await;
        },
    )
    .await;
    assert_eq!(reply(busy).await, Ok(()));
    assert!(
        tapped.is_err(),
        "a request that cannot cross was taken in to be handed to another silo"
    );
    assert!(settles_at(&binding, left, key, 4).await);
}

/// The outcome of a call that reaches a grain while its activation still
/// retires from a draining silo reaches the grain's next activation, on
/// another silo.
pub async fn outcomes_for_a_grain_retiring_from_a_draining_silo_reach_its_next_activation<
    H: Harness,
>(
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
    let (key, other) = (55, 56);
    assert_eq!(ask::<_, CounterApi, _>(right, key, Add(4)).await, Ok(4));
    assert_eq!(ask::<_, CounterApi, _>(left, other, Add(3)).await, Ok(3));
    let grain = GrainId::<CounterApi>::new(key);
    let first = right
        .request_local(&grain, Busy { duration: RETIRING })
        .await
        .ok();
    let survey = right.request_local(&grain, Survey { other }).await.ok();
    let last = right
        .request_local(&grain, Busy { duration: RETIRING })
        .await
        .ok();
    binding.sleep(RETIRING / 8).await;
    drain_fully(&running).await;
    assert_eq!(reply(first).await, Ok(()));
    assert_eq!(reply(survey).await, Ok(()));
    assert_eq!(reply(last).await, Ok(()));
    let reported = eventually(&binding, || async {
        ask::<_, CounterApi, _>(left, key, LastReport).await == Ok(Some(Ok(3)))
    })
    .await;
    assert!(
        reported,
        "the outcome never reached the grain: {:?}",
        ask::<_, CounterApi, _>(left, key, LastReport).await
    );
}

/// The outcome of a call that reaches a grain while its activation still
/// retires from a draining silo leaves that silo before the drain returns,
/// so that stopping the executor once it returned does not lose it: here
/// the links of the draining silo refuse every frame from the moment the
/// drain returned.
pub async fn outcomes_for_a_retiring_grain_leave_before_the_drain_returns<H: Harness>(
    binding: H::Binding,
) {
    let ((left, right, running), sever, deciding) =
        severable_cluster::<H>(binding.clone(), Cut::Refusing);
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    let scenario = pin!(async {
        advertised(&binding, left).await;
        let (key, other) = (57, 58);
        assert_eq!(ask::<_, CounterApi, _>(right, key, Add(4)).await, Ok(4));
        assert_eq!(ask::<_, CounterApi, _>(left, other, Add(3)).await, Ok(3));
        let grain = GrainId::<CounterApi>::new(key);
        let first = right
            .request_local(&grain, Busy { duration: RETIRING })
            .await
            .ok();
        let survey = right.request_local(&grain, Survey { other }).await.ok();
        let last = right
            .request_local(&grain, Busy { duration: RETIRING })
            .await
            .ok();
        binding.sleep(RETIRING / 8).await;
        drain_fully(&running).await;
        let _decider_gone = <H::Binding as Binding>::Channels::try_send(&sever, ());
        assert_eq!(reply(first).await, Ok(()));
        assert_eq!(reply(survey).await, Ok(()));
        assert_eq!(reply(last).await, Ok(()));
        let _sent_to_the_silo_cut_off = ask::<_, CounterApi, _>(left, key, LastReport).await;
        let reported = eventually(&binding, || async {
            ask::<_, CounterApi, _>(left, key, LastReport).await == Ok(Some(Ok(3)))
        })
        .await;
        assert!(
            reported,
            "the outcome had not left when the drain returned: {:?}",
            ask::<_, CounterApi, _>(left, key, LastReport).await
        );
    });
    let Either::Left(((), _)) = select(scenario, pin!(deciding)).await else {
        unreachable!("the links of the draining silo outlive the scenario");
    };
}

/// A drain waits for the link to take an outcome sent on for a grain that
/// retired from the draining silo: here the link never answers for it, so
/// the drain gives it up only after a response timeout.
pub async fn drains_wait_for_outcomes_sent_on_for_a_retiring_grain<H: Harness>(
    binding: H::Binding,
) {
    let ((left, right, running), sever, deciding) =
        severable_cluster::<H>(binding.clone(), Cut::Silent);
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    let scenario = async {
        advertised(&binding, left).await;
        let (key, other) = (93, 94);
        assert_eq!(ask::<_, CounterApi, _>(right, key, Add(4)).await, Ok(4));
        assert_eq!(ask::<_, CounterApi, _>(left, other, Add(3)).await, Ok(3));
        let grain = GrainId::<CounterApi>::new(key);
        let survey = right.request_local(&grain, Survey { other }).await.ok();
        let last = right
            .request_local(&grain, Busy { duration: RETIRING })
            .await
            .ok();
        let (retired, drained) = join(
            async {
                assert_eq!(reply(survey).await, Ok(()));
                let _decider_gone = <H::Binding as Binding>::Channels::try_send(&sever, ());
                assert_eq!(reply(last).await, Ok(()));
                binding.now()
            },
            async {
                let _given_up = running.drain(DrainConfig::default()).await;
                binding.now()
            },
        )
        .await;
        let waited = drained.saturating_sub(retired);
        assert!(
            waited > RESPONSE_TIMEOUT / 2,
            "the drain waited only {waited:?} for the outcome to leave"
        );
    };
    alongside(scenario, deciding).await;
}
