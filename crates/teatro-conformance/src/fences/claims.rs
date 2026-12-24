//! Claims made or answered around a fence.

use core::future::ready;
use core::pin::pin;
use core::time::Duration;

use futures_util::future::Either;
use futures_util::future::join;
use futures_util::future::select;
use teatro::CallError;
use teatro::GrainId;
use teatro::system::Claimed;
use teatro_silo::Binding;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;
use teatro_silo::DrainConfig;

use crate::Activations;
use crate::Add;
use crate::Busy;
use crate::CLAIMED;
use crate::CounterApi;
use crate::FENCE_MARGIN;
use crate::Gated;
use crate::HELD;
use crate::Harness;
#[cfg(doc)]
use crate::HeldDirectory;
use crate::IDLE;
use crate::Kit;
use crate::LEFT;
use crate::OVERTAKEN;
use crate::Pair;
use crate::Plod;
use crate::QUEUEING;
use crate::REFUSED;
use crate::REGAINED;
use crate::RESPONSE_TIMEOUT;
use crate::RETIRING;
use crate::RIGHT;
use crate::Role;
use crate::STALLED;
use crate::SaveGate;
use crate::Tuning;
use crate::UNANSWERED;
use crate::advertised;
use crate::ask;
use crate::claims_as;
use crate::count;
use crate::drain_fully;
use crate::eventually;
use crate::fenced_config;
use crate::reply;
use crate::settles_at;
use crate::steered_cluster;

/// The suite's two hosts, with a lease that outlasts the scenario, renewed
/// every `renew_every`, and counters retiring after `idle`; [`RIGHT`] with a
/// [`HeldDirectory`] that holds claims at the gate returned.
pub(crate) fn claiming_cluster<H: Harness>(
    binding: H::Binding,
    renew_every: Duration,
    idle: Option<Duration>,
) -> (Pair<H::Binding>, Gated<H::Binding>) {
    let config = ClusterConfig::builder()
        .lease(Duration::from_secs(60))
        .renew_every(renew_every)
        .fence_margin(FENCE_MARGIN)
        .fenced_retry(FENCE_MARGIN)
        .build();
    let (entered, entering) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (release, released) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let claims = SaveGate {
        entered,
        release: released,
    };
    let gates = (None, (None, None), None, Some(claims), None);
    let roles = (Role::Host, Role::Host);
    let pair = steered_cluster::<H>(binding, roles, idle, config, Tuning::LOOSE, gates);
    (pair, (entering, release))
}

/// A silo that retires a grain and is asked for it again at once claims it
/// anew, and holds it even when the directory serves the release of its
/// former claim after the new one.
pub async fn grains_claimed_again_outlive_a_late_release<H: Harness>(binding: H::Binding) {
    let renew_every = Duration::from_millis(10);
    let ((left, silo, _running), (mut entering, _release)) =
        claiming_cluster::<H>(binding.clone(), renew_every, Some(IDLE));
    let (left, right) = (Client::new(left), Client::new(silo));
    advertised(&binding, left).await;
    assert_eq!(
        ask::<_, CounterApi, _>(right, OVERTAKEN, Add(1)).await,
        Ok(1)
    );
    assert_eq!(
        <H::Binding as Binding>::Channels::recv(&mut entering).await,
        Some(OVERTAKEN),
        "the idle grain was never released"
    );
    assert_eq!(
        ask::<_, CounterApi, _>(right, OVERTAKEN, Add(1)).await,
        Ok(2)
    );
    assert_eq!(
        claims_as(left, LEFT, OVERTAKEN).await,
        Ok(Err(Claimed(RIGHT))),
        "the late release freed a grain its silo had claimed again"
    );
}

/// A silo that claims a grain once more, as the directory left the first
/// claim unanswered for long, gives back the later claim once the grain
/// retired, though its activation started under the earlier one.
pub async fn grains_claimed_twice_are_given_back<H: Harness>(binding: H::Binding) {
    let renew_every = Duration::from_millis(10);
    let ((left, silo, _running), (_entering, release)) =
        claiming_cluster::<H>(binding.clone(), renew_every, Some(IDLE));
    let (left, right) = (Client::new(left), Client::new(silo));
    advertised(&binding, left).await;
    let unanswered = ask::<_, CounterApi, _>(right, CLAIMED, Add(1)).await;
    assert!(unanswered.is_err(), "{unanswered:?} without a claim");
    binding.sleep(RESPONSE_TIMEOUT / 10).await;
    let (added, ()) = join(ask::<_, CounterApi, _>(right, CLAIMED, Add(1)), async {
        binding.sleep(RESPONSE_TIMEOUT / 10).await;
        drop(release);
    })
    .await;
    assert!(added.is_ok(), "{added:?}");
    let freed = eventually(&binding, || async move {
        matches!(claims_as(left, LEFT, CLAIMED).await, Ok(Ok(())))
    });
    assert!(freed.await, "a claim of the retired grain still stands");
}

/// The answer to a claim that a silo asked before its last one settles
/// nothing: told late that its first claim failed, the silo still waits for
/// the second, and holds the grain under that one.
pub async fn answers_to_an_earlier_claim_settle_nothing<H: Harness>(binding: H::Binding) {
    let renew_every = Duration::from_millis(10);
    let ((left, silo, _running), (mut entering, release)) =
        claiming_cluster::<H>(binding.clone(), renew_every, None);
    let (left, right) = (Client::new(left), Client::new(silo));
    advertised(&binding, left).await;
    let pause = RESPONSE_TIMEOUT / 10;
    let first = ask::<_, CounterApi, _>(right, STALLED, Add(1)).await;
    assert!(first.is_err(), "{first:?} without a claim");
    let first_claim = <H::Binding as Binding>::Channels::recv(&mut entering).await;
    assert_eq!(first_claim, Some(STALLED));
    binding.sleep(pause).await;
    let later = async {
        binding.sleep(pause).await;
        let _first_claim_refused = <H::Binding as Binding>::Channels::try_send(&release, ());
        let second_claim = <H::Binding as Binding>::Channels::recv(&mut entering).await;
        assert_eq!(second_claim, Some(STALLED));
        binding.sleep(pause).await;
        let granting = async {
            binding.sleep(pause).await;
            let _second_claim_granted = <H::Binding as Binding>::Channels::try_send(&release, ());
        };
        join(ask::<_, CounterApi, _>(right, STALLED, Add(1)), granting)
            .await
            .0
    };
    let (_second, third) = join(ask::<_, CounterApi, _>(right, STALLED, Add(1)), later).await;
    assert!(third.is_ok(), "{third:?}");
    for _ in 0..10 {
        assert_eq!(
            claims_as(left, LEFT, STALLED).await,
            Ok(Err(Claimed(RIGHT))),
            "another silo may claim a grain that runs"
        );
        binding.sleep(Duration::from_millis(5)).await;
    }
}

/// Have `right` claim `counter` once more while its fenced activation still
/// runs a turn of `duration`, and hold that claim at the gate: nobody waits
/// for the grain any more. Hands back the reply to that turn, which gets
/// none if it ends after the claims lapsed.
pub(crate) async fn claim_beside_a_fenced_turn<H: Harness>(
    binding: &H::Binding,
    right: Client<Kit<H::Binding>>,
    fencer: &teatro_silo::Fencer<Kit<H::Binding>>,
    entering: &mut <<H::Binding as Binding>::Channels as Channels>::Receiver<u32>,
    (counter, duration): (u32, Duration),
) -> Option<teatro_silo::Awaiting<Kit<H::Binding>, ()>> {
    let busy = Busy { duration };
    let grain = GrainId::<CounterApi>::new(counter);
    let ending = right.request_local(&grain, busy).await.ok();
    // One fenced before its turn began would hand it to the next activation.
    binding.sleep(duration / 4).await;
    fencer.fence();
    let claimed_again = matches!(
        select(
            pin!(ask::<_, CounterApi, _>(right, counter, Add(1))),
            pin!(<H::Binding as Binding>::Channels::recv(entering)),
        )
        .await,
        Either::Right((Some(held), _)) if held == counter
    );
    assert!(claimed_again, "the grain was never claimed again");
    ending
}

/// A claim granted once the silo was fenced is given back itself, not only
/// the former claim of the activation that is still ending: another silo may
/// claim the grain once that one ended, rather than once the lease ran out.
pub async fn claims_granted_while_fenced_are_given_back<H: Harness>(binding: H::Binding) {
    let renew_every = Duration::from_millis(10);
    let ((left, silo, running), (mut entering, release)) =
        claiming_cluster::<H>(binding.clone(), renew_every, None);
    let (left, right) = (Client::new(left), Client::new(silo));
    advertised(&binding, left).await;
    let fencer = running.fencer();
    let turn = (REGAINED, RETIRING);
    let _ending =
        claim_beside_a_fenced_turn::<H>(&binding, right, &fencer, &mut entering, turn).await;
    fencer.fence();
    drop(release);
    let freed = eventually(&binding, || async move {
        matches!(claims_as(left, LEFT, REGAINED).await, Ok(Ok(())))
    });
    assert!(freed.await, "the claim granted while fenced still stands");
}

/// A message taken in for a grain retiring from a draining silo reaches the
/// grain on another silo, although the silo's last claim of it got no answer
/// and stood all the same.
pub async fn unanswered_claims_do_not_keep_a_grain_on_a_draining_silo<H: Harness>(
    binding: H::Binding,
) {
    let renew_every = Duration::from_millis(10);
    let ((left, silo, running), (mut entering, release)) =
        claiming_cluster::<H>(binding.clone(), renew_every, None);
    let (left, right) = (Client::new(left), Client::new(silo));
    advertised(&binding, left).await;
    let grain = GrainId::<CounterApi>::new(UNANSWERED);
    let busy = Busy {
        duration: RESPONSE_TIMEOUT,
    };
    let ending = right.request_local(&grain, busy).await.ok();
    running.fencer().fence();
    let (added, ()) = join(ask::<_, CounterApi, _>(right, UNANSWERED, Add(1)), async {
        assert_eq!(
            <H::Binding as Binding>::Channels::recv(&mut entering).await,
            Some(UNANSWERED),
            "the grain was never claimed again"
        );
        drop(release);
    })
    .await;
    assert!(added.is_err(), "{added:?} without an answer to the claim");
    let (posted, ()) = join(
        async {
            binding.sleep(RESPONSE_TIMEOUT / 10).await;
            right.post_local(&grain, Add(1)).await.is_ok()
        },
        drain_fully(&running),
    )
    .await;
    assert_eq!(reply(ending).await, Err(CallError::NoReply));
    assert!(posted, "the one-way message was refused at once");
    assert!(settles_at(&binding, left, UNANSWERED, 1).await);
    assert_eq!(count(left, REFUSED).await, Ok(0));
}

/// The claim of an activation that ends while the directory is asked about
/// its grain again is given back, although that claim got no answer: while
/// the silo drains, another one may claim the grain.
pub async fn activations_ending_while_the_directory_is_asked_leave_no_claim<H: Harness>(
    binding: H::Binding,
) {
    let renew_every = Duration::from_millis(10);
    let ((left, silo, running), (mut entering, release)) =
        claiming_cluster::<H>(binding.clone(), renew_every, None);
    let (left, right) = (Client::new(left), Client::new(silo));
    advertised(&binding, left).await;
    let lasting = Busy {
        duration: RESPONSE_TIMEOUT * 4,
    };
    let other = GrainId::<CounterApi>::new(QUEUEING);
    let lasting = right.request_local(&other, lasting).await.ok();
    assert!(lasting.is_some(), "the drain has no turn to wait for");
    let turn = (UNANSWERED, RETIRING);
    let fencer = running.fencer();
    let ending =
        claim_beside_a_fenced_turn::<H>(&binding, right, &fencer, &mut entering, turn).await;
    assert_eq!(reply(ending).await, Err(CallError::NoReply));
    binding.sleep(RETIRING / 4).await;
    let mut draining = pin!(running.drain(DrainConfig::default()));
    let freed = async {
        binding.sleep(RETIRING / 4).await;
        drop(release);
        eventually(&binding, || async move {
            matches!(claims_as(left, LEFT, UNANSWERED).await, Ok(Ok(())))
        })
        .await
    };
    let freed = matches!(
        select(&mut draining, pin!(freed)).await,
        Either::Right((true, _))
    );
    assert!(freed, "the draining silo kept its claim");
    let _drained = draining.await;
}

/// A silo keeps the claim of a grain while a fenced activation of it still
/// runs a turn, although a drain started before the directory granted that
/// claim: no other silo runs the grain beside that turn, and the message that
/// caused the claim is served by the grain's next activation.
pub async fn draining_silos_keep_the_claims_of_fenced_turns<H: Harness>(binding: H::Binding) {
    let (saving, mut saves) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (let_save, held_save) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (claiming, mut claims) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (grant, granted) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let saving = SaveGate {
        entered: saving,
        release: held_save,
    };
    let claiming = SaveGate {
        entered: claiming,
        release: granted,
    };
    let gates = (Some(saving), (None, None), None, Some(claiming), None);
    let roles = (Role::Host, Role::Host);
    let config = fenced_config(FENCE_MARGIN);
    let (left, silo, running) =
        steered_cluster::<H>(binding.clone(), roles, None, config, Tuning::LOOSE, gates);
    let (left, right) = (Client::new(left), Client::new(silo));
    advertised(&binding, left).await;
    let grain = GrainId::<CounterApi>::new(HELD);
    let plod = Plod {
        duration: Duration::ZERO,
    };
    let turn = right.request_local(&grain, plod).await.ok();
    assert_eq!(
        <H::Binding as Binding>::Channels::recv(&mut saves).await,
        Some(HELD),
        "the turn never saved"
    );
    running.fencer().fence();
    let mut posting = pin!(right.post_local(&grain, Add(1)));
    let claimed_again = matches!(
        select(
            &mut posting,
            pin!(<H::Binding as Binding>::Channels::recv(&mut claims)),
        )
        .await,
        Either::Right((Some(HELD), _))
    );
    assert!(claimed_again, "the grain was never claimed again");
    let mut draining = pin!(running.drain(DrainConfig::default()));
    let started = select(&mut draining, ready(())).await;
    assert!(
        matches!(started, Either::Right(_)),
        "the drain did not wait for the turn"
    );
    drop(grant);
    assert!(posting.await.is_ok(), "the message was refused");
    assert_eq!(
        claims_as(left, LEFT, HELD).await,
        Ok(Err(Claimed(RIGHT))),
        "another silo may claim a grain whose turn still runs"
    );
    drop(let_save);
    assert_eq!(reply(turn).await, Err(CallError::NoReply));
    let drained = draining.await;
    assert!(drained.is_clean(), "the drain ended {drained:?}");
    assert!(settles_at(&binding, left, HELD, 2).await);
    assert_eq!(
        ask::<_, CounterApi, _>(left, HELD, Activations).await,
        Ok(2)
    );
}
