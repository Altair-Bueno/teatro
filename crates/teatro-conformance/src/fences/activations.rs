//! What the activations of a fenced silo still do.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::future::Future as _;
use core::pin::pin;
use core::task::Context;
use core::task::Waker;
use core::time::Duration;

use futures_util::future::join;
use teatro::CallError;
use teatro::GrainId;
use teatro::Refusal;
use teatro_silo::Binding;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;

use crate::Activations;
use crate::Add;
use crate::CLAIMED;
use crate::CounterApi;
use crate::Get;
use crate::HELD;
use crate::Hang;
use crate::Harness;
use crate::Kit;
use crate::NEAR;
use crate::Note;
use crate::Pair;
use crate::Plod;
use crate::RESPONSE_TIMEOUT;
use crate::RIGHT;
use crate::Role;
use crate::STALLED;
use crate::STARTING;
use crate::SaveGate;
use crate::Slow;
use crate::SpawnGate;
use crate::Tight;
use crate::Tuning;
use crate::advertised;
use crate::ask;
use crate::count;
use crate::directory;
use crate::draining_cluster;
use crate::eventually;
use crate::let_go;
use crate::spawned_at_once;
use crate::steered_cluster;
use crate::tuned_cluster;

/// Where a scenario learns which key reached the counters' [`SaveGate`],
/// and the sender that lets each through, or all once dropped.
pub(crate) type Gated<B> = (
    <<B as Binding>::Channels as Channels>::Receiver<u32>,
    <<B as Binding>::Channels as Channels>::Sender<()>,
);

/// The suite's two hosts, with a lease that outlasts the scenario, fences
/// that stop serving and senders that ask again within a few
/// milliseconds, counters deferring up to a hundred turns, and their store
/// holding at a [`SaveGate`].
pub(crate) fn gated_cluster<H: Harness>(
    binding: H::Binding,
) -> (Pair<H::Binding>, Gated<H::Binding>) {
    gated_cluster_with::<H>(binding, fenced_config(FENCE_MARGIN))
}

/// How the silos of the fence scenarios join their cluster: their leases
/// outlast the scenario, a fenced silo stops serving `margin` before its
/// claims lapse, and senders ask again within a few milliseconds.
pub(crate) fn fenced_config(margin: Duration) -> ClusterConfig {
    ClusterConfig::builder()
        .lease(Duration::from_secs(60))
        .renew_every(Duration::from_millis(10))
        .fence_margin(margin)
        .fenced_retry(FENCE_MARGIN)
        .build()
}

/// [`gated_cluster`], joined as `config` says.
pub(crate) fn gated_cluster_with<H: Harness>(
    binding: H::Binding,
    config: ClusterConfig,
) -> (Pair<H::Binding>, Gated<H::Binding>) {
    let tuning = Tuning {
        defer_turns: Capacity::from_const(100),
        ..Tuning::LOOSE
    };
    let (entered, entering) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (release, released) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let gate = SaveGate {
        entered,
        release: released,
    };
    let roles = (Role::Host, Role::Host);
    let pair = tuned_cluster::<H>(binding, roles, None, config, tuning, Some(gate), None);
    (pair, (entering, release))
}

/// How many requests a scenario queues behind a turn still running.
pub(crate) const QUEUED: u32 = 4;

/// How long before its claims lapse a fenced silo of the fence scenarios
/// stops serving, and how long their senders wait at least before asking
/// again where a grain lives.
pub(crate) const FENCE_MARGIN: Duration = Duration::from_millis(5);

/// The reply `asked` awaits, if it was sent: refused otherwise.
pub(crate) async fn reply<B: Binding, T: 'static>(
    asked: Option<teatro_silo::Awaiting<Kit<B>, T>>,
) -> Result<T, CallError> {
    match asked {
        Some(awaiting) => awaiting.reply().await,
        None => Err(CallError::Refused(Refusal::Other)),
    }
}

/// A fenced activation finishes the turn it is running, even past the
/// fence's deadline, and hands every request queued behind it to the
/// grain's next activation, which serves each once. The turn is saved, but
/// as that ended after the silo's claims lapsed, its caller gets no reply.
pub async fn fenced_activations_hand_their_queued_requests_on<H: Harness>(binding: H::Binding) {
    let ((left, silo, running), (mut entering, release)) = gated_cluster::<H>(binding.clone());
    let right = Client::new(silo);
    advertised(&binding, Client::new(left)).await;
    assert_eq!(count(right, NEAR).await, Ok(0));
    let held = GrainId::<CounterApi>::new(HELD);
    let plod = Plod {
        duration: Duration::ZERO,
    };
    let plodding = right.request_local(&held, plod).await.ok();
    assert_eq!(
        <H::Binding as Binding>::Channels::recv(&mut entering).await,
        Some(HELD),
        "the plodding turn never saved"
    );
    let mut queued = Vec::new();
    for _ in 0..QUEUED {
        queued.push(right.request_local(&held, Add(1)).await.ok());
    }
    running.fencer().fence();
    let_go(&binding, Client::new(left), NEAR).await;
    drop(release);
    assert_eq!(reply(plodding).await, Err(CallError::NoReply));
    for asked in queued {
        assert!(reply(asked).await.is_ok(), "a queued request had no reply");
    }
    let total = 1 + QUEUED;
    assert!(
        eventually(
            &binding,
            || async move { count(right, HELD).await == Ok(total) }
        )
        .await
    );
    assert_eq!(
        ask::<_, CounterApi, _>(right, HELD, Activations).await,
        Ok(2)
    );
}

/// A fenced activation lets the reads it is running finish, even past the
/// fence's deadline, still saves the turns it deferred, and hands the
/// requests queued behind the reads to the grain's next activation, which
/// starts from what it saved.
pub async fn fenced_activations_finish_reads_and_save_deferred_turns<H: Harness>(
    binding: H::Binding,
) {
    let ((left, silo, running), (mut entering, release)) = gated_cluster::<H>(binding.clone());
    let right = Client::new(silo);
    advertised(&binding, Client::new(left)).await;
    let held = GrainId::<CounterApi>::new(HELD);
    assert_eq!(
        ask::<_, CounterApi, _>(right, HELD, Note { n: 1 }).await,
        Ok(1)
    );
    let slow = Slow {
        duration: RESPONSE_TIMEOUT / 2,
    };
    let reading = right.request_local(&held, slow).await.ok();
    let mut queued = Vec::new();
    for _ in 0..QUEUED {
        queued.push(right.request_local(&held, Note { n: 1 }).await.ok());
    }
    running.fencer().fence();
    assert_eq!(
        <H::Binding as Binding>::Channels::recv(&mut entering).await,
        Some(HELD),
        "the fenced activation never saved its deferred turn"
    );
    drop(release);
    assert_eq!(reply(reading).await, Ok(1));
    for asked in queued {
        assert!(reply(asked).await.is_ok(), "a queued request had no reply");
    }
    let total = 1 + QUEUED;
    assert!(
        eventually(
            &binding,
            || async move { count(right, HELD).await == Ok(total) }
        )
        .await
    );
    assert_eq!(
        ask::<_, CounterApi, _>(right, HELD, Activations).await,
        Ok(2)
    );
}

/// A fenced activation lets the reads it is running finish, even past the
/// fence's deadline: each one's request went to the grain, so it could not
/// be handed on, and its caller gets its reply.
pub async fn fenced_activations_finish_the_reads_they_run<H: Harness>(binding: H::Binding) {
    let ((left, silo, running), _gated) = gated_cluster::<H>(binding.clone());
    let right = Client::new(silo);
    advertised(&binding, Client::new(left)).await;
    assert_eq!(ask::<_, CounterApi, _>(right, 12, Add(1)).await, Ok(1));
    let slow = Slow {
        duration: RESPONSE_TIMEOUT / 2,
    };
    let reading = right
        .request_local(&GrainId::<CounterApi>::new(12), slow)
        .await
        .ok();
    assert_eq!(count(right, 12).await, Ok(1));
    running.fencer().fence();
    let read = match reading {
        Some(awaiting) => awaiting.reply().await,
        None => Ok(0),
    };
    assert_eq!(read, Ok(1));
    assert!(eventually(&binding, || async move { count(right, 12).await == Ok(1) }).await);
}

/// A claim whose answer reaches a silo after it was fenced may predate the
/// fence, even once the silo renewed its lease: the silo claims the grain
/// again before an activation serves it.
pub async fn claims_answered_after_a_fence_are_made_again<H: Harness>(binding: H::Binding) {
    let (entered, mut entering) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (release, released) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let claims = SaveGate {
        entered,
        release: released,
    };
    let (holds, held_next) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (spawn_entered, mut held) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (unhold, spawn_released) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let spawns = SpawnGate {
        holds: held_next,
        entered: spawn_entered,
        release: spawn_released,
    };
    let gates = (None, (None, None), None, Some(claims), Some(spawns));
    let roles = (Role::Host, Role::Host);
    let (left, silo, running) = steered_cluster::<H>(
        binding.clone(),
        roles,
        None,
        fenced_config(FENCE_MARGIN),
        Tuning::LOOSE,
        gates,
    );
    let right = Client::new(silo);
    advertised(&binding, Client::new(left)).await;
    assert_eq!(ask::<_, CounterApi, _>(right, 12, Add(1)).await, Ok(1));
    // The next task of the silo is the one that reads the claim's answer.
    assert!(<H::Binding as Binding>::Channels::try_send(&holds, ()).is_ok());
    let fenced = async {
        assert_eq!(
            <H::Binding as Binding>::Channels::recv(&mut entering).await,
            Some(CLAIMED),
            "the grain was never claimed"
        );
        assert_eq!(
            <H::Binding as Binding>::Channels::recv(&mut held).await,
            Some(()),
            "the claim's answer was not held"
        );
        let _claim_answered = <H::Binding as Binding>::Channels::try_send(&release, ());
        running.fencer().fence();
        // A fenced silo claims nothing: a claim of another grain tells that
        // the lease was renewed.
        let (_stalled, ()) = join(ask::<_, CounterApi, _>(right, STALLED, Add(1)), async {
            assert_eq!(
                <H::Binding as Binding>::Channels::recv(&mut entering).await,
                Some(STALLED),
                "the fence was never lifted"
            );
            drop(release);
            drop(unhold);
        })
        .await;
    };
    let (added, ()) = join(ask::<_, CounterApi, _>(right, CLAIMED, Add(1)), fenced).await;
    assert_eq!(added, Ok(1));
    let claimed =
        core::iter::from_fn(|| <H::Binding as Binding>::Channels::try_recv(&mut entering))
            .any(|counter| counter == CLAIMED);
    assert!(
        claimed,
        "a claim answered after the fence was not made again"
    );
}

/// A grain whose activation a fence retired is claimed again by its next
/// caller and served by a fresh activation, which starts from what the
/// fenced one saved last.
pub async fn fenced_grains_are_served_again_once_claimed<H: Harness>(binding: H::Binding) {
    let ((left, silo, running), _gated) = gated_cluster::<H>(binding.clone());
    let right = Client::new(silo);
    advertised(&binding, Client::new(left)).await;
    assert_eq!(
        ask::<_, CounterApi, _>(right, 12, Note { n: 1 }).await,
        Ok(1)
    );
    running.fencer().fence();
    assert!(eventually(&binding, || async move { count(right, 12).await == Ok(1) }).await);
    assert_eq!(ask::<_, CounterApi, _>(right, 12, Activations).await, Ok(2));
}

/// An activation that finishes starting after its silo was fenced serves
/// nothing: neither its `Activated` turn nor the requests queued for it.
pub async fn activations_fenced_while_starting_serve_nothing<H: Harness>(binding: H::Binding) {
    let ((left, silo, running), (mut entering, release)) = gated_cluster::<H>(binding.clone());
    let right = Client::new(silo);
    advertised(&binding, Client::new(left)).await;
    let starting = GrainId::<CounterApi>::new(STARTING);
    let adding = right.request_local(&starting, Add(1)).await.ok();
    assert_eq!(
        <H::Binding as Binding>::Channels::recv(&mut entering).await,
        Some(STARTING),
        "the activation never loaded its grain"
    );
    running.fencer().fence();
    let counted = count(right, STARTING).await;
    assert!(
        matches!(counted, Err(CallError::Refused(_) | CallError::NoReply)),
        "{counted:?}"
    );
    drop(release);
    let added = match adding {
        Some(awaiting) => awaiting.reply().await,
        None => Ok(0),
    };
    assert!(
        matches!(added, Err(CallError::Refused(_) | CallError::NoReply)),
        "{added:?}"
    );
    assert!(
        eventually(
            &binding,
            || async move { count(right, STARTING).await == Ok(0) }
        )
        .await
    );
    assert_eq!(
        ask::<_, CounterApi, _>(right, STARTING, Activations).await,
        Ok(1)
    );
}

/// A fence reaches the activators of a silo whose spawner and counter
/// activator have full mailboxes, and the silo serves nothing more.
pub async fn fences_pass_full_mailboxes<H: Harness>(binding: H::Binding) {
    let config = ClusterConfig::builder()
        .lease(Duration::from_secs(60))
        .renew_every(Duration::from_millis(10))
        .build();
    let tuning = Tuning {
        tight: Tight {
            activator: Capacity::ONE,
            spawner: Capacity::ONE,
            ..Tight::LOOSE
        },
        ..Tuning::LOOSE
    };
    let roles = (Role::Host, Role::Host);
    let (left, silo, running) =
        tuned_cluster::<H>(binding.clone(), roles, None, config, tuning, None, None);
    let (left, right) = (Client::new(left), Client::new(silo));
    advertised(&binding, left).await;
    assert_eq!(ask::<_, CounterApi, _>(right, 12, Add(1)).await, Ok(1));
    assert_eq!(directory(left, Hang(RIGHT)).await, Ok(()));
    binding.sleep(Duration::from_millis(50)).await;
    while spawned_at_once(silo, Box::pin(async {})) {}
    let counter = GrainId::<CounterApi>::new(12);
    let asking = pin!(right.request_local(&counter, Get));
    let asked = asking.poll(&mut Context::from_waker(Waker::noop()));
    assert!(asked.is_pending(), "the activator was not asked");
    running.fencer().fence();
    assert_eq!(
        count(right, 12).await,
        Err(CallError::Refused(Refusal::Other))
    );
}

/// A fenced activation serves the requests and one-way messages queued
/// behind the turn it is running, as long as its claims hold: the window
/// between the fence and the margin before they lapse.
pub async fn fenced_activations_serve_their_queue_within_the_window<H: Harness>(
    binding: H::Binding,
) {
    let ((left, silo, running), (mut entering, release)) = gated_cluster::<H>(binding.clone());
    let right = Client::new(silo);
    advertised(&binding, Client::new(left)).await;
    let held = GrainId::<CounterApi>::new(HELD);
    let plod = Plod {
        duration: Duration::ZERO,
    };
    let plodding = right.request_local(&held, plod).await.ok();
    assert_eq!(
        <H::Binding as Binding>::Channels::recv(&mut entering).await,
        Some(HELD),
        "the plodding turn never saved"
    );
    let mut queued = Vec::new();
    for _ in 0..QUEUED {
        queued.push(right.request_local(&held, Add(1)).await.ok());
        assert!(right.post_local(&held, Add(10)).await.is_ok());
    }
    let window = RESPONSE_TIMEOUT / 2;
    let fenced = binding.now();
    running.fencer().fence_within(window);
    drop(release);
    assert_eq!(reply(plodding).await, Ok(()));
    for asked in queued {
        assert!(
            reply(asked).await.is_ok(),
            "a queued request was not served"
        );
    }
    assert!(
        binding.now() < fenced + window,
        "the queue was served only after the claims lapsed"
    );
    let total = 1 + QUEUED * 11;
    assert!(
        eventually(
            &binding,
            || async move { count(right, HELD).await == Ok(total) }
        )
        .await
    );
}

/// A fenced activation lets the reads it is running finish, as long as its
/// claims hold.
pub async fn fenced_activations_finish_their_reads_within_the_window<H: Harness>(
    binding: H::Binding,
) {
    let ((left, silo, running), _gated) = gated_cluster::<H>(binding.clone());
    let right = Client::new(silo);
    advertised(&binding, Client::new(left)).await;
    assert_eq!(ask::<_, CounterApi, _>(right, 12, Add(1)).await, Ok(1));
    let window = RESPONSE_TIMEOUT / 2;
    let slow = Slow {
        duration: window / 4,
    };
    let reading = right
        .request_local(&GrainId::<CounterApi>::new(12), slow)
        .await
        .ok();
    assert_eq!(count(right, 12).await, Ok(1));
    running.fencer().fence_within(window);
    assert_eq!(reply(reading).await, Ok(1));
}

/// A fenced activation serves what it queued only until the fence's
/// deadline, the margin before its claims lapse: the turn it runs then
/// finishes, and is answered as it does so before they lapse, and what is still
/// queued goes to the grain's next activation.
pub async fn fenced_activations_stop_serving_at_the_deadline<H: Harness>(binding: H::Binding) {
    let plod = Duration::from_millis(80);
    let margin = plod * 2;
    let config = ClusterConfig::builder()
        .lease(Duration::from_secs(60))
        .renew_every(Duration::from_millis(10))
        .fence_margin(margin)
        .fenced_retry(FENCE_MARGIN)
        .build();
    let (left, silo, running) =
        draining_cluster::<H>(binding.clone(), Role::Host, Role::Host, None, config);
    let right = Client::new(silo);
    advertised(&binding, Client::new(left)).await;
    assert_eq!(ask::<_, CounterApi, _>(right, 12, Add(1)).await, Ok(1));
    let counter = GrainId::<CounterApi>::new(12);
    let mut plodding = Vec::new();
    let mut surveyed = Vec::new();
    for _ in 0..4 {
        plodding.push(
            right
                .request_local(&counter, Plod { duration: plod })
                .await
                .ok(),
        );
        surveyed.push(right.request_local(&counter, Activations).await.ok());
    }
    running.fencer().fence_within(plod * 11 / 4 + margin);
    for asked in plodding {
        assert_eq!(reply(asked).await, Ok(()));
    }
    let mut served = Vec::new();
    for asked in surveyed {
        served.push(reply(asked).await);
    }
    assert_eq!(
        served,
        [Ok(1), Ok(1), Ok(2), Ok(2)],
        "which activation served each"
    );
    assert!(eventually(&binding, || async move { count(right, 12).await == Ok(5) }).await);
}
