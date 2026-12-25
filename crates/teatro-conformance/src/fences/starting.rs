//! Requests left behind a fence, and activations that start beside one.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::time::Duration;

use futures_util::future::join;
use teatro::CallError;
use teatro::GrainId;
use teatro::runtime::Fingerprint;
use teatro::system::DirectoryApi;
use teatro::system::Locate;
use teatro_silo::Binding;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;
use teatro_silo::LocalTask;
use teatro_silo::Running;
use teatro_silo::SpawnLocal;

use crate::Activations;
use crate::Add;
use crate::Busy;
use crate::CLAIMED;
use crate::CounterApi;
use crate::FENCE_MARGIN;
use crate::FENCED;
use crate::Gated;
use crate::HELD;
use crate::Hang;
use crate::Harness;
use crate::Kit;
use crate::KitPeer;
use crate::LEFT;
use crate::Lapse;
use crate::Leases;
use crate::Note;
use crate::Plod;
use crate::QUEUED;
use crate::RESPONSE_TIMEOUT;
use crate::RIGHT;
use crate::Role;
use crate::SaveGate;
use crate::SpawnGate;
use crate::Stash;
use crate::Tallied;
use crate::TallyApi;
use crate::Tight;
use crate::Tuning;
use crate::advertised;
use crate::ask;
use crate::claim_as;
use crate::count;
use crate::counter_key;
use crate::directory;
use crate::draining_cluster;
use crate::eventually;
use crate::gated_cluster;
use crate::posted_at_once;
use crate::reply;
use crate::spawned_at_once;
use crate::steered_cluster;
use crate::stored;

/// What a fenced activation still queues when it must stop serving goes to
/// the grain's next activation, on the silo that took the grain over: each
/// request and one-way message once, and each request answered from there.
/// The fenced silo serves none of them, nor anything else once its claims
/// lapsed.
pub async fn leftovers_reach_the_next_activation_on_another_silo<H: Harness>(binding: H::Binding) {
    let ((l, silo, _running), (mut entering, release)) = gated_cluster::<H>(binding.clone());
    let (left, right) = (Client::new(l), Client::new(silo));
    advertised(&binding, left).await;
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
        queued.push(left.request_local(&held, Add(1)).await.ok());
        queued.push(right.request_local(&held, Add(1)).await.ok());
        assert!(right.post_local(&held, Add(10)).await.is_ok());
    }
    let surveyed = right.request_local(&held, Activations).await.ok();
    binding.sleep(RESPONSE_TIMEOUT / 10).await;
    assert_eq!(directory(left, Lapse(RIGHT)).await, Ok(()));
    claim_as(left, LEFT, HELD).await;
    let renewed = eventually(&binding, || async move {
        directory(left, Leases).await == Ok(2)
    })
    .await;
    assert!(renewed, "the silo whose lease lapsed never renewed it");
    binding.sleep(RESPONSE_TIMEOUT / 10).await;
    drop(release);
    assert_eq!(reply(plodding).await, Err(CallError::NoReply));
    for asked in queued {
        assert!(
            reply(asked).await.is_ok(),
            "a leftover request had no reply"
        );
    }
    assert_eq!(
        reply(surveyed).await,
        Ok(2),
        "a leftover was served by the fenced activation"
    );
    let total = 1 + QUEUED * 12;
    assert!(
        eventually(
            &binding,
            || async move { count(left, HELD).await == Ok(total) }
        )
        .await
    );
    binding.sleep(RESPONSE_TIMEOUT / 10).await;
    assert_eq!(count(left, HELD).await, Ok(total));
    assert_eq!(
        ask::<_, CounterApi, _>(left, HELD, Activations).await,
        Ok(2)
    );
}

/// A fenced silo that stays cut off from the directory gives up on what its
/// activations still queued once each message's own deadline passed: a
/// request is refused, unless its caller stopped waiting before, and the silo's
/// undelivered hooks hear of a one-way message.
pub async fn leftovers_given_up_while_cut_off_are_reported<H: Harness>(binding: H::Binding) {
    let ((left, silo, running), (mut entering, release)) = gated_cluster::<H>(binding.clone());
    let (left, right) = (Client::new(left), Client::new(silo));
    advertised(&binding, left).await;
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
    let asked = right.request_local(&held, Add(1)).await.ok();
    assert!(right.post_local(&held, Add(10)).await.is_ok());
    assert_eq!(directory(left, Hang(RIGHT)).await, Ok(()));
    running.fencer().fence();
    drop(release);
    assert_eq!(reply(plodding).await, Err(CallError::NoReply));
    let asked = reply(asked).await;
    assert!(
        matches!(asked, Err(CallError::Refused(_) | CallError::NoReply)),
        "{asked:?}"
    );
    let reported = eventually(&binding, || async move {
        ask::<_, TallyApi, _>(right, FENCED, Tallied).await == Ok(1)
    })
    .await;
    assert!(reported, "the one-way leftover was never reported");
}

/// Callers on a healthy silo never see the fence of the silo holding their
/// grain: what they send meanwhile waits until that silo's claims lapse,
/// then reaches the grain's next activation, on the silo that takes it
/// over.
pub async fn senders_wait_out_the_fence_of_the_silo_holding_their_grain<H: Harness>(
    binding: H::Binding,
) {
    let lease = Duration::from_millis(100);
    let config = ClusterConfig::builder()
        .lease(lease)
        .renew_every(Duration::from_millis(40))
        .fence_margin(Duration::from_millis(10))
        .fenced_retry(FENCE_MARGIN)
        .build();
    let (left, right, _running) =
        draining_cluster::<H>(binding.clone(), Role::Host, Role::Host, None, config);
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    assert_eq!(ask::<_, CounterApi, _>(right, 12, Add(1)).await, Ok(1));
    assert_eq!(count(left, 12).await, Ok(1));
    assert_eq!(directory(left, Hang(RIGHT)).await, Ok(()));
    let counter = GrainId::<CounterApi>::new(12);
    let started = binding.now();
    let mut asked = Vec::new();
    let mut sent = 0;
    while binding.now() < started + lease * 3 {
        asked.push(left.request_local(&counter, Add(1)).await.ok());
        assert!(
            left.post_local(&counter, Add(100)).await.is_ok(),
            "a one-way message was handed back"
        );
        sent += 1;
        binding.sleep(Duration::from_millis(10)).await;
    }
    for asked in asked {
        assert!(reply(asked).await.is_ok(), "a request had no reply");
    }
    let total = 1 + sent * 101;
    let all_arrived = eventually(
        &binding,
        || async move { count(left, 12).await == Ok(total) },
    )
    .await;
    assert!(all_arrived, "{:?} of {total}", count(left, 12).await);
    assert_eq!(ask::<_, CounterApi, _>(left, 12, Activations).await, Ok(2));
}

/// How long a counter of the succession scenarios goes without a request
/// before it retires.
pub(crate) const IDLE: Duration = Duration::from_millis(20);

/// The counter of the scenarios fenced while their activator waits, whose
/// activation serves a queue meanwhile.
pub(crate) const QUEUEING: u32 = 12;

/// The counter the activator of the succession scenarios is about to
/// claim when a fence lands.
pub(crate) const UNCLAIMED: u32 = 71;

/// What [`succession`] sets up: the suite's two hosts; where the test
/// learns which save reached the counters' store, and lets each through;
/// where it asks the spawner of [`RIGHT`] to hold its next task, learns
/// that it holds one, and lets it go; and where it learns which claim
/// reached the directory of [`RIGHT`], and lets each through.
pub(crate) struct Succession<B: Binding> {
    left: &'static Kit<B>,
    pub(crate) right: &'static Kit<B>,
    running: Running<Kit<B>>,
    saves: Gated<B>,
    holds: <B::Channels as Channels>::Sender<()>,
    held: <B::Channels as Channels>::Receiver<()>,
    unhold: <B::Channels as Channels>::Sender<()>,
    claims: Gated<B>,
}

/// The suite's two hosts, with a lease that outlasts the scenario, fences
/// that stop serving and senders that ask again within a few
/// milliseconds; counters retiring after [`IDLE`] and deferring up to a
/// hundred turns, their store holding at a [`SaveGate`]; [`RIGHT`] with a
/// spawner whose mailbox holds `spawner` tasks and that holds them at a
/// [`SpawnGate`], and a view of the directory whose mailbox holds
/// `directory` requests and that holds its claims at a [`SaveGate`].
pub(crate) async fn succession<H: Harness>(
    binding: H::Binding,
    (spawner, directory): (Capacity, Capacity),
) -> Succession<H::Binding> {
    let config = ClusterConfig::builder()
        .lease(Duration::from_secs(60))
        .renew_every(Duration::from_millis(10))
        .fence_margin(FENCE_MARGIN)
        .fenced_retry(FENCE_MARGIN)
        .build();
    let tuning = Tuning {
        tight: Tight {
            spawner,
            ..Tight::LOOSE
        },
        defer_turns: Capacity::from_const(100),
        directory,
        ..Tuning::LOOSE
    };
    let (entered, entering) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (release, released) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let saves = SaveGate {
        entered,
        release: released,
    };
    let (claim_entered, claiming) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (claim, claimed) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let claims = SaveGate {
        entered: claim_entered,
        release: claimed,
    };
    let (holds, held_next) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (spawn_entered, held) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (unhold, spawn_released) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let spawns = SpawnGate {
        holds: held_next,
        entered: spawn_entered,
        release: spawn_released,
    };
    let gates = (Some(saves), (None, None), None, Some(claims), Some(spawns));
    let roles = (Role::Host, Role::Host);
    let (left, right, running) =
        steered_cluster::<H>(binding.clone(), roles, Some(IDLE), config, tuning, gates);
    advertised(&binding, Client::new(left)).await;
    Succession {
        left,
        right,
        running,
        saves: (entering, release),
        holds,
        held,
        unhold,
        claims: (claiming, claim),
    }
}

/// Make the spawner of `silo`, whose mailbox holds one task, hold a task
/// as `holds` asks it to, and fill its mailbox, so that the next task
/// waits for room, or is refused when given without waiting.
pub(crate) async fn hold_the_spawner<B: Binding + SpawnLocal>(
    silo: &'static Kit<B>,
    holds: &<B::Channels as Channels>::Sender<()>,
    held: &mut <B::Channels as Channels>::Receiver<()>,
) {
    let idle = || -> LocalTask { Box::pin(async {}) };
    let _held = B::Channels::try_send(holds, ());
    assert!(spawned_at_once(silo, idle()), "the spawner took no task");
    assert_eq!(
        B::Channels::recv(held).await,
        Some(()),
        "the spawner never held its task"
    );
    assert!(
        spawned_at_once(silo, idle()),
        "the spawner had no room left"
    );
}

/// A gate whose holder is gone: nothing reaches it, and nothing is let
/// through.
pub(crate) fn closed_gate<B: Binding>() -> Gated<B> {
    let (_entered, entering) = B::Channels::channel(Capacity::ONE);
    let (release, _released) = B::Channels::channel(Capacity::ONE);
    (entering, release)
}

impl<B: Binding + SpawnLocal> Succession<B> {
    /// Retire counter [`HELD`] after a deferred turn, and hold its
    /// activation while it saves that turn, which holds the counters'
    /// store.
    async fn retire_held(&mut self) {
        assert_eq!(
            ask::<_, CounterApi, _>(Client::new(self.right), HELD, Note { n: 1 }).await,
            Ok(1)
        );
        assert_eq!(
            B::Channels::recv(&mut self.saves.0).await,
            Some(HELD),
            "the retiring activation never saved its deferred turn"
        );
    }

    /// Make the spawner of [`RIGHT`], whose mailbox holds one task, hold a
    /// task, and fill its mailbox, so that the next task waits for room.
    pub(crate) async fn hold_the_spawner(&mut self) {
        hold_the_spawner(self.right, &self.holds, &mut self.held).await;
    }

    /// Let the spawner of [`RIGHT`] go, and every save through.
    pub(crate) fn release(self) -> Running<Kit<B>> {
        let _let_go = B::Channels::try_send(&self.unhold, ());
        drop(self.saves);
        drop(self.claims);
        self.running
    }
}

/// A request that started an activation of [`HELD`] while the one before
/// it was still saving, and while a fence landed: served by an activation
/// started after the fence lifted when `lifted`, and served by none while
/// the silo stays cut off from the directory. The activation started
/// while the silo was fenced serves nothing: the counter is activated only
/// twice, and stores only what its first activation saved when the fence
/// stays.
pub(crate) async fn started_while_fenced<H: Harness>(
    binding: H::Binding,
    spawning: bool,
    lifted: bool,
) {
    let spawner = if spawning {
        Capacity::ONE
    } else {
        Capacity::Unbounded
    };
    let capacities = (spawner, Capacity::Unbounded);
    let mut succession = succession::<H>(binding.clone(), capacities).await;
    let (left, right) = (Client::new(succession.left), Client::new(succession.right));
    succession.retire_held().await;
    if !lifted {
        assert_eq!(directory(left, Hang(RIGHT)).await, Ok(()));
    }
    if spawning {
        succession.hold_the_spawner().await;
    }
    let fencer = succession.running.fencer();
    let (added, _running) = join(ask::<_, CounterApi, _>(right, HELD, Add(1)), async {
        binding.sleep(RESPONSE_TIMEOUT / 10).await;
        fencer.fence();
        binding.sleep(RESPONSE_TIMEOUT / 10).await;
        succession.release()
    })
    .await;
    if lifted {
        assert_eq!(added, Ok(2), "the request was not served once");
        assert!(
            eventually(
                &binding,
                || async move { count(right, HELD).await == Ok(2) }
            )
            .await
        );
        assert_eq!(
            ask::<_, CounterApi, _>(right, HELD, Activations).await,
            Ok(2)
        );
    } else {
        assert!(
            added.is_err(),
            "a fenced silo served the request: {added:?}"
        );
        binding.sleep(RESPONSE_TIMEOUT / 10).await;
        assert_eq!(stored(right, HELD).await, Some(1));
    }
}

/// An activation that the spawner starts only after a fence landed serves
/// nothing, not even the request that started it, while the silo stays cut
/// off from the directory.
pub async fn activations_started_while_fenced_serve_nothing<H: Harness>(binding: H::Binding) {
    started_while_fenced::<H>(binding, true, false).await;
}

/// A request that started an activation which the spawner starts only after
/// a fence landed is served once, by the grain's next activation, once the
/// fence lifted.
pub async fn requests_that_started_activations_while_fenced_are_served_once<H: Harness>(
    binding: H::Binding,
) {
    started_while_fenced::<H>(binding, true, true).await;
}

/// An activation following one that is still ending serves nothing once
/// a fence landed, while the silo stays cut off from the directory.
pub async fn activations_following_one_still_ending_serve_nothing_once_fenced<H: Harness>(
    binding: H::Binding,
) {
    started_while_fenced::<H>(binding, false, false).await;
}

/// A request queued for an activation that follows one still ending when a
/// fence lands is served once, by the grain's next activation, once the
/// fence lifted; never by two activations at once.
pub async fn requests_queued_behind_an_ending_activation_are_served_once_fenced<H: Harness>(
    binding: H::Binding,
) {
    started_while_fenced::<H>(binding, false, true).await;
}

/// A fence that lands while the activator of counters waits for room at
/// the spawner, when `spawning`, or at the directory, reaches the
/// activations at once: the one running a turn serves nothing queued
/// behind it, which the grain's next activation serves, and gets no reply,
/// as it is saved only after the silo's claims lapsed.
pub(crate) async fn fenced_while_the_activator_waits<H: Harness>(
    binding: H::Binding,
    spawning: bool,
) {
    let capacities = if spawning {
        (Capacity::ONE, Capacity::Unbounded)
    } else {
        (Capacity::Unbounded, Capacity::ONE)
    };
    let mut succession = succession::<H>(binding.clone(), capacities).await;
    let silo = succession.right;
    let right = Client::new(silo);
    assert_eq!(
        ask::<_, CounterApi, _>(right, QUEUEING, Add(1)).await,
        Ok(1)
    );
    let counter = GrainId::<CounterApi>::new(QUEUEING);
    let busy = RESPONSE_TIMEOUT / 2;
    let started = binding.now();
    let running = right
        .request_local(&counter, Busy { duration: busy })
        .await
        .ok();
    let mut surveyed = Vec::new();
    for _ in 0..QUEUED {
        assert!(right.post_local(&counter, Stash { n: 1 }).await.is_ok());
        surveyed.push(right.request_local(&counter, Activations).await.ok());
    }
    let mut unjam = None;
    let waiting: LocalTask = if spawning {
        succession.retire_held().await;
        succession.hold_the_spawner().await;
        Box::pin(async move {
            let _held = ask::<_, CounterApi, _>(right, HELD, Add(1)).await;
        })
    } else {
        let (mut claiming, claimed) =
            core::mem::replace(&mut succession.claims, closed_gate::<H::Binding>());
        let jammed = async move {
            assert_eq!(
                <H::Binding as Binding>::Channels::recv(&mut claiming).await,
                Some(CLAIMED),
                "the claim never reached the directory"
            );
            let locate = || Locate::new(Fingerprint::interface::<CounterApi>(), 1, counter_key(0));
            while posted_at_once::<_, DirectoryApi<Vec<u8>, KitPeer>, _>(right, (), locate()) {}
            let _unclaimed = ask::<_, CounterApi, _>(right, UNCLAIMED, Add(1)).await;
        };
        unjam = Some(claimed);
        Box::pin(async move {
            let _claimed = join(ask::<_, CounterApi, _>(right, CLAIMED, Add(1)), jammed).await;
        })
    };
    let fencer = succession.running.fencer();
    let saves = core::mem::replace(&mut succession.saves, closed_gate::<H::Binding>());
    let (_waited, _running) = join(waiting, async {
        binding.sleep(Duration::from_millis(10)).await;
        drop(saves);
        assert!(
            binding.now() < started + busy,
            "the busy turn ended before the fence"
        );
        fencer.fence();
        binding.sleep(busy).await;
        drop(unjam);
        succession.release()
    })
    .await;
    assert_eq!(reply(running).await, Err(CallError::NoReply));
    let mut served = Vec::new();
    for asked in surveyed {
        served.push(reply(asked).await);
    }
    assert_eq!(
        served,
        [Ok(2), Ok(2), Ok(2), Ok(2)],
        "which activation served each"
    );
    let total = 1 + QUEUED;
    assert!(
        eventually(&binding, || async move {
            count(right, QUEUEING).await == Ok(total)
        })
        .await
    );
}

/// A fence that lands while the activator waits for room at the spawner
/// reaches the activations at once.
pub async fn fences_reach_activations_while_their_activator_waits_for_the_spawner<H: Harness>(
    binding: H::Binding,
) {
    fenced_while_the_activator_waits::<H>(binding, true).await;
}

/// A fence that lands while the activator waits for room at the directory
/// reaches the activations at once.
pub async fn fences_reach_activations_while_their_activator_waits_for_the_directory<H: Harness>(
    binding: H::Binding,
) {
    fenced_while_the_activator_waits::<H>(binding, false).await;
}
